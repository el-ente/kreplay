# kreplay

Records traffic from a Kafka topic and replays it preserving the original order and the time gaps between messages. Built to benchmark services that consume from a topic and write to an output topic: change the implementation, replay the exact same traffic, and compare numbers.

> Status: `record` and `replay` are implemented. `measure` is not built yet.

## Quick start

Requires Java 21. Build a runnable distribution:

```sh
./gradlew installDist
alias kreplay=build/install/kreplay/bin/kreplay
```

Record a topic from its beginning up to its current end, then replay it at real speed:

```sh
kreplay record -b localhost:9092 -t orders -o orders.krpl.gz
kreplay inspect orders.krpl.gz
kreplay replay -b localhost:9092 -i orders.krpl.gz -t orders-replay --report report.json
```

Capture live traffic for five minutes instead:

```sh
kreplay record -b localhost:9092 -t orders --from latest --for 5m -o live.krpl.gz
```

### Commands

| Command | What it does |
|---|---|
| `record` | Reads every partition of a topic within a window (`--from earliest\|latest\|<instant>`, `--to now\|<instant>` or `--for <duration>`) and writes the records sorted by timestamp. Large recordings are sorted on disk (`--sort-memory`). |
| `replay` | Publishes a scenario to a topic on its original timeline, scaled by `--speed`, and reports the lag of every send. |
| `generate` | Writes a synthetic scenario with a fixed rate and optional bursts, to test precision against a known cadence. |
| `inspect` | Prints a scenario's source, timestamp type, size, span and peak rates. |
| `cadence` | Reads the topic a replay wrote to and compares when each record reached the broker with when it was scheduled. |

Run `kreplay help <command>` for every option.

### Connecting to any cluster

Kafka settings come from a standard client properties file (`--config client.properties`), single properties (`-X key=value`) and `--bootstrap-servers`, in increasing priority. Anything the Kafka client supports works, including SASL and TLS, with no special code. Keys and values are opaque bytes: nothing is deserialized and no Schema Registry is needed.

### Replay options that matter for precision

- `--warm-up-topic <topic>`: the first sends through a new producer take several milliseconds (class loading and JIT). Sending throwaway messages to a separate topic first keeps that out of the run. Never point it at the target topic.
- `--dry-run`: runs the scheduler without a broker, to measure what the machine itself can do.
- `--report-interval 5m`: also reports lag and acknowledgement latency per window, to see whether precision drifts over a long run.
- `--spread-within-ms`: spreads messages that share a timestamp across that millisecond instead of sending them back to back.
- `--spin-threshold` (default `200us`): how long before each send the scheduler stops parking and spins.
- `--partitioning KEY|ORIGINAL` and `--timestamps REPLAY|ORIGINAL`: hash the original key or reuse the original partition number; stamp records with the replay time or keep the recorded timestamp.
- JVM: the launcher uses generational ZGC. For benchmarks, also fix and pre-touch the heap: `JAVA_OPTS="-Xms2g -Xmx2g -XX:+AlwaysPreTouch"`.

### What the numbers mean

A replay report has three timings, all from the JVM's monotonic clock (`System.nanoTime()`):

- **Lag:** how late each send started compared with its scheduled time, taken just before `producer.send()`. It measures how punctually kreplay hands records to the producer.
- **Send call:** how long `producer.send()` took to return (serializing, choosing the partition, appending to the producer's buffer).
- **Ack:** time from the send to the broker's acknowledgement, measured in the producer callback. It includes the producer's buffering, the network and the broker write.

Each replayed record carries headers with its send time and scheduled time (epoch microseconds) and the run id (`--no-timing-headers` turns them off). `kreplay cadence -t <topic> --run <id>` uses them to measure the **arrival cadence**: for each record, the broker's append time minus the scheduled time. A constant delay does not change the cadence, so it reports the **jitter** (distance from the median delay) and the **interval error** (how much each gap between consecutive records was stretched or shrunk). The target topic needs `message.timestamp.type=LogAppendTime` so the record timestamp is the broker's arrival time; those timestamps have millisecond resolution, so single values are accurate to about ±0.5 ms. If kreplay and the broker run on different hosts, clock offset shifts the delay but not the jitter or the interval error.

Exit codes: `0` success, `1` error, `2` invalid arguments, `3` some sends failed, `4` nothing recorded or generated.

### Scenario file format

A binary file, gzip-compressed when the name ends in `.gz`: a header (source, timestamp type, creation time), then each record (timestamp, partition, offset, key, value, headers), then a trailer with the record count, so truncated files are detected. Files are written to a temporary name and moved into place only when complete.

## Architecture

A single Java application with three modes.

```
           record                          replay                           measure
source topic ──► scenario file ──────► input topic ──► service ──► output topic ──► report
                 (sorted by ts)        (send-time      under test                    p50 / p99 / max
                                        header)
```

### 1. Record

- A consumer reads the source topic, all partitions, within a time window or offset range.
- For each message it stores: timestamp, key, value, headers and partition.
- Writes a file sorted by timestamp. That file is the "scenario": record once, replay as many times as needed.

### 2. Replay

- Reads the scenario and schedules each message on an absolute timeline:
  `send_at = start + (timestamp − first_timestamp) / speed`.
  Because every send time is computed from the run's start, a late message does not push the next one back and error never accumulates.
- `speed` is a configurable factor (1 = real time, 2 = twice as fast, and so on).
- Publishes with the original key, so each message lands on the same logical partition.
- Measures, for every send, the drift between planned and actual send time, and reports it at the end. A high p99 drift means the run was not faithful and should not be compared.

#### Preserving very short gaps

1. **Hybrid wait:** the scheduler thread parks with `LockSupport.parkNanos` until roughly 100–200 µs before the target, then busy-spins until the exact instant. Parking alone has ~1 ms or worse error; spinning the whole time burns a core.
2. **Same millisecond, sent as a burst:** messages sharing a timestamp are sent back to back with no wait. Optionally, they can be spread evenly within that millisecond.
3. **The scheduler never waits on the broker:** the producer is asynchronous with `linger.ms=0`, so it does not hold messages back to batch them. This lowers peak throughput somewhat.
4. **Avoid JVM pauses:** dedicated thread, warm-up before the run starts, and a low-pause GC (ZGC).

### 3. Measure

- During replay, every message carries a header with its send time.
- A consumer on the service's output topic reads that header (the service must propagate it) and computes end-to-end latency.
- Reports p50, p99 and max latency, together with replay drift and message counts.

## Known limits

- **Millisecond resolution:** Kafka timestamps are in milliseconds. If many messages arrived within the same ms, the real gap between them was never recorded and cannot be reproduced more precisely than that.
- **CreateTime vs LogAppendTime:** with `CreateTime` (the default) the original producer sets the timestamp, so it reflects when the message was produced; with `LogAppendTime` the broker sets it on write, so it reflects when it reached Kafka. Check which one the source topic uses, since it changes which "rhythm" is being replayed.
- **Network and broker jitter:** even with a precise scheduler, the network and broker add variance. That is why drift is measured on every run.

## Quality bar

The project targets production quality. All code, comments and docs are in English.

- **Tests:** unit tests for scheduling, file format and statistics; integration tests against a real broker (Testcontainers).
- **External configuration:** brokers, topics, speed, time windows and Kafka client properties come from a config file and environment variables, never hard-coded.
- **Logging:** structured logs (SLF4J) with run summaries and clear error messages.
- **Error handling:** fail fast on invalid config, retry transient broker errors, report send failures instead of dropping them silently, and shut down cleanly.
- **CI:** GitHub Actions builds, runs the tests and checks formatting on every push and pull request.

## Benchmarks

`bench/` holds the precision benchmark: `bench/run-benchmarks.sh` replays synthetic scenarios at 1k, 10k and 100k msg/s plus a bursty one, each as a dry run and against Kafka, and `bench/summarize.py` turns the reports into a table. `bench` also contains `binance-feed`, which pipes public Binance trade streams into a topic so real, bursty traffic can be recorded and replayed. The `Benchmark` workflow runs all of it on a GitHub-hosted runner. Results so far are in [docs/benchmarks.md](docs/benchmarks.md).
