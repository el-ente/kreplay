# kreplay

Records traffic from a Kafka topic and replays it preserving the original order and the time gaps between messages. Built to benchmark services that consume from a topic and write to an output topic: change the implementation, replay the exact same traffic, and compare numbers.

> Status: design. No application code yet; this document describes the agreed architecture.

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
