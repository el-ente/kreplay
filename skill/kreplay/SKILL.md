---
name: kreplay
description: Record the traffic of one or more Kafka topics into a file and replay it later with the same order and the same time gaps between messages, also across topics (or faster or slower), then measure how faithful the replay was. Use it when asked to capture or snapshot Kafka traffic, replay or re-inject recorded messages, load-test or benchmark a service that consumes a Kafka topic with real traffic, compare two versions of a service under identical input, or check the cadence at which messages reach a broker.
---

# kreplay

`kreplay` is a command-line tool. It records one or more Kafka topics into a scenario file (`record`), replays that file into Kafka on the original timeline (`replay`), describes a file (`inspect`), creates synthetic files with a known rate (`generate`) and measures when replayed messages reached the broker (`cadence`). Messages are copied as raw bytes: keys, values and headers are never deserialized, so any format works and no Schema Registry is needed.

## Before you start

1. Check that it is installed: `kreplay --version`.
2. If it is missing, ask the user before installing anything. The usual install is a release archive for the machine (`kreplay-<version>-<os>-<arch>.tar.gz`, for `linux-x64`, `linux-aarch64`, `macos-x64` or `macos-aarch64`): it bundles its own Java runtime, so unpack it and put its `bin` directory on the `PATH`. Where Java 21 is installed, the all-in-one JAR also works: `java -XX:+UseZGC -XX:+ZGenerational -jar kreplay-<version>-all.jar ...`. From the kreplay repository, `./gradlew installDist` builds `build/install/kreplay/bin/kreplay`. The repository README has the details.
3. Always pass `--json`. The command then prints one JSON object on standard output; logs go to standard error. Parse the JSON instead of the log text.

## Safety rules

- `record`, `inspect`, `cadence` and `generate` only read from Kafka or write local files. `record` reads with `assign`, so it never joins a consumer group or commits offsets.
- `replay` **publishes messages**. Confirm the target topics with the user before replaying, and never replay into a topic that real consumers or production systems read unless the user explicitly asks for that topic. Prefer dedicated topics for the test.
- `--keep-topic-names` publishes each recorded topic into a topic with **the same name**, which is usually the production topic it came from. Use it only against a different cluster, and only when the user asks for it.
- Scenario files contain the recorded messages verbatim. Treat them as being as sensitive as the topic they came from.
- Never write passwords into command lines or files you show the user. Use `${env:VAR}` references or `KREPLAY_KAFKA_*` environment variables (see "Connecting").

## Typical workflow

```sh
# 1. Record: from the beginning of the topic up to its current end.
kreplay record -c client.properties -t orders -o orders.krpl.gz --json

# 2. Inspect: message count, span, rates and the offset range recorded per partition.
kreplay inspect orders.krpl.gz --json

# 3. Replay into a test topic at real speed, with a warm-up topic for the producer.
kreplay replay -c client.properties -i orders.krpl.gz -t orders-replay \
  --warm-up-topic kreplay-warmup --report-interval 1m --json > replay.json

# 4. Optional: measure arrival cadence at the broker (the target topic must use
#    message.timestamp.type=LogAppendTime). The run id is in replay.json.
kreplay cadence -c client.properties -t orders-replay --run "$(jq -r .runId replay.json)" --json
```

Several topics on one timeline: repeat `-t` (or separate names with commas) when recording, and give each topic a target when replaying. The gaps between messages of different topics are kept, because one scheduler sends every message of the file in timestamp order.

```sh
kreplay record -c client.properties -t orders -t payments -o flow.krpl.gz --json
kreplay replay -c client.properties -i flow.krpl.gz \
  --topic-map orders=orders-replay --topic-map payments=payments-replay \
  --warm-up-topic kreplay-warmup --json > replay.json
kreplay cadence -c client.properties -t orders-replay,payments-replay --run "$(jq -r .runId replay.json)" --json
```

Live capture: `kreplay record ... --from latest --for 10m`. A window in time: `--from 2026-12-30T12:00:00Z --to 2026-12-30T13:00:00Z`. Record before the topic's retention deletes the range you need; the file then keeps it for as long as you like.

## Exit codes

| Code | Meaning | What to do |
|---|---|---|
| 0 | Success | Read the JSON. |
| 1 | Error (connection, authentication, missing topic or file, retention deleted records while recording) | Read the last `ERROR` line on standard error and fix the cause. |
| 2 | Invalid arguments | Fix the command; `kreplay help <command>` lists every option. |
| 3 | `replay` finished but some messages failed to send | Check `failures` in the JSON and the logged errors. |
| 4 | Nothing to do: nothing recorded, generated or measured | Check the time window, the topic or `--run`. |

Authentication and permission errors stop a replay at once; there is no need to wait for the whole run.

## Choosing replay options

- Targets: `--topic` (`-t`) names the target of a single-topic scenario. For a scenario with several topics, give each one `--topic-map SRC=DST` (repeat it or separate pairs with commas); `--keep-topic-names` sends every topic the map does not name into a topic with its recorded name. Every topic in the file needs a target: an unmapped topic, a map entry for a topic that is not in the file, or `--topic` with a multi-topic file is an invalid-arguments error (exit code 2) naming the topics. `kreplay inspect` lists the file's topics. Two source topics may share a target; kreplay warns that their messages will be mixed.
- `--speed 2` replays twice as fast, `0.5` at half speed. Gaps scale; order is kept.
- `--warm-up-topic <topic>`: strongly recommended. The first sends through a new producer are slow; this sends throwaway messages to that topic first. It must not be the target topic.
- `--dry-run`: runs the scheduler without Kafka to see what the machine can do. `--topic` is then optional.
- `--partitioning KEY` (default) hashes the original key; `ORIGINAL` reuses the recorded partition number, which needs at least as many partitions in each target.
- `--timestamps REPLAY` (default) stamps messages with the send time; `ORIGINAL` keeps the recorded timestamps (they may be old enough for retention to delete them quickly).
- `--timing-headers` (default on) adds `kreplay-send-time-us`, `kreplay-scheduled-us` and `kreplay-run` headers; `cadence` needs them. Use `--no-timing-headers` if the consumer rejects unknown headers.
- `--report-interval 5m` adds per-window statistics, to see whether precision drifts on long runs.
- `--spread-within-ms` spreads messages sharing a timestamp across that millisecond instead of sending them back to back.
- `--prefetch-memory` (default `64m`) bounds the memory used for messages read ahead of the scheduler; `--spin-threshold` (default `200us`) and `--warm-up` (default `2s`) rarely need changes.
- JVM options go in `KREPLAY_OPTS`, for example `KREPLAY_OPTS="-Xms1g -Xmx1g -XX:+AlwaysPreTouch"` for the most stable timing.

## Reading the results

`replay --json` reports three timings, in microseconds, each with `p50`, `p90`, `p99`, `p999`, `max` and `withinOneMsPercent`:

- `lagMicros`: how late kreplay handed each message to the producer versus its schedule. This is kreplay's own precision. Healthy: `p99` well under 1000 and `withinOneMsPercent` above 99.
- `sendCallMicros`: time inside `producer.send()`. High values mean the producer buffer is full or the machine is overloaded.
- `ackMicros`: from the send to the broker's acknowledgement. It includes the producer, the network and the broker; large values point at the cluster, not at kreplay.

`cadence --json` compares the broker's append time with the schedule: `jitterMicros` (distance from the median delay) and `intervalErrorMicros` (how much each gap between consecutive messages of a partition was stretched or shrunk). Broker timestamps have millisecond resolution, so values under about 500 microseconds are rounding.

Other useful fields: `messages`, `failures`, `messagesPerSecond`, `starvations` (the file reader could not keep up; use a faster disk or an uncompressed file), `gc`, `windows`, `runId` and `topics` (one entry per source topic with `source`, `target`, `messages`, `failures` and its own `lagMicros`).

With several topics, pass them all to `cadence` (`-t a,b`): the top-level fields then cover every message, `topics` has the same statistics per topic, and `topicSkewMicros` is the largest difference between the topics' median delays, which shows whether they reached the broker in step (values under about 1000 are millisecond rounding).

When reporting to the user, lead with whether the replay was faithful (`lagMicros.p99`, `withinOneMsPercent`, `failures`) and mention `ackMicros` or cadence only when they matter for the question.

## Connecting

kreplay assumes no particular security setup. Kafka settings are standard Kafka client properties from, in increasing priority:

1. `-c client.properties`, a properties file;
2. environment variables `KREPLAY_KAFKA_<PROPERTY>` with dots as underscores (`KREPLAY_KAFKA_SASL_MECHANISM=PLAIN`);
3. `-X key=value`, repeatable;
4. `-b host:port` for `bootstrap.servers`.

Values can reference secrets: `${env:NAME}`, `${file:/path/secrets.properties:key}` or `${dir:/run/secrets:name}`. Examples for PLAINTEXT, TLS, mutual TLS, SASL/PLAIN, SCRAM, OAUTHBEARER, Kerberos and Amazon MSK IAM are in [reference/security.md](reference/security.md). Provider-specific login modules (such as `aws-msk-iam-auth`) are JAR files placed in the distribution's `ext/` directory or listed in `KREPLAY_CLASSPATH`.

## Other commands

- `kreplay generate -o synthetic.krpl --rate 10000 --duration 60s --burst-rate 50000 --burst-every 10s --burst-length 500ms --json` writes a scenario with a known cadence, to test precision or a service at a chosen load. Also `--value-size`, `--keys`, `--partitions` and `--seed`.
- `kreplay inspect <file> --json` describes a scenario: `source`, `formatVersion`, `timestampType`, `messages`, `bytes`, `spanSeconds`, `averagePerSecond`, `peakPerSecond`, `peakPerMillisecond`, `partitionCount`, `offsetRanges` (each with `topic`) and `topics`: per topic `topic`, `timestampType`, `messages`, `bytes`, `firstTimestamp`, `lastTimestamp`, `startOffsetMillis` (where it starts on the shared timeline), `averagePerSecond`, `peakPerSecond`, `partitionCount` and `offsetRanges`.
- `record --json` prints `output`, `messages`, `timestampType`, `stoppedEarly`, `topics` (`topic`, `messages`, `timestampType`) and `offsetRanges` (each with `topic`).

## Pitfalls

- A topic with `CreateTime` timestamps reflects when producers created messages; with `LogAppendTime`, when the broker wrote them. `inspect` shows which one was recorded.
- Messages that share a millisecond in the recording are sent back to back: Kafka timestamps cannot say how they were spaced inside that millisecond. Across topics, such messages go out in the order the topics were given to `record`.
- Recording several topics only lines them up correctly if their timestamps come from comparable clocks. Topics with different timestamp types (`inspect` shows each one, and the file says `Mixed`) or producers with skewed clocks give a shared timeline that was never real.
- Scenario files are format version 3. This kreplay reads files from older versions (as one topic named after their source); older kreplay versions cannot read version 3 files.
- If `record` fails with a retention error, the topic deleted records while they were being read; record a later range.
- `cadence` on a topic with `CreateTime` only measures the producer side; it warns about this.
- Running Kafka on the same small machine as kreplay makes `ackMicros` and cadence noisier; `lagMicros` stays a fair measure of kreplay itself.

## Option reference

Common to `record`, `replay` and `cadence`: `--bootstrap-servers` (`-b`), `--config` (`-c`), `--property` (`-X`). Every command accepts `--json`.

| Command | Options |
|---|---|
| `record` | `--topic` (`-t`, repeat or comma-separate for several topics), `--output` (`-o`, `.gz` compresses), `--from` (`earliest`, `latest` or an instant), `--to` (`now` or an instant), `--for` (duration, live capture), `--max-messages`, `--sort-memory` (default `256m`), `--temp-dir` |
| `replay` | `--input` (`-i`), `--topic` (`-t`, single-topic files), `--topic-map` (`SRC=DST`, repeatable), `--keep-topic-names`, `--speed` (`-s`), `--dry-run`, `--partitioning`, `--timestamps`, `--timing-headers` / `--no-timing-headers`, `--warm-up-topic`, `--warm-up-messages` (default 2000), `--warm-up`, `--spread-within-ms`, `--spin-threshold`, `--prefetch-memory`, `--report-interval`, `--report` (also write the JSON to a file) |
| `cadence` | `--topic` (`-t`, repeat or comma-separate for several topics), `--run`, `--report` |
| `generate` | `--output` (`-o`), `--rate`, `--duration`, `--burst-rate`, `--burst-every`, `--burst-length`, `--value-size`, `--keys`, `--partitions`, `--seed` |
| `inspect` | the scenario file as its only argument |

Durations accept `500us`, `250ms`, `30s`, `5m`, `1h` or ISO-8601 (`PT5M`); sizes accept `512k`, `64m` or `2g`.
