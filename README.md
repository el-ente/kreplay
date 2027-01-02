# kreplay

Records traffic from one or more Kafka topics and replays it preserving the original order and the time gaps between messages, across topics too. Built to benchmark services that consume from a topic and write to an output topic: change the implementation, replay the exact same traffic, and compare numbers.

## Get kreplay

kreplay comes in two forms:

| Form | File | Needs |
|---|---|---|
| Archive with its own Java runtime (recommended) | `kreplay-<version>-<os>-<arch>.tar.gz` for `linux-x64`, `linux-aarch64`, `macos-x64` and `macos-aarch64` | Nothing: the archive bundles a trimmed Java runtime |
| All-in-one JAR | `kreplay-<version>-all.jar` | Java 21 or later, on any system Java runs on |

Windows is not supported by the archives. The JAR runs anywhere Java 21 runs, Windows included, or use the Linux archive under WSL.

### Download a build

- **Releases:** pushing a tag such as `v1.0.0` runs the `Release` workflow, which builds every file above, tests it and attaches it to the GitHub release for that tag, with a `SHA256SUMS` file. Download them from the repository's Releases page.
- **Any commit:** the `CI` workflow keeps the Linux x64 archive and the JAR of every run as the `kreplay-distribution` artifact, on the run's page under Actions. The `Release` workflow can also be run by hand (Actions, Release, Run workflow) or by pushing a `package-test/<name>` branch; it then builds all four platforms and keeps them as artifacts without publishing a release.

### Install

Archive: unpack it anywhere and put its `bin` directory on the `PATH`.

```sh
tar xzf kreplay-1.0.0-linux-x64.tar.gz -C /opt
export PATH="/opt/kreplay-1.0.0-linux-x64/bin:$PATH"
kreplay --version
```

On macOS, a file downloaded with a browser is quarantined and the bundled runtime will not start. Clear the flag once after unpacking: `xattr -dr com.apple.quarantine /opt/kreplay-1.0.0-macos-aarch64`. Files downloaded with `curl` or `gh` are not quarantined.

JAR: run it with Java 21 or later. Pass the same JVM options the launcher uses:

```sh
java -XX:+UseZGC -XX:+ZGenerational -jar kreplay-1.0.0-all.jar --version
```

To load extra JARs (see "Connecting to any cluster") with the all-in-one JAR, use the class path instead of `-jar`: `java -XX:+UseZGC -XX:+ZGenerational -cp "kreplay-1.0.0-all.jar:ext/*" io.kreplay.Main ...`.

The archive contains:

```
kreplay-1.0.0-linux-x64/
  bin/kreplay        launcher; uses runtime/ and ignores any other Java
  runtime/           Java 21 runtime trimmed with jlink (about 60 MB)
  lib/               kreplay and its dependencies
  ext/               put extra JARs here (see "Connecting to any cluster")
  skill/, install.sh the agent skill and its installer (see "Use it from an AI agent")
```

### Build it yourself

You need a JDK 21 that includes its `jmods` directory, such as Eclipse Temurin 21 (some Linux packages leave `jmods` out; jlink needs them). The repository includes the Gradle wrapper, so nothing else has to be installed. The integration tests also need Docker, because they start real Kafka brokers.

```sh
# Compile, check formatting and run unit and integration tests (needs Docker).
./gradlew build

# Archive with a bundled runtime for the machine you build on:
# build/distributions/kreplay-1.0.0-<os>-<arch>.tar.gz
./gradlew platformDistTar -PreleaseVersion=1.0.0

# All-in-one JAR: build/libs/kreplay-1.0.0-all.jar
./gradlew shadowJar -PreleaseVersion=1.0.0

# Optional checks of what you built.
./gradlew platformDistTest                        # security tests against the archive (needs Docker)
scripts/smoke-test.sh java -jar build/libs/kreplay-*-all.jar

# While developing: an unpacked copy that uses the Java on your PATH.
./gradlew installDist   # then run build/install/kreplay/bin/kreplay
```

jlink can only build a runtime for the platform it runs on, so each archive is built on its own operating system and processor; the `Release` workflow does this on GitHub runners for all four. Without `-PreleaseVersion` the version is `0.1.0-SNAPSHOT`.

JVM options go in `KREPLAY_OPTS` (or `JAVA_OPTS`) when you use the launcher. It already uses generational ZGC. For precise replays, fix and pre-touch the heap, for example `KREPLAY_OPTS="-Xms1g -Xmx1g -XX:+AlwaysPreTouch"`; replaying needs a few hundred MB, mostly the `--prefetch-memory` buffer.

## Use it from an AI agent

kreplay is meant to be driven by agents as well as people. The repository ships an agent skill in `skill/kreplay/` that explains when and how to use each command, how to read the results and how to connect to secured clusters. Install it for Claude Code with:

```sh
./install.sh                    # for your user: ~/.claude/skills/kreplay
./install.sh --project ~/my-app # for one project: ~/my-app/.claude/skills/kreplay
./install.sh --dest DIR         # anywhere else: DIR/kreplay
```

Run it again after updating kreplay. Every archive contains `install.sh` and the skill, and each release also has them on their own as `kreplay-<version>-skill.tar.gz`, for people who use the JAR. Every command accepts `--json` and then prints a single JSON object on standard output, with logs on standard error; exit codes are listed under "Behaviour on errors".

## Quick start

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

Record several topics into one scenario, and replay each into its own target on a single timeline, so the gaps between messages of different topics are kept too:

```sh
kreplay record -b localhost:9092 -t orders -t payments -o flow.krpl.gz
kreplay replay -b localhost:9092 -i flow.krpl.gz \
  --topic-map orders=orders-replay --topic-map payments=payments-replay
```

A scenario file holds the exact recorded range, including the offsets read from each partition, so it can be replayed any number of times after the topic's retention has deleted the original messages.

### Commands

| Command | What it does |
|---|---|
| `record` | Reads every partition of one or more topics (repeat `-t` or separate names with commas) within a window (`--from earliest\|latest\|<instant>`, `--to now\|<instant>` or `--for <duration>`) and writes the records of all of them sorted by timestamp into one file. Large recordings are sorted on disk (`--sort-memory`). |
| `replay` | Publishes a scenario on its original timeline, scaled by `--speed`, and reports the lag of every send, overall and per topic. A single-topic scenario goes to `-t <topic>`; with several topics, each one needs a target: `--topic-map SRC=DST` (repeatable), and `--keep-topic-names` for topics the map does not name. |
| `generate` | Writes a synthetic scenario with a fixed rate and optional bursts, to test precision against a known cadence. |
| `inspect` | Prints a scenario's source, format version, timestamp type, size, span and peak rates, and for each topic its messages, rates, where it starts on the timeline and the offset range recorded from each partition. |
| `cadence` | Reads the topics a replay wrote to and compares when each record reached the broker with when it was scheduled, overall and per topic. |

Run `kreplay help <command>` for every option.

### Connecting to any cluster

kreplay assumes no particular cluster or security setup. Kafka settings are plain Kafka client properties, so anything the Kafka Java client supports works without special code. They come from, in increasing priority:

1. a properties file: `-c client.properties`;
2. environment variables named `KREPLAY_KAFKA_<PROPERTY>`, with dots written as underscores: `KREPLAY_KAFKA_SASL_MECHANISM=SCRAM-SHA-512` sets `sasl.mechanism`;
3. single properties: `-X key=value`, repeatable;
4. `-b host:port` for `bootstrap.servers`.

Keys and values are opaque bytes: nothing is deserialized and no Schema Registry is needed.

**Keeping secrets out of the file.** Kafka config providers are enabled by default, so any value can point to an environment variable (`${env:NAME}`), a key in a properties file (`${file:/path/secrets.properties:key}`) or a file in a directory (`${dir:/run/secrets:name}`, for example Kubernetes secrets):

```properties
sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required \
  username="replayer" password="${env:KAFKA_PASSWORD}";
ssl.keystore.password=${file:/etc/kreplay/secrets.properties:keystore.password}
```

Examples for each security setup (add `bootstrap.servers` to each):

```properties
# No security
security.protocol=PLAINTEXT

# TLS, server authentication only
security.protocol=SSL
ssl.truststore.location=/etc/kreplay/truststore.p12
ssl.truststore.type=PKCS12
ssl.truststore.password=${env:TRUSTSTORE_PASSWORD}

# Mutual TLS: the truststore above plus a client certificate
security.protocol=SSL
ssl.keystore.location=/etc/kreplay/client.p12
ssl.keystore.type=PKCS12
ssl.keystore.password=${env:KEYSTORE_PASSWORD}
ssl.key.password=${env:KEYSTORE_PASSWORD}

# SASL/PLAIN (use SASL_SSL instead of SASL_PLAINTEXT when the listener uses TLS,
# for example Confluent Cloud or Azure Event Hubs)
security.protocol=SASL_SSL
sasl.mechanism=PLAIN
sasl.jaas.config=org.apache.kafka.common.security.plain.PlainLoginModule required \
  username="${env:KAFKA_USER}" password="${env:KAFKA_PASSWORD}";

# SASL/SCRAM (SCRAM-SHA-256 or SCRAM-SHA-512)
security.protocol=SASL_SSL
sasl.mechanism=SCRAM-SHA-512
sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required \
  username="${env:KAFKA_USER}" password="${env:KAFKA_PASSWORD}";

# SASL/OAUTHBEARER with an OIDC provider (client credentials)
security.protocol=SASL_SSL
sasl.mechanism=OAUTHBEARER
sasl.login.callback.handler.class=org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginCallbackHandler
sasl.oauthbearer.token.endpoint.url=https://idp.example.com/oauth2/token
sasl.jaas.config=org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginModule required \
  clientId="${env:OAUTH_CLIENT_ID}" clientSecret="${env:OAUTH_CLIENT_SECRET}";

# SASL/GSSAPI (Kerberos)
security.protocol=SASL_SSL
sasl.mechanism=GSSAPI
sasl.kerberos.service.name=kafka
sasl.jaas.config=com.sun.security.auth.module.Krb5LoginModule required \
  useKeyTab=true storeKey=true keyTab="/etc/kreplay/kreplay.keytab" principal="kreplay@EXAMPLE.COM";
```

Kerberos also needs a `krb5.conf`: pass it with `KREPLAY_OPTS="-Djava.security.krb5.conf=/etc/krb5.conf"`.

**Provider-specific login modules.** Some managed services need a JAR that is not part of the Kafka client, such as Amazon MSK IAM authentication. Put the JAR in the distribution's `ext/` directory (or list it in `KREPLAY_CLASSPATH`) and configure it as its documentation says, for example:

```properties
security.protocol=SASL_SSL
sasl.mechanism=AWS_MSK_IAM
sasl.jaas.config=software.amazon.msk.auth.iam.IAMLoginModule required;
sasl.client.callback.handler.class=software.amazon.msk.auth.iam.IAMClientCallbackHandler
```

The integration tests run `replay`, `record` and `cadence` against a real broker over PLAINTEXT, TLS, mutual TLS, SASL/PLAIN, SCRAM-SHA-256, SCRAM-SHA-512 (with the password read from an environment variable), unsecured OAUTHBEARER and SASL_SSL with SCRAM. Kerberos, OIDC against a real identity provider and MSK IAM are not covered by tests, because they need external services.

### Replay options that matter for precision

- `--warm-up-topic <topic>`: the first sends through a new producer take several milliseconds (class loading and JIT). Sending throwaway messages to a separate topic first keeps that out of the run. Never point it at the target topic.
- `--dry-run`: runs the scheduler without a broker, to measure what the machine itself can do.
- `--prefetch-memory` (default `64m`): memory for decoded messages kept ready ahead of the scheduler. It is bounded in bytes, so large messages cannot exhaust the heap.
- `--report-interval 5m`: also reports lag and acknowledgement latency per window, to see whether precision drifts over a long run.
- `--spread-within-ms`: spreads messages that share a timestamp across that millisecond instead of sending them back to back.
- `--spin-threshold` (default `200us`): how long before each send the scheduler stops parking and spins.
- `--topic-map SRC=DST` and `--keep-topic-names`: where each topic of a multi-topic scenario goes. Every topic needs a target; `--keep-topic-names` publishes to topics with the recorded names, which are usually production topics, so use it only against another cluster.
- `--partitioning KEY|ORIGINAL` and `--timestamps REPLAY|ORIGINAL`: hash the original key or reuse the original partition number; stamp records with the replay time or keep the recorded timestamp.
- JVM: the launcher uses generational ZGC. For benchmarks, also fix and pre-touch the heap: `JAVA_OPTS="-Xms2g -Xmx2g -XX:+AlwaysPreTouch"`.

### What the numbers mean

A replay report has three timings, all from the JVM's monotonic clock (`System.nanoTime()`):

- **Lag:** how late each send started compared with its scheduled time, taken just before `producer.send()`. It measures how punctually kreplay hands records to the producer.
- **Send call:** how long `producer.send()` took to return (serializing, choosing the partition, appending to the producer's buffer).
- **Ack:** time from the send to the broker's acknowledgement, measured in the producer callback. It includes the producer's buffering, the network and the broker write.

Each replayed record carries headers with its send time and scheduled time (epoch microseconds) and the run id (`--no-timing-headers` turns them off). `kreplay cadence -t <topic> --run <id>` uses them to measure the **arrival cadence**: for each record, the broker's append time minus the scheduled time. A constant delay does not change the cadence, so it reports the **jitter** (distance from the median delay) and the **interval error** (how much each gap between consecutive records was stretched or shrunk). The target topic needs `message.timestamp.type=LogAppendTime` so the record timestamp is the broker's arrival time; those timestamps have millisecond resolution, so single values are accurate to about ±0.5 ms. If kreplay and the broker run on different hosts, clock offset shifts the delay but not the jitter or the interval error. After a multi-topic replay, pass every target (`-t a,b`): all topics share one schedule, so the report adds each topic's statistics and `topicSkewMicros`, the largest difference between the topics' median delays, which shows whether they arrived in step.

Exit codes: `0` success, `1` error, `2` invalid arguments, `3` some sends failed, `4` nothing recorded, generated or measured.

### Behaviour on errors

- **Authentication and permission errors** stop a replay immediately instead of counting a failure per message.
- **Other send failures** (for example a record too large for the broker) are counted, the first ten are logged, and the exit code is `3`.
- **Retention:** if the topic's retention deletes records while `record` is still reading them, it fails with a clear message instead of silently skipping them.
- **Transactions:** `record` reads only committed messages by default (`isolation.level=read_committed`); override it with `-X isolation.level=read_uncommitted`.
- **Ctrl+C or SIGTERM:** `record` writes what it has read so far; `replay` stops after the current message and flushes what was sent. A scenario file is only moved into place once it is complete.

### Scenario file format

A binary file, gzip-compressed when the name ends in `.gz`: a header (source, timestamp type, creation time, and a table of topics, each with its name, timestamp type and the offset range read from each partition), then each record (topic index, timestamp, partition, offset, key, value, headers), then a trailer with the record count, so truncated files are detected. Files are written to a temporary name and moved into place only when complete.

The current format is version 3, which added several topics per file. kreplay reads versions 1 and 2 as a single topic named after their source; kreplay releases before version 3 cannot read version 3 files.

Records are in timestamp order across all topics. Records of different topics that share a millisecond are ordered by topic, in the order the topics were given to `record`, since Kafka timestamps do not say which came first. A shared timeline is only as true as the clocks behind it: topics with different timestamp types, or producers with skewed clocks, line up as they were stamped, not as they happened.

## Architecture

A single Java application with three modes.

```
           record                          replay                           measure
source topic ──► scenario file ──────► input topic ──► service ──► output topic ──► report
                 (sorted by ts)        (send-time      under test                    p50 / p99 / max
                                        header)
```

### 1. Record

- A consumer reads the source topics, all partitions, within a time window or offset range.
- For each message it stores: topic, timestamp, key, value, headers and partition.
- Writes a file sorted by timestamp. That file is the "scenario": record once, replay as many times as needed.

### 2. Replay

- Reads the scenario and schedules each message on an absolute timeline:
  `send_at = start + (timestamp − first_timestamp) / speed`.
  Because every send time is computed from the run's start, a late message does not push the next one back and error never accumulates.
- All topics of a scenario share that timeline and one scheduler thread, so their relative timing is kept; each record goes to the target of its topic.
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
