# Replay precision benchmarks

**Lag** is how late each send started compared with its scheduled time (`actual - scheduled`). A message is never sent early. Kafka timestamps have millisecond resolution, so a lag under 1 ms keeps the message inside its original millisecond; the "Within 1 ms" column is the share of messages that did.

Each scenario runs twice:

- **dry-run**: the scheduler alone, with no broker and no producer. This is the floor set by the machine and the JVM.
- **kafka**: a real replay to a single-node Kafka running in Docker on the same machine, with `--warm-up-topic` and `JAVA_OPTS="-Xms2g -Xmx2g -XX:+AlwaysPreTouch"` (generational ZGC).

Scenarios (`bench/run-benchmarks.sh`): 30 s each at 1k, 10k and 100k msg/s, and a bursty one (2k msg/s with 500 ms bursts at 50k msg/s every 5 s). At 10k msg/s and above several messages share each millisecond and are sent back to back, so the p50 includes the time to send the ones ahead of them in the same millisecond.

## Real traffic: Binance trades

The `Benchmark` workflow pipes the public Binance trade streams for BTC, ETH, SOL, BNB, XRP and DOGE against USDT into a local topic for 3 minutes (`bench/binance-feed`), records it with `kreplay record`, and replays it at speed 1. The Binance endpoints are not reachable from the environment where the code was written, so this only runs on the GitHub-hosted runner.

Captures on 2026-12-28: 13,699 and 12,712 messages in 3 minutes (about 72 to 77 msg/s on average), with bursts when prices move.

## Results

### GitHub-hosted runner (ubuntu-latest, 4 vCPUs, Java 21), run 52337964541

| Scenario | Mode | Messages | Rate (msg/s) | Lag p50 | p99 | p99.9 | Max | Within 1 ms | Send call p99.9 | Failures |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| steady-1k | dry-run | 30000 | 1000 | 0.1 µs | 0.2 µs | 432.4 µs | 1.48 ms | 99.970 % | 10.4 µs | 0 |
| steady-1k | kafka | 30000 | 1000 | 0.1 µs | 881.7 µs | 2.89 ms | 15.91 ms | 99.447 % | 1.88 ms | 0 |
| steady-10k | dry-run | 300000 | 10000 | 0.7 µs | 4.8 µs | 163.1 µs | 2.39 ms | 99.980 % | 0.4 µs | 0 |
| steady-10k | kafka | 300000 | 10000 | 12.4 µs | 385.5 µs | 3.01 ms | 22.84 ms | 99.507 % | 194.9 µs | 0 |
| steady-100k | dry-run | 3000000 | 100003 | 5.1 µs | 29.7 µs | 352.0 µs | 3.47 ms | 99.960 % | 0.2 µs | 0 |
| steady-100k | kafka | 3000000 | 100003 | 50.5 µs | 1.86 ms | 21.59 ms | 31.69 ms | 98.035 % | 20.7 µs | 0 |
| bursty | dry-run | 204000 | 6800 | 2.3 µs | 35.1 µs | 217.9 µs | 1.46 ms | 99.972 % | 0.4 µs | 0 |
| bursty | kafka | 204000 | 6800 | 29.3 µs | 1.33 ms | 3.04 ms | 29.34 ms | 98.144 % | 215.3 µs | 0 |
| binance | dry-run | 12712 | 72 | 4.1 µs | 52.4 µs | 193.7 µs | 212.7 µs | 100.000 % | 14.5 µs | 0 |
| binance | kafka | 12712 | 72 | 36.8 µs | 329.0 µs | 1.74 ms | 3.11 ms | 99.733 % | 311.3 µs | 0 |

The previous run on the same kind of runner (52334857766) gave similar dry runs but a noisier Kafka tail, for example p99 7.6 ms at 100k msg/s and 8.7 ms in the bursty scenario. Shared runners vary a lot from run to run.

### Cloud container (4 vCPUs, 15 GB, Java 21.0.13)

| Scenario | Mode | Messages | Rate (msg/s) | Lag p50 | p99 | p99.9 | Max | Within 1 ms | Send call p99.9 | Failures |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| steady-1k | dry-run | 30000 | 1000 | 0.1 µs | 33.7 µs | 803.3 µs | 1.97 ms | 99.957 % | 9.3 µs | 0 |
| steady-1k | kafka | 30000 | 1000 | 0.1 µs | 4.9 µs | 208.0 µs | 1.77 ms | 99.977 % | 120.6 µs | 0 |
| steady-10k | dry-run | 300000 | 10000 | 2.2 µs | 47.2 µs | 519.4 µs | 2.08 ms | 99.952 % | 0.6 µs | 0 |
| steady-10k | kafka | 300000 | 10000 | 26.6 µs | 82.4 µs | 360.2 µs | 3.94 ms | 99.964 % | 47.7 µs | 0 |
| steady-100k | dry-run | 3000000 | 100003 | 10.1 µs | 62.7 µs | 421.9 µs | 2.56 ms | 99.970 % | 0.4 µs | 0 |
| steady-100k | kafka | 3000000 | 100003 | 60.7 µs | 228.9 µs | 1.55 ms | 5.34 ms | 99.809 % | 22.7 µs | 0 |
| bursty | dry-run | 204000 | 6800 | 5.6 µs | 41.9 µs | 1.27 ms | 3.31 ms | 99.896 % | 0.7 µs | 0 |
| bursty | kafka | 204000 | 6800 | 40.1 µs | 274.7 µs | 1.23 ms | 3.36 ms | 99.841 % | 49.7 µs | 0 |

Lag is how late each send started versus its schedule. Java 21.0.13.1, 4 CPUs, Linux amd64.

## Long runs (1 hour), run 52347404447

Each run went on its own GitHub-hosted runner (4 vCPUs), with lag summarized every 5 minutes (`--report-interval 5m`) to check whether precision drifts.

- **Synthetic:** 34,560,000 messages in one hour, about 9,600 msg/s on average (8k msg/s with 500 ms bursts at 40k msg/s every 10 s), replayed as a dry run and to Kafka.
- **Binance:** one hour of trades and best bid/ask updates (`@trade` and `@bookTicker`) for 30 USDT pairs: 1,261,476 messages, **351 msg/s on average, 3,390 in the busiest second and 206 in the busiest millisecond**, replayed to Kafka at 1x.

| Run | Messages | Lag p50 | p99 | p99.9 | Max | Within 1 ms | Failures |
|---|---:|---:|---:|---:|---:|---:|---:|
| Synthetic, dry run | 34,560,000 | 1.0 µs | 7.7 µs | 138 µs | 4.97 ms | 99.979 % | 0 |
| Synthetic, Kafka | 34,560,000 | 17.2 µs | 115 µs | 1.47 ms | 23.87 ms | 99.857 % | 0 |
| Binance, Kafka | 1,261,476 | 12.7 µs | 113 µs | 448 µs | 4.83 ms | 99.965 % | 0 |

Lag p99 per 5-minute window, in µs:

| Run | 0 | 5 | 10 | 15 | 20 | 25 | 30 | 35 | 40 | 45 | 50 | 55 min |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Synthetic, dry run | 8 | 9 | 7 | 6 | 7 | 8 | 7 | 8 | 8 | 8 | 7 | 8 |
| Synthetic, Kafka | 560 | 120 | 94 | 113 | 103 | 101 | 93 | 92 | 93 | 87 | 107 | 112 |
| Binance, Kafka | 227 | 109 | 94 | 103 | 85 | 115 | 120 | 95 | 86 | 120 | 84 | 115 |

Worst single send per window, in ms: synthetic to Kafka 23.9 in the first window and 3.5 to 7.0 after it; Binance 1.9 to 4.8; dry run 2.9 to 5.0.

Garbage collection (generational ZGC, 2 GB heap):

| Run | Pauses | Longest pause | Total paused | Concurrent cycles | Concurrent time |
|---|---:|---:|---:|---:|---:|
| Synthetic, dry run | 150 | ≤ 1 ms | 4 ms | 30 | 1.9 s |
| Synthetic, Kafka | 2,890 | ≤ 1 ms | 22 ms | 578 | 56.2 s |
| Binance, Kafka | 195 | ≤ 1 ms | 1 ms | 39 | 2.9 s |

The JVM reports GC durations in whole milliseconds, so "≤ 1 ms" means under the reporting resolution.

What the long runs show:

- **No degradation over an hour.** After the first five minutes, p99 per window stays flat between 84 and 120 µs with Kafka and between 6 and 9 µs in the dry run. The first window is worse (560 and 227 µs) while the JIT and the producer settle, and holds the run's worst send (23.9 ms).
- **GC pauses are not the problem.** ZGC paused 2,890 times in the busiest run for 22 ms in total, never more than 1 ms at a time. Its concurrent work (56 s of collector threads over the hour, driven by the Kafka producer's allocations) does compete for the 4 CPUs and is a likely contributor to the millisecond-level tail, together with the broker on the same machine.
- **Real Binance traffic averaged 351 msg/s**, not above 1k msg/s, but it peaked at 3,390 msg/s and 206 messages in one millisecond. The synthetic run covers sustained load at about 9,600 msg/s.

## Binance at 3x: lag, acknowledgement and arrival cadence, run 52376161233

One hour of `@trade` and `@bookTicker` updates for 30 USDT pairs, captured on a GitHub-hosted runner: 2,087,440 messages, 580 msg/s on average, 5,383 in the busiest second and 537 in the busiest millisecond. Replayed at `--speed 3` to Kafka on the same runner: about 1,740 msg/s on average for 20 minutes, with peaks around 16,000 msg/s. The target topic used `LogAppendTime`, so each record's timestamp is when the broker wrote it.

Three measurements, each answering a different question:

| Metric | What it measures | p50 | p99 | p99.9 | Max | Within 1 ms |
|---|---|---:|---:|---:|---:|---:|
| Lag | How late kreplay handed each record to the producer | 8.8 µs | 325 µs | 1.23 ms | 5.82 ms | 99.867 % |
| Ack | From the send to the broker's acknowledgement | 176 µs | 2.41 ms | 6.56 ms | 99.4 ms | |
| Arrival jitter | Broker append time minus schedule, distance from the median | 333 µs | 2.00 ms | 6.34 ms | 97.4 ms | 97.010 % |
| Arrival interval error | How much each gap between consecutive records was stretched or shrunk at the broker | 0 µs | 667 µs | 1.33 ms | 97.4 ms | 99.838 % |

The median arrival delay was 52 µs. Broker timestamps have millisecond resolution, so arrival values are only accurate to about ±0.5 ms, and p50 values of 0 or 333 µs mostly reflect that rounding.

Per 5-minute window, lag p99 was 414, 327, 289 and 291 µs and ack p99 was 2.94, 2.25, 2.20 and 2.20 ms: no degradation. ZGC paused 310 times for 5 ms in total, never more than 1 ms at a time.

What it shows:

- **kreplay is punctual:** 99.87 % of records were handed to the producer within 1 ms of their schedule, at 3x speed with real bursts.
- **The producer and broker add the larger part of the variation:** the ack p99 is about 2.4 ms on this shared 4-vCPU runner with the broker on the same machine.
- **The cadence a consumer sees is still close to the original:** 99.84 % of gaps between consecutive records arrived within 1 ms of their original length. The worst case was one stall of about 97 ms on the broker side, seen in the ack, jitter and interval error together but not in kreplay's lag.

## Reading the numbers

- **The scheduler holds the cadence.** In dry runs, p99 stays under about 65 µs at every rate on both machines, and 99.9 % or more of sends start within 1 ms. The rare 1 to 3 ms outliers appear even with nothing else running, so they come from the shared virtual machine pausing the thread, not from the code. A language without a garbage collector would see the same pauses.
- **The broker on the same small machine is what hurts.** With Kafka in Docker on the same 4 vCPUs, the runner's p99 rises to 0.4 to 1.9 ms and its p99.9 to 2 to 22 ms, while the container's p99 stays under 0.3 ms. On the runner the lag tail is much larger than the time spent inside the send call, which means the scheduler thread is mostly waiting for a CPU, shared with the producer's network thread and the broker. That is contention on this machine, not a limit of Java or the Kafka client.
- **Real traffic is easy.** The Binance recordings (about 75 msg/s with bursts) replay with p99 between 0.33 and 0.64 ms and 99.6 % or more within 1 ms, even on the runner.
- **Next step for meaningful numbers:** run the broker on its own host, or replay from the MacBook against the real cluster, and compare dry-run with Kafka there. Kafka's millisecond timestamps remain the limit on how finely the original cadence is known.

To run it yourself: start Kafka, create topics `bench-out` and `kreplay-warmup`, build with `./gradlew installDist`, then run `bench/run-benchmarks.sh localhost:9092 results` and `bench/summarize.py results`.
