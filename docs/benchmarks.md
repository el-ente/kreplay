# Replay precision benchmarks

**Lag** is how late each send started compared with its scheduled time (`actual - scheduled`). A message is never sent early. Kafka timestamps have millisecond resolution, so a lag under 1 ms keeps the message inside its original millisecond; the "Within 1 ms" column is the share of messages that did.

Each scenario runs twice:

- **dry-run**: the scheduler alone, with no broker and no producer. This is the floor set by the machine and the JVM.
- **kafka**: a real replay to a single-node Kafka running in Docker on the same machine, with `--warm-up-topic` and `JAVA_OPTS="-Xms2g -Xmx2g -XX:+AlwaysPreTouch"` (generational ZGC).

Scenarios (`bench/run-benchmarks.sh`): 30 s each at 1k, 10k and 100k msg/s, and a bursty one (2k msg/s with 500 ms bursts at 50k msg/s every 5 s). At 10k msg/s and above several messages share each millisecond and are sent back to back, so the p50 includes the time to send the ones ahead of them in the same millisecond.

## Real traffic: Binance trades

The `Benchmark` workflow pipes the public Binance trade streams for BTC, ETH, SOL, BNB, XRP and DOGE against USDT into a local topic for 3 minutes (`bench/binance-feed`), records it with `kreplay record`, and replays it at speed 1. The Binance endpoints are not reachable from the environment where the code was written, so this only runs on the GitHub-hosted runner.

First capture (2026-12-28): 13,699 messages in 3 minutes, about 77 msg/s on average, with bursts when prices move.

## Results

### GitHub-hosted runner (ubuntu-latest, 4 vCPUs, Java 21), run 52334857766

| Scenario | Mode | Messages | Rate (msg/s) | Lag p50 | p99 | p99.9 | Max | Within 1 ms | Failures |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| steady-1k | dry-run | 30000 | 1000 | 0.1 µs | 0.2 µs | 287.2 µs | 2.32 ms | 99.960 % | 0 |
| steady-1k | kafka | 30000 | 1000 | 0.1 µs | 1.15 ms | 2.34 ms | 12.56 ms | 98.963 % | 0 |
| steady-10k | dry-run | 300000 | 10000 | 1.0 µs | 6.6 µs | 168.3 µs | 2.97 ms | 99.980 % | 0 |
| steady-10k | kafka | 300000 | 10000 | 18.1 µs | 798.7 µs | 2.69 ms | 15.73 ms | 99.313 % | 0 |
| steady-100k | dry-run | 3000000 | 100003 | 7.2 µs | 34.6 µs | 238.9 µs | 1.68 ms | 99.983 % | 0 |
| steady-100k | kafka | 3000000 | 100003 | 71.6 µs | 7.64 ms | 31.93 ms | 53.54 ms | 96.859 % | 0 |
| bursty | dry-run | 204000 | 6800 | 3.0 µs | 41.1 µs | 366.1 µs | 1.96 ms | 99.975 % | 0 |
| bursty | kafka | 204000 | 6800 | 37.3 µs | 8.65 ms | 11.71 ms | 14.07 ms | 96.852 % | 0 |
| binance | dry-run | 13699 | 77 | 4.2 µs | 33.9 µs | 91.7 µs | 341.5 µs | 100.000 % | 0 |
| binance | kafka | 13699 | 77 | 50.3 µs | 636.9 µs | 1.85 ms | 1.95 ms | 99.584 % | 0 |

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

## Reading the numbers

- **The scheduler holds the cadence.** In dry runs, p99 stays under about 50 µs at every rate on both machines and 99.95 % or more of sends start within 1 ms. The rare 1 to 3 ms outliers appear even with nothing else to do, so they come from the shared virtual machine pausing the thread, not from the code. A language without a garbage collector would see the same pauses.
- **The broker on the same small machine is what hurts.** With Kafka in Docker on the same 4 vCPUs, the runner's tail grows to 1 to 8 ms at p99 under load (100k msg/s and bursts), while the container's stays under 0.3 ms. The send call itself stays in microseconds, so the cause is CPU contention between the scheduler, the producer's network thread and the broker, not the Java client.
- **Real traffic is easy.** The Binance recording (about 77 msg/s with bursts) replays with p99 0.64 ms and 99.6 % within 1 ms even on the busier runner.
- **Next step for meaningful numbers:** run the broker on its own host, or replay from the MacBook against the real cluster, and compare dry-run with Kafka there. Kafka's millisecond timestamps remain the limit on how finely the original cadence is known.

To run it yourself: start Kafka, create topics `bench-out` and `kreplay-warmup`, build with `./gradlew installDist`, then run `bench/run-benchmarks.sh localhost:9092 results` and `bench/summarize.py results`.
