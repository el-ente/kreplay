#!/usr/bin/env bash
# Measures kreplay's replay precision against a Kafka broker.
#
# Usage: bench/run-benchmarks.sh BOOTSTRAP_SERVERS OUTPUT_DIR [RECORDED_SCENARIO...]
#
# For each synthetic scenario it runs a dry run (scheduler only, no broker) and a real replay,
# writing one JSON report per run to OUTPUT_DIR. Recorded scenarios passed as extra arguments are
# replayed the same way. Topics bench-out and kreplay-warmup must exist.
set -euo pipefail

if [[ $# -lt 2 ]]; then
  echo "usage: $0 BOOTSTRAP_SERVERS OUTPUT_DIR [RECORDED_SCENARIO...]" >&2
  exit 2
fi
bootstrap="$1"
out="$2"
shift 2

root="$(cd "$(dirname "$0")/.." && pwd)"
kreplay="${KREPLAY:-$root/build/install/kreplay/bin/kreplay}"
# A fixed, pre-touched heap keeps page faults and heap growth out of the measurement.
export JAVA_OPTS="${JAVA_OPTS:--Xms2g -Xmx2g -XX:+AlwaysPreTouch}"
duration="${BENCH_DURATION:-30s}"
mkdir -p "$out"

replay_both() {
  local name="$1" scenario="$2"
  echo "== $name: dry run" >&2
  "$kreplay" replay -i "$scenario" --dry-run --report "$out/$name.dry-run.json"
  echo "== $name: replay to Kafka" >&2
  "$kreplay" replay -b "$bootstrap" -i "$scenario" -t bench-out \
    --warm-up-topic kreplay-warmup --report "$out/$name.kafka.json"
}

synthetic() {
  local name="$1"
  shift
  local scenario="$out/$name.krpl"
  "$kreplay" generate -o "$scenario" "$@"
  replay_both "$name" "$scenario"
  rm -f "$scenario"
}

synthetic steady-1k --rate 1000 --duration "$duration"
synthetic steady-10k --rate 10000 --duration "$duration"
synthetic steady-100k --rate 100000 --duration "$duration" --value-size 100
synthetic bursty --rate 2000 --burst-rate 50000 --burst-every 5s --burst-length 500ms \
  --duration "$duration"

for scenario in "$@"; do
  name="$(basename "$scenario")"
  name="${name%%.*}"
  "$kreplay" inspect "$scenario" | tee "$out/$name.inspect.txt" >&2
  replay_both "$name" "$scenario"
done
