#!/usr/bin/env bash
# Starts a single-node Kafka in Docker on localhost:9092 and creates the benchmark topics.
# Extra arguments are additional topics as NAME:PARTITIONS.
set -euo pipefail

docker run -d --name kafka -p 9092:9092 apache/kafka:3.9.1 >/dev/null
topics=/opt/kafka/bin/kafka-topics.sh
for _ in $(seq 1 60); do
  if docker exec kafka "$topics" --bootstrap-server localhost:9092 --list >/dev/null 2>&1; then
    break
  fi
  sleep 1
done

create() {
  docker exec kafka "$topics" --bootstrap-server localhost:9092 --create --topic "$1" \
    --partitions "$2" "${@:3}"
}

# Short retention keeps long replays from filling the disk. LogAppendTime makes each record's
# timestamp the broker's arrival time, which the cadence command compares with the schedule.
create bench-out 6 --config "retention.ms=${BENCH_OUT_RETENTION_MS:-600000}" --config segment.ms=60000 \
  --config message.timestamp.type=LogAppendTime
create kreplay-warmup 6
for spec in "$@"; do
  create "${spec%%:*}" "${spec##*:}"
done
