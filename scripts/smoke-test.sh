#!/usr/bin/env bash
# Smoke-tests a packaged kreplay without Kafka: version, generate, inspect and a dry-run replay.
# Usage: scripts/smoke-test.sh <launcher> [launcher arguments...]
#   scripts/smoke-test.sh kreplay-1.0.0-linux-x64/bin/kreplay
#   scripts/smoke-test.sh java -jar kreplay-1.0.0-all.jar
set -euo pipefail

if [[ $# -lt 1 ]]; then
  echo "usage: $0 <launcher> [arguments...]" >&2
  exit 2
fi
work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT

"$@" --version
"$@" generate -o "$work/s.krpl" --rate 2000 --duration 2s --json 2>/dev/null >"$work/generate.json"
grep -q '"messages": 4000' "$work/generate.json"
"$@" inspect "$work/s.krpl" --json >"$work/inspect.json"
grep -q '"messages": 4000' "$work/inspect.json"
"$@" replay -i "$work/s.krpl" --dry-run --warm-up 500ms --json 2>/dev/null >"$work/replay.json"
grep -q '"messages": 4000' "$work/replay.json"
grep -o '"withinOneMsPercent": [0-9.]*' "$work/replay.json" | head -1
echo "Smoke test passed"
