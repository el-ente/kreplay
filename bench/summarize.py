#!/usr/bin/env python3
"""Turns kreplay JSON reports into a Markdown table.

Usage: bench/summarize.py REPORT_DIR [--annotations]

With --annotations it also prints one GitHub Actions notice per run, which makes the numbers
readable from the API without downloading artifacts.
"""
import json
import pathlib
import sys


def main() -> int:
    if len(sys.argv) < 2:
        print(__doc__, file=sys.stderr)
        return 2
    directory = pathlib.Path(sys.argv[1])
    annotations = "--annotations" in sys.argv[2:]
    rows = []
    for path in directory.glob("*.json"):
        report = json.loads(path.read_text())
        name, mode = path.stem.rsplit(".", 1)
        rows.append((name, mode, report))
    order = {"steady-1k": 0, "steady-10k": 1, "steady-100k": 2, "bursty": 3}
    rows.sort(key=lambda row: (order.get(row[0], 9), row[0], row[1] != "dry-run"))

    print(
        "| Scenario | Mode | Messages | Rate (msg/s) | Lag p50 | p99 | p99.9 | Max "
        "| Within 1 ms | Send call p99.9 | Failures |"
    )
    print("|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
    for name, mode, r in rows:
        lag = r["lagMicros"]
        print(
            f"| {name} | {mode} | {r['messages']} | {r['messagesPerSecond']:.0f} "
            f"| {fmt(lag['p50'])} | {fmt(lag['p99'])} | {fmt(lag['p999'])} | {fmt(lag['max'])} "
            f"| {lag['withinOneMsPercent']:.3f} % | {fmt(r['sendCallMicros']['p999'])} "
            f"| {r['failures']} |"
        )
    if rows:
        env = rows[0][2]["environment"]
        print()
        print(
            f"Lag is how late each send started versus its schedule. Java {env['javaVersion']}, "
            f"{env['availableProcessors']} CPUs, {env['os']}."
        )
    if annotations:
        for name, mode, r in rows:
            lag = r["lagMicros"]
            print(
                f"::notice title=kreplay {name} {mode}::messages={r['messages']} "
                f"rate={r['messagesPerSecond']:.0f} p50={lag['p50']}us p99={lag['p99']}us "
                f"p999={lag['p999']}us max={lag['max']}us within1ms={lag['withinOneMsPercent']:.3f}% "
                f"sendCallP999={r['sendCallMicros']['p999']}us failures={r['failures']}",
                file=sys.stderr,
            )
    return 0


def fmt(micros: float) -> str:
    return f"{micros / 1000:.2f} ms" if micros >= 1000 else f"{micros:.1f} µs"


if __name__ == "__main__":
    sys.exit(main())
