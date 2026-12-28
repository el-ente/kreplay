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
        if "." not in path.stem:
            continue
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
    for name, mode, r in rows:
        windows = r.get("windows") or []
        if windows:
            print()
            print(f"**{name} ({mode}) per window**")
            print()
            print("| From | Messages | Lag p50 | p99 | p99.9 | Max | Within 1 ms |")
            print("|---:|---:|---:|---:|---:|---:|---:|")
            for w in windows:
                lag = w["lagMicros"]
                print(
                    f"| {start(w)} | {lag['count']} | {fmt(lag['p50'])} "
                    f"| {fmt(lag['p99'])} | {fmt(lag['p999'])} | {fmt(lag['max'])} "
                    f"| {lag['withinOneMsPercent']:.3f} % |"
                )
        for g in r.get("gc") or []:
            print(
                f"\nGC during {name} ({mode}): {g['collector']}: {g['count']}, "
                f"total {g['totalMillis']} ms, max {g['maxMillis']} ms"
            )
    if annotations:
        for name, mode, r in rows:
            windows = r.get("windows") or []
            if windows:
                p99 = ",".join(f"{w['lagMicros']['p99']:.0f}" for w in windows)
                p999 = ",".join(f"{w['lagMicros']['p999']:.0f}" for w in windows)
                worst = ",".join(f"{w['lagMicros']['max']:.0f}" for w in windows)
                print(
                    f"::notice title=kreplay {name} {mode} windows::"
                    f"window={windows[0]['lengthSeconds']:.0f}s p99us=[{p99}] "
                    f"p999us=[{p999}] maxus=[{worst}]",
                    file=sys.stderr,
                )
            # GitHub keeps at most 10 notices per step, so GC detail is only annotated for long
            # runs, which have few reports.
            gc = r.get("gc") or []
            if gc and windows:
                text = "; ".join(
                    f"{g['collector']}: n={g['count']} total={g['totalMillis']}ms max={g['maxMillis']}ms"
                    for g in gc
                )
                print(f"::notice title=kreplay {name} {mode} gc::{text}", file=sys.stderr)
            lag = r["lagMicros"]
            print(
                f"::notice title=kreplay {name} {mode}::messages={r['messages']} "
                f"rate={r['messagesPerSecond']:.0f} p50={lag['p50']}us p99={lag['p99']}us "
                f"p999={lag['p999']}us max={lag['max']}us within1ms={lag['withinOneMsPercent']:.3f}% "
                f"sendCallP999={r['sendCallMicros']['p999']}us failures={r['failures']}",
                file=sys.stderr,
            )
    return 0


def start(window: dict) -> str:
    seconds = window["startSeconds"]
    return f"{seconds / 60:.0f} min" if window["lengthSeconds"] >= 60 else f"{seconds:.0f} s"


def fmt(micros: float) -> str:
    return f"{micros / 1000:.2f} ms" if micros >= 1000 else f"{micros:.1f} µs"


if __name__ == "__main__":
    sys.exit(main())
