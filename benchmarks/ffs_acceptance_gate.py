#!/usr/bin/env python3
"""FFS multi-round throughput and tail-latency acceptance gate.

Modeled after FStore's fha_rpc_gate.py:
- Runs >= 3 rounds (default 5) with shuffled workload ordering per round.
- Never overwrites an existing output directory.
- Persists full per-round raw.json and aggregated summary.json (including
  median/min/max ops/s, p50/p99 latency, error counts, and optional cgroup CPU).
- Passes ONLY when EVERY round has zero errors AND median ops/s meets or
  exceeds the explicit acceptance floor for every workload.
"""

import argparse
import json
from pathlib import Path
import random
import statistics
import subprocess
import sys


# (mode, concurrency, ops_per_thread, payload_bytes, min_median_ops_per_sec)
# Conservative core-engine floors for reference in-memory backend; real FStore
# cluster gates are tracked separately alongside scripts/fstore-onebox.py.
CASES = [
    ("lookup", 4, 4000, 0, 50000),
    ("create", 4, 1000, 0, 10000),
    ("rename_cross", 4, 500, 0, 5000),
    ("extent_commit", 4, 1500, 0, 20000),
    ("extent_scan", 4, 3000, 0, 30000),
    ("chunk_io", 4, 1000, 4096, 15000),
]


def read_cpu_stat():
    path = Path("/sys/fs/cgroup/cpu.stat")
    if not path.exists():
        return {}
    out = {}
    for line in path.read_text().splitlines():
        parts = line.split()
        if len(parts) == 2 and parts[1].isdigit():
            out[parts[0]] = int(parts[1])
    return out


def summarize(rows, rounds):
    results = []
    for mode, concurrency, _, payload, target in CASES:
        name = f"{mode}-{concurrency}-{payload}"
        entry = {"case": name, "target_ops_per_second": target}
        for version in sorted({r["version"] for r in rows}):
            group = [r for r in rows if r["case"] == name and r["version"] == version]
            valid = [r for r in group if r["returncode"] == 0 and r.get("errors", 1) == 0]
            ops = [r["ops_per_second"] for r in valid]
            entry[version] = {
                "rounds": len(group),
                "valid_rounds": len(valid),
                "errors": sum(r.get("errors", 1) for r in group),
                "ops_per_second": round(statistics.median(ops), 2) if ops else 0.0,
                "minimum_ops_per_second": round(min(ops), 2) if ops else 0.0,
                "maximum_ops_per_second": round(max(ops), 2) if ops else 0.0,
                "p50_us": round(statistics.median(r["p50_us"] for r in valid), 2) if valid else None,
                "p99_us": round(statistics.median(r["p99_us"] for r in valid), 2) if valid else None,
            }
            if version == "current":
                entry["passed"] = (len(valid) == rounds and statistics.median(ops) >= target)
        if "baseline" in entry and entry["baseline"]["ops_per_second"] > 0:
            entry["throughput_ratio"] = round(
                entry["current"]["ops_per_second"] / entry["baseline"]["ops_per_second"], 4
            )
        results.append(entry)

    all_ok = (
        all(r.get("passed", False) for r in results)
        and all(r["returncode"] == 0 and r.get("errors", 1) == 0 for r in rows)
    )
    return {
        "passed": all_ok,
        "rounds": rounds,
        "scope": "ffs_core_in_memory_reference_backend",
        "results": results,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bench-bin", type=Path, required=True, help="Path to ffs_bench binary")
    parser.add_argument("--output", type=Path, required=True, help="New output directory (must not exist)")
    parser.add_argument("--rounds", type=int, default=5, help="Number of rounds (minimum 3)")
    parser.add_argument("--baseline-bin", type=Path, help="Optional baseline ffs_bench for alternating A/B comparison")
    args = parser.parse_args()

    if args.rounds < 3:
        parser.error("--rounds must be >= 3")

    versions = {"current": args.bench_bin.resolve()}
    if args.baseline_bin:
        versions["baseline"] = args.baseline_bin.resolve()

    for label, binary in versions.items():
        if not binary.is_file():
            parser.error(f"Missing {label} binary: {binary}")

    args.output.mkdir(parents=True, exist_ok=False)
    rows = []

    for trial in range(1, args.rounds + 1):
        order = list(versions) if trial % 2 else list(reversed(versions))
        workloads = CASES.copy()
        random.Random(trial).shuffle(workloads)
        for version in order:
            binary = versions[version]
            folder = args.output / f"{trial}-{version}"
            folder.mkdir()
            for mode, concurrency, ops, payload, _ in workloads:
                name = f"{mode}-{concurrency}-{payload}"
                before_cpu = read_cpu_stat()
                cmd = [str(binary), mode, str(concurrency), str(ops), str(payload)]
                proc = subprocess.run(cmd, capture_output=True, text=True, timeout=120)
                after_cpu = read_cpu_stat()
                (folder / f"{name}.log").write_text(proc.stdout + proc.stderr)
                try:
                    row = json.loads(proc.stdout.strip().splitlines()[-1])
                except (IndexError, json.JSONDecodeError):
                    row = {"errors": 1, "ops_per_second": 0.0}
                row.update(
                    trial=trial,
                    version=version,
                    case=name,
                    returncode=proc.returncode,
                    cpu_delta={k: after_cpu[k] - before_cpu[k] for k in before_cpu},
                )
                rows.append(row)
                (args.output / "raw.json").write_text(json.dumps(rows, indent=2) + "\n")
                print(json.dumps(row), flush=True)

    summary = summarize(rows, args.rounds)
    (args.output / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
    print(json.dumps(summary, indent=2))
    return 0 if summary["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
