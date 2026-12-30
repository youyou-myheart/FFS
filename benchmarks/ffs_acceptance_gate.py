#!/usr/bin/env python3
"""FFS multi-round throughput, tail-latency, and optimization-speedup acceptance gate.

Modeled after FStore's fha_rpc_gate.py:
- Supports both in-memory core engine gate (--profile memory) and real FStore
  cluster end-to-end gate (--profile fstore --master ... --meta-pool ...).
- Runs >= 3 rounds (default 5) with shuffled workload ordering per round.
- Never overwrites an existing output directory.
- Persists full per-round raw.json and aggregated summary.json (including
  median/min/max ops/s, MB/s, p50/p99 latency, error counts, cgroup CPU, and
  explicit optimization speedup admission checks).
- Passes ONLY when EVERY round has zero errors, EVERY workload meets its
  absolute throughput floor, AND EVERY optimization speedup gate meets its
  minimum multiplier!
"""

import argparse
import json
from pathlib import Path
import random
import statistics
import subprocess


# (mode, concurrency, ops_per_thread, payload_bytes, min_median_ops_per_sec)
MEMORY_CASES = [
    ("lookup", 4, 4000, 0, 50000),
    ("lookup_cached", 4, 8000, 0, 100000),
    ("getattr", 4, 4000, 0, 50000),
    ("getattr_cached", 4, 8000, 0, 100000),
    ("create", 4, 1000, 0, 10000),
    ("dir_split_create", 4, 500, 0, 5000),
    ("rename_cross", 4, 500, 0, 5000),
    ("extent_commit", 4, 1500, 0, 20000),
    ("extent_scan", 4, 3000, 0, 30000),
    ("chunk_io", 4, 1000, 4096, 15000),
    ("file_write_stream", 4, 256, 65536, 5000),
    ("file_read_l1", 4, 2000, 65536, 15000),
    ("file_read_l1_cached", 4, 2000, 65536, 20000),
    ("usrbio_read", 4, 500, 65536, 2000),
]

# Real-FStore multi-process 10-node cluster admission cases (network bRPC + FHA consensus).
FSTORE_CASES = [
    ("lookup", 4, 100, 0, 200),
    ("lookup_cached", 4, 5000, 0, 50000),
    ("getattr", 4, 100, 0, 200),
    ("getattr_cached", 4, 5000, 0, 50000),
    ("create", 4, 30, 0, 30),
    ("dir_split_create", 4, 30, 0, 30),
    ("file_write", 2, 10, 65536, 10),
    ("file_write_stream", 4, 256, 65536, 500),
    ("file_read_cold", 4, 20, 65536, 30),
    ("file_read_l1", 4, 200, 65536, 500),
    ("file_read_l1_cached", 4, 400, 65536, 5000),
    ("usrbio_read", 2, 80, 65536, 200),
]

# (name, baseline_case, optimized_case, min_speedup_x)
MEMORY_SPEEDUP_GATES = [
    ("meta_cache_lookup_speedup", "lookup-4-0", "lookup_cached-4-0", 1.2),
    ("meta_cache_getattr_speedup", "getattr-4-0", "getattr_cached-4-0", 1.2),
]

FSTORE_SPEEDUP_GATES = [
    ("meta_cache_lookup_speedup", "lookup-4-0", "lookup_cached-4-0", 10.0),
    ("meta_cache_getattr_speedup", "getattr-4-0", "getattr_cached-4-0", 10.0),
    ("l1_block_cache_speedup", "file_read_cold-4-65536", "file_read_l1-4-65536", 1.2),
    ("l1_plus_meta_cache_speedup", "file_read_cold-4-65536", "file_read_l1_cached-4-65536", 5.0),
    ("buffered_stream_write_speedup", "file_write-2-65536", "file_write_stream-4-65536", 5.0),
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


def summarize(rows, cases, speedup_gates, rounds, scope):
    results = []
    by_case = {}
    for mode, concurrency, _, payload, target in cases:
        name = f"{mode}-{concurrency}-{payload}"
        entry = {"case": name, "target_ops_per_second": target}
        for version in sorted({r["version"] for r in rows}):
            group = [r for r in rows if r["case"] == name and r["version"] == version]
            valid = [r for r in group if r["returncode"] == 0 and r.get("errors", 1) == 0]
            ops = [r["ops_per_second"] for r in valid]
            bps = [r.get("bytes_per_second", 0.0) for r in valid]
            entry[version] = {
                "rounds": len(group),
                "valid_rounds": len(valid),
                "errors": sum(r.get("errors", 1) for r in group),
                "ops_per_second": round(statistics.median(ops), 2) if ops else 0.0,
                "minimum_ops_per_second": round(min(ops), 2) if ops else 0.0,
                "maximum_ops_per_second": round(max(ops), 2) if ops else 0.0,
                "mb_per_second": round(statistics.median(bps) / (1024 * 1024), 2) if bps else 0.0,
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
        by_case[name] = entry

    speedup_checks = []
    for gname, base_case, opt_case, min_x in speedup_gates:
        b = by_case.get(base_case, {}).get("current", {})
        o = by_case.get(opt_case, {}).get("current", {})
        b_ops = b.get("ops_per_second", 0.0)
        o_ops = o.get("ops_per_second", 0.0)
        ratio = round(o_ops / b_ops, 2) if b_ops > 0 else 0.0
        b_p50 = b.get("p50_us")
        o_p50 = o.get("p50_us")
        lat_red_pct = (
            round((1.0 - (o_p50 / b_p50)) * 100.0, 2)
            if (b_p50 and b_p50 > 0 and o_p50 is not None)
            else None
        )
        speedup_checks.append(
            {
                "gate": gname,
                "baseline_case": base_case,
                "optimized_case": opt_case,
                "baseline_ops_per_second": b_ops,
                "optimized_ops_per_second": o_ops,
                "speedup_x": ratio,
                "baseline_p50_us": b_p50,
                "optimized_p50_us": o_p50,
                "p50_latency_reduction_pct": lat_red_pct,
                "min_speedup_x": min_x,
                "passed": ratio >= min_x,
            }
        )

    all_ok = (
        all(r.get("passed", False) for r in results)
        and all(s.get("passed", False) for s in speedup_checks)
        and all(r["returncode"] == 0 and r.get("errors", 1) == 0 for r in rows)
    )
    return {
        "passed": all_ok,
        "rounds": rounds,
        "scope": scope,
        "results": results,
        "speedup_checks": speedup_checks,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bench-bin", type=Path, required=True, help="Path to ffs_bench binary")
    parser.add_argument("--output", type=Path, required=True, help="New output directory (must not exist)")
    parser.add_argument("--rounds", type=int, default=5, help="Number of rounds (minimum 3)")
    parser.add_argument("--baseline-bin", type=Path, help="Optional baseline ffs_bench for alternating A/B comparison")
    parser.add_argument("--profile", choices=("memory", "fstore"), default="memory")
    parser.add_argument("--master", default="", help="FStore FMaster endpoint (for --profile fstore)")
    parser.add_argument("--meta-pool", default="ffs-meta", help="FStore FMeta pool (for --profile fstore)")
    parser.add_argument("--hot-space", default="ffs-hot", help="FStore hot space (for --profile fstore)")
    args = parser.parse_args()

    if args.rounds < 3:
        parser.error("--rounds must be >= 3")
    if args.profile == "fstore" and not args.master:
        parser.error("--profile fstore requires --master")

    cases = MEMORY_CASES if args.profile == "memory" else FSTORE_CASES
    speedup_gates = MEMORY_SPEEDUP_GATES if args.profile == "memory" else FSTORE_SPEEDUP_GATES
    scope = (
        "ffs_core_in_memory_reference_backend"
        if args.profile == "memory"
        else "ffs_real_fstore_cluster"
    )
    extra_args = (
        ["--backend=memory"]
        if args.profile == "memory"
        else [
            "--backend=fstore",
            f"--master={args.master}",
            f"--meta-pool={args.meta_pool}",
            f"--hot-space={args.hot_space}",
        ]
    )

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
        workloads = cases.copy()
        random.Random(trial).shuffle(workloads)
        for version in order:
            binary = versions[version]
            folder = args.output / f"{trial}-{version}"
            folder.mkdir()
            for mode, concurrency, ops, payload, _ in workloads:
                name = f"{mode}-{concurrency}-{payload}"
                before_cpu = read_cpu_stat()
                cmd = [str(binary), mode, str(concurrency), str(ops), str(payload), *extra_args]
                proc = subprocess.run(cmd, capture_output=True, text=True, timeout=180)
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

    summary = summarize(rows, cases, speedup_gates, args.rounds, scope)
    (args.output / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
    print(json.dumps(summary, indent=2))
    return 0 if summary["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
