#!/usr/bin/env python3
"""Unified FFS 4-Tier Acceptance Orchestrator (UT + Sanitizers + Gate + Real FStore Onebox).

Runs all requested verification tiers sequentially into an immutable, timestamped
artifact directory containing `acceptance_summary.json` and `REPORT.md`.

Example (macOS/local quick sign-off):
  python3 -B tools/run_acceptance.py --output /tmp/ffs-acc-mac --sanitizers asan+ubsan,tsan

Example (Linux VM full sign-off including 10-node real FStore EC + FUSE3 + perf gate):
  python3 -B tools/run_acceptance.py \
    --output /tmp/ffs-acc-linux \
    --sanitizers asan+ubsan,tsan \
    --fstore-source /path/to/FStore \
    --fstore-build  /path/to/FStore/build \
    --ffs-fstore-build /path/to/build-ffs
"""

import argparse
from datetime import datetime
import json
from pathlib import Path
import subprocess
import sys
import time


def run_step(name: str, cmd: list[str], log_dir: Path, timeout: int = 600) -> dict:
    t0 = time.monotonic()
    log_path = log_dir / f"{name}.log"
    proc = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)
    elapsed = round(time.monotonic() - t0, 2)
    log_path.write_text(proc.stdout + proc.stderr)
    ok = proc.returncode == 0
    print(f"{'PASS' if ok else 'FAIL'} [{name}] ({elapsed}s) -> {log_path}", flush=True)
    return {
        "name": name,
        "passed": ok,
        "returncode": proc.returncode,
        "elapsed_sec": elapsed,
        "log": str(log_path),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True, help="New output directory (must not exist)")
    parser.add_argument("--build-root", type=Path, default=None, help="Scratch build root (defaults inside --output)")
    parser.add_argument("--sanitizers", default="asan+ubsan,tsan", help="Comma-separated sanitizers (or 'none')")
    parser.add_argument("--gate-rounds", type=int, default=3)
    parser.add_argument("--fstore-source", type=Path, default=None)
    parser.add_argument("--fstore-build", type=Path, default=None)
    parser.add_argument("--ffs-fstore-build", type=Path, default=None, help="Existing FFS build dir with FStore+FUSE3 enabled")
    parser.add_argument("--onebox-profile", choices=("quick", "full", "ec", "chaos"), default="full")
    parser.add_argument("--skip-gate", action="store_true")
    args = parser.parse_args()

    source = Path(__file__).resolve().parents[1]
    out = args.output.resolve()
    out.mkdir(parents=True, exist_ok=False)
    build_root = (args.build_root or (out / "builds")).resolve()
    build_root.mkdir(parents=True, exist_ok=True)
    logs = out / "logs"
    logs.mkdir()

    run_tests = str(source / "tools/run_tests.py")
    steps = []

    # 1. Release build + full UT & integration + model checker.
    rel_build = build_root / "release"
    steps.append(
        run_step(
            "release-all",
            [sys.executable, "-B", run_tests, "--build-dir", str(rel_build), "--suite", "all"],
            logs,
        )
    )

    # 2. Core in-memory performance acceptance gate.
    if not args.skip_gate and steps[-1]["passed"]:
        steps.append(
            run_step(
                "memory-perf-gate",
                [
                    sys.executable,
                    "-B",
                    run_tests,
                    "--build-dir",
                    str(rel_build),
                    "--skip-build",
                    "--suite",
                    "gate",
                    "--gate-rounds",
                    str(args.gate_rounds),
                ],
                logs,
            )
        )

    # 3. Sanitizer passes (ASan+UBSan, TSan).
    if args.sanitizers and args.sanitizers != "none":
        for san in [s.strip() for s in args.sanitizers.split(",") if s.strip()]:
            san_build = build_root / f"san-{san.replace('+', '_')}"
            steps.append(
                run_step(
                    f"sanitizer-{san}",
                    [
                        sys.executable,
                        "-B",
                        run_tests,
                        "--build-dir",
                        str(san_build),
                        "--suite",
                        "all",
                        "--sanitizer",
                        san,
                    ],
                    logs,
                    timeout=900,
                )
            )

    # 4. Real FStore Onebox (EC + Failover + Dual FUSE3 + LD_PRELOAD + Cluster Perf Gate).
    if args.fstore_source and args.fstore_build and args.ffs_fstore_build:
        fb = args.ffs_fstore_build.resolve()
        onebox_cmd = [
            sys.executable,
            "-B",
            str(source / "scripts/fstore-onebox.py"),
            "--fstore-source",
            str(args.fstore_source.resolve()),
            "--fstore-build",
            str(args.fstore_build.resolve()),
            "--ffs-test-bin",
            str(fb / "ffs_e2e_test"),
            "--profile",
            args.onebox_profile,
            "--output",
            str(out / "onebox"),
        ]
        if (fb / "ffs").is_file():
            onebox_cmd.extend(["--ffs-cli-bin", str(fb / "ffs")])
        iso = fb / "src/intercept/libffs_intercept.so"
        if iso.is_file():
            onebox_cmd.extend(["--ffs-intercept-so", str(iso)])
        if (fb / "ffs_bench").is_file():
            onebox_cmd.extend(["--ffs-bench-bin", str(fb / "ffs_bench"), "--bench-rounds", str(args.gate_rounds)])
        steps.append(run_step("fstore-onebox-e2e", onebox_cmd, logs, timeout=900))

    passed = all(s["passed"] for s in steps)
    summary = {
        "timestamp": datetime.now().isoformat(timespec="seconds"),
        "passed": passed,
        "steps": steps,
    }
    (out / "acceptance_summary.json").write_text(json.dumps(summary, indent=2) + "\n")

    md_lines = [
        "# FFS Acceptance Report",
        "",
        f"- **Timestamp**: `{summary['timestamp']}`",
        f"- **Overall**: `{'PASS' if passed else 'FAIL'}`",
        "",
        "| Step | Status | Elapsed (s) | Log |",
        "| :--- | :---: | ---: | :--- |",
    ]
    for s in steps:
        md_lines.append(
            f"| `{s['name']}` | {'PASS' if s['passed'] else 'FAIL'} | {s['elapsed_sec']} | `{s['log']}` |"
        )
    (out / "REPORT.md").write_text("\n".join(md_lines) + "\n")
    print(f"\nAcceptance report: {out / 'REPORT.md'} (passed={passed})", flush=True)
    return 0 if passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
