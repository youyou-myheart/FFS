#!/usr/bin/env python3
"""Configure, build, and run FFS test suites, sanitizers, and acceptance gates.

Follows FStore's tools/run_tests.py conventions (CMake + CTest with layered
labels: unit / integration / e2e), plus:
- Automatic direct C++20 compiler fallback when CMake is unavailable locally;
- Optional sanitizer mode (--sanitizer asan|ubsan|asan+ubsan|tsan);
- Explicit multi-round acceptance gate mode (--suite gate).
"""

import argparse
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
import json
import os
from pathlib import Path
import platform
import shutil
import subprocess
import sys
import xml.etree.ElementTree as ET


def positive(value):
    count = int(value)
    if count <= 0:
        raise argparse.ArgumentTypeError("value must be positive")
    return count


def detect_macos_sdk_flags():
    """On macOS hosts with mismatched CLT/SDK headers, select matching SDK if needed."""
    if platform.system() != "Darwin":
        return []
    sdks_dir = Path("/Library/Developer/CommandLineTools/SDKs")
    if not sdks_dir.is_dir():
        return []
    probe = subprocess.run(
        ["clang++", "-std=c++20", "-x", "c++", "-", "-fsyntax-only"],
        input="#include <memory>\nint main(){return 0;}\n",
        text=True,
        capture_output=True,
    )
    if probe.returncode == 0:
        return []
    for candidate in ("MacOSX13.3.sdk", "MacOSX14.5.sdk", "MacOSX.sdk"):
        sdk = sdks_dir / candidate
        if sdk.is_dir():
            test = subprocess.run(
                ["clang++", "-isysroot", str(sdk), "-std=c++20", "-x", "c++", "-", "-fsyntax-only"],
                input="#include <memory>\nint main(){return 0;}\n",
                text=True,
                capture_output=True,
            )
            if test.returncode == 0:
                return ["-isysroot", str(sdk)]
    return []


def sanitizer_compiler_flags(sanitizer: str):
    if sanitizer == "none":
        return []
    if sanitizer == "asan":
        return ["-fsanitize=address", "-fno-omit-frame-pointer", "-g"]
    if sanitizer == "ubsan":
        return ["-fsanitize=undefined", "-fno-omit-frame-pointer", "-g"]
    if sanitizer == "asan+ubsan":
        return ["-fsanitize=address,undefined", "-fno-omit-frame-pointer", "-g"]
    if sanitizer == "tsan":
        return ["-fsanitize=thread", "-fno-omit-frame-pointer", "-g"]
    raise ValueError(f"Unsupported sanitizer: {sanitizer}")


def build_and_run_direct(source: Path, build: Path, suite: str, skip_build: bool, gate_rounds: int, sanitizer: str, jobs: int = 4):
    compiler = shutil.which("clang++") or shutil.which("g++")
    if not compiler:
        raise RuntimeError("Neither cmake nor clang++/g++ found in PATH")

    sdk_flags = detect_macos_sdk_flags()
    san_flags = sanitizer_compiler_flags(sanitizer)
    build.mkdir(parents=True, exist_ok=True)
    reports = build / "test-results"
    reports.mkdir(exist_ok=True)

    common_srcs = [source / "src/common/buffer_pool.cpp"]
    data_srcs = [source / "src/data/pfl_layout.cpp", source / "src/data/extent_map.cpp"]
    backend_srcs = [
        source / "src/backend/memory_backend.cpp",
        source / "src/backend/fstore/fstore_backend.cpp",
    ]
    meta_srcs = [source / "src/meta/meta_engine.cpp"]
    cache_srcs = [source / "src/cache/block_cache.cpp"]
    client_srcs = [source / "src/client/file_data_engine.cpp"]
    usrbio_srcs = [source / "src/usrbio/usrbio_ring.cpp"]
    worker_srcs = [source / "src/worker/maintenance_worker.cpp"]
    fuse_srcs = [source / "src/fuse/ffs_fuse.cpp"]

    targets = [
        ("test_encoding_and_buffer", "unit", common_srcs + [source / "tests/common/test_encoding_and_buffer.cpp"]),
        ("test_pfl_and_extent", "unit", common_srcs + data_srcs + [source / "tests/data/test_pfl_and_extent.cpp"]),
        ("test_meta_engine", "unit", common_srcs + data_srcs + backend_srcs + meta_srcs + [source / "tests/meta/test_meta_engine.cpp"]),
        ("test_block_cache", "unit", common_srcs + cache_srcs + [source / "tests/cache/test_block_cache.cpp"]),
        ("test_usrbio_ring", "unit", common_srcs + data_srcs + backend_srcs + cache_srcs + meta_srcs + client_srcs + usrbio_srcs + [source / "tests/usrbio/test_usrbio_ring.cpp"]),
        ("test_posix_conformance", "integration", common_srcs + data_srcs + backend_srcs + meta_srcs + [source / "tests/integration/test_posix_conformance.cpp"]),
        ("test_fault_injection", "integration", common_srcs + data_srcs + backend_srcs + meta_srcs + [source / "tests/integration/test_fault_injection.cpp"]),
        ("test_file_data_engine", "integration", common_srcs + data_srcs + backend_srcs + cache_srcs + meta_srcs + client_srcs + [source / "tests/integration/test_file_data_engine.cpp"]),
        ("test_fuse_and_worker", "integration", common_srcs + data_srcs + backend_srcs + cache_srcs + meta_srcs + client_srcs + worker_srcs + fuse_srcs + [source / "tests/integration/test_fuse_and_worker.cpp"]),
        ("test_cache_and_usrbio", "integration", common_srcs + data_srcs + backend_srcs + cache_srcs + meta_srcs + client_srcs + usrbio_srcs + [source / "tests/integration/test_cache_and_usrbio.cpp"]),
        ("test_m3_scale_and_locks", "integration", common_srcs + data_srcs + backend_srcs + cache_srcs + meta_srcs + client_srcs + worker_srcs + fuse_srcs + [source / "tests/integration/test_m3_scale_and_locks.cpp"]),
        ("test_m4_m5_features", "integration", common_srcs + data_srcs + backend_srcs + cache_srcs + meta_srcs + client_srcs + worker_srcs + fuse_srcs + [source / "tests/integration/test_m4_m5_features.cpp"]),
        ("test_range_caps_and_watch", "integration", common_srcs + data_srcs + backend_srcs + cache_srcs + meta_srcs + client_srcs + worker_srcs + fuse_srcs + [source / "tests/integration/test_range_caps_and_watch.cpp"]),
        ("test_posix_model_checker", "integration", common_srcs + data_srcs + backend_srcs + cache_srcs + meta_srcs + client_srcs + worker_srcs + [source / "tests/integration/test_posix_model_checker.cpp"]),
        ("test_intercept_preload", "integration", common_srcs + data_srcs + backend_srcs + cache_srcs + meta_srcs + client_srcs + usrbio_srcs + [source / "tests/integration/test_intercept_preload.cpp"]),
        ("ffs", "cli", common_srcs + data_srcs + backend_srcs + cache_srcs + meta_srcs + client_srcs + usrbio_srcs + worker_srcs + fuse_srcs + [source / "src/cli/ffs_cli.cpp"]),
        ("ffs_bench", "bench", common_srcs + data_srcs + backend_srcs + cache_srcs + meta_srcs + client_srcs + usrbio_srcs + [source / "benchmarks/ffs_bench.cpp"]),
    ]

    if not skip_build:
        def compile_one(item):
            name, _, srcs = item
            out_bin = build / name
            cmd = [
                compiler,
                *sdk_flags,
                "-std=c++20",
                "-Wall",
                "-Wextra",
                "-Werror",
                "-O2",
                *san_flags,
                f"-I{source / 'src'}",
                f"-I{source / 'tests'}",
                *(str(s) for s in srcs),
                "-pthread",
                "-o",
                str(out_bin),
            ]
            subprocess.run(cmd, check=True)

        with ThreadPoolExecutor(max_workers=max(1, jobs)) as pool:
            list(pool.map(compile_one, targets))

    if suite == "gate":
        return run_acceptance_gate(source, build, reports, gate_rounds)

    selected = []
    for name, label, _ in targets:
        if label in ("unit", "integration"):
            if suite == "all" or suite == label:
                selected.append((name, label, [str(build / name)]))
    if suite in ("all", "integration"):
        selected.append(("cli_selftest", "integration", [str(build / "ffs"), "selftest"]))

    if suite == "e2e":
        print("E2E suite requires a built FStore cluster; run scripts/fstore-onebox.py directly.", file=sys.stderr)
        return 2

    run_env = dict(os.environ)
    if sanitizer in ("asan", "asan+ubsan"):
        run_env.setdefault("ASAN_OPTIONS", "detect_leaks=0:halt_on_error=1")
    if sanitizer == "tsan":
        run_env.setdefault("TSAN_OPTIONS", "halt_on_error=1")

    log_lines = []
    junit_suite = ET.Element("testsuite", name=f"ffs-{suite}-{sanitizer}", tests=str(len(selected)))
    failures = 0
    for name, label, cmd in selected:
        res = subprocess.run(cmd, capture_output=True, text=True, env=run_env)
        log_lines.append(f"=== [{label}] {name} (rc={res.returncode}) ===\n{res.stdout}{res.stderr}")
        tc = ET.SubElement(junit_suite, "testcase", classname=f"ffs.{label}", name=name)
        if res.returncode != 0:
            failures += 1
            fail_el = ET.SubElement(tc, "failure", message=f"exit code {res.returncode}")
            fail_el.text = res.stdout + res.stderr
            print(f"FAIL {name}\n{res.stdout}{res.stderr}", file=sys.stderr)
        else:
            print(f"PASS {name} ({label})")

    junit_suite.set("failures", str(failures))
    (reports / f"{suite}.log").write_text("\n".join(log_lines))
    ET.ElementTree(junit_suite).write(reports / f"{suite}.xml", encoding="utf-8", xml_declaration=True)
    return 1 if failures else 0


def run_acceptance_gate(source: Path, build: Path, reports: Path, rounds: int) -> int:
    stamp = datetime.now().strftime("%Y%m%d-%H%M%S-%f")
    gate_out = reports / f"gate-{stamp}"
    cmd = [
        sys.executable,
        "-B",
        str(source / "benchmarks/ffs_acceptance_gate.py"),
        "--bench-bin",
        str(build / "ffs_bench"),
        "--rounds",
        str(rounds),
        "--output",
        str(gate_out),
    ]
    res = subprocess.run(cmd)
    summary_path = gate_out / "summary.json"
    if summary_path.is_file():
        summary = json.loads(summary_path.read_text())
        print(f"Gate report written to: {summary_path} (passed={summary.get('passed')})")
    return res.returncode


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--build-dir", type=Path, default=Path("build"))
    parser.add_argument(
        "--suite",
        choices=("all", "unit", "integration", "e2e", "gate"),
        default="all",
    )
    parser.add_argument(
        "--sanitizer",
        choices=("none", "asan", "ubsan", "asan+ubsan", "tsan"),
        default="none",
        help="Optional compiler sanitizer mode",
    )
    parser.add_argument("--jobs", type=positive, default=min(os.cpu_count() or 1, 4))
    parser.add_argument("--skip-build", action="store_true", help="Run against an existing build")
    parser.add_argument("--cmake-arg", action="append", default=[], help="Extra CMake configure argument")
    parser.add_argument("--direct-compiler", action="store_true", help="Bypass CMake and compile directly with clang++/g++")
    parser.add_argument("--gate-rounds", type=positive, default=3, help="Rounds for --suite gate (>=3)")
    args = parser.parse_args()

    source = Path(__file__).resolve().parents[1]
    build = args.build_dir.resolve()

    use_cmake = (not args.direct_compiler) and (shutil.which("cmake") is not None)
    if not use_cmake:
        return build_and_run_direct(source, build, args.suite, args.skip_build, args.gate_rounds, args.sanitizer, args.jobs)

    if not args.skip_build:
        cmake_cmd = [
            "cmake",
            "-S",
            str(source),
            "-B",
            str(build),
            "-DCMAKE_BUILD_TYPE=Release",
            "-DBUILD_TESTING=ON",
            *args.cmake_arg,
        ]
        if args.sanitizer != "none":
            cmake_cmd.append(f"-DFFS_SANITIZER={args.sanitizer}")
        subprocess.run(cmake_cmd, check=True)
        subprocess.run(["cmake", "--build", str(build), "--parallel", str(args.jobs)], check=True)

    reports = build / "test-results"
    reports.mkdir(exist_ok=True)

    if args.suite == "gate":
        return run_acceptance_gate(source, build, reports, args.gate_rounds)

    if not (build / "CTestTestfile.cmake").is_file():
        parser.error("build directory has no CTest configuration; configure with -DBUILD_TESTING=ON")

    run_env = dict(os.environ)
    if args.sanitizer in ("asan", "asan+ubsan"):
        run_env.setdefault("ASAN_OPTIONS", "detect_leaks=0:halt_on_error=1")
    if args.sanitizer == "tsan":
        run_env.setdefault("TSAN_OPTIONS", "halt_on_error=1")

    command = [
        "ctest",
        "--test-dir",
        str(build),
        "--output-on-failure",
        "--no-tests=error",
        "--parallel",
        str(args.jobs),
        "--output-log",
        str(reports / (args.suite + ".log")),
    ]
    if args.suite != "all":
        command.extend(["-L", "^" + args.suite + "$"])
    if "--output-junit" in subprocess.check_output(["ctest", "--help"], text=True):
        command.extend(["--output-junit", str(reports / (args.suite + ".xml"))])
    return subprocess.run(command, env=run_env).returncode


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except (OSError, RuntimeError, subprocess.CalledProcessError) as error:
        raise SystemExit(str(error))
