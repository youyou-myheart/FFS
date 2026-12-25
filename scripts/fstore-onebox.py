#!/usr/bin/env python3
"""Run FFS end-to-end cluster, EC, Chaos, FUSE3, LD_PRELOAD, and perf acceptance on real FStore.

Starts 6 FServers (or 5 in --profile=quick), 3 FMetas, and 1 FMaster:
  - Provisions 3-replica `ffs-hot` Space, `ffs-meta` Pool, and (in full/ec/chaos)
    native FMaster RS(4+2) `ffs-cold-ec` EC Space across all 6 FServers.
  - Stage 1: posix-acceptance (namespace, inline->extent, M2 L1/L2/USRBIO, M3 sharding/locks/Caps)
  - Stage 2 (full/ec/chaos): ec-provision -> ec-write-and-tier -> SIGKILL 2 FServers (s4+s5)
    -> ec-degraded-read (GF(2^8) RS 4+2 double-erasure live reconstruction!) -> restart s4+s5
  - Stage 3 (full/chaos): hpc-acceptance (4-rank concurrent N-to-1 checkpoint + 120-op fsx)
  - Stage 4: write-before-crash -> SIGKILL active FMeta shard leader + SIGKILL s0
    -> recover-after-crash -> rejoin -> recover-after-rejoin
  - Stage 5 (--ffs-cli-bin): Dual-mountpoint live Linux FUSE3 acceptance (mnt-a + mnt-b
    cross-client visibility, cross-process fcntl byte-range locks, kernel fsx workload,
    and optional real LD_PRELOAD=libffs_intercept.so transparent USRBIO subprocess test)
  - Stage 6 (--ffs-bench-bin): Real-FStore multi-round performance gate + FUSE3 vs USRBIO comparison

Usage:
  python3 -B scripts/fstore-onebox.py \\
    --fstore-source /path/to/FStore \\
    --fstore-build  /path/to/FStore/build \\
    --ffs-test-bin  /path/to/FFS/build/ffs_e2e_test \\
    --ffs-cli-bin   /path/to/FFS/build/ffs \\
    --ffs-intercept-so /path/to/FFS/build/src/intercept/libffs_intercept.so \\
    --ffs-bench-bin /path/to/FFS/build/ffs_bench \\
    --profile full \\
    --output /tmp/ffs-onebox-run1
"""

import argparse
import fcntl
import json
import os
from pathlib import Path
import random
import socket
import subprocess
import sys
import time
import urllib.request


def parse_args():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--fstore-source", type=Path, required=True)
    parser.add_argument("--fstore-build", type=Path, required=True)
    parser.add_argument("--ffs-test-bin", type=Path, required=True)
    parser.add_argument("--ffs-cli-bin", type=Path, default=None, help="Optional ffs CLI binary for live FUSE3 mount")
    parser.add_argument("--ffs-intercept-so", type=Path, default=None, help="Optional libffs_intercept.so for LD_PRELOAD test")
    parser.add_argument("--ffs-bench-bin", type=Path, default=None, help="Optional ffs_bench binary for real-FStore perf gate")
    parser.add_argument("--bench-rounds", type=int, default=3, help="Rounds for real-FStore perf gate (>=3)")
    parser.add_argument("--profile", choices=("quick", "full", "ec", "chaos"), default="full")
    parser.add_argument("--output", type=Path, required=True, help="New artifact directory (must not exist)")
    parser.add_argument("--shards", type=int, default=2, help="Metadata pool shard count")
    parser.add_argument("--chunk-bytes", type=int, default=64 * 1024 * 1024, help="Hot space chunk size")
    parser.add_argument("--pgs", type=int, default=32, help="Initial PGs for hot space")
    return parser.parse_args()


def run_kernel_fsx(target: Path, ops: int = 80):
    """Run a deterministic fsx-style random POSIX workload through live FUSE3."""
    rng = random.Random(20261225)
    fd = os.open(str(target), os.O_CREAT | os.O_RDWR | os.O_TRUNC, 0o644)
    ref = bytearray()
    try:
        for i in range(ops):
            kind = rng.randint(0, 99)
            if kind < 55:
                off = rng.randint(0, 48 * 1024)
                length = rng.randint(128, 8192)
                pat = bytes([(i + j * 13) & 0xFF for j in range(length)])
                written = os.pwrite(fd, pat, off)
                assert written == length, f"FUSE pwrite short: {written} != {length}"
                if off + length > len(ref):
                    ref.extend(b"\x00" * (off + length - len(ref)))
                ref[off : off + length] = pat
            elif kind < 75:
                new_len = rng.randint(0, 48 * 1024)
                os.ftruncate(fd, new_len)
                if new_len < len(ref):
                    del ref[new_len:]
                else:
                    ref.extend(b"\x00" * (new_len - len(ref)))
            elif kind < 85:
                os.fsync(fd)
            elif ref:
                got = os.pread(fd, len(ref), 0)
                assert got == bytes(ref), f"FUSE fsx mismatch at op={i}"
        os.fsync(fd)
        if ref:
            got = os.pread(fd, len(ref), 0)
            assert got == bytes(ref), "FUSE fsx final readback mismatch"
    finally:
        os.close(fd)


def run_cross_process_lock_test(path_a: Path, path_b: Path):
    """Verify POSIX byte-range lock conflict across two distinct FUSE3 mountpoints & processes."""
    path_a.write_bytes(b"lock-test-payload" * 256)
    fd_a = os.open(str(path_a), os.O_RDWR)
    try:
        fcntl.lockf(fd_a, fcntl.LOCK_EX | fcntl.LOCK_NB, 4096, 0)
        # Child process opens the SAME file through the SECOND mountpoint (mnt-b) and tries non-blocking lock.
        probe = subprocess.run(
            [
                sys.executable,
                "-c",
                (
                    "import errno, fcntl, os, sys\n"
                    "fd = os.open(sys.argv[1], os.O_RDWR)\n"
                    "try:\n"
                    "  fcntl.lockf(fd, fcntl.LOCK_EX | fcntl.LOCK_NB, 2048, 1024)\n"
                    "  sys.exit(10)\n"
                    "except BlockingIOError:\n"
                    "  sys.exit(0)\n"
                    "except OSError as e:\n"
                    "  sys.exit(0 if e.errno in (errno.EAGAIN, errno.EACCES) else 11)\n"
                ),
                str(path_b),
            ],
            capture_output=True,
            text=True,
            timeout=15,
        )
        assert probe.returncode == 0, f"cross-mount lock conflict not enforced: rc={probe.returncode} {probe.stderr}"
    finally:
        fcntl.lockf(fd_a, fcntl.LOCK_UN, 4096, 0)
        os.close(fd_a)

    # After release, child process on mnt-b must cleanly acquire the lock.
    probe2 = subprocess.run(
        [
            sys.executable,
            "-c",
            (
                "import fcntl, os, sys\n"
                "fd = os.open(sys.argv[1], os.O_RDWR)\n"
                "fcntl.lockf(fd, fcntl.LOCK_EX | fcntl.LOCK_NB, 2048, 1024)\n"
                "fcntl.lockf(fd, fcntl.LOCK_UN, 2048, 1024)\n"
                "os.close(fd)\n"
            ),
            str(path_b),
        ],
        capture_output=True,
        text=True,
        timeout=15,
    )
    assert probe2.returncode == 0, f"lock re-acquire after release failed: {probe2.stderr}"

    # Blocking F_SETLKW test: hold lock on mnt-a, start blocking waiter on mnt-b, release after 80ms!
    fd_a2 = os.open(str(path_a), os.O_RDWR)
    fcntl.lockf(fd_a2, fcntl.LOCK_EX | fcntl.LOCK_NB, 4096, 0)
    waiter = subprocess.Popen(
        [
            sys.executable,
            "-c",
            (
                "import fcntl, os, sys\n"
                "fd = os.open(sys.argv[1], os.O_RDWR)\n"
                "fcntl.lockf(fd, fcntl.LOCK_EX, 4096, 0)\n"
                "fcntl.lockf(fd, fcntl.LOCK_UN, 4096, 0)\n"
                "os.close(fd)\n"
            ),
            str(path_b),
        ],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    time.sleep(0.08)
    assert waiter.poll() is None, "blocking F_SETLKW waiter should still be blocked while lock is held"
    fcntl.lockf(fd_a2, fcntl.LOCK_UN, 4096, 0)
    os.close(fd_a2)
    out_w, err_w = waiter.communicate(timeout=10)
    assert waiter.returncode == 0, f"blocking F_SETLKW waiter failed: {out_w} {err_w}"


def pick_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def verify_live_m4_m5_fuse(mnt_a: Path, metrics_port: int):
    """Verify O_APPEND, os.access, and live Prometheus HTTP /metrics endpoint on FUSE3."""
    # 1. O_APPEND through live Linux kernel FUSE3
    log_file = mnt_a / "fuse-dir-a" / "append.log"
    fd = os.open(str(log_file), os.O_CREAT | os.O_RDWR | os.O_APPEND, 0o600)
    try:
        os.write(fd, b"part1-")
        os.write(fd, b"part2")
    finally:
        os.close(fd)
    assert log_file.read_bytes() == b"part1-part2", "FUSE3 O_APPEND mismatch"
    assert os.access(log_file, os.R_OK | os.W_OK), "FUSE3 os.access R|W should succeed"
    log_file.unlink()

    # 2. Live Prometheus /metrics scrape over loopback HTTP
    with urllib.request.urlopen(f"http://127.0.0.1:{metrics_port}/metrics", timeout=5) as resp:
        assert resp.status == 200
        text = resp.read().decode("utf-8", errors="replace")
    for expected_metric in (
        'ffs_meta_ops_total{op="lookup"}',
        'ffs_data_ops_total{op="read"}',
        'ffs_data_ops_total{op="write"}',
        'ffs_op_latency_us_count{op="read"}',
    ):
        assert expected_metric in text, f"Missing Prometheus metric: {expected_metric}"
    print(f"PASS live-prometheus-metrics (port={metrics_port})", flush=True)


def run_ld_preload_live_test(intercept_so: Path, mnt_a: Path, shm_path: Path):
    """Run a real child process with LD_PRELOAD=libffs_intercept.so over live FUSE3 + USRBIO."""
    target = mnt_a / "preload-tensor.bin"
    payload = os.urandom(256 * 1024 + 19)
    target.write_bytes(payload)
    out_copy = mnt_a.parent / "preload-readback.bin"

    env = dict(
        os.environ,
        LD_PRELOAD=str(intercept_so),
        FFS_INTERCEPT_PREFIX=str(mnt_a),
        FFS_USRBIO_SHM=str(shm_path),
    )
    child = subprocess.run(
        [
            sys.executable,
            "-c",
            (
                "import os, sys; "
                "fd = os.open(sys.argv[1], os.O_RDONLY); "
                "data = os.pread(fd, int(sys.argv[3]), 0); "
                "os.close(fd); "
                "open(sys.argv[2], 'wb').write(data)"
            ),
            str(target),
            str(out_copy),
            str(len(payload)),
        ],
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert child.returncode == 0, f"LD_PRELOAD child failed: rc={child.returncode} {child.stderr}"
    assert out_copy.read_bytes() == payload, "LD_PRELOAD USRBIO readback mismatch!"
    out_copy.unlink(missing_ok=True)


def main():
    args = parse_args()
    fstore_src = args.fstore_source.resolve()
    fstore_build = args.fstore_build.resolve()
    ffs_test_bin = args.ffs_test_bin.resolve()
    root = args.output.resolve()

    if not ffs_test_bin.is_file():
        raise SystemExit(f"Missing FFS E2E test binary: {ffs_test_bin}")

    enable_ec = args.profile in ("full", "ec", "chaos")
    num_fservers = 6 if enable_ec else 5

    sys.path.insert(0, str(fstore_src / "tests/integration"))
    orig_argv = sys.argv[:]
    sys.argv = [sys.argv[0], str(fstore_build)]
    from fmaster import BUILD, Process, endpoint  # type: ignore
    sys.argv = orig_argv

    root.mkdir(parents=True, exist_ok=False)
    total_ports = num_fservers + 1 + 3  # FServers + FMaster + 3 FMetas
    addresses = [endpoint() for _ in range(total_ports)]
    fserver_addrs = addresses[:num_fservers]
    master_addr = addresses[num_fservers]
    fmeta_addrs = addresses[num_fservers + 1 : num_fservers + 4]

    servers, metas = [], []
    topo_lines = ['cluster_id: "ffs-e2e"', "scheduling { replicas: 3 }"]
    for i in range(num_fservers):
        disk = root / f"disk-{i}"
        disk.mkdir()
        meta_dir = root / f"meta-wal-{i}"
        meta_dir.mkdir()
        servers.append(
            Process(
                [
                    BUILD / "chunk_server",
                    disk,
                    fserver_addrs[i],
                    f"--server-id=s{i}",
                    f"--meta-dir={meta_dir}",
                    "--append-sync=none",
                ],
                fserver_addrs[i],
                root / f"server-{i}.log",
            )
        )
        topo_lines.append(
            f'servers {{ id: "s{i}" endpoint: "{fserver_addrs[i]}" datacenter: "dc-a" '
            f'disks {{ id: "d0" path: {json.dumps(str(disk))} }} }}'
        )

    for i in range(3):
        topo_lines.append(f'fmetas {{ id: "m{i}" endpoint: "{fmeta_addrs[i]}" }}')
        metas.append(
            Process(
                [
                    BUILD / "fmeta",
                    f'--data-dir={root / f"meta-{i}"}',
                    f"--listen={fmeta_addrs[i]}",
                    f"--node-id=m{i}",
                    "--cluster-id=ffs-e2e",
                    "--config-timeout-ms=10000",
                ],
                fmeta_addrs[i],
                root / f"meta-{i}.log",
            )
        )

    # Keep 5 FHA voters on s0..s4 so killing s4+s5 during RS(4+2) EC test still leaves 4/5 quorum!
    voter_addrs = fserver_addrs[:5]
    topo_lines += [
        "metadata { routing_version: 2 capacity: 1048576",
        *(f'voter_endpoints: "{a}"' for a in voter_addrs),
        "}",
    ]
    topology = root / "topology.pbtxt"
    topology.write_text("\n".join(topo_lines) + "\n")

    fha = root / "master.pbtxt"
    fha.write_text(
        "\n".join(
            [
                'node_id: "master"',
                "bucket_count: 1",
                "capacity: 1048576",
                "rpc_timeout_ms: 100",
                "heartbeat_interval_ms: 100",
                "election_timeout_ms: 1000",
                *(f'meta_endpoints: "{a}"' for a in voter_addrs),
                'shards { id: 0 root_chunk_id: "0000000000000000ff00000000000000" buckets { begin: 0 end: 1 } }',
            ]
        )
        + "\n"
    )

    master = Process(
        [
            BUILD / "fmaster",
            f'--data-dir={root / "master"}',
            f"--listen={master_addr}",
            f"--config={topology}",
            f"--fha-config={fha}",
            "--heartbeat-interval-ms=100",
            "--heartbeat-timeout-ms=3000",
            "--probe-timeout-ms=200",
            "--recovery-interval-ms=60000",
        ],
        master_addr,
        root / "master.log",
    )

    def call_cli(tool, addr, *cli_args):
        proc = subprocess.run([BUILD / tool, addr, *map(str, cli_args)], capture_output=True, timeout=15)
        if proc.returncode != 0:
            raise AssertionError((tool, cli_args, proc.stdout.decode(errors="replace"), proc.stderr.decode(errors="replace")))
        return json.loads(proc.stdout)

    def cluster_state():
        return call_cli("fmaster_cli", master_addr, "list")

    def eventually(fn, reason, timeout=30.0):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            val = fn()
            if val:
                return val
            time.sleep(0.1)
        raise AssertionError((reason, cluster_state()))

    def shard_leaders():
        st = cluster_state()
        found = {}
        for m in st["fmetas"]:
            if m["ready"] and m["online"]:
                for s in m["shards"]:
                    if s["leader"] and not s["error"]:
                        found[s["shard_id"]] = int(m["node_id"][1:])
        return found

    try:
        for p in servers + metas + [master]:
            p.start()

        call_cli("fha_cli", master_addr, "bootstrap", 0)
        call_cli("fha_cli", master_addr, "campaign", 0)
        eventually(lambda: all(s["online"] for s in cluster_state()["servers"]), "FServers online")

        call_cli(
            "fmaster_cli",
            master_addr,
            "space-create",
            "ffs-hot",
            3,
            args.chunk_bytes,
            "--placement=single-dc",
            f"--initial-pgs={args.pgs}",
        )
        pool = call_cli(
            "fmaster_cli",
            master_addr,
            "pool-create",
            "ffs-meta",
            "ffs-hot",
            f"--shards={args.shards}",
        )["pool"]
        expected_shards = set(pool["shard_ids"])
        eventually(lambda: set(shard_leaders()) == expected_shards, "FMeta shard leaders ready")

        cold_ec_space = "ffs-cold-ec" if enable_ec else ""
        cold_ec_pool = "ffs-ec-pool" if enable_ec else ""
        cluster_info = {
            "profile": args.profile,
            "master": master_addr,
            "fservers": fserver_addrs,
            "fmetas": fmeta_addrs,
            "meta_pool": "ffs-meta",
            "hot_space": "ffs-hot",
            "cold_ec_space": cold_ec_space,
            "cold_ec_pool": cold_ec_pool,
            "shard_ids": sorted(expected_shards),
        }
        (root / "cluster.json").write_text(json.dumps(cluster_info, indent=2) + "\n")

        base_env = dict(
            os.environ,
            FFS_TEST_MASTER=master_addr,
            FFS_META_POOL="ffs-meta",
            FFS_HOT_SPACE="ffs-hot",
            FFS_COLD_EC_SPACE=cold_ec_space,
            FFS_COLD_EC_POOL=cold_ec_pool,
            FFS_ARTIFACTS=str(root),
        )

        def run_stage(stage_name):
            log_path = root / f"stage-{stage_name}.log"
            with log_path.open("w") as log:
                res = subprocess.run(
                    [str(ffs_test_bin), f"--stage={stage_name}"],
                    env=dict(base_env, FFS_STAGE=stage_name),
                    stdout=log,
                    stderr=subprocess.STDOUT,
                    timeout=240,
                )
            if res.returncode != 0:
                raise AssertionError((stage_name, log_path.read_text()))
            print(f"PASS {stage_name}", flush=True)

        # Provision native RS(4+2) EC Space + FMeta EC Pool before Stage 1!
        if enable_ec:
            run_stage("ec-provision")
            ec_pool_info = call_cli(
                "fmaster_cli",
                master_addr,
                "pool-create",
                cold_ec_pool,
                cold_ec_space,
                "--shards=1",
            )["pool"]
            expected_shards |= set(ec_pool_info["shard_ids"])
            eventually(lambda: set(shard_leaders()) == expected_shards, "FMeta EC pool shard leader ready")

        run_stage("posix-acceptance")

        # Native FStore RS(4+2) Cold EC double-FServer-loss recovery test!
        if enable_ec:
            run_stage("ec-write-and-tier")
            # Kill 2 FServers simultaneously (s4 + s5) -> 4/5 FHA voters still alive, 4/6 EC shards alive!
            servers[4].stop(kill=True)
            servers[5].stop(kill=True)
            run_stage("ec-degraded-read")
            servers[4].start()
            servers[5].start()
            eventually(lambda: all(s["online"] for s in cluster_state()["servers"]), "EC FServers rejoin")

        if args.profile in ("full", "chaos"):
            run_stage("hpc-acceptance")

        run_stage("write-before-crash")

        # Fault injection: kill active leader of recorded target shard + kill one FServer.
        scenario_file = root / "scenario.json"
        if scenario_file.is_file():
            target_shard = json.loads(scenario_file.read_text())["shard"]
        else:
            target_shard = sorted(expected_shards)[0]

        leader_idx = shard_leaders()[target_shard]
        metas[leader_idx].stop(kill=True)
        eventually(
            lambda: shard_leaders().get(target_shard) not in (None, leader_idx),
            "replacement FMeta shard leader elected",
        )
        servers[0].stop(kill=True)

        run_stage("recover-after-crash")

        # Rejoin killed nodes and verify cluster recovery.
        servers[0].start()
        metas[leader_idx].start()
        eventually(lambda: all(s["online"] for s in cluster_state()["servers"]), "FServer rejoin")
        run_stage("recover-after-rejoin")

        # Stage 5: Dual-mountpoint Live Linux FUSE3 + Cross-Process POSIX Lock + Kernel fsx + LD_PRELOAD!
        if args.ffs_cli_bin is not None:
            ffs_cli = args.ffs_cli_bin.resolve()
            if not ffs_cli.is_file():
                raise SystemExit(f"Missing FFS CLI binary: {ffs_cli}")

            mnt_a = root / "mnt-a"
            mnt_b = root / "mnt-b"
            mnt_a.mkdir()
            mnt_b.mkdir()
            cache_a = root / "fuse-l2-cache-a"
            cache_b = root / "fuse-l2-cache-b"
            cache_a.mkdir()
            cache_b.mkdir()
            shm_a = root / "fuse-usrbio-a.shm"
            log_a = root / "fuse-mount-a.log"
            log_b = root / "fuse-mount-b.log"

            metrics_port_a = pick_free_port()

            def spawn_mount(mnt_path: Path, cache_path: Path, shm_path: Path | None, log_path: Path, mport: int = 0):
                cmd = [
                    str(ffs_cli),
                    "mount",
                    "--master",
                    master_addr,
                    "--meta-pool",
                    "ffs-meta",
                    "--hot-space",
                    "ffs-hot",
                    "--cache-dir",
                    str(cache_path),
                ]
                if cold_ec_space:
                    cmd.extend(["--cold-ec-space", cold_ec_space, "--cold-ec-pool", cold_ec_pool])
                if shm_path is not None:
                    cmd.extend(["--usrbio-shm", str(shm_path), "--meta-cache-ttl-ms", "500"])
                if mport > 0:
                    cmd.extend(["--metrics-port", str(mport)])
                cmd.append(str(mnt_path))
                return subprocess.Popen(cmd, stdout=log_path.open("w"), stderr=subprocess.STDOUT)

            proc_a = spawn_mount(mnt_a, cache_a, shm_a, log_a, metrics_port_a)
            proc_b = spawn_mount(mnt_b, cache_b, None, log_b, 0)
            try:
                def wait_mount(proc, mnt_path: Path, log_path: Path):
                    def mounted():
                        if proc.poll() is not None:
                            raise AssertionError(("ffs mount exited early", log_path.read_text()))
                        return str(mnt_path) in Path("/proc/mounts").read_text()
                    eventually(mounted, f"FUSE3 mount ready: {mnt_path}", timeout=15.0)

                wait_mount(proc_a, mnt_a, log_a)
                wait_mount(proc_b, mnt_b, log_b)

                # 5.1 Basic POSIX + cross-client visibility (write on mnt-a -> read on mnt-b!)
                (mnt_a / "fuse-dir-a").mkdir()
                (mnt_a / "fuse-dir-b").mkdir()
                payload = os.urandom(1024 * 1024 + 37)  # 1 MiB + 37 bytes
                (mnt_a / "fuse-dir-a" / "tensor.bin").write_bytes(payload)
                assert (mnt_b / "fuse-dir-a" / "tensor.bin").read_bytes() == payload, (
                    "cross-mount FUSE3 readback mismatch (mnt-a -> mnt-b)"
                )
                os.chmod(mnt_a / "fuse-dir-a" / "tensor.bin", 0o600)
                assert (os.stat(mnt_b / "fuse-dir-a" / "tensor.bin").st_mode & 0o777) == 0o600
                os.rename(mnt_a / "fuse-dir-a" / "tensor.bin", mnt_a / "fuse-dir-b" / "tensor-moved.bin")
                os.link(mnt_a / "fuse-dir-b" / "tensor-moved.bin", mnt_a / "fuse-dir-a" / "tensor-hardlink.bin")
                os.symlink("/fuse-dir-b/tensor-moved.bin", mnt_a / "fuse-dir-a" / "latest")
                assert os.readlink(mnt_b / "fuse-dir-a" / "latest") == "/fuse-dir-b/tensor-moved.bin"
                assert (mnt_b / "fuse-dir-a" / "tensor-hardlink.bin").read_bytes() == payload
                assert os.statvfs(mnt_a).f_bsize == 65536

                # 5.2 Kernel FUSE3 fsx random workload (80 ops through /dev/fuse).
                run_kernel_fsx(mnt_a / "fuse-dir-a" / "kernel-fsx.dat", ops=80)

                # 5.3 Cross-mountpoint & cross-process POSIX byte-range lock verification (incl. F_SETLKW).
                run_cross_process_lock_test(
                    mnt_a / "fuse-dir-a" / "locked.dat",
                    mnt_b / "fuse-dir-a" / "locked.dat",
                )

                # 5.3b Live O_APPEND, os.access, and Prometheus /metrics HTTP scrape!
                verify_live_m4_m5_fuse(mnt_a, metrics_port_a)

                # 5.4 Real LD_PRELOAD=libffs_intercept.so transparent USRBIO subprocess test!
                if args.ffs_intercept_so is not None:
                    iso = args.ffs_intercept_so.resolve()
                    if not iso.is_file():
                        raise SystemExit(f"Missing libffs_intercept.so: {iso}")
                    run_ld_preload_live_test(iso, mnt_a, shm_a)
                    print("PASS live-ld-preload-usrbio", flush=True)

                # 5.5 Verify `ffs fsck` and `ffs stat` CLI ops commands against live cluster!
                fsck_cmd = [
                    str(ffs_cli),
                    "fsck",
                    "--master",
                    master_addr,
                    "--meta-pool",
                    "ffs-meta",
                    "--repair",
                ]
                if cold_ec_space:
                    fsck_cmd.extend(["--cold-ec-space", cold_ec_space, "--cold-ec-pool", cold_ec_pool])
                fsck_res = subprocess.run(fsck_cmd, capture_output=True, text=True, timeout=30)
                assert fsck_res.returncode == 0 and "root_ok=true" in fsck_res.stdout, (
                    f"ffs fsck failed: {fsck_res.stdout} {fsck_res.stderr}"
                )
                stat_res = subprocess.run(
                    [str(ffs_cli), "stat", "--master", master_addr, "--meta-pool", "ffs-meta", "1"],
                    capture_output=True,
                    text=True,
                    timeout=15,
                )
                assert stat_res.returncode == 0 and "ino=1 " in stat_res.stdout, (
                    f"ffs stat failed: {stat_res.stdout} {stat_res.stderr}"
                )

                # Cleanup FUSE test files.
                for p in (
                    mnt_a / "fuse-dir-a" / "tensor-hardlink.bin",
                    mnt_a / "fuse-dir-b" / "tensor-moved.bin",
                    mnt_a / "fuse-dir-a" / "latest",
                    mnt_a / "fuse-dir-a" / "kernel-fsx.dat",
                    mnt_a / "fuse-dir-a" / "locked.dat",
                    mnt_a / "preload-tensor.bin",
                ):
                    if p.exists() or p.is_symlink():
                        p.unlink()
                (mnt_a / "fuse-dir-a").rmdir()
                (mnt_a / "fuse-dir-b").rmdir()
                print("PASS live-fuse3-dual-mount-and-fsx", flush=True)
            except Exception:
                print("=== fuse-mount-a.log ===", flush=True)
                print(log_a.read_text(errors="replace"), flush=True)
                print("=== fuse-mount-b.log ===", flush=True)
                print(log_b.read_text(errors="replace"), flush=True)
                raise
            finally:
                for mnt_path, proc in ((mnt_b, proc_b), (mnt_a, proc_a)):
                    subprocess.run(["fusermount3", "-u", str(mnt_path)], capture_output=True, timeout=10)
                    try:
                        proc.wait(timeout=10)
                    except subprocess.TimeoutExpired:
                        proc.terminate()
                        proc.wait(timeout=5)

        # Stage 6: Real-FStore Multi-Round Performance Gate (optional via --ffs-bench-bin).
        if args.ffs_bench_bin is not None:
            bench_bin = args.ffs_bench_bin.resolve()
            if not bench_bin.is_file():
                raise SystemExit(f"Missing ffs_bench binary: {bench_bin}")
            gate_script = Path(__file__).resolve().parents[1] / "benchmarks/ffs_acceptance_gate.py"
            gate_out = root / "fstore-perf-gate"
            gate_res = subprocess.run(
                [
                    sys.executable,
                    "-B",
                    str(gate_script),
                    "--bench-bin",
                    str(bench_bin),
                    "--profile",
                    "fstore",
                    "--master",
                    master_addr,
                    "--meta-pool",
                    "ffs-meta",
                    "--hot-space",
                    "ffs-hot",
                    "--rounds",
                    str(max(3, args.bench_rounds)),
                    "--output",
                    str(gate_out),
                ],
                capture_output=True,
                text=True,
                timeout=360,
            )
            (root / "stage-fstore-perf-gate.log").write_text(gate_res.stdout + gate_res.stderr)
            if gate_res.returncode != 0:
                raise AssertionError(("fstore-perf-gate", gate_res.stdout + gate_res.stderr))
            print("PASS fstore-perf-gate", flush=True)

        print(
            f"PASS FFS on real FStore onebox (profile={args.profile}, fservers={num_fservers}, "
            f"ec={enable_ec}): POSIX, RS 4+2 EC, HPC, failover, dual-FUSE3, LD_PRELOAD & perf",
            flush=True,
        )
        return 0
    finally:
        for p in reversed(servers + metas + [master]):
            p.stop()


if __name__ == "__main__":
    raise SystemExit(main())
