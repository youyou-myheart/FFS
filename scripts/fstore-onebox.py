#!/usr/bin/env python3
"""Run FFS end-to-end cluster & failover acceptance against a real FStore onebox.

Modeled after vecdb/scripts/fstore-onebox.py:
Starts 5 FServers, 3 FMetas, and 1 FMaster, provisions an FFS hot data Space
and an FFS metadata Pool, and drives staged functional + crash/failover tests:
  Stage 1: posix-acceptance (namespace, truncate, punch-hole, cross-dir rename, GC)
  Stage 2: write-before-crash (writes metadata & extents, emits scenario.json)
  Fault  : SIGKILL active FMeta shard leader + SIGKILL one FServer
  Stage 3: recover-after-crash (verifies failover, intent recovery, data integrity)
  Rejoin : Restart killed FServer & FMeta, wait for healthy rejoin
  Stage 4: recover-after-rejoin (verifies full cluster consistency & GC completion)

Usage:
  python3 -B scripts/fstore-onebox.py \\
    --fstore-source /path/to/FStore \\
    --fstore-build  /path/to/FStore/build \\
    --ffs-test-bin  /path/to/FFS/build/ffs_e2e_test \\
    --output        /tmp/ffs-onebox-run1
"""

import argparse
import json
import os
from pathlib import Path
import subprocess
import sys
import time


def parse_args():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--fstore-source", type=Path, required=True)
    parser.add_argument("--fstore-build", type=Path, required=True)
    parser.add_argument("--ffs-test-bin", type=Path, required=True)
    parser.add_argument("--ffs-cli-bin", type=Path, default=None, help="Optional ffs CLI binary to verify live FUSE3 mount")
    parser.add_argument("--output", type=Path, required=True, help="New artifact directory (must not exist)")
    parser.add_argument("--shards", type=int, default=2, help="Metadata pool shard count")
    parser.add_argument("--chunk-bytes", type=int, default=64 * 1024 * 1024, help="Hot space chunk size")
    parser.add_argument("--pgs", type=int, default=32, help="Initial PGs for hot space")
    return parser.parse_args()


def main():
    args = parse_args()
    fstore_src = args.fstore_source.resolve()
    fstore_build = args.fstore_build.resolve()
    ffs_test_bin = args.ffs_test_bin.resolve()
    root = args.output.resolve()

    if not ffs_test_bin.is_file():
        raise SystemExit(f"Missing FFS E2E test binary: {ffs_test_bin}")

    # Reuse FStore's integration Process/endpoint harness just like vecdb/scripts/fstore-onebox.py.
    sys.path.insert(0, str(fstore_src / "tests/integration"))
    orig_argv = sys.argv[:]
    sys.argv = [sys.argv[0], str(fstore_build)]
    from fmaster import BUILD, Process, endpoint  # type: ignore
    sys.argv = orig_argv

    root.mkdir(parents=True, exist_ok=False)
    addresses = [endpoint() for _ in range(9)]
    servers, metas = [], []

    topo_lines = ['cluster_id: "ffs-e2e"', "scheduling { replicas: 3 }"]
    for i in range(5):
        disk = root / f"disk-{i}"
        disk.mkdir()
        meta_dir = root / f"meta-wal-{i}"
        meta_dir.mkdir()
        servers.append(
            Process(
                [
                    BUILD / "chunk_server",
                    disk,
                    addresses[i],
                    f"--server-id=s{i}",
                    f"--meta-dir={meta_dir}",
                    "--append-sync=none",
                ],
                addresses[i],
                root / f"server-{i}.log",
            )
        )
        topo_lines.append(
            f'servers {{ id: "s{i}" endpoint: "{addresses[i]}" datacenter: "dc-a" '
            f'disks {{ id: "d0" path: {json.dumps(str(disk))} }} }}'
        )

    for i in range(3):
        topo_lines.append(f'fmetas {{ id: "m{i}" endpoint: "{addresses[6 + i]}" }}')
        metas.append(
            Process(
                [
                    BUILD / "fmeta",
                    f'--data-dir={root / f"meta-{i}"}',
                    f"--listen={addresses[6 + i]}",
                    f"--node-id=m{i}",
                    "--cluster-id=ffs-e2e",
                    "--config-timeout-ms=10000",
                ],
                addresses[6 + i],
                root / f"meta-{i}.log",
            )
        )

    topo_lines += [
        "metadata { routing_version: 2 capacity: 1048576",
        *(f'voter_endpoints: "{a}"' for a in addresses[:5]),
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
                *(f'meta_endpoints: "{a}"' for a in addresses[:5]),
                'shards { id: 0 root_chunk_id: "0000000000000000ff00000000000000" buckets { begin: 0 end: 1 } }',
            ]
        )
        + "\n"
    )

    master = Process(
        [
            BUILD / "fmaster",
            f'--data-dir={root / "master"}',
            f"--listen={addresses[5]}",
            f"--config={topology}",
            f"--fha-config={fha}",
            "--heartbeat-interval-ms=100",
            "--heartbeat-timeout-ms=3000",
            "--probe-timeout-ms=200",
            "--recovery-interval-ms=60000",
        ],
        addresses[5],
        root / "master.log",
    )

    def call_cli(tool, addr, *cli_args):
        proc = subprocess.run([BUILD / tool, addr, *map(str, cli_args)], capture_output=True, timeout=15)
        if proc.returncode != 0:
            raise AssertionError((tool, cli_args, proc.stdout.decode(errors="replace"), proc.stderr.decode(errors="replace")))
        return json.loads(proc.stdout)

    def cluster_state():
        return call_cli("fmaster_cli", addresses[5], "list")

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

        call_cli("fha_cli", addresses[5], "bootstrap", 0)
        call_cli("fha_cli", addresses[5], "campaign", 0)
        eventually(lambda: all(s["online"] for s in cluster_state()["servers"]), "FServers online")

        call_cli(
            "fmaster_cli",
            addresses[5],
            "space-create",
            "ffs-hot",
            3,
            args.chunk_bytes,
            "--placement=single-dc",
            f"--initial-pgs={args.pgs}",
        )
        pool = call_cli(
            "fmaster_cli",
            addresses[5],
            "pool-create",
            "ffs-meta",
            "ffs-hot",
            f"--shards={args.shards}",
        )["pool"]
        expected_shards = set(pool["shard_ids"])
        eventually(lambda: set(shard_leaders()) == expected_shards, "FMeta shard leaders ready")

        cluster_info = {
            "master": addresses[5],
            "fservers": addresses[:5],
            "fmetas": addresses[6:9],
            "meta_pool": "ffs-meta",
            "hot_space": "ffs-hot",
            "shard_ids": sorted(expected_shards),
        }
        (root / "cluster.json").write_text(json.dumps(cluster_info, indent=2) + "\n")

        base_env = dict(
            os.environ,
            FFS_TEST_MASTER=addresses[5],
            FFS_META_POOL="ffs-meta",
            FFS_HOT_SPACE="ffs-hot",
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

        run_stage("posix-acceptance")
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

        # Optional Stage 5: Live Linux FUSE3 kernel mount verification using real `ffs mount`.
        if args.ffs_cli_bin is not None:
            ffs_cli = args.ffs_cli_bin.resolve()
            if not ffs_cli.is_file():
                raise SystemExit(f"Missing FFS CLI binary: {ffs_cli}")
            mnt = root / "mnt"
            mnt.mkdir()
            fuse_cache_dir = root / "fuse-l2-cache"
            fuse_cache_dir.mkdir()
            fuse_usrbio_shm = root / "fuse-usrbio.shm"
            fuse_log = root / "fuse-mount.log"
            fuse_proc = subprocess.Popen(
                [
                    str(ffs_cli),
                    "mount",
                    "--master",
                    addresses[5],
                    "--meta-pool",
                    "ffs-meta",
                    "--hot-space",
                    "ffs-hot",
                    "--cache-dir",
                    str(fuse_cache_dir),
                    "--usrbio-shm",
                    str(fuse_usrbio_shm),
                    str(mnt),
                ],
                stdout=fuse_log.open("w"),
                stderr=subprocess.STDOUT,
            )
            try:
                # Wait until FUSE mount appears in /proc/mounts.
                def mounted():
                    if fuse_proc.poll() is not None:
                        raise AssertionError(("ffs mount exited early", fuse_log.read_text()))
                    return str(mnt) in Path("/proc/mounts").read_text()

                eventually(mounted, "FUSE3 mount ready", timeout=15.0)

                # Execute real Linux kernel POSIX VFS operations through /dev/fuse!
                (mnt / "fuse-dir-a").mkdir()
                (mnt / "fuse-dir-b").mkdir()
                payload = os.urandom(1024 * 1024 + 37)  # 1 MiB + 37 bytes (promotes out of inline!)
                (mnt / "fuse-dir-a" / "tensor.bin").write_bytes(payload)
                assert (mnt / "fuse-dir-a" / "tensor.bin").read_bytes() == payload, "FUSE 1MiB readback mismatch"
                os.chmod(mnt / "fuse-dir-a" / "tensor.bin", 0o600)
                assert (os.stat(mnt / "fuse-dir-a" / "tensor.bin").st_mode & 0o777) == 0o600, "FUSE chmod mismatch"
                os.rename(mnt / "fuse-dir-a" / "tensor.bin", mnt / "fuse-dir-b" / "tensor-moved.bin")
                os.link(mnt / "fuse-dir-b" / "tensor-moved.bin", mnt / "fuse-dir-a" / "tensor-hardlink.bin")
                os.symlink("/fuse-dir-b/tensor-moved.bin", mnt / "fuse-dir-a" / "latest")
                assert os.readlink(mnt / "fuse-dir-a" / "latest") == "/fuse-dir-b/tensor-moved.bin"
                assert (mnt / "fuse-dir-a" / "tensor-hardlink.bin").read_bytes() == payload
                st_vfs = os.statvfs(mnt)
                assert st_vfs.f_bsize == 65536
                os.unlink(mnt / "fuse-dir-a" / "tensor-hardlink.bin")
                os.unlink(mnt / "fuse-dir-b" / "tensor-moved.bin")
                os.unlink(mnt / "fuse-dir-a" / "latest")
                (mnt / "fuse-dir-a").rmdir()
                (mnt / "fuse-dir-b").rmdir()
                print("PASS live-fuse3-mount", flush=True)
            except Exception:
                print("=== fuse-mount.log ===", flush=True)
                print(fuse_log.read_text(errors="replace"), flush=True)
                raise
            finally:
                subprocess.run(["fusermount3", "-u", str(mnt)], capture_output=True, timeout=10)
                try:
                    fuse_proc.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    fuse_proc.terminate()
                    fuse_proc.wait(timeout=5)

        print(
            "PASS FFS on real FStore onebox: POSIX semantics, failover, FServer outage, and restartable recovery",
            flush=True,
        )
        return 0
    finally:
        for p in reversed(servers + metas + [master]):
            p.stop()


if __name__ == "__main__":
    raise SystemExit(main())
