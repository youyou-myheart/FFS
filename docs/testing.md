# FFS 测试与验收框架

FFS 参考 [FStore](https://github.com/youyou-myheart/FStore) 与 [vecdb](https://github.com/youyou-myheart/vecdb) 的测试工程实践，构建了 **UT & Sanitizer / 模型检查与故障注入 / 真实 FStore 10 节点 Onebox（含 EC + FUSE3 + LD_PRELOAD）/ 双后端性能门禁** 四层完整验收体系。

> **证据边界原则**：单元测试、内存参考后端模型检查、与真实 FStore 多进程集群联调属于不同证据级别。内存后端用于毫秒级锁定协议状态机与并发数据竞争（ASan/UBSan/TSan），真实 FStore Onebox 用于验收网络 bRPC、FHA 共识、RS(4+2) EC 重建、双挂载点 FUSE3 与多节点故障接管。

---

## 1. 四层测试与验收矩阵

| 层级 | 入口 / 标签 | 覆盖范围 | 证据范围 |
| :--- | :--- | :--- | :--- |
| **1. 单元测试 & Sanitizer** | `unit` (`tools/run_tests.py --sanitizer asan+ubsan\|tsan`) | 大端序编码与目录分桶、`AlignedBufferPool`、PFL 与 64 MiB 槽切分、`ExtentMap`、`MetaEngine`、`BlockCache`（L1 分片 LRU 驱逐 + L2 原子持久化 + 损坏容错 + 8 线程并发）、`UsrbioChannel`/`UsrbioRing`（小环回绕、背压 `kBusy`、越界校验、流水线读写） | 确定性、无端口、毫秒级执行；配合 ASan/UBSan/TSan 扫描内存越界、UB 与数据竞争 |
| **2. 集成测试、模型检查与故障注入** | `integration` | POSIX 边界矩阵（`test_posix_conformance`）、受控故障注入（`test_fault_injection`）、文件数据面与 1:W Segment Blob（`test_file_data_engine`）、FUSE 与后台维护（`test_fuse_and_worker`）、L1/L2 + USRBIO（`test_cache_and_usrbio`）、在线目录分片/锁/Caps/EC 分层（`test_m3_scale_and_locks`）、**确定性随机 POSIX Model Checker（`test_posix_model_checker`：3 组种子 1,350 次随机操作对照参考文件系统 + 7 线程在线分裂/锁并发压测）**、**真实子进程 `LD_PRELOAD=libffs_intercept.so` 验证（`test_intercept_preload`）** | 受控参考后端 + 完整生产 VFS/MetaEngine/DataEngine/Intercept 共享库 |
| **3. 真实集群 Onebox & 验收** | `scripts/fstore-onebox.py` (`--profile quick\|full\|ec\|chaos`) | 启动 **6 FServer + 3 FMeta + 1 FMaster**（`quick` 为 5 FServer）：<br>1. `ec-provision` + `ec-write-and-tier` + **双 FServer 强杀（`s4+s5`）** + `ec-degraded-read`（真实 GF(2^8) RS 4+2 双损重建）<br>2. `posix-acceptance`（全 POSIX + M2 L1/L2/USRBIO + M3 分片/锁/Caps/EC）<br>3. `hpc-acceptance`（4-Rank 并发 N-to-1 Checkpoint + 120 步真实 FStore fsx 随机读写/截断/打洞校验）<br>4. `write-before-crash` + **SIGKILL 目标 Shard Leader FMeta + s0** + 切主恢复 + 重连 GC<br>5. **双 FUSE3 挂载点（`mnt-a` / `mnt-b`）**：跨客户端可见性、跨进程跨挂载点 `fcntl` 字节范围锁互斥、内核 `/dev/fuse` 80 步 `fsx`、真实子进程 `LD_PRELOAD=libffs_intercept.so` 透明 USRBIO 读校验 | 真实多进程 bRPC、FHA 5 副本共识、FMaster 原生 EC Space、Linux 内核 FUSE3 与 `LD_PRELOAD` |
| **4. 性能测试与回归门禁** | `benchmarks/ffs_bench` + `benchmarks/ffs_acceptance_gate.py` | 支持 `--profile memory`（9 项核心引擎基准）与 `--profile fstore`（7 项真实 FStore 端到端基准：元数据 `lookup`/`create`/`dir_split_create`、数据面 `file_write`/`file_read_cold`/`file_read_l1`/`usrbio_read`）；每轮随机乱序 ≥3 轮，输出 `raw.json` + `summary.json`（含 ops/s、MB/s、P50/P99、A/B `--baseline-bin` 对比） | 区分纯核心开销与真实集群网络/共识/缓存/USRBIO 端到端吞吐与尾延迟 |

---

## 2. 一键运行命令

### 2.1 单元测试、集成测试与 Sanitizer（`tools/run_tests.py`）

```sh
# 1. Release 构建并跑全部 unit + integration（含 Model Checker）
python3 tools/run_tests.py --build-dir build --suite all

# 2. 分别跑 ASan+UBSan 与 TSan 扫描
python3 tools/run_tests.py --build-dir build-asan --suite all --sanitizer asan+ubsan
python3 tools/run_tests.py --build-dir build-tsan --suite all --sanitizer tsan

# 3. 运行纯内存核心引擎性能门禁（默认 3~5 轮）
python3 tools/run_tests.py --build-dir build --skip-build --suite gate --gate-rounds 3
```

### 2.2 真实 10 节点 FStore Onebox（EC + HPC + Failover + 双 FUSE3 + LD_PRELOAD + 集群性能门禁）

```sh
python3 -B scripts/fstore-onebox.py \
  --fstore-source    /path/to/FStore \
  --fstore-build     /path/to/FStore/build \
  --ffs-test-bin     /path/to/build-ffs/ffs_e2e_test \
  --ffs-cli-bin      /path/to/build-ffs/ffs \
  --ffs-intercept-so /path/to/build-ffs/src/intercept/libffs_intercept.so \
  --ffs-bench-bin    /path/to/build-ffs/ffs_bench \
  --profile          full \
  --output           /tmp/ffs-onebox-full
```

### 2.3 一键全量验收编排（`tools/run_acceptance.py`）

一键串起 Release UT + 性能 Gate + ASan/UBSan + TSan +（可选）真实 FStore Onebox，生成版本化 `acceptance_summary.json` 与 `REPORT.md`：

```sh
# 本地/macOS 签核（UT + Gate + ASan+UBSan + TSan）
python3 -B tools/run_acceptance.py --output /tmp/ffs-acceptance-local

# Linux 完整签核（增加真实 10 节点 FStore Onebox + 集群性能 Gate）
python3 -B tools/run_acceptance.py \
  --output /tmp/ffs-acceptance-linux \
  --fstore-source /path/to/FStore \
  --fstore-build  /path/to/FStore/build \
  --ffs-fstore-build /path/to/build-ffs
```

---

## 3. 性能基准与门禁门槛

完整实测基线数据、P50/P99 延迟、优化加速比实测结果与瓶颈分析见 [性能测试报告与回归门禁基线](performance.md)。

### 3.1 核心引擎门槛（`--profile memory`，14 项负载 + 2 项加速比门禁）

| 负载 | 并发 | 单线程操作数 | Payload | 最低中位数吞吐（ops/s） |
| :--- | :---: | :---: | :---: | ---: |
| `lookup` | 4 | 4,000 | 0 | 50,000 |
| `lookup_cached` | 4 | 8,000 | 0 | 100,000 |
| `getattr` | 4 | 4,000 | 0 | 50,000 |
| `getattr_cached` | 4 | 8,000 | 0 | 100,000 |
| `create` | 4 | 1,000 | 0 | 10,000 |
| `dir_split_create` (64 桶) | 4 | 500 | 0 | 5,000 |
| `rename_cross` | 4 | 500 | 0 | 5,000 |
| `extent_commit` | 4 | 1,500 | 0 | 20,000 |
| `extent_scan` | 4 | 3,000 | 0 | 30,000 |
| `chunk_io` | 4 | 1,000 | 4 KiB | 15,000 |
| `file_write_stream` | 4 | 256 | 64 KiB | 5,000 |
| `file_read_l1` | 4 | 2,000 | 64 KiB | 15,000 |
| `file_read_l1_cached` | 4 | 2,000 | 64 KiB | 20,000 |
| `usrbio_read` | 4 | 500 | 64 KiB | 2,000 |

加速比门禁：`meta_cache_lookup_speedup >= 1.2×`、`meta_cache_getattr_speedup >= 1.2×`。

### 3.2 真实集群门槛（`--profile fstore`，10 节点 Onebox，12 项负载 + 5 项加速比门禁）

| 负载 | 并发 | 单线程操作数 | Payload | 最低中位数吞吐（ops/s） |
| :--- | :---: | :---: | :---: | ---: |
| `lookup` | 4 | 100 | 0 | 200 |
| `lookup_cached` | 4 | 5,000 | 0 | 50,000 |
| `getattr` | 4 | 100 | 0 | 200 |
| `getattr_cached` | 4 | 5,000 | 0 | 50,000 |
| `create` | 4 | 30 | 0 | 30 |
| `dir_split_create` (64 桶) | 4 | 30 | 0 | 30 |
| `file_write` | 2 | 10 | 64 KiB | 10 |
| `file_write_stream` | 2 | 128 | 64 KiB | 500 |
| `file_read_cold` | 4 | 20 | 64 KiB | 30 |
| `file_read_l1` | 4 | 200 | 64 KiB | 500 |
| `file_read_l1_cached` | 4 | 400 | 64 KiB | 5,000 |
| `usrbio_read` | 2 | 80 | 64 KiB | 200 |

加速比门禁：`meta_cache_lookup_speedup >= 10.0×`、`meta_cache_getattr_speedup >= 10.0×`、`l1_block_cache_speedup >= 1.2×`、`l1_plus_meta_cache_speedup >= 5.0×`、`buffered_stream_write_speedup >= 5.0×`。

---

## 4. 合入前签核清单

1. `python3 tools/run_tests.py --suite all` 全绿且 `-Wall -Wextra -Werror` 零警告。
2. `ASan+UBSan` 与 `TSan` 全量测试零报错。
3. `benchmarks/ffs_acceptance_gate.py`（`--profile memory`）全轮次 `errors == 0` 且 `passed == true`。
4. 涉及 FStore 适配、EC、FUSE 或 USRBIO 改动时，在 Linux 环境跑通 `scripts/fstore-onebox.py --profile full`（含 RS 4+2 双损重建、双 FUSE3 挂载、`LD_PRELOAD` 与真实集群性能 Gate）。
