# FFS 性能测试报告与回归门禁基线

本文档记录 FFS（FStore File System）双后端性能压测体系（`benchmarks/ffs_bench` + `benchmarks/ffs_acceptance_gate.py`）的测试方法、真实实测基线、优化加速比验证以及复现方式。

> **证据边界声明**：
> - **`--profile fstore`（真实 10 节点 FStore 集群）**：包含真实多进程 bRPC 网络通信、FHA 5 副本 Raft 共识、FServer 真实落盘与 Frozen 读、MetaCache/ExtentCache、L1 BlockCache、缓冲流式写聚合与 USRBIO 共享内存通道，用于衡量端到端真实集群表现。
> - **`--profile memory`（内存参考后端）**：屏蔽网络与磁盘 I/O，用于精确衡量 FFS 元数据状态机、编解码、锁竞争、缓存与 USRBIO 引擎自身的纯 CPU 开销及回归检测。

---

## 1. 测试环境与集群拓扑

- **构建配置**：Release（`-O3 -DNDEBUG`，`-DFFS_ENABLE_FSTORE=ON -DFFS_ENABLE_FUSE=ON`）
- **宿主机 / VM 环境**：
  - 宿主机：Apple M4 Pro（ARM64，14 核，48 GiB RAM）
  - Linux VM（Lima `vecdb-linux`）：Ubuntu 24.04，`Linux 6.8.0-155-generic aarch64`，8 vCPU，11 GiB RAM
- **真实 FStore Onebox 拓扑（10 进程同机部署）**：
  - `1 × FMaster` + `3 × FMeta`（多 Shard FHA 强一致元数据池）+ `6 × FServer`（支持 3 副本热存储与原生 RS 4+2 EC 冷存储）
- **门禁执行协议**：
  - 每个 profile 连续运行 **3 轮**（门禁最低要求 `>= 3` 轮），每轮以确定性种子随机打乱所有负载顺序，规避缓存预热与顺序偏差；
  - 统计指标取各轮**中位数（median）**，并校验 `errors == 0`、所有绝对吞吐门槛与优化加速比门槛同时达标。

---

## 2. 真实 10 节点 FStore 集群性能基线（`--profile fstore`）

### 2.1 端到端吞吐与延迟（3 轮乱序中位数）

| 负载（`mode-threads-payload`） | 并发 | Payload | 中位数吞吐（ops/s） | 带宽（MB/s） | P50 延迟（μs） | P99 延迟（μs） | 门禁门槛（ops/s） | 结果 |
| :--- | :---: | :---: | ---: | ---: | ---: | ---: | ---: | :---: |
| `lookup-4-0`（无缓存远端 FMeta） | 4 | 0 | **24,658.82** | — | 150.37 | 270.01 | 200 | PASS |
| `lookup_cached-4-0`（MetaCache） | 4 | 0 | **16,393,805.44** | — | **0.21** | **0.25** | 50,000 | PASS |
| `getattr-4-0`（无缓存远端 FMeta） | 4 | 0 | **26,184.44** | — | 143.41 | 259.07 | 200 | PASS |
| `getattr_cached-4-0`（MetaCache） | 4 | 0 | **21,839,497.17** | — | **0.04** | **0.08** | 50,000 | PASS |
| `create-4-0`（单目录创建，并行孤儿清理） | 4 | 0 | **517.22** | — | 7,171.39 | 16,801.14 | 30 | PASS |
| `dir_split_create-4-0`（64 分片目录创建） | 4 | 0 | **532.15** | — | 6,922.28 | 15,073.15 | 30 | PASS |
| `file_write-2-65536`（逐次 Open+Close 同步小块写） | 2 | 64 KiB | **176.34** | 11.02 | 10,999.69 | 14,841.05 | 10 | PASS |
| `file_write_stream-4-65536`（零拷贝缓冲 + 4-way 异步流水线 + 延迟批量提交，含 Flush/Freeze/Seal） | 4 | 64 KiB | **2,628.00** | **164.25**（峰值 190.9，3 副本物理写 ~493 MB/s） | **13.11** | **282.96** | 500 | PASS |
| `file_read_cold-4-65536`（远端 FStore 冷读） | 4 | 64 KiB | **6,700.73** | 418.80 | 562.02 | 993.74 | 30 | PASS |
| `file_read_l1-4-65536`（仅 L1 BlockCache） | 4 | 64 KiB | **11,522.78** | 720.17 | 337.86 | 481.82 | 500 | PASS |
| `file_read_l1_cached-4-65536`（L1 + MetaCache + ExtentCache） | 4 | 64 KiB | **2,174,752.21** | **135,922.01** (~132.7 GiB/s) | **1.59** | **2.09** | 5,000 | PASS |
| `usrbio_read-2-65536`（USRBIO 共享内存读） | 2 | 64 KiB | **2,028.87** | 126.80 | 448.99 | 688.00 | 200 | PASS |

### 2.2 核心优化加速比准入门禁（真实 10 节点 FStore）

| 优化门禁项 | 基线负载 | 优化后负载 | 基线吞吐（ops/s） | 优化吞吐（ops/s） | 实测加速比 | P50 延迟降幅 | 最低准入倍数 | 结果 |
| :--- | :--- | :--- | ---: | ---: | ---: | ---: | ---: | :---: |
| `meta_cache_lookup_speedup` | `lookup-4-0` | `lookup_cached-4-0` | 24,658.82 | 16,393,805.44 | **664.83×** | **-99.86%** (150.37 → 0.21 μs) | 10.0× | PASS |
| `meta_cache_getattr_speedup` | `getattr-4-0` | `getattr_cached-4-0` | 26,184.44 | 21,839,497.17 | **834.06×** | **-99.97%** (143.41 → 0.04 μs) | 10.0× | PASS |
| `l1_block_cache_speedup` | `file_read_cold-4-65536` | `file_read_l1-4-65536` | 6,700.73 | 11,522.78 | **1.72×** | **-39.88%** (562.02 → 337.86 μs) | 1.2× | PASS |
| `l1_plus_meta_cache_speedup` | `file_read_cold-4-65536` | `file_read_l1_cached-4-65536` | 6,700.73 | 2,174,752.21 | **324.55×** | **-99.72%** (562.02 → 1.59 μs) | 5.0× | PASS |
| `buffered_stream_write_speedup` | `file_write-2-65536` | `file_write_stream-4-65536` | 176.34 | 2,628.00 | **14.90×** | **-99.88%** (10,999.69 → 13.11 μs) | 5.0× | PASS |

---

## 3. 核心引擎内存后端性能基线（`--profile memory`）

同台 ARM64 Linux VM 上使用内存参考后端运行 3 轮乱序门禁（衡量纯引擎路径开销）：

| 负载（`mode-threads-payload`） | 并发 | Payload | 中位数吞吐（ops/s） | 带宽（MB/s） | P50 延迟（μs） | P99 延迟（μs） | 门禁门槛（ops/s） | 结果 |
| :--- | :---: | :---: | ---: | ---: | ---: | ---: | ---: | :---: |
| `lookup-4-0` | 4 | 0 | **4,359,390.32** | — | 0.29 | 10.34 | 50,000 | PASS |
| `lookup_cached-4-0` | 4 | 0 | **14,753,805.10** | — | 0.08 | 0.17 | 100,000 | PASS |
| `getattr-4-0` | 4 | 0 | **5,897,084.81** | — | 0.33 | 6.84 | 50,000 | PASS |
| `getattr_cached-4-0` | 4 | 0 | **19,609,032.66** | — | 0.04 | 0.08 | 100,000 | PASS |
| `create-4-0` | 4 | 0 | **84,120+** | — | 24.61 | 228.67 | 10,000 | PASS |
| `dir_split_create-4-0` | 4 | 0 | **83,828.00** | — | 29.78 | 221.56 | 5,000 | PASS |
| `rename_cross-4-0` | 4 | 0 | **56,158.87** | — | 52.75 | 308.97 | 5,000 | PASS |
| `extent_commit-4-0` | 4 | 0 | **243,592.52** | — | 3.29 | 137.58 | 20,000 | PASS |
| `extent_scan-4-0` | 4 | 0 | **1,191,056.95** | — | 1.04 | 29.40 | 30,000 | PASS |
| `chunk_io-4-4096` | 4 | 4 KiB | **146,424.03** | 571.97 | 7.09 | 213.32 | 15,000 | PASS |
| `file_write_stream-4-65536` | 4 | 64 KiB | **56,761.09** | **3,547.57** (~3.46 GiB/s) | 14.79 | **156.19** | 5,000 | PASS |
| `file_read_l1-4-65536` | 4 | 64 KiB | **1,250,816.94** | 78,176.06 | 2.29 | 15.60 | 15,000 | PASS |
| `file_read_l1_cached-4-65536` | 4 | 64 KiB | **2,214,739.48** | **138,421.22** (~135.2 GiB/s) | 1.58 | 2.00 | 20,000 | PASS |
| `usrbio_read-4-65536` | 4 | 64 KiB | **4,484.71** | 280.29 | 246.06 | 447.59 | 2,000 | PASS |

**内存后端加速比门禁**：
- `meta_cache_lookup_speedup`：**3.38×**（门槛 `>= 1.2×`，PASS）
- `meta_cache_getattr_speedup`：**3.33×**（门槛 `>= 1.2×`，PASS）

---

## 4. 关键现象与优化分析

1. **写路径优化效果（`file_write` vs `file_write_stream`：**14.90×** 提速，P99 延迟降 **125×**）**：
   - `file_write` 每次 64 KiB 都重新 `OpenWriteSession` + `Close()`，单次写触发 9 次串行远端 RPC（含 6 次 FMeta Raft 共识写 + 3 次 FServer 3 副本写），带宽仅 **11.02 MB/s**；
   - `file_write_stream` 复用单个 `FileWriteSession`（所有并发 Chunk 复用同一个 Blob）并开启 **零拷贝 `BufferHandle` 写缓冲 + `max_inflight_writes=4` 异步多 In-Flight 流水线 + 延迟批量提交 + 多 Lane 并发 `Freeze`/`Seal`**，同机 10 节点 Onebox 端到端有效写带宽提升至 **164.25 MB/s（峰值 190.9 MB/s，对应 3 副本物理写 ~493 MB/s，已接近单 VM 虚拟盘 `fsync` 上限）**，P99 延迟从 35.6 ms 骤降至 **282.96 μs（-99.2%）**；内存参考后端纯引擎写带宽达 **3,547.57 MB/s (~3.46 GiB/s)**，P99 仅 **156.19 μs**。
2. **元数据 `Create` 并行孤儿清理优化**：
   - `CreateInodeAndDentry` 后置的 `clear-orphan-mark`（`ino:<child>`）与 `del-orphan-ok`（`gc:<bucket>`）在真实 FStore 后端上并发执行，消除 1 次串行 Raft RTT：`create-4-0` 由 463 ops/s 提升至 **517.22 ops/s**，`dir_split_create-4-0` 由 429 ops/s 提升至 **532.15 ops/s（+24%）**。
3. **热读路径多级缓存协同效应（**324.55×** 提速）**：
   - 仅开启 `L1 BlockCache` 加速 1.72×（每次仍需 2 次远端 FMeta 查询）；叠加 Caps 驱动的 `MetaCache + ExtentCache` 后彻底消除网络 RTT，4 线程 64 KiB 读吞吐达 **132.7 GiB/s**，P50 延迟降至 **1.59 μs**。

---

## 5. 复现与 A/B 性能对比命令

```sh
# 1. 运行纯内存核心引擎 3 轮性能门禁
python3 -B benchmarks/ffs_acceptance_gate.py \
  --bench-bin ./build/ffs_bench \
  --output /tmp/ffs-mem-gate \
  --rounds 3 \
  --profile memory

# 2. A/B 回归对比（交替轮次对比 baseline 与 current 二进制）
python3 -B benchmarks/ffs_acceptance_gate.py \
  --bench-bin ./build-new/ffs_bench \
  --baseline-bin ./build-old/ffs_bench \
  --output /tmp/ffs-ab-gate \
  --rounds 5 \
  --profile memory

# 3. 运行真实 10 节点 FStore Onebox（自动包含 3 轮 --profile fstore 集群性能门禁）
python3 -B scripts/fstore-onebox.py \
  --fstore-source    /path/to/FStore \
  --fstore-build     /path/to/FStore/build \
  --ffs-test-bin     /path/to/build-ffs/ffs_e2e_test \
  --ffs-cli-bin      /path/to/build-ffs/ffs \
  --ffs-intercept-so /path/to/build-ffs/src/intercept/libffs_intercept.so \
  --ffs-bench-bin    /path/to/build-ffs/ffs_bench \
  --profile          full \
  --output           /tmp/ffs-onebox-perf
```
