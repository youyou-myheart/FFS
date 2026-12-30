# FFS 性能测试报告与回归门禁基线

本文档记录 FFS（FStore File System）双后端性能压测体系（`benchmarks/ffs_bench` + `benchmarks/ffs_acceptance_gate.py`）的测试方法、真实实测基线、优化加速比验证以及复现方式。

> **证据边界声明**：
> - **`--profile fstore`（真实 10 节点 FStore 集群）**：包含真实多进程 bRPC 网络通信、FHA 5 副本 Raft 共识、FServer 真实落盘与 Frozen 读、MetaCache/ExtentCache、L1 BlockCache 与 USRBIO 共享内存通道，用于衡量端到端真实集群表现。
> - **`--profile memory`（内存参考后端）**：屏蔽网络与磁盘 I/O，用于精确衡量 FFS 元数据状态机、编解码、锁竞争、缓存与 USRBIO 引擎自身的纯 CPU 开销及回归检测。

---

## 1. 测试环境与集群拓扑

- **基线版本**：FFS `main` (`13547d4`) + FStore 真实二进制构建（`-O3 -DNDEBUG`，`-DFFS_ENABLE_FSTORE=ON -DFFS_ENABLE_FUSE=ON`）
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
| `lookup-4-0`（无缓存远端 FMeta） | 4 | 0 | **26,125.78** | — | 144.84 | 272.28 | 200 | PASS |
| `lookup_cached-4-0`（MetaCache） | 4 | 0 | **16,193,217.47** | — | **0.08** | **0.17** | 50,000 | PASS |
| `getattr-4-0`（无缓存远端 FMeta） | 4 | 0 | **26,284.87** | — | 144.80 | 247.48 | 200 | PASS |
| `getattr_cached-4-0`（MetaCache） | 4 | 0 | **21,051,634.40** | — | **0.04** | **0.09** | 50,000 | PASS |
| `create-4-0`（单目录创建） | 4 | 0 | **463.12** | — | 8,150.79 | 17,700.78 | 30 | PASS |
| `dir_split_create-4-0`（64 分片目录创建） | 4 | 0 | **429.07** | — | 8,558.33 | 14,733.60 | 30 | PASS |
| `file_write-2-65536`（64 KiB 持久化写） | 2 | 64 KiB | **179.32** | 11.21 | 9,793.04 | 19,132.12 | 10 | PASS |
| `file_read_cold-4-65536`（远端 FStore 冷读） | 4 | 64 KiB | **6,897.69** | 431.11 | 537.23 | 879.66 | 30 | PASS |
| `file_read_l1-4-65536`（仅 L1 BlockCache） | 4 | 64 KiB | **11,670.95** | 729.43 | 335.59 | 517.26 | 500 | PASS |
| `file_read_l1_cached-4-65536`（L1 + MetaCache + ExtentCache） | 4 | 64 KiB | **2,151,578.72** | **134,473.67** (~131.3 GiB/s) | **1.55** | **2.23** | 5,000 | PASS |
| `usrbio_read-2-65536`（USRBIO 共享内存读） | 2 | 64 KiB | **1,986.37** | 124.15 | 454.65 | 674.76 | 200 | PASS |

### 2.2 核心优化加速比准入门禁（真实 10 节点 FStore）

| 优化门禁项 | 基线负载 | 优化后负载 | 基线吞吐（ops/s） | 优化吞吐（ops/s） | 实测加速比 | P50 延迟降幅 | 最低准入倍数 | 结果 |
| :--- | :--- | :--- | ---: | ---: | ---: | ---: | ---: | :---: |
| `meta_cache_lookup_speedup` | `lookup-4-0` | `lookup_cached-4-0` | 26,125.78 | 16,193,217.47 | **619.82×** | **-99.94%** (144.84 → 0.08 μs) | 10.0× | PASS |
| `meta_cache_getattr_speedup` | `getattr-4-0` | `getattr_cached-4-0` | 26,284.87 | 21,051,634.40 | **800.90×** | **-99.97%** (144.80 → 0.04 μs) | 10.0× | PASS |
| `l1_block_cache_speedup` | `file_read_cold-4-65536` | `file_read_l1-4-65536` | 6,897.69 | 11,670.95 | **1.69×** | **-37.53%** (537.23 → 335.59 μs) | 1.2× | PASS |
| `l1_plus_meta_cache_speedup` | `file_read_cold-4-65536` | `file_read_l1_cached-4-65536` | 6,897.69 | 2,151,578.72 | **311.93×** | **-99.71%** (537.23 → 1.55 μs) | 5.0× | PASS |

---

## 3. 核心引擎内存后端性能基线（`--profile memory`）

同台 ARM64 Linux VM 上使用内存参考后端运行 3 轮乱序门禁（衡量纯引擎路径开销）：

| 负载（`mode-threads-payload`） | 并发 | Payload | 中位数吞吐（ops/s） | 带宽（MB/s） | P50 延迟（μs） | P99 延迟（μs） | 门禁门槛（ops/s） | 结果 |
| :--- | :---: | :---: | ---: | ---: | ---: | ---: | ---: | :---: |
| `lookup-4-0` | 4 | 0 | **5,415,746.55** | — | 0.29 | 8.25 | 50,000 | PASS |
| `lookup_cached-4-0` | 4 | 0 | **14,485,392.84** | — | 0.21 | 0.29 | 100,000 | PASS |
| `getattr-4-0` | 4 | 0 | **4,805,989.70** | — | 0.34 | 8.41 | 50,000 | PASS |
| `getattr_cached-4-0` | 4 | 0 | **27,390,272.00** | — | 0.04 | 0.09 | 100,000 | PASS |
| `create-4-0` | 4 | 0 | **81,857.89** | — | 19.07 | 270.32 | 10,000 | PASS |
| `dir_split_create-4-0` | 4 | 0 | **86,970.88** | — | 26.05 | 211.56 | 5,000 | PASS |
| `rename_cross-4-0` | 4 | 0 | **66,669.07** | — | 46.04 | 239.59 | 5,000 | PASS |
| `extent_commit-4-0` | 4 | 0 | **250,433.05** | — | 3.28 | 133.66 | 20,000 | PASS |
| `extent_scan-4-0` | 4 | 0 | **986,920.59** | — | 1.09 | 40.58 | 30,000 | PASS |
| `chunk_io-4-4096` | 4 | 4 KiB | **140,597.55** | 549.21 | 6.64 | 251.45 | 15,000 | PASS |
| `file_read_l1-4-65536` | 4 | 64 KiB | **1,681,025.43** | 105,064.09 | 2.02 | 9.13 | 15,000 | PASS |
| `file_read_l1_cached-4-65536` | 4 | 64 KiB | **2,283,866.31** | **142,741.64** (~139.4 GiB/s) | 1.51 | 2.02 | 20,000 | PASS |
| `usrbio_read-4-65536` | 4 | 64 KiB | **10,416.61** | 651.04 | 44.40 | 304.86 | 2,000 | PASS |

**内存后端加速比门禁**：
- `meta_cache_lookup_speedup`：**2.67×**（门槛 `>= 1.2×`，PASS）
- `meta_cache_getattr_speedup`：**5.70×**（门槛 `>= 1.2×`，PASS）

---

## 4. 关键现象与瓶颈分析

1. **为什么 `L1 BlockCache` 单独开启加速 1.69×，叠加 `MetaCache + ExtentCache` 后跃升至 311.93×？**
   - 未开启 `MetaCache` 时，即使数据块命中本地 L1 DRAM，每次 `Read()` 仍需向远端 FMeta 发起 `GetAttr` + `ListExtentsInRange`（约 335 μs）；
   - 开启 Caps 驱动的 `MetaCache` 与 64 MiB 槽级 `ExtentCache` 后，热文件读路径完全消除远端网络 RTT，P50 延迟从 537.23 μs 降至 **1.55 μs**，4 线程 64 KiB 读带宽达到 **131.3 GiB/s**。
2. **为什么同机 10 节点 Onebox 中 `create`（463 ops/s）和 `file_write`（179 ops/s）延迟在 8~10 ms？**
   - 10 个 FStore 进程共享同一块 VM 虚拟磁盘，每次元数据创建或 64 KiB 持久化写均需经过 FHA 5 副本同步 WAL `fsync` 与多副本落盘；
   - 在多节点独立 NVMe 集群中，配合 `ffs setstripe --stripe-count M --stripe-size <4M|16M|64M>`（1:M 并行 Segment Blob 通道）以及大块顺序写（`max_rpc_bytes = 8 MiB` + `open-chunk packing`），单文件写吞吐可随节点与条带数线性扩展。
3. **为什么 `usrbio_read` 在真实集群基准中为 1,986 ops/s（P50 454 μs）？**
   - 当前 `usrbio_read` 基准用例使用 2 线程、每次提交单条 64 KiB 请求并等待完成（未开启 `MetaCache` 与批量 SQ 流水线），主要耗时仍在服务端远端元数据查询；开启 `MetaCache` 并将单次 I/O 提升至 1~4 MiB 批量提交可显著放大共享内存零拷贝优势。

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
