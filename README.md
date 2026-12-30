# FFS (FStore File System)

面向高性能计算（HPC）与 AI 大规模训练/推理的并行分布式文件系统，构建于 [FStore](https://github.com/youyou-myheart/FStore) 存储底座之上。

## 核心目标

- **完整 POSIX 语义**：目录树、硬/软链接、原子 Rename（同目录 & 跨目录）、随机读写与稀疏文件、`truncate` / `fallocate`、xattr / ACL、POSIX 字节范围锁（`flock` / `fcntl`）、`unlink-while-open` 与目录配额。
- **HPC 极致性能**：参考 Lustre（渐进条带 PFL / MPI-IO）、JuiceFS（极简运维 / 多级缓存）与 DeepSeek 3FS（USRBIO 共享内存零拷贝 / 只读 Frozen 极速直读），默认采用单 `route_key` 事务设计，**尽量避免跨 Shard 事务**。
- **用户极简接入**：统一 `ffs` CLI，提供 FUSE3 挂载、USRBIO 共享内存零拷贝、`LD_PRELOAD` 无侵入拦截、MPI-IO ROMIO 驱动与 PyTorch 插件。
- **面向未来 FStore 演进**：通过 `IBufferPool`、`IChunkEngine`、`IMetaStore` 抽象层，在当前 FStore（TCP bRPC + Append-Only Chunk + 多副本 + 同 Shard 条件写）上即可运行，并无缝承接 FStore 未来的 **RDMA、SPDK、EC 纠删码与跨 Shard 事务**。

## 设计文档

- [系统总体架构与 HPC 设计](docs/architecture.md)
- [元数据 KV Schema、动态目录分片与无跨 Shard 事务协议](docs/metadata_schema.md)
- [FStore 底座契约与未来演进（RDMA / SPDK / EC / 跨 Shard 事务）](docs/fstore_evolution.md)
- [测试、故障注入与验收门禁手册](docs/testing.md)
- [性能测试报告与回归门禁基线](docs/performance.md)

## 代码目录

```text
FFS/
├── proto/                 元数据、布局与 USRBIO Protobuf 协议定义
├── docs/                  架构、Schema 与底座协作设计文档
├── src/
│   ├── common/            错误码/Status、强类型、大端键编码、零拷贝对齐内存池(IBufferPool)
│   ├── backend/           IMetaStore / IChunkEngine 抽象、内存参考后端与 FStore 适配层
│   ├── data/              Lustre PFL 渐进条带路由引擎、Log-Structured Extent 区间解析引擎
│   ├── meta/              无跨 Shard 事务的 POSIX 元数据状态机与目录/Inode 管理
│   ├── cache/             两级不可变 Frozen 块缓存（16 分片 L1 DRAM LRU + L2 本地 NVMe 原子持久化 + Warmup）
│   ├── client/            端到端 FileDataEngine + FileWriteSession（0 Blob Inline / 1:W Segment Blob / 跨槽并发条带写）
│   ├── fuse/              FUSE3 低层异步挂载前端（FuseFrontend + libfuse3 绑定，支持真机挂载）
│   ├── usrbio/            共享内存无锁 SQ/CQ RingBuffer 零拷贝通道（UsrbioChannel / UsrbioServer / UsrbioClient）
│   ├── intercept/         LD_PRELOAD 透明加速共享库 (libffs_intercept)，将应用 POSIX I/O 透明路由至 USRBIO
│   ├── mpi/               (M4) MPI-IO ROMIO ADIO 驱动
│   ├── worker/            后台维护引擎 MaintenanceWorker（Intent 恢复 / 单文件 Compaction / 冷热 EC 分层 / 目录在线分裂 / 物理 GC）
│   └── cli/               统一命令行工具 (ffs)
├── tests/                 单元测试（含 BlockCache/USRBIO）、POSIX 边界与故障注入、POSIX Model Checker、LD_PRELOAD 与真实 FStore E2E
├── tools/                 统一构建/测试/Sanitizer 入口 (run_tests.py) 与四层一键验收编排 (run_acceptance.py)
├── scripts/               真实 10 节点 FStore Onebox（RS 4+2 EC + HPC + Failover + 双 FUSE3 + LD_PRELOAD + 集群性能门禁）
└── benchmarks/            双后端（内存 / 真实 FStore）压测与多轮性能回归门禁 (ffs_bench, ffs_acceptance_gate.py)
```

## 编译、测试与验收

核心库与内存参考后端测试仅依赖 C++20 编译器（开启 FStore/FUSE3 适配需在 Linux 上配置对应依赖）：

```sh
# 1. 一键运行全部 unit + integration 测试（输出日志与 JUnit XML）
python3 tools/run_tests.py --build-dir build --suite all
python3 tools/run_tests.py --build-dir build-asan --suite all --sanitizer asan+ubsan
python3 tools/run_tests.py --build-dir build-tsan --suite all --sanitizer tsan

# 2. 运行多轮显式性能验收门禁（输出 raw.json / summary.json）
python3 tools/run_tests.py --build-dir build --suite gate --gate-rounds 5

# 3. 一键四层验收编排（Release UT + Gate + ASan+UBSan + TSan + 可选真实 FStore Onebox）
python3 -B tools/run_acceptance.py --output /tmp/ffs-acceptance-run1
```

使用 CMake 显式开启完整 FStore 后端与 Protobuf：

```sh
cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release \
  -DFFS_ENABLE_FSTORE=ON \
  -DFFS_ENABLE_FUSE=ON \
  -DFSTORE_SOURCE_DIR=/path/to/FStore \
  -DFSTORE_BUILD_DIR=/path/to/FStore/build
cmake --build build -j
ctest --test-dir build --output-on-failure
```

真实 FStore 5-FServer + 3-FMeta + 1-FMaster 故障接管 + 真机 FUSE3 挂载验收（详见 [测试手册](docs/testing.md)）：

```sh
python3 -B scripts/fstore-onebox.py \
  --fstore-source /path/to/FStore \
  --fstore-build  /path/to/FStore/build \
  --ffs-test-bin  build/ffs_e2e_test \
  --ffs-cli-bin   build/ffs \
  --output        /tmp/ffs-onebox-run1
```

## CLI 概览

```sh
./build/ffs --help
./build/ffs format --master 10.0.0.10:8090 --meta-pool ffs-meta --hot-space ffs-hot myfs
./build/ffs mount myfs /mnt/ffs --cache-dir /nvme0/ffs-cache --consistency cto
./build/ffs setstripe --master 10.0.0.10:8090 --meta-pool ffs-meta --stripe-count 8 --stripe-size 16M <ino>
```
