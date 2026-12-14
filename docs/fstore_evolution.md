# FFS ↔ FStore 底座契约与未来演进指南

FFS 假设底层 [FStore](https://github.com/youyou-myheart/FStore) 会持续演进，逐步引入 **RDMA、SPDK、纠删码（EC）与跨 Shard 事务**。本文档定义 FFS 与 FStore 之间的解耦契约，确保 FFS 今天即可在现有 FStore 上完整运行，并在底座演进时零架构重写地获得全部性能与成本红利。

---

## 1. 能力探测机制（`BackendCapabilities`）

`src/backend/interfaces.hpp` 定义了运行时能力位掩码，FFS 各模块依据能力位自动选择最优执行路径：

| 能力标志 | 当前 FStore 状态 | FFS 当前路径 | FStore 支持后的自动升级路径 |
| :--- | :---: | :--- | :--- |
| `kRdmaZeroCopy` | 规划中 | `AlignedBufferPool` 零拷贝封装为 `butil::IOBuf` 走 TCP bRPC | `IBufferPool` 分配 RDMA Registered Memory (MR)，USRBIO 共享大页直接透传 NIC DMA 零拷贝 |
| `kSpdkDirect` | 规划中 | FServer POSIX `pread/pwritev` + `--append-sync=none` + `SyncChunk` | 对齐 4 KiB `BufferHandle` 直通 FServer SPDK / `io_uring + O_DIRECT` 裸盘通道 |
| `kMutableOverwrite` | 规划中 | Append-Only Chunk + Log-Structured Extent + 后台 Compaction | 密集随机写目录绑定 `TIER_MUTABLE_SPDK` Space，走原地 `WriteAt` 免 Compaction |
| `kErasureCoded` | 规划中 | Hot/Cold 均使用多副本 Space | Tiering Worker 将冷 `Frozen` Chunk 异步转存至 FStore RS EC Space（如 8+2 / 16+4），降本 50%+ |
| `kCrossShardTxn` | 规划中 | 跨目录 `rename`/`link` 走幂等 Intent 状态机（热路径单组） | 跨目录 `rename`/`link` 可通过配置切换为原生跨 Shard 原子事务；热路径仍保持单组避免额外 RTT |

---

## 2. 建议 FStore 侧演进的接口协作点

为了与 FFS 形成最佳协同，建议 FStore 按如下顺序迭代底座接口：

1. **元数据容量突破（P0）**：FMeta 当前 `KvFsm` 为单线程 64 桶纯内存有序 map，适合百万级对象；面向百亿级文件 HPC 命名空间时，建议演进为可落盘引擎（如 RocksDB/Pebble + 增量 Checkpoint），并解除全局 256 Shard 上限或支持多 Pool 联邦。
2. **数据面零拷贝与 RDMA/SPDK（P0）**：FServer 已有“固定 Chunk OS Owner 线程”架构，非常契合 Thread-per-Core + `io_uring`/SPDK 改造；SDK `read_async`/`append_async` 建议增加接受外部注册内存描述（`ptr + len + mr_lkey`）的重载，与 FFS `BufferHandle` 直接对接。
3. **写放大消除与 EC（P1）**：多副本写由客户端全副本直写演进为 **CRAQ 链式复制**（客户端只发 1 份数据，释放 GPU 节点 3× 写带宽）；增加针对不可变 `Frozen` Chunk 的 EC Space 支持。
4. **元数据批处理增强（P1）**：增加 `BatchGetKV`（同 Shard 一次 RPC 查询多个 Inode），将 `ls -l` / `stat` 批处理延迟再降一个数量级；SDK 内置 FMaster Leader 自动发现。
5. **跨 Shard 事务（P2）**：作为可选原子加速通道用于跨目录 `rename` 与强一致目录配额，但 FFS 始终保留无跨 Shard 事务模式作为最低延迟默认路径。
