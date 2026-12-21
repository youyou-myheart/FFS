# FFS ↔ FStore 底座契约与演进指南（对齐 FStore 1816872+）

本文档定义 FFS 与最新 [FStore](https://github.com/youyou-myheart/FStore) 之间的解耦契约，并记录随 FStore 已落地特性（128-bit 统一 Chunk ID、原生 EC Space、动态 `fha-sdk`、MetaspaceQoS、Round-Robin Hedged Read、后台双代 Checkpoint）以及未来演进（RDMA、SPDK、跨 Shard 事务）的承接策略。

---

## 1. 能力探测矩阵（`BackendCapabilities`）

`src/backend/interfaces.hpp` 定义了运行时能力位掩码，FFS 依据能力位自动选择最优路径：

| 能力标志 | 最新 FStore 状态 | FFS 当前对接与演进策略 |
| :--- | :---: | :--- |
| **128-bit 统一 Chunk ID** | **已落地** (`50a9720`) | 全面升级为 32 位小写 hex（`shard:20 \| local_seq:44 \| space:8 \| index:56`），全局 Shard 上限提升至 **1,048,575**。 |
| `kCapHedgedRead` + `kCapRoundRobinRead` | **已落地** (`0fd0091`, `d545dee`) | 透传 `ClientOptions::hedge_after_ms` 与轮询副本读均衡，释放 3 副本 3× 读带宽并消除慢盘尾延迟。 |
| `kCapMetaspaceQos` | **已落地** (`b927a76`) | 生产部署配合 `--meta-dir` 独立 WAL 设备或同盘 Express Lane 保护 FHA 共识租约不抖动。 |
| `kCapErasureCoded` | **已落地** (`1816872` + EC Recovery/Sub-block CRC) | 冷数据与归档 Checkpoint 直接使用 FMaster 托管原生 EC Space（`SpaceSpec.ec`），含 PG 路由缓存、64 KiB 子块 CRC 静默坏块检测与 FMaster RS 自动故障恢复。 |
| `kCapDynamicFhaSdk` | **已落地** (`1816872`) | 已具备 FMaster 拓扑订阅、在线换员、无上限流式快照与 `WorkerPool` 多组共享线程；支撑 FFS 元数据层从 **M1 FMeta 通用 KV** 平滑演进至 **M3/M4 原生 FHA-MDS 专用目录树状态机**。 |
| `kCapRdmaZeroCopy` | 规划中 | `IBufferPool` / `BufferHandle` 已预留 `rdma_lkey` / `dma_addr`，未来 USRBIO 共享大页直接注册为 RDMA MR 实现端到端零拷贝。 |
| `kCapSpdkDirect` / `kCapMutableOverwrite` | 规划中 | 对齐 4 KiB `BufferHandle` 直通 SPDK 裸盘；密集随机写目录可选绑定可覆写 Space 免 Compaction。 |
| `kCapCrossShardTxn` | 规划中 | 仅用于跨目录 `rename` 等低频路径的可选原子加速；99% 热路径始终坚持单组设计避免 2PC RTT。 |

---

## 2. 元数据双阶段架构演进：FMeta KV → 原生 FHA-MDS

| 维度 | 阶段一（当前 M1/M2）：基于 FMeta 通用 KV | 阶段二（M3/M4 极致 HPC）：基于动态 `fha-sdk` 的原生 FFS-MDS |
| :--- | :--- | :--- |
| **部署运维** | 零额外有状态服务，复用 FMeta Pool | 无盘 MDS 节点运行在 `WorkerPool` 上，共享 FStore 5 副本共识与流式快照 |
| **复合 POSIX 延迟** | 客户端多跳 CAS（`create` 2–3 RTT、跨目录 `rename` Intent） | 服务端状态机原生 1-RTT 原子完成 `create`/`readdirplus`/Caps 授权/字节锁 |
| **目录与文件扩展** | 动态目录分片 + 1-RTT `dir_shard_cache_` + `CommitExtentDetached` 无 CAS 竞争 | 依托 20-bit（100 万级）Shard ID 自由水平分裂子树，无通用 KV 编解码胶水开销 |
| **代码解耦** | 全部实现在 `IMetaStore` 契约之后，上层 `FileDataEngine` / FUSE / USRBIO 零改动 | 实现为新的 `FhaMdsMetaEngine`，通过配置 `enable_fha_mds_mode` 平滑切换 |
