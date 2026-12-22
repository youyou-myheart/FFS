# FFS (FStore File System) 高性能 HPC 并行分布式文件系统架构设计

> **仓库**：`https://github.com/youyou-myheart/FFS`  
> **底层存储底座**：[FStore](https://github.com/youyou-myheart/FStore)  
> **对标参考**：Lustre（并行条带/PFL/MPI-IO）、JuiceFS（极简运维/多级缓存/切片化数据面）、DeepSeek 3FS（USRBIO 零拷贝/AI 训练极致读吞吐）、CephFS（动态目录分片/Caps 租约一致性）

---

## 1. 背景、定位与核心设计原则

### 1.1 FFS 与 FStore 的职责边界

FStore 提供了云原生分布式存储内核底座：
- **FMaster**：集群拓扑、全局 1,000 万逻辑 PG 映射、多盘 Volume 隔离、故障探测、PG 修复与 FMeta Shard 调度。
- **FMeta**：基于 5 副本 FHA 的高可用分片元数据层，同时提供 Blob/Chunk 目录、同 `route_key` 有序 KV + `ConditionalWriteKV` 条件批写，以及 `Lease / Watch / NotifyBarrier` 分布式协调原语。
- **FServer**：128 位全局寻址 Chunk 存储（`shard:20 | local_seq:44 | space:8 | index:56`）、固定 Chunk OS Owner 线程、乱序窗口聚合追加、`--append-sync=always|none` + `group_sync_window_us` + 显式 `SyncChunk`、`--meta-dir` 元数据/数据盘物理隔离（MetaspaceQoS）、不可变 `Frozen/Sealed` 首副本/RR 对冲读（Hedged Read）优化、原生 EC Space 与永久删除防复活墓碑。

FFS 作为独立上层仓库，专注实现 **完整 POSIX 语义 + HPC 并行数据/元数据加速 + 极简用户接入与运维**：
- **FStore 负责**：高可靠分布式 Chunk 存储、强一致分片 KV 与协调原语，以及未来的 **RDMA 传输、SPDK 裸盘引擎、EC 纠删码、跨 Shard 事务**。
- **FFS 负责**：POSIX 目录树与元数据状态机、动态目录分片、PFL 条带化与 Extent 管理、随机写与 Compaction、分布式 Caps/锁一致性、多级本地缓存，以及 FUSE3 / USRBIO / `LD_PRELOAD` / MPI-IO / PyTorch / CSI 接入层。

### 1.2 核心设计原则

1. **尽量避免跨 Shard 事务（No-Cross-Shard-Txn by Default）**：
   - 即使未来 FStore 原生支持跨 Shard 事务，HPC 场景下跨 Shard 2PC 仍会引入额外的 RTT 与尾延迟。
   - FFS 99% 的热路径（`lookup`、`stat`、`open`、`readdir`、`create`、文件读写、Extent 提交、Caps/字节锁）全部限制在单个 `route_key` 的单次 `ConditionalWriteKV` 或强读内完成；仅跨目录 `rename` 等低频操作通过幂等、可崩溃恢复的 Intent 状态机闭环（并预留 `IMetaStore::SupportsCrossShardTxn()` 可选开关）。
2. **数据面零中心代理**：客户端按 Stripe 并发直连全集群 FServer Volume，聚合带宽随节点与 NVMe 数量线性扩展。
3. **语义完整且可分级调优**：默认支持完整 POSIX.1-2008，同时允许按挂载点或目录选择 `strict` / `cto` / `immutable` 一致性与 `--append-sync=none` + Barrier `SyncChunk` 模式。
4. **端到端零拷贝契约**：核心引擎使用 C++20 异步设计，通过 `IBufferPool`（`BufferHandle`）、`IChunkEngine`、`IMetaStore` 抽象，今天零额外拷贝对接 FStore `butil::IOBuf`，未来无缝承接 RDMA MR 与 SPDK DMA。
5. **用户极简体验**：统一 `ffs` CLI，提供 JuiceFS 式的一键挂载/本地缓存接管与 Lustre 式的目录级 PFL 条带配置。

---

## 2. 总体架构与部署形态

```mermaid
flowchart TD
    subgraph Compute["HPC 计算节点 (Compute / GPU Nodes)"]
        App1["AI 框架 (PyTorch / Ray / Dataloader)"]
        App2["科学计算 (MPI-IO ROMIO / HDF5)"]
        App3["通用应用 / Shell (POSIX)"]

        App1 --> USRBIO["USRBIO 共享内存通道 (零拷贝 SQ/CQ)"]
        App2 --> MPI["ADIO_FFS / LD_PRELOAD 拦截库"]
        App3 --> FUSE["FUSE3 挂载 (Writeback / Passthrough)"]

        USRBIO --> Engine
        MPI --> Engine
        FUSE --> Engine

        subgraph Engine["FFS Client Engine (ffsd / libffs C++20)"]
            VFS["POSIX VFS 与语义状态机"]
            Caps["Caps 租约缓存 / 字节锁 / Watch 监听"]
            Stripe["PFL 条带化 & Extent 路由引擎"]
            Cache["多级缓存: L1 DRAM + L2 本地 NVMe (Frozen 块)"]
        end

        Engine --> Adapter["FStore 抽象适配层 (IMetaStore / IChunkEngine / IBufferPool)"]
    end

    subgraph Control["后台维护服务 (无状态可水平扩展)"]
        GC["FFS Maintenance Worker (Compaction / Tiering EC / 孤儿与 Intent GC)"]
    end

    subgraph FStoreCluster["FStore 存储底座集群"]
        FMaster["FMaster (拓扑 / 10M PG / Volume / 故障恢复)"]
        FMeta["FMeta Shards (Pool KV / 条件写 / Lease / Watch / NotifyBarrier)"]
        FServerHot["FServer Hot Space (NVMe 多副本 / 未来 RDMA+SPDK)"]
        FServerCold["FServer Cold Space (归档 / 未来 RS EC 纠删码)"]
    end

    Adapter -->|"拓扑与路由缓存"| FMaster
    Adapter -->|"单组 CAS / 强读 / Lease / Notify"| FMeta
    Adapter -->|"直连并行 Chunk I/O (TCP -> 未来 RDMA)"| FServerHot
    Adapter -->|"冷数据只读 / 归档"| FServerCold
    GC --> FMeta
    GC --> FServerHot
    GC --> FServerCold
```

### 2.1 部署角色说明

- **单机守护进程 `ffsd` + 轻量客户端**：单台 8 卡 GPU 节点共享一个 `ffsd`，统一管理 FStore 长连接、LeaseSession、元数据 Caps 缓存和本地 NVMe 块缓存，避免千卡规模下连接数与租约数爆炸；同时保留嵌入式 `libffs` 供工具和测试直连。
- **无状态 Maintenance Worker**：负责 Extent Compaction、冷热分级迁移（Hot Replica → Cold EC）、孤儿文件回收与异常 Intent 恢复，通过 FMeta Lease 抢占分片执行，可随时水平扩缩容。

### 2.2 FStore Space 与 Pool 规划

| FStore 资源 | 用途与推荐配置 |
| :--- | :--- |
| **Meta Pool** (`ffs-<name>-meta`) | 承载文件系统元数据 KV、Coord Lease/Watch、Intent 与 GC 队列；建议 32~128 Shard。 |
| **Hot Space** (`ffs-<name>-hot`) | 默认热数据写入池（3 副本 NVMe，Chunk 大小 `64 MiB`，建议 `--append-sync=none` + `SyncChunk`）。 |
| **Small-Pack Space** (`ffs-<name>-pack`) | 可选，用于 64 KiB ~ 4 MiB 中小文件共享聚合打包 Chunk。 |
| **Cold / EC Space** (`ffs-<name>-cold`) | 可选，归档与冷 Checkpoint；未来 FStore 支持 EC 后直接指向 RS `8+2` / `16+4` Space。 |

---

## 3. 元数据架构概要

完整 Schema、编码规则与状态机详见 [metadata_schema.md](metadata_schema.md)。核心要点：

1. **Inode 与 Dentry 分离**：
   - 每个文件/目录独立占据 `route_key = "ino:<be64(ino)>"`，单文件内的属性、Inline 数据、Extent 提交、Caps、Open 引用与 POSIX 字节锁全部单组原子提交，不同文件零锁冲突。
   - 目录项位于 `route_key = "dir:<be64(dir_ino)>:<be32(bucket)>"`，支持单目录突破热点后**动态在线哈希分裂（1 → 8 → 64 → 256 桶）**。
2. **Inode 号段无中心预分配**：客户端从 `fs:super` 每次预领 4,096 个 Inode 编号，热路径零全局竞争。
3. **跨目录操作无跨 Shard 事务闭环**：
   - `create` 通过“写带 `orphan_flag` 的 Inode + 条件写 Dentry”两步闭环，崩溃自动由孤儿 GC 回收；
   - 同目录 `rename` 单次 `ConditionalWriteKV` 原子完成；跨目录 `rename` 通过 `tx:<bucket>` Intent 状态机保证崩溃后确定性前滚或回滚。

---

## 4. 数据面架构：两态 64 MiB 逻辑槽模型、随机写与冷热分级

### 4.1 统一两态模型（消除混合存储与跨界漏扫）

依托 FStore 全局 1,000 万 PG 自动打散能力，FFS 收敛为简洁、无模型割裂的**两态存储模型**（实现于 `src/data/pfl_layout.hpp`、`src/data/extent_map.hpp` 与 `src/client/file_data_engine.hpp`）：

| 状态 | 触发条件 | 物理布局与演进策略 |
| :--- | :--- | :--- |
| **State 1：整文件 Inline** | `file_size <= 4 KiB`（可配） | 整文件存入 `ino:<ino>/inline`，1 RTT 读完；**一旦写入超过 4 KiB，原子 Promote 整文件迁出到 Chunk 并删除 `inline` key，永不混合存储**。 |
| **State 2：固定 64 MiB 逻辑槽** | `file_size > 4 KiB` | 全文件统一按 `kLogicalChunkSize = 64 MiB` 划分逻辑槽，Extent 严禁跨槽；PFL 仅按偏移阶梯控制预分配并发度（`[0, 64M)` 1-way、`[64M, 512M)` 8-way、`[512M, ∞)` 64-way）与目标 Tier（Hot Replica / Native EC Space）。 |

- **N-to-1 千卡并行写零 CAS 热点**：单写者走 `CommitExtentsBatch` 批量提交；千卡共享文件 Checkpoint 走 `CommitExtentDetached`（各 Rank 直接向各自 64 MiB 槽写入 Extent，零 `attr` CAS 争用），Barrier 处调用一次 `FlushBarrier` (`AdvanceFileSize`) 推进文件大小。

### 4.2 FFS 文件与 FStore Blob 的分层映射（适配单写者 Blob Lease）

FStore 底座要求所有 Chunk 必须归属某个 Blob（`seq_id`）、每个 Blob 具备单写者 Lease 与顺序 `next_cursor` 分配、且物理回收以整 Blob（`DeleteBlob(seq_id)`）为单位。FFS 据此建立三层「文件 ↔ Blob」映射：

| 文件尺寸 / 写入场景 | 文件 ↔ Blob 映射 | Blob Lease 锁范围 | 回收与演进特性 |
| :--- | :--- | :--- | :--- |
| **≤ 4 KiB 极小文件** | **0 Blob**（`ino:<ino>/inline`） | 无 Blob | 零 FMeta Blob 记录开销，1 RTT 读写 |
| **> 4 KiB 大文件 / 并行写主路径** | **1:W File-Writer Segment Blob**（`ino:<ino>/seg/<blob_seq_id>`） | **仅锁本写者独占的 Segment Blob**（无跨写者 Blob 锁） | 单写者写 100 GiB 自然退化为 **1:1（仅 1 个 Blob）**，通过 `AllocateMoreChunks(seq_id, batch)` 批量续领 Chunk；N-to-1 千卡并行写各自建独立 Segment Blob，零 Lease 冲突；删文件直接按 `seg/*` 逐个 `DeleteBlob`，零跨文件 GC |
| **4 KiB ~ 4 MiB 小文件池（可选）** | **M:1 Client Pack Blob**（`Small-Pack Space`） | 仅锁本节点 `ffsd` 打包通道 | 避免百万小文件撑爆 FMeta Blob 表；由后台 GC 搬迁存活小文件后整 Blob 回收 |

- **崩溃防泄漏**：`FileWriteSession` 新建 Segment Blob 前先在 `ino:<ino>/seg_intent/<blob_name>` 落 Intent（绑定 `session_id` / `lease_id`），`CreateBlob` 成功后原子转为 `seg/<blob_seq_id>` 并清除 Intent；写者关闭时标记 `SEALED`。
- **防误删约束**：`Truncate` 缩小文件时仅当某 `blob_seq_id` **不再被任何存活 `ext/*` 引用且非 `ACTIVE` Segment** 才允许投递 `gc/blob`，避免误删共享同一 Segment Blob 的前部逻辑槽数据。

### 4.3 顺序写 / 并行写热路径与随机写支持

- **顺序写 / AI Checkpoint / N-to-1 并行写**：
  - 批量 `CreateBlob(preallocate_chunks)` 一次性分配 Stripe 所需 Chunk；
  - 并发流水线发送 `4~8 MiB` `Append`（FServer 启用 `--append-sync=none`）；
  - 写满 Chunk 或 `fsync()`/`close()` 时并发 `FreezeChunkAtLength` / `SyncChunk`，再一次性批量原子提交 `Extent` 至 `ino:<ino>`；
  - 单盘抖动或写失败立即触发 **Fail-Fast Chunk Rolling**（冻结旧逻辑长度并滚动至新 Chunk），防止慢盘拖垮千卡同步 Barrier。
- **随机覆写、稀疏洞与 Truncate**：
  - 稀疏洞（Hole）零物理存储，读取自动零填充；
  - 随机覆写写入 Delta Append Chunk 并递增 `commit_gen`，读路径通过区间树（`src/data/extent_map.hpp`）按高版本覆盖低版本精确解析物理读段；
  - 后台 Maintenance Worker 对碎片率/垃圾率超阈值的文件自动执行 **Extent Compaction** 并通过 `DeleteBlob` 物理回收旧 Chunk；
  - 当未来 FStore 提供 `CAP_MUTABLE_OVERWRITE`（SPDK 可覆写 Space）时，可覆写 Space 直接走原地写，免 Compaction。
- **极速只读与冷热分级**：
  - 文件关闭后 Chunk 处于 FStore `Frozen` 态：读路径优先命中 L1 DRAM / L2 本地 NVMe 缓存，未命中时利用 FStore **首副本 Frozen 直返**特性 + **Hedged Read（对冲读）** 消除尾延迟；
  - 冷数据由 Tiering Worker 后台将 Frozen Chunk 异步转码至未来 FStore **RS EC Space** 并 CAS 替换 Extent 指针，业务无感知降本。

---

## 5. 一致性模型、分布式锁与多级缓存

### 5.1 三级一致性模式

- **`strict`**：强 POSIX 一致性，通过 Caps 抢占撤销保证跨节点实时可见。
- **`cto`（默认）**：Close-to-Open 一致性，写期间本地聚合缓冲，`fsync()`/`close()` 发布，兼顾高吞吐与直观语义。
- **`immutable`**：AI 训练集只读加速模式，永久缓存目录、属性与 Frozen 数据块，零元数据 revalidate。

### 5.2 基于 FMeta `Lease + Watch + NotifyBarrier` 的 Caps 与 POSIX 锁

```mermaid
sequenceDiagram
    participant C1 as Client A (持有 Fw 独占写)
    participant FM as FMeta Shard (ino:<ino>)
    participant C2 as Client B (请求读/写)
    participant FS as FServer (Chunk 副本)

    C2->>FM: 1. 请求 Fr / Fw Caps
    FM-->>C2: 返回当前持有者 Client A (lease_id_A)
    C2->>FM: 2. BeginNotify(target=lease_id_A, topic="ffs.cap.revoke")
    FM-->>C1: 3. Watch 收到降级通知
    alt Client A 存活
        C1->>FS: 4a. SyncChunk / FreezeChunkAtLength 刷盘
        C1->>FM: 4b. CAS 提交最新 Extent 并释放 Fw
        C1->>FM: 4c. AckNotify(COMPLETE)
        FM-->>C2: 5. Client B 获得 Caps 读取最新视图
    else Client A 失联 (Lease 过期)
        FM-->>C2: 4d. Notify 返回 TARGET_EXPIRED
        C2->>FM: 4e. FreezeBlobChunk 强制多数派封存定长并 fencing
        C2->>FM: 4f. CAS 接管 Caps
    end
```

- **POSIX 字节范围锁（`flock` / `fcntl`）**：存储在 `ino:<ino>/lock/...`，携带 `lease_guard` 校验；阻塞等待通过 `Watch` 唤醒，客户端宕机 Lease 过期后自动解锁，无死锁残留。

### 5.3 多级客户端缓存

1. **L1 DRAM 缓存**：Dentry / Negative Dentry / Inode / Extent 表与读写页缓冲。
2. **L2 计算节点本地 NVMe 缓存**：以 `(chunk_id, block_idx)` 内容寻址缓存 **Frozen 不可变块**，无缓存失效风暴，支持重启保留与训练前 `ffs cache warmup`。
3. **L3 集群 P2P 只读缓存（可选）**：百卡节点通过 Rendezvous Hash 互相拉取邻近节点本地 NVMe 缓存的 Frozen 块，大幅卸载存储集群读带宽。

---

## 6. HPC 接入层与极简 CLI

- **FUSE3**：标准 POSIX 挂载，开启 writeback cache、大页读写与异步直通。
- **USRBIO（`proto/ffs_usrbio.proto`）**：应用通过 `memfd`/大页与本机 `ffsd` 建立无锁 SQ/CQ RingBuffer + 共享 I/O Buffer，绕过内核 FUSE 拷贝与上下文切换，未来共享 Buffer 直接注册为 RDMA MR。
- **`LD_PRELOAD`（`libffs_intercept.so`）**：零代码修改拦截指定挂载路径的系统调用并透明路由到 USRBIO。
- **领域原生驱动**：MPI-IO ROMIO ADIO (`adio_ffs`)、PyTorch Checkpoint/DataLoader 插件、Kubernetes CSI Driver & Slurm 集成。
- **统一 `ffs` CLI**：`format / mount / umount / stripe / attr / tier / quota / cache / status / top / bench / fsck`。

---

## 7. 路线图与里程碑验收

| 阶段 | 核心交付 | 验收标准 |
| :--- | :--- | :--- |
| **M1（基础核心与 POSIX MVP）** | `IBufferPool` / `IMetaStore` / `IChunkEngine` 契约、内存参考后端与 FStore 适配、核心元数据引擎、PFL/Extent 引擎、FUSE3 挂载与 `ffs` CLI | 单测全通过；真实 FStore onebox 下通过 `pjdfstest` 核心 POSIX 用例 ≥ 95% |
| **M2（HPC 性能引擎）** | PFL 并发条带流水线、`--append-sync=none` + `SyncChunk`、Fail-Fast Chunk Rolling、Hedged Read、L1/L2 NVMe 缓存、USRBIO + `LD_PRELOAD` | USRBIO 跑满硬件/TCP 极限带宽且 CPU 较 FUSE 下降 ≥ 50%；Frozen 缓存命中延迟 < 100 µs |
| **M3（完整 POSIX 与大规模协同）** | 动态目录分片、完整 Caps/POSIX 锁、Maintenance Worker（Compaction/GC/Intent 自愈）、MPI-IO `adio_ffs` 与 PyTorch 插件 | 通过完整 `pjdfstest`；`mdtest` 百万级目录水平扩展；`IOR` N-to-1/N-to-N 并发故障注入零丢数 |
| **M4（承接未来 FStore 底座升级）** | 对接 FStore RDMA 零拷贝、SPDK 可覆写/裸盘、RS EC 自动分层与可选跨 Shard 事务、L3 P2P 缓存 | 聚合带宽达硬件线速 80%+，冷数据存储成本下降 50%+ |
