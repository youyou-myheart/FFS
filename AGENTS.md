# FFS 工程协作约定

本仓库与 [FStore](https://github.com/youyou-myheart/FStore) 保持一致的工程原则与质量门槛。

## 架构与实现准则

1. **尽量避免跨 Shard 事务**：
   - 99% 元数据热路径（`lookup`、`stat`、`readdir`、`create`、`write`、Extent 提交、Caps/锁更新）必须在单个 `route_key` 的单次 `ConditionalWriteKV` 或强读内完成。
   - 跨目录操作（如跨目录 `rename`）必须通过幂等、可崩溃恢复的 Intent 状态机闭环，禁止拆成不可恢复的部分提交；即使未来 FStore 支持跨 Shard 事务，热路径仍保持单组设计。
2. **严格遵守底座抽象边界**：
   - 所有上层模块仅依赖 `src/backend/interfaces.hpp`（`IMetaStore`、`IChunkEngine`）与 `src/common/buffer_pool.hpp`（`IBufferPool` / `BufferHandle`），禁止在 VFS/数据路径中直接耦合特定传输或存储引擎细节，确保平滑承接未来 RDMA / SPDK / EC / 跨 Shard 事务演进。
3. **语义诚实与边界清晰**：
   - 明确区分 `strict` / `cto` / `immutable` 一致性边界；不把未实装或近似语义（如异步目录配额）宣称为强同步保证。
4. **C++20 与零拷贝路径**：
   - 保持 C++20 标准、清晰所有权与显式错误返回（`Status` / `Result<T>`），数据热路径使用 `BufferHandle` 避免多余内存拷贝。
   - C++ 顶层命名空间与 Protobuf package 统一使用 `ffsys`（而非 `ffs`），避免与 POSIX `<strings.h>` 中的 `::ffs(int)` 全局函数产生符号冲突。
5. **测试与性能验收**：
   - 元数据协议和 Extent 引擎必须先在严格模拟 FStore 限制的 `InMemoryMetaStore`（强制拒绝跨 `route_key` 写、校验 `group_revision` 与 `request_id`）上通过单测，再接入真实 FStore onebox 与 `pjdfstest` / `IOR` / `mdtest` 验收。
