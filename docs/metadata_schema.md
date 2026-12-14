# FFS 元数据 KV Schema 与无跨 Shard 事务协议

本文档定义 FFS 在 FStore FMeta 上的键编码规范、`route_key` 事务域划分、动态目录分片以及无跨 Shard 事务的可恢复状态机协议。

---

## 1. 键编码规范（`src/common/encoding.hpp`）

所有数值字段采用 **固定长度大端序（Big-Endian）十六进制或定长二进制编码**，确保 FMeta 64 桶归并 `ScanKV` 严格保持字典序与数值顺序一致：

- `be64(v)`：16 位小写十六进制定长编码（可读性强、易排查、且与字典序严格一致）。
- `be32(v)`：8 位小写十六进制定长编码。
- 根 Inode 固定为 `kRootIno = 1`。

### 1.1 `route_key` 事务域定义

FStore 的 `ConditionalWriteKV` 原子范围限定在同一个 `(pool, route_key)` 内（单次最多 4090 条 compare+mutation，编码约 4 MiB 上限）。FFS 将元数据严格划分为五类事务域：

| 域 | `route_key` | 包含的 Key 空间 | 设计说明 |
| :--- | :--- | :--- | :--- |
| **全局超级块** | `fs:super` | `super/meta`<br>`super/next_ino`<br>`super/quota/<be64(dir_ino)>` | 仅格式化、配额变更与批量领取 Inode 号段（每次 4096）时访问。 |
| **目录桶** | `dir:<be64(dir_ino)>:<be32(bucket)>` | `meta` (`DirBucketMetaPB`)<br>`d/<name>` (`DentryPB`)<br>`stat` (`DirStatPB`, 仅 bucket 0) | 单目录默认 `bucket=0`；热目录在线动态分裂后按 `FNV1a(name) % shard_count` 路由到多个 `route_key`。 |
| **文件/目录 Inode** | `ino:<be64(ino)>` | `attr` (`InodeAttrPB`)<br>`inline` (≤ 64 KiB 小文件正文)<br>`ext/<be64(file_off)>/<be64(gen)>` (`ExtentPB`)<br>`x/<name>` (xattr/ACL)<br>`sym` (软链接目标)<br>`caps` (`CapsStatePB`)<br>`open/<session_id>` (`OpenRefPB`)<br>`lock/<owner>/<be64(start)>` (`PosixLockPB`) | 单文件独立 `route_key`，彻底隔离不同文件的 `group_revision` 写竞争；单文件内所有状态（属性 + Extent + Caps + 锁）一次 `ConditionalWriteKV` 原子提交。 |
| **跨组 Intent** | `tx:<be32(bucket)>` | `tx/<tx_id>` (`CrossTxnIntentPB`) | 64 个静态分桶，仅用于跨目录 `rename`、硬链接 `link` 和目录分裂。 |
| **回收队列** | `gc:<be32(bucket)>` | `gc/orphan/<be64(ino)>`<br>`gc/blob/<be64(seq_id)>` | 64 个静态分桶，异步解耦孤儿 Inode 与 FStore `DeleteBlob` 物理回收。 |

---

## 2. 单组热路径与跨组可恢复协议

### 2.1 创建文件 / 目录（`Create` / `Mkdir`）

全程无需跨 Shard 事务：
1. 客户端从本地预领的 Inode 号段取出唯一 `ino`（零 RPC）。
2. 向 `ino:<ino>` 执行 `ConditionalWriteKV`：校验 `attr` 不存在，写入初始 `InodeAttrPB`（设置 `nlink=1, orphan=true`）。
   - 若为目录，同时向 `dir:<ino>:0` 初始化 `DirBucketMetaPB{shard_count=1}`。
3. 向 `dir:<parent>:bucket` 执行 `ConditionalWriteKV`：校验 `d/<name>` 不存在，写入 `DentryPB{child_ino=ino}`。
   - **冲突回滚**：若返回 `EEXIST`，立即清理刚创建的孤儿 `ino:<ino>`。
   - **成功清理**：异步（或随首次写/关闭捎带）清除 `ino:<ino>` 的 `orphan=false`。
   - **崩溃安全**：若步骤 2 后客户端崩溃，`gc/orphan` 扫描器在 Lease 过期且确认无目录引用后自动回收。

### 2.2 同目录 vs 跨目录原子 `Rename`

- **同目录（且同分桶）**：在 `dir:<dir_ino>:<bucket>` 单个 `route_key` 内用 1 次 `ConditionalWriteKV` 原子删除 `d/<old_name>` 并覆写 `d/<new_name>`（若覆盖了旧目标 `replaced_ino`，再异步对 `ino:<replaced_ino>` 执行 `nlink--`）。
- **跨目录（或跨分桶）**：采用 6 步幂等 Intent 状态机（见 `src/meta/meta_engine.cpp`）：
  1. 写入 `tx:<h>/tx/<tx_id>`，状态为 `PREPARING`。
  2. 在 `src` 目录组 CAS 锁定 `d/<src_name>`（标记 `pending_tx_id = tx_id`），读取 `target_ino`；若为目录则校验目标父目录祖先链不包含 `target_ino`（防止目录环路）。
  3. 在 `dst` 目录组 CAS 原子写入 `d/<dst_name> = target_ino`（携带确定性 `request_id = "rename-dst:" + tx_id` 去重），并记录被覆盖的 `replaced_ino`（如有）。
  4. 将 `tx/<tx_id>` 推进为 `COMMITTED`（记录 `replaced_ino`）。
  5. 并行收尾：
     - 在 `src` 目录组 CAS 删除 `d/<src_name>`（校验 `pending_tx_id == tx_id`）；
     - 若存在 `replaced_ino`，在 `ino:<replaced_ino>` 执行 CAS `nlink--`，归零则进入 `gc/orphan` 或 `gc/blob`。
  6. 清理 `tx/<tx_id>`。

> **崩溃一致性证明**：步骤 3 是唯一的原子提交点（Commit Point）。步骤 3 之前崩溃则确定性回滚（清除 `src` 锁标记）；步骤 3 之后崩溃则确定性前滚（重放步骤 5 幂等收尾）。

### 2.3 硬链接（`Link`）与 `Unlink`

- `Link(target_ino, dst_parent, dst_name)`：
  1. 先对 `ino:<target_ino>` CAS 校验非目录且 `nlink > 0`，原子执行 `nlink++`；
  2. 再对 `dir:<dst_parent>:b` CAS 校验 `d/<dst_name>` 不存在并写入 `DentryPB{child_ino=target_ino}`；
  3. 若步骤 2 失败（`EEXIST`），补偿执行 `nlink--`。
- `Unlink(parent, name)`：
  1. 对 `dir:<parent>:b` CAS 读取并删除 `d/<name>`（校验非目录）；
  2. 对 `ino:<child_ino>` CAS 执行 `nlink--`；若 `nlink == 0` 且无存活 `open/*` 引用，立即标记归零并将关联 Blob 投递 `gc/blob`。

### 2.4 动态目录哈希分片（Dynamic Dir Sharding）

1. 当目录条目数超过 `dir_split_threshold`（默认 32,768）时，Worker 将 `ino:<dir_ino>` 与 `dir:<dir_ino>:0` 的状态切为 `SPLITTING(old_N -> new_N)`。
2. 分裂期间客户端进入双查模式：读查 `hash(name) % new_N` 未命中则回退查旧桶；写新项直接落新桶；删除同时清理新旧两桶。
3. Worker 按每批 512 条幂等迁移旧桶条目至新桶，迁完后将 `dir_shard_state` 置为 `STABLE(new_N)`。
4. `Readdir` 并发分页扫描 `0..shard_count-1` 各桶并在客户端归并输出。
