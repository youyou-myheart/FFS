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
| **全局超级块** | `fs:super` | `super/meta`<br>`super/next_ino`<br>`super/dir_rename_lock`<br>`super/quota/<be64(dir_ino)>` | 仅格式化、配额变更、目录型跨目录 rename 防环串行锁与批量领取 Inode 号段（每次 4096）时访问。 |
| **目录桶** | `dir:<be64(dir_ino)>:<be32(bucket)>` | `meta` (`DirBucketMetaPB`, 含 `deleting` 冻结标记)<br>`d/<name>` (`DentryPB`)<br>`stat` (`DirStatPB`, 仅 bucket 0) | 单目录默认 `bucket=0`；热目录在线动态分裂后按 `FNV1a(name) % shard_count` 路由到多个 `route_key`；`Create`/`Link`/`Rename` 写目录时在 CAS 中校验 `meta.deleting == false`。 |
| **文件/目录 Inode** | `ino:<be64(ino)>` | `attr` (`InodeAttrPB`, 目录含 `parent_ino`)<br>`orphan` (独立创建孤儿标记键，避免覆写 `attr`)<br>`inline` (小文件正文)<br>`ext/<be64(logical_chunk_idx)>/<be64(gen)>` (`ExtentPB`, 含 `is_hole`)<br>`seg/<be64(blob_seq_id)>` (`FileSegmentPB`, 1:W 写者独占段 Blob)<br>`seg_intent/<blob_name>` (`SegmentIntentPB`, 创建前防泄漏 Intent)<br>`x/<name>` (xattr/ACL)<br>`sym` (软链接目标)<br>`caps` (`CapsStatePB`)<br>`open/<session_id>` (`OpenRefPB`)<br>`lock/<owner>/<be64(start)>` (`PosixLockPB`) | 单文件独立 `route_key`；**所有 Extent 严禁跨越固定 64 MiB 逻辑块槽边界**，随机读精准扫描目标逻辑槽绝不漏扫；通过 `seg/*` 精确追踪属于本文件的 1:W Segment Blob（删文件直接回收全部 `seg/*`，`Truncate` 仅回收零引用且非 `ACTIVE` 的段 Blob）；`Truncate` 缩小与 `PunchHole` 写入高 `commit_gen` 的 `is_hole=true` Zero Extent 压制历史数据，彻底杜绝截断后扩大导致旧数据复活。 |
| **跨组 Intent** | `tx:<be32(bucket)>` | `tx/<tx_id>` (`CrossTxnIntentPB`) | 64 个静态分桶，仅用于跨目录 `rename`、硬链接 `link` 和目录分裂。 |
| **回收队列** | `gc:<be32(bucket)>` | `gc/orphan/<be64(ino)>`<br>`gc/blob/<be64(seq_id)>` | 64 个静态分桶，异步解耦孤儿 Inode 与 FStore `DeleteBlob` 物理回收。 |

---

## 2. 单组热路径与跨组可恢复协议

### 2.1 创建文件 / 目录（`Create` / `Mkdir`）

全程无需跨 Shard 事务，且杜绝 Lost Update 与孤儿泄漏：
1. 客户端从本地预领的 Inode 号段取出唯一 `ino`（零 RPC）。
2. 先在 `gc:<bucket>` 写入 `gc/orphan/<ino>` 登记创建意图，确保任意时刻崩溃均可被 GC 发现。
3. 向 `ino:<ino>` 执行单组 `ConditionalWriteKV`：校验 `attr` 不存在，原子写入初始 `InodeAttrPB`（目录写入 `parent_ino`）和**独立标记键 `orphan`**。
   - 若为目录，同时初始化 `dir:<ino>:0/meta`（`deleting=false`）。
4. 向 `dir:<parent>:bucket` 执行 `ConditionalWriteKV`：**同时校验 `meta.deleting == false` 且 `d/<name>` 不存在**，写入 `DentryPB{child_ino=ino}`。
   - **冲突回滚**：若返回 `EEXIST` 或父目录正在删除（`ENOENT`），立即清理刚创建的 `ino:<ino>` 与 `gc/orphan/<ino>`。
   - **成功清理**：仅删除独立键 `ino:<ino>/orphan` 与 `gc/orphan/<ino>`，**绝不覆写 `attr`**，彻底避免并发写入造成的 Lost Update。

### 2.2 同目录 vs 跨目录原子 `Rename` 及防环 / 防 TOCTOU

- **目录删除/覆盖防 TOCTOU（`Rmdir` 与 `Rename` 覆盖空目录）**：
  1. 先对子目录桶 `dir:<child>:0/meta` CAS 置 `deleting = true`；
  2. 冻结后再次校验所有桶均为空（若冻结瞬间有并发 `Create` 写入，立即解除 `deleting = false` 并返回 `ENOTEMPTY`）；
  3. 确认已冻结为空后再删除父目录 Dentry 并销毁子目录 Inode 与桶元数据。
- **同目录（且同分桶）**：在 `dir:<dir_ino>:<bucket>` 单个 `route_key` 内用 1 次 `ConditionalWriteKV` 原子删除 `d/<old_name>` 并覆写 `d/<new_name>`。
- **跨目录（或跨分桶）**：采用 6 步完整载荷幂等 Intent 状态机（见 `src/meta/meta_engine.cpp`）：
  1. 若源对象为目录：在 `fs:super` 获取轻量 `super/dir_rename_lock`（防并发双目录移动成环），并沿 `parent_ino` 回溯 `dst_parent` 祖先链校验不含 `target_ino`（防环返回 `EINVAL`）。
  2. 在 `src` 目录组 CAS 锁定 `d/<src_name>`（标记 `pending_tx_id = tx_id`），并将完整 `CrossTxnIntent`（含 `src/dst/target/orig_src_dentry/locked_src_dentry`）持久化到 `tx:<bucket>/tx/<tx_id>`（状态 `PREPARING`）。
  3. 若目标位置已存在空目录，按 `deleting = true` 协议冻结并记录 `replaced_ino` / `replaced_type`。
  4. **Commit Point**：在 `dst` 目录组 CAS 原子写入 `d/<dst_name> = target_ino`（校验 `dst` 桶未 `deleting`，携带 `tx_id` 去重）。
  5. 将 `tx/<tx_id>` 推进为 `COMMITTED`（含 `replaced_ino` 与 `replaced_type`）。
  6. 幂等收尾：若源为目录则更新 `ino:<target_ino>/attr.parent_ino = dst_parent`；删除锁定的 `src` Dentry；按类型清理 `replaced_ino`（文件走 `nlink--`，目录走销毁目录）；释放 `dir_rename_lock` 并删除 `tx/<tx_id>`。

> **崩溃一致性与自愈**：`MetaEngine::RecoverAllIntents()` 扫描残留 Intent：若目标 `dst` 已指向 `target_ino`（或 Intent 已 `COMMITTED`），确定性**前滚**完成步骤 6；否则确定性**回滚**恢复 `orig_src_dentry`、解冻被锁目录并清理 Intent。

### 2.3 硬链接（`Link`）、`Unlink` 与 `unlink-while-open`

- `Link(target_ino, dst_parent, dst_name)`：
  1. 先对 `ino:<target_ino>` CAS 校验非目录且 `nlink > 0`，原子执行 `nlink++`；
  2. 再对 `dir:<dst_parent>:b` CAS 校验 `meta.deleting == false` 且 `d/<dst_name>` 不存在并写入 `DentryPB`；
  3. 若步骤 2 失败，补偿执行 `nlink--`。
- `Unlink(parent, name)` 与 `unlink-while-open`：
  1. 对 `dir:<parent>:b` CAS 读取并删除 `d/<name>`（校验非目录）；
  2. 对 `ino:<child_ino>` CAS 执行 `nlink--`：
     - 若 `nlink == 0` 且仍存在活跃 `open/*` 会话引用：保留 `attr`（`nlink=0`）与全部数据/Extent 供已打开进程继续读写，并登记 `gc/orphan/<ino>`；
     - 若 `nlink == 0` 且无活跃 `open/*`（或最后一个 `CloseFile` 释放时）：执行完整 `ReclaimInode`，扫描收集全部 `ext/*` 关联的 `blob_seq_id` 投递至 `gc/blob`，并分批彻底清理 `ino:<ino>` 下的 `attr/inline/sym/orphan/ext/*` 键，零内存与物理块泄漏。

### 2.4 动态目录哈希分片（Dynamic Dir Sharding）

1. 当目录条目数超过 `dir_split_threshold`（默认 32,768）时，Worker 将 `ino:<dir_ino>` 与 `dir:<dir_ino>:0` 的状态切为 `SPLITTING(old_N -> new_N)`。
2. 分裂期间客户端进入双查模式：读查 `hash(name) % new_N` 未命中则回退查旧桶；写新项直接落新桶；删除同时清理新旧两桶。
3. Worker 按每批 512 条幂等迁移旧桶条目至新桶，迁完后将 `dir_shard_state` 置为 `STABLE(new_N)`。
4. `Readdir` 并发分页扫描 `0..shard_count-1` 各桶并在客户端归并输出。
