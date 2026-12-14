# FFS 测试与验收框架

FFS 参考 [FStore](https://github.com/youyou-myheart/FStore) 与 [vecdb](https://github.com/youyou-myheart/vecdb) 的测试工程实践，建立分层功能回归、受控故障注入、真实 FStore onebox 集群联调以及显式性能门禁四层验收体系。

> **证据边界原则**：单元测试、内存参考后端故障注入、与真实 FStore 进程集群联调属于不同证据级别。内存后端验证用于快速锁定协议状态机和 POSIX 语义不变量，不能替代真实 FStore 网络、fsync 与多节点故障恢复测试。

---

## 1. 分层测试矩阵

| 层级 | CTest 标签 / 入口 | 覆盖范围 | 证据范围 |
| :--- | :--- | :--- | :--- |
| **单元测试** | `unit` | 大端序键编码、目录分桶、4 KiB 对齐零拷贝 `AlignedBufferPool`、PFL 渐进条带、固定 64 MiB 逻辑槽切分、`ExtentMap` 区间合并/Hole 压制、`MetaEngine` P0 核心语义与崩溃自愈 | 纯内存参考后端，确定性、无端口、毫秒级执行 |
| **集成与故障注入** | `integration` | POSIX 边界与类型矩阵（`test_posix_conformance`：255B 文件名、16 层深度防环、>512 分页 `Readdir`、多会话 `unlink-while-open`、跨 64 MiB 槽覆写与打洞）；受控故障注入（`test_fault_injection`：丢回复 `request_id` 幂等、Lease 撤销 fencing、Dentry 写失败孤儿补偿、Create 并发写防 Lost Update）；`ffs selftest` | 受控 `FaultInjectingMetaStore` 代理 + 完整生产 VFS/MetaEngine 代码 |
| **性能验收门禁** | `gate` (`benchmarks/ffs_acceptance_gate.py`) | 多轮（≥3 轮，默认 5 轮）随机顺序压测 `lookup`、`create`、`rename_cross`、`extent_commit`、`extent_scan`、`chunk_io`；支持 `--baseline-bin` 交替 A/B 对比 | 核心引擎开销与吞吐门槛回归，不替代真实集群网络/磁盘 I/O 测量 |
| **真实集群 E2E** | `e2e` (`scripts/fstore-onebox.py`) | 启动真实 **5 FServer + 3 FMeta + 1 FMaster**，建立 `ffs-hot` Space 与 `ffs-meta` Pool，分阶段执行 POSIX 验收、写入后 **SIGKILL 目标 Shard Leader FMeta + SIGKILL 1 台 FServer**、切主后恢复校验与节点重连 GC 校验 | 真实多进程 bRPC、FHA 5 副本共识、PG 路由与主备故障接管 |

---

## 2. 一键运行命令

### 2.1 统一测试入口（`tools/run_tests.py`）

与 FStore `tools/run_tests.py` 保持一致的参数习惯；输出完整日志和 JUnit XML 到 `<build>/test-results/`：

```sh
# 构建并运行全部 unit + integration 测试（自动优先使用 CMake+CTest；无 CMake 时自动切换 C++20 直编）
python3 tools/run_tests.py --build-dir build --suite all

# 分层单独运行
python3 tools/run_tests.py --build-dir build --skip-build --suite unit
python3 tools/run_tests.py --build-dir build --skip-build --suite integration

# 运行显式多轮性能验收门禁（保存 raw.json 与 summary.json，不覆盖历史目录）
python3 tools/run_tests.py --build-dir build --suite gate --gate-rounds 5
```

使用 CMake / CTest 直接过滤运行：

```sh
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release -DBUILD_TESTING=ON
cmake --build build -j
ctest --test-dir build -L unit --output-on-failure
ctest --test-dir build -L integration --output-on-failure
```

### 2.2 独立性能验收门禁（`benchmarks/ffs_acceptance_gate.py`）

参考 FStore `fha_rpc_gate.py`：
- `--output` 必须指向尚不存在的新目录，永久保留每轮日志、`raw.json` 与 `summary.json`；
- 每轮随机打乱负载顺序，避免冷热顺序偏差；
- **验收规则**：全部轮次零错误，且每一项负载的中位数吞吐 ≥ 固定绝对门槛才退出 `0`；绝不隐藏失败轮次或仅挑最佳轮次。

```sh
python3 -B benchmarks/ffs_acceptance_gate.py \
  --bench-bin build/ffs_bench \
  --rounds 5 \
  --output /tmp/ffs-gate-run1

# 交替 A/B 对比旧版本基线：
python3 -B benchmarks/ffs_acceptance_gate.py \
  --bench-bin build/ffs_bench \
  --baseline-bin /path/to/old/ffs_bench \
  --rounds 5 \
  --output /tmp/ffs-gate-ab
```

当前核心引擎默认绝对门槛（4 线程并发，参考内存后端）：

| 负载 | 并发 | 单线程操作数 | 最低中位数吞吐（ops/s） |
| :--- | :---: | :---: | ---: |
| `lookup` | 4 | 4,000 | 50,000 |
| `create` | 4 | 1,000 | 10,000 |
| `rename_cross` | 4 | 500 | 5,000 |
| `extent_commit` | 4 | 1,500 | 20,000 |
| `extent_scan` | 4 | 3,000 | 30,000 |
| `chunk_io` (4 KiB) | 4 | 1,000 | 15,000 |

### 2.3 真实 FStore Onebox 集群 E2E 与故障接管验收

参考 `vecdb/scripts/fstore-onebox.py`，在 Linux 环境下连接真实 FStore 构建产物运行：

```sh
python3 -B scripts/fstore-onebox.py \
  --fstore-source /path/to/FStore \
  --fstore-build  /path/to/FStore/build \
  --ffs-test-bin  build/ffs_e2e_test \
  --output        /tmp/ffs-onebox-run1
```

产物目录中完整保存 `cluster.json`、5 台 FServer / 3 台 FMeta / 1 台 FMaster 日志及各阶段输出（`stage-*.log`），便于事后复盘故障切换细节。

---

## 3. 里程碑验收签核清单

每次合入 `main` 前按以下清单核验：
1. `python3 tools/run_tests.py --suite all` 全绿且零编译警告（`-Wall -Wextra -Werror`）。
2. `python3 tools/run_tests.py --suite gate --gate-rounds 3` 通过且 `summary.json` 中 `passed == true`、`errors == 0`。
3. 涉及元数据协议或 FStore 适配层改动时，在 Linux 环境额外跑通 `scripts/fstore-onebox.py` 真实故障切换与重连验收。
