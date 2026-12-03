# Core Prototype 01 验证与基准报告

## 1. 实现摘要

本原型按照 `docs/redesign/collaboration/prototype/001-可执行原型任务.md` 完成了单进程内存版 Graph Runtime，仅依赖 `pydantic`（v2）与 `pytest`，未修改任何现有生产 `autoagent/`、根 `tests/` 或历史设计文档。

- **核心模块**（`docs/redesign/core_prototype/core/`）：`values.py`、`contracts.py`、`resources.py`、`resolver.py`、`models.py`、`compiler.py`、`state.py`、`runtime.py`。
- **3 个可运行示例**（`examples/`）：`mock_react.py`、`map_stream_resolver.py`、`resource_isolation.py`。
- **自动化测试**（`tests/`）：3 个测试文件共 17 组用例，覆盖编译校验、契约检查、映射省略与等价性、不可变性、条件汇聚与乱序、循环裁剪、上下文并发冲突、提交故障注入（含 P2 成功但 P6 失败不重跑算子）、P2 vs P2+P6、超时/重试/Fencing/流关闭与外部资源隔离。
- **性能基准**（`benchmarks/`）：覆盖全部 8 类工作负载，原始数据保存在 `benchmarks/results.json`。

## 2. 测试命令与实测结果

**运行环境**：Python `3.11.2`，`pydantic 2.14.4`，`pytest 9.2.0`，`Linux-6.12.105+-x86_64-with-glibc2.36`（2 vCPU）。

```bash
# 1. 运行 3 个示例（均以 exit code 0 通过）
PYTHONPATH="$HOME/.proto_pkgs:." python3 -m examples.mock_react
PYTHONPATH="$HOME/.proto_pkgs:." python3 -m examples.map_stream_resolver
PYTHONPATH="$HOME/.proto_pkgs:." python3 -m examples.resource_isolation

# 2. 运行全部自动化测试
PYTHONPATH="$HOME/.proto_pkgs:." python3 -m pytest -v tests
```

- **自动化测试结果**：**17 passed, 0 failed**（耗时 `0.58s`）。
- **示例验证结果**：
  - 示例 A（`mock_react`）：完成 3 轮工具调用（仅 A、仅 B、A+B 乱序且 B 先于 A 完成、`CompleteRound` 等齐后汇聚）并在第 4 轮无工具调用时进入 `finish`，共 43 次原子提交。
  - 示例 B（`map_stream_resolver`）：A/C 仅在 V1 调用 1 次；B 在 V1 输出部分 chunk 后超时，通过 `previous_attempts` 动态切到 V2 从头完成；所有生成器（含超时的 `v1:B`）全部在 `finally` 中关闭；注入过期 V1 `attempt_token` 的延迟 chunk 与延迟结果均被 `FencingGate` 拒绝（`False`）。
  - 示例 C（`resource_isolation`）：`inv-alice` 与 `inv-bob` 并发运行零串扰，共享连接池复用正常，Unit 0 失败重试时使用稳定幂等键去重（Alice 4 次写尝试落 3 个唯一键，Bob 3 次写尝试落 2 个唯一键），退出后作用域自动清理。

## 3. Benchmark 原始数据摘要

原始数据路径：`docs/redesign/core_prototype/benchmarks/results.json`
运行命令：`PYTHONPATH="$HOME/.proto_pkgs:." python3 benchmarks/run_benchmarks.py`
配置：`trace_mode="off"`，`record_commits=False`，预热 1 次，重复 3～5 次。

| Benchmark | Warmup / Repeats | Units/Run | Commits/Run | Median Wall (ms) | P95 Wall (ms) | Median CPU (ms) | Throughput (units/s) | Peak tracemalloc (MB) | Max RSS (MB) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `1_simple_10k_nodes_default_p2` | 1 / 3 | 10,000 | 30,002 | 2721.54 | 3142.35 | 2719.63 | 3,674.4 | 0.654 | 64.65 |
| `2_map_100_p32` | 1 / 5 | 100 | 203 | 12.86 | 15.27 | 12.86 | 7,777.6 | 0.097 | 64.65 |
| `2_map_1000_p32` | 1 / 5 | 1,000 | 2,003 | 127.11 | 148.35 | 126.82 | 7,867.5 | 0.397 | 64.65 |
| `2_map_10000_p32` | 1 / 3 | 10,000 | 20,003 | 2072.86 | 2322.09 | 2069.89 | 4,824.3 | 3.387 | 64.65 |
| `3_large_context_1mb_50steps` | 1 / 5 | 50 | 152 | 15.45 | 17.64 | 15.44 | 3,237.2 | 0.032 | 64.65 |
| `3_large_context_10mb_50steps` | 1 / 5 | 50 | 152 | 15.28 | 19.00 | 15.27 | 3,273.3 | 0.032 | 64.65 |
| `3_large_context_50mb_50steps` | 1 / 5 | 50 | 152 | 15.21 | 17.28 | 15.19 | 3,287.7 | 0.032 | 95.53 |
| `4a_loop_1k_fixed_state` | 1 / 3 | 1,000 | 3,005 | 305.09 | 347.30 | 304.97 | 3,277.7 | 0.032 | 95.53 |
| `4b_loop_1k_growing_history` | 1 / 3 | 1,000 | 3,005 | 457.28 | 470.88 | 456.90 | 2,186.8 | 0.087 | 95.53 |
| `5_map_100_single_item_retry` | 1 / 5 | 100 | 205 | 14.29 | 16.29 | 14.29 | 6,995.8 | 0.093 | 95.53 |
| `6_stream_50x_retry_isolation` | 1 / 5 | 50 | 350 | 84.91 | 95.35 | 84.90 | 588.9 | 0.143 | 95.53 |
| `7_concurrent_20_invocations_x10` | 1 / 5 | 200 | 460 | 33.37 | 38.65 | 33.37 | 5,993.7 | 0.696 | 95.53 |
| `8a_chain_1k_independent_p2` | 1 / 5 | 1,000 | 3,002 | 273.36 | 308.90 | 273.23 | 3,658.2 | 0.067 | 95.53 |
| `8b_chain_1k_merged_p2_p6` | 1 / 5 | 1,000 | 2,002 | 224.14 | 252.31 | 224.11 | 4,461.5 | 0.067 | 95.53 |

### 关键观察
1. **大 Context O(1) 零深拷贝**：Context 负载从 1 MB 增大到 50 MB，50 步耗时几乎完全持平（`15.45ms` / `15.28ms` / `15.21ms`），峰值新增分配恒为 `0.032 MB`，验证了不可变 `FrozenMap` 顶层浅拷贝共享策略。
2. **热状态裁剪有效**：1,000 轮固定状态循环峰值内存仅 `0.032 MB`；增长型业务历史循环为 `0.087 MB`，明确区分了业务数据增长与框架热状态开销。
3. **P2 独立提交 vs P2+P6 合并提交**：1,000 节点链上，开启 `merge_p2_p6=True` 将提交次数从 `3,002` 降至 `2,002`（`-33.3%`），中位耗时从 `273.36ms` 降至 `224.14ms`（吞吐提升 `+22.0%`）。
4. **已发现的大规模 Map 瓶颈**：`Map` 从 1,000 项（`7,867.5 units/s`）增至 10,000 项（`4,824.3 units/s`）时吞吐下降，原因是每个 Unit 的 `P1`/`P2` 提交都会浅拷贝一次包含当前所有已启动 Unit 的 `OccurrenceState.units` 字典（约 O(N) 拷贝，20,000 次提交累计呈二次趋势）。这正是原型压测暴露出的真实热点，后续生产化可改为“仅在 `active_units` 保留进行中 Unit，已完成结果落到按索引分片或单独结果表”。

## 4. 与任务文档的差异说明

1. **分支与目录位置（用户明确指令覆盖）**：任务文档原建议新建 `core-prototype-01` 分支并放在 `experiments/core_prototype/`；经用户明确指示，直接在当前 `core-redesign` 分支的 `docs/redesign/core_prototype/` 目录下交付。
2. **未额外封装 `pyproject.toml`**：遵循用户“极简、只依赖 `pydantic` 和 `pytest`”的要求，直接作为独立 Python 包目录交付，不修改仓库根 `pyproject.toml`。

## 5. 尚未解决的问题与风险

1. **大 Map（10k+）单 Occurrence 内 `units` 映射浅拷贝开销**：如 Benchmark #2 所示，10,000 项时 `OccurrenceState.units.with_updates` 的 O(N) 字典拷贝拉低了吞吐；后续若接入持久层或支持 10k+ 级 Map，建议将 Unit 状态按行独立存储或在内存中拆分 `active_units` 与 `completed_results`。
2. **同步算子超时取消的线程边界**：Python 线程无法被强制中断，同步阻塞算子超时后 `asyncio.wait_for` 会立即返回超时并触发 `FencingGate` 拦截其延迟返回值，但后台线程本身仍会运行到自然结束（这是 CPython 线程模型固有约束）。
3. **P2 成功后 P6 失败的自动续跑恢复**：当前原型已验证 `P2` 成功后 `P6` 失败不会重跑算子且已提交的 `P2` 结果保留在 `CommitStore` 中，但因为不包含 Checkpoint/Resume 机制，尚未实现“从已提交 `P2` 状态恢复并重试 `P6` Finalize”的恢复入口。
4. **嵌套循环与多入口环**：当前编译期明确拒绝，若未来业务需要嵌套循环（例如外层 ReAct 套内层重试子图），需在 `LoopIR` 中引入父子 scope 栈。
