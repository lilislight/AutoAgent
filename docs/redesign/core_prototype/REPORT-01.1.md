# Core Prototype 01.1 — 分层修复与回归验收报告

- **对应任务**：`docs/redesign/collaboration/prototype/002-原型分层审查与修复任务.md`
- **基线版本**：`core-redesign @ 771d48b`（审查提交 `be22bbc`）
- **改动范围**：仅限 `docs/redesign/core_prototype/`（未修改现有生产 `autoagent/`、根 `tests/`、历史 `ADR-*`、`STATUS.md` 或 `001`/`002` 任务文档；保留 01 基准数据 `benchmarks/results.json`）。

---

## 一、A 类问题逐项修复与验证结果

所有 A 类问题（A01–A06）均已完成最小定向修复，并新增 12 组回归测试（`tests/test_prototype_01_1_regressions.py`），原 17 组测试与 3 个示例全部通过（无破坏性 API 变更）。

| 编号 | 修复内容 | 涉及文件 | 回归测试覆盖 |
|---|---|---|---|
| **A01** 固定 Input 与只读业务数据 | 新增 `FrozenModel` 深层冻结 Pydantic `BaseModel`（含 `ConfigDict(frozen=True)` 模型内的嵌套 `list`/`dict`），支持纯 hook 属性访问与 `model_dump()`；`FrozenMap._data` 改为 `MappingProxyType`；`input_mapping` 校验后立即冻结为不可变 canonical value，供 `ResolveInfo.unit_input`、`Map.aggregate(inputs=...)` 只读共享；每次 Attempt 通过 `ValueContract.validate()` 物化独立外部对象，避免 Attempt 1 修改污染重试；已发布 `stream_chunk` 先冻结再入 `TraceEvent`/回调。 | `core/values.py`<br>`core/contracts.py`<br>`core/runtime.py` | `test_a01_deeply_readonly_pydantic_models_in_pure_hooks`<br>`test_a01_dict_mutation_on_attempt1_does_not_pollute_retry_or_resolver_or_map`<br>`test_a01_published_stream_chunk_immutable` |
| **A02** Contract 真实反映可执行签名 | `parse_operator_contract` 不再因显式 `Operator.contract` 提前 return：始终校验 handler 的真实 arity（0/1）、拒绝 `*args`/`**kwargs` 与 `keyword-only` 参数、校验流式生成器形态，并校验真实签名与显式声明的兼容性；`_safe_type_hints` 在注解无法解析时直接报 `CompileError`（不再静默落回 `DynamicDurable`；无注解普通函数/lambda 仍按原型简写策略默认 `DynamicDurable`）；校验带返回注解的 `input_mapping` 是否兼容目标 `selected_input_contract`；同时修复了 `ValueContract.is_compatible_with` 中 `get_args` 误将 `list[T]` 当作 `Union` 导致 `int` 匹配 `list[int]` 的真实缺陷。 | `core/compiler.py`<br>`core/contracts.py`<br>`core/runtime.py` | `test_a02_explicit_contract_cannot_bypass_signature_and_unresolvable_annotations_fail` |
| **A03** 动态 Resolver 非阻塞与有界超时 | `resolver.observe()` 移至 `P2`/`P5` 提交**之后**，仅对 `ExecutableRef` 节点触发，改由受追踪的异步后台任务（带 `resolver_timeout_seconds` 超时与 Invocation 退出清理）执行，永不阻塞主提交或重试；同步 `resolver.resolve()` 通过 `asyncio.to_thread` + `asyncio.wait_for` 施加真实超时约束。 | `core/runtime.py` | `test_a03_hanging_or_crashing_observe_never_blocks_commit_or_retry`<br>`test_a03_blocking_sync_resolver_respects_timeout` |
| **A04** Retry / Timeout / Stream / Fencing 统一执行语义 | 将 `P2` 提交移出业务执行 `try/except`，`CommitFailedError` 不再被 `RetryPolicy` 误捕重跑算子也不伪造 `P5`；Fencing gate 仅在 `P1` ACK **之后**激活，任何失败/超时/取消发生时**立即**吊销（在 `P5`/backoff/下次 `resolve` 之前即拦截旧 token）；引入内部 `_RuntimeDeadlineExceeded` 严格区分运行时超时与业务自发 `TimeoutError`（修复无 `TimeoutPolicy` 时访问 `nir.timeout.seconds` 的 `AttributeError`）；异步超时改用 `asyncio.wait` + 显式 cancel + 50ms 退出宽限，防止吞掉 `CancelledError` 的协程晚返回误判成功；示例 B 增加执行中（V2 运行期间）的 Fencing 拦截验证。 | `core/runtime.py`<br>`examples/map_stream_resolver.py` | `test_a04_p2_commit_failure_does_not_retry_business_operator`<br>`test_a04_fencing_revoked_immediately_on_timeout_and_p1_fail_never_authorizes`<br>`test_a04_business_timeout_error_vs_runtime_deadline_and_swallowed_cancel` |
| **A05** 外部资源与实际执行生命周期 | 引入可吊销的 `_ActiveAttemptScope`：Attempt 结束或超时后立即 `revoke()`，子 `asyncio.Task` 或超时线程即使继承了 `ContextVar` 再调用 `get_resource()`/`current_execution()` 也会立即抛出 `ResourceError`；异步生成器 `aclose()` 在 `attempt_scope` 内执行清理后再吊销；同步生成器 + `TimeoutPolicy` 因 CPython 线程无法安全 `close()` 运行中的生成器，在编译期与动态解析期明确拒绝；`Runtime.run()` 被外部取消时清理全部运行中任务与 observe 任务，不再产生新调度或提交。 | `core/resources.py`<br>`core/compiler.py`<br>`core/runtime.py` | `test_a05_leaked_child_task_cannot_access_resource_after_attempt_ends`<br>`test_a05_async_gen_cleanup_in_scope_and_sync_gen_timeout_rejected_and_external_cancel` |
| **A06** Map 策略与纯阶段校验 | `Map` 统一为单一明确的 `fail_fast=True` 策略（`fail_fast=False` 在构造期明确拒绝），首个 Unit 终态失败时立即取消运行中的兄弟 worker 并清理待触发 backoff 定时器；`max_parallelism` 明确为活跃 Attempt 上限（backoff 不占并发槽）；纯阶段校验扩展至异步可调用对象（`__call__` 为 async）与 `StreamReducer` 方法，运行时兜底拦截返回 awaitable 并关闭协程；编译期拒绝 `input_mapping` 引用 `Result` 与 `output_binding` 引用 `Incoming`。 | `core/models.py`<br>`core/compiler.py`<br>`core/runtime.py` | `test_a06_map_fail_fast_cancels_siblings_and_rejects_bad_hooks_and_refs` |

---

## 二、B 类底层问题保留现状（未擅自定稿）

严格遵循任务要求，本轮**未**对以下 B 类底层架构做擅自设计或大规模重构，留待主 Agent 与负责人共同讨论后再进入 Prototype 02：

- **B01（`RuntimeState` 与 `SchedulerState` 边界）**：`_edge_decisions`、`_node_handled`、`_loop_iter`、`_ready_queue` 仍保留在 `_InvocationRunner` 中；`P0`/`P1`/`P5` 尚未持久化完整输入与重试调度元数据；仅修复了 A04 要求的局部提交异常隔离。
- **B02（图激活 / 循环 / 多出口终态语义）**：继续保留原型期单入口单层循环（迭代 Tarjan 校验）与现有 Mock ReAct 语义，未引入嵌套循环栈或新调度器模型。
- **B03（大 Map `units` 字典浅拷贝与顶层冻结拷贝）**：保留 `FrozenMap` 顶层浅拷贝实现，未引入复杂持久化数据结构，留待与状态分区/存储粒度联合设计。
- **B04（持久层 / 恢复 / 分布式协议）**：保留内存 `CommitStore`、默认独立 `P2` 与显式 `merge_p2_p6=True` 实验开关，不宣称已验证 durable recovery。
- **B05（`runtime.py` 模块拆分与 Trace 发布协议）**：未做跨文件重构或新增 Manager 层；仅保证未提交结果不会以已提交状态对外发布。

---

## 三、C 类已验证范式保留确认

C01–C10 全部原样保留：单 `input_mapping → Operator → output_binding`、单业务参数 + `get_resource()`/`current_execution()`、Single/Map 共用 `_execute_unit_attempt`、通用 `ExecutableRef` + `previous_attempts`、契约分层、按 Attempt 隔离的 `StreamReducer`、Graph-first 的 Mock ReAct、可替换 `CommitStore` 与外部幂等键范式。

---

## 四、测试与 Benchmark 实测结果（Section D）

### 4.1 自动化测试与示例

**环境**：Python `3.11.2`、`pydantic 2.14.4`、`pytest 9.2.0`、`Linux-6.12.105+-x86_64-with-glibc2.36`（2 vCPU）。

```bash
# 全部测试（原 17 组 + 新增 12 组 A01–A06 回归测试）
PYTHONPATH="$HOME/.proto_pkgs:." python3 -m pytest -v tests
# 结果：29 passed, 0 failed (1.17s)

# 3 个示例独立运行（全部 exit code 0）
PYTHONPATH="$HOME/.proto_pkgs:." python3 -m examples.mock_react
PYTHONPATH="$HOME/.proto_pkgs:." python3 -m examples.map_stream_resolver
PYTHONPATH="$HOME/.proto_pkgs:." python3 -m examples.resource_isolation
```

### 4.2 Prototype 01.1 Benchmark 结果

- **01 基线数据（原样保留）**：`docs/redesign/core_prototype/benchmarks/results.json`
- **01.1 新增数据（含逐次原始样本）**：`docs/redesign/core_prototype/benchmarks/results-01.1.json`
- **运行命令**：`PYTHONPATH="$HOME/.proto_pkgs:." python3 benchmarks/run_benchmarks_01_1.py`
- **口径说明**：`trace_mode="off"`、`record_commits=False`；除 `d1a` 外均不含编译与数据构造耗时；`p95` 为 5～7 次样本线性插值，原始样本见 JSON `samples` 字段；`process_max_rss_mb_cumulative` 为进程累计峰值，单次堆分配峰值看 `max_peak_tracemalloc_mb`；本轮未做与 V2 的跨版本对比（待 B 类状态/提交模型定稿后再做公平对照）。

| Benchmark | Repeats | Units/Run | Commits | Median Wall (ms) | P95 Wall (ms) | Median CPU (ms) | Throughput (units/s) | Max Peak tracemalloc (MB) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| `d1a_rich_ctx_initial_freeze_only` | 5 | 1 | 0 | 33.83 | 35.09 | 33.81 | 29.6 | 0.7943 |
| `d1b_rich_ctx_50steps_small_update` | 7 | 50 | 152 | 17.52 | 19.82 | 17.52 | 2,853.1 | 0.0360 |
| `d1c_rich_ctx_50steps_frozen_model_read` | 7 | 50 | 152 | 18.05 | 19.85 | 18.04 | 2,770.4 | 0.0358 |
| `d2a_chain_1k_independent_p2` | 7 | 1,000 | 3,002 | 306.75 | 337.10 | 306.66 | 3,260.0 | 0.0677 |
| `d2b_chain_1k_merged_p2_p6` | 7 | 1,000 | 2,002 | 254.46 | 283.24 | 254.37 | 3,929.8 | 0.0675 |
| `d3_map_1000_dict_isolated_p32` | 5 | 1,000 | 2,003 | 205.28 | 229.03 | 205.11 | 4,871.3 | 1.1008 |
| `d4_loop_1k_fixed_state` | 5 | 1,000 | 3,005 | 342.17 | 387.16 | 342.10 | 2,922.5 | 0.0329 |

### 4.3 性能变化如实说明

1. **复杂 Context（嵌套 dict/list + 500 个 Pydantic 模型 + 50 个顶层 key）**：一次性冻结耗时 `33.83ms`（`0.7943 MB`），而后续 50 步小字段读写或 `FrozenModel` 字段读取仅耗时 `17.52ms` / `18.05ms`、峰值新增分配仅 `0.036 MB`，证实修复 A01 后仍未发生全量 Context deepcopy。
2. **与 01 基线对比**：1,000 节点空操作链从 01 的 `273.36ms`（独立 P2）/ `224.14ms`（合并 P2+P6）变为 01.1 的 `306.75ms` / `254.46ms`（约 +12%），主要来自 A01 的边界深层冻结隔离校验与 A05 的可吊销 `_ActiveAttemptScope` 生命周期检查；内存分配峰值保持持平（`0.067 MB`）。

---

## 五、已知限制

1. **Python 线程与外部副作用边界**：同步阻塞算子超时后 `FencingGate` 与 `_ActiveAttemptScope` 会立即生效（拒绝延迟结果并禁止其继续通过 `get_resource()` 取资源），但 CPython 无法强杀已在运行的后台线程，也无法撤销算子在超时前已拿到的外部对象引用或已发出的外部写副作用。
2. **B 类模型待定项**：本报告中的 `CommitStore` 与 `RuntimeState` 仍为单进程内存实验边界，不代表完整的持久化恢复协议。
