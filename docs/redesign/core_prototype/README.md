# AutoAgent Core Prototype 01

基于 `docs/redesign/collaboration/prototype/001-可执行原型任务.md` 实现的极简、单进程内存版 Graph Runtime 原型。

核心目标：用最少的代码和依赖（仅依赖 Python 3.11+ 标准库、`pydantic>=2`、`pytest`），验证重设计后的单 `Operator` 模型、单 `input_mapping` / `output_binding`、统一 Unit（Single / Map / Stream / Retry / Timeout / Fencing）、动态 `ExecutableResolver`、结构化单入口循环、条件汇聚（Conditional Join）、外部资源隔离，以及可替换的 `CommitStore` 原子提交边界。

## 目录结构

```text
docs/redesign/core_prototype/
├── core/
│   ├── __init__.py       # 公共 API 导出
│   ├── values.py         # FrozenMap / FrozenTuple / freeze / thaw（O(1) 顶层浅拷贝共享）
│   ├── contracts.py      # ValueContract (Pydantic v2 TypeAdapter) 与 OperatorContract
│   ├── resources.py      # ContextVar 资源隔离（get_resource / current_execution / pure_stage_scope）
│   ├── resolver.py       # 通用 ExecutableResolver / ResolveInfo / AttemptSummary / ExecutableRef
│   ├── models.py         # Workflow / Node / Edge / Operator / Map / Stream / Policy / Ref
│   ├── compiler.py       # 静态编译、契约校验、省略规则、迭代 Tarjan 单入口循环校验
│   ├── state.py          # RuntimeState / OccurrenceState / UnitState / InMemoryCommitStore / 异常体系
│   └── runtime.py        # 调度器、统一 Unit 执行引擎、FencingGate、原子提交与热状态裁剪
├── examples/
│   ├── mock_react.py           # 示例 A：Mock ReAct（Stream + 条件汇聚 + 乱序分支 + Map + Loop）
│   ├── map_stream_resolver.py  # 示例 B：Map + Stream + Retry + 动态解析 + Fencing
│   └── resource_isolation.py   # 示例 C：多 Invocation 并发外部资源隔离 + 幂等键
├── tests/
│   ├── test_compiler_and_contracts.py
│   ├── test_scheduler_and_state.py
│   └── test_execution_and_examples.py
├── benchmarks/
│   ├── run_benchmarks.py # 8 类工作负载基准测试脚本
│   └── results.json      # 实际运行生成的原始性能数据
├── README.md
└── REPORT.md
```

## 安装与运行

依赖仅需 `pydantic>=2` 与 `pytest`：

```bash
pip install "pydantic>=2" pytest
```

在 `docs/redesign/core_prototype/` 目录下执行：

```bash
# 运行 3 个可运行示例
PYTHONPATH=. python3 -m examples.mock_react
PYTHONPATH=. python3 -m examples.map_stream_resolver
PYTHONPATH=. python3 -m examples.resource_isolation

# 运行全部自动化测试
PYTHONPATH=. python3 -m pytest -v tests

# 运行全部 8 组 Benchmark（更新 benchmarks/results.json）
PYTHONPATH=. python3 benchmarks/run_benchmarks.py
```

## 状态与提交边界示意

```text
P0 (创建 Invocation)
  │
  ▼
[纯 input_mapping（不单独提交）]
  │
  ▼
P1 (按并发窗口授权 Unit Attempt + 生成 attempt_token)
  │
  ├── 执行失败/超时 ──► P5 (记录 failed / unknown / retry_due；重试前重新检查资格并调用 Resolver)
  │                        └── retry_due ──► 等待 backoff（不占并发槽）──► 回到 P1
  │
  └── 执行成功（经 FencingGate 校验）
        ├── 默认模式：P2 (提交 Unit 结果) ──► 所有 Unit 完成 ──► [纯 output_binding & 路由评估] ──► P6 (原子提交上下文+裁剪热状态+推进下游)
        └── 可选优化（replay_safe 单 Unit 节点 merge_p2_p6=True）：直接合并为单次 P2+P6 提交
  │
  ▼
P8 (提交 Invocation 终态 completed / failed)
```

## 已支持与明确不支持的范围

**已支持：**
- 单 `Operator` 模型（0 或 1 个业务入参，1 个业务返回值；外部资源仅通过 `get_resource()` 获取，纯阶段禁止调用）。
- 单 `Node.input_mapping`（声明式 `Ref`/字典列表模板 或 同步纯函数）与严格省略规则；单 `Node.output_binding`（支持 `DELETE`）。
- 统一 Unit 执行：单节点（1 Unit）与 `Map`（N Units，允许空列表，受控 `max_parallelism` 窗口，`backoff` 不占并发槽）。
- `Stream` 每次 Attempt 独立 `StreamReducer` 状态与 `chunk_seq`，`finally` 保证关闭生成器，支持 `retry_after_emit` 开关与 `StreamMeta` 溯源。
- 通用 `ExecutableResolver` 动态解析（含 `previous_attempts`、超时/重试上限、契约兼容校验）与 `attempt_token` Fencing。
- 同步/异步算子超时（同步算子经 `asyncio.to_thread` 并保留 `ContextVar`），非 `replay_safe` 超时归类 `unknown` 且禁止自动重试。
- 顺序、并行扇出、条件汇聚（Conditional Join + 跳过传播 + 死锁检测）、结构化单入口单层循环（迭代 Tarjan 校验 + 迭代上限 + 热状态裁剪）。
- 同 key 并发写冲突拒绝（`ContextConflictError`），不同 key 并发写合并；`CommitStore` 故障注入保护。

**明确不支持（刻意排除在 Prototype 01 之外）：**
- 持久化 SQL 存储、跨进程 Checkpoint/Resume、Fork、Suspend/Continuation。
- 多 Invocation 编排 API（`Spawn` / `Signal` / `Cancel`）、`Progress` 推送 API、Capability Registry、V2 兼容层。
- 多入口不可约环（Irreducible Cycle）与嵌套/交叉循环（编译期直接报错拒绝）。
