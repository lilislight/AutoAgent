# 议题 003-02 定向机制与性能实验

本目录包含面向 `docs/redesign/collaboration/discussion/003-02-主方案.md` 与 `ADR-005` 的独立定向实验，**未修改**任何既有原型核心（`core/`）、原型测试、历史基准数据（`benchmarks/results*.json`）或生产 `autoagent/` 代码。

## 固定基线与运行环境

- **V2 基线 SHA**：`63a22a0bb1fbd63c7c5ce59cc05e3af4384bd81f`
- **Prototype 01.1 SHA**：`6e5f388c2a1e9b6fd29ab933e106be9c64b2a711`
- **ADR-005 SHA**：`f0c4bf76868a89e363465fbba494ac2d8f5d0293`
- **环境**：Python `3.11.2`、`pydantic 2.14.4`、`pytest 9.2.0`、`Linux-6.12.105+-x86_64-with-glibc2.36`（2 vCPU）

## 文件清单

- `exp_e01_binding_semantics.py`：**E01** — Prototype 01.1 现状反例 vs ADR-005 独立 Binding/Condition 失败语义、并行同 key 串行累加与延迟/失败 ACK 机制实验。
- `exp_e02_data_conversion.py`：**E02** — 真实 V2 `ValueContract` vs Prototype 01.1 vs 候选 owned-immutable+direct-materialization 的同契约（`TypedDict`、嵌套 `BaseModel`、自定义 validator/serializer `BaseModel`）微基准与重试隔离校验，以及复杂大 Context 小字段更新与只读快照共享测试。
- `exp_e04_async_native_capacity.py`：**E04** — inline sync / `async await` / `asyncio.to_thread` 短任务调度开销、两级并发容量（global=4, local=3）与嵌套等待容量死锁反例。
- `exp_e05_save_granularity.py`：**E05** — 200 项 Map（每项 ~1KB）在内存与真实 SQLite WAL `COMMIT` 下 `node_only` vs `opt_in_unit` 的提交数、写入字节、耗时与 150/200 中断复用对照。
- `test_experiments_003_02.py`：统一执行器与 `pytest` 断言套件（4 passed）。
- `results.json`：全部实验的完整原始样本与环境元数据。

> 说明：优先级 B 中的 **E03（完整多拓扑引用峰值追踪）** 本轮未单独脚本化，已在 `003-02-辅助评审.md` 中基于 V2 源码与 E02/E05 数据给出边界分析与后续验证项。

## 复现命令（在仓库根目录执行）

```bash
# 1. 运行全部实验并生成 results.json
PYTHONPATH="$HOME/.proto_pkgs:.:docs/redesign/core_prototype:docs/redesign/core_prototype/experiments/003_02" \
  python3 docs/redesign/core_prototype/experiments/003_02/test_experiments_003_02.py

# 2. 运行 pytest 断言验证（4 passed）
PYTHONPATH="$HOME/.proto_pkgs:.:docs/redesign/core_prototype:docs/redesign/core_prototype/experiments/003_02" \
  python3 -m pytest -v docs/redesign/core_prototype/experiments/003_02/test_experiments_003_02.py
```

## 关键实测摘要（原始样本见 `results.json`）

- **测试结果**：`4 passed, 0 failed`（含 E01 基线反例与候选语义、E02 隔离与自定义 validator/serializer、E04 两级容量与死锁反例、E05 崩溃复用）。
- **E02（2 attempts/item，500 项，7 轮中位数，不含构造编译）**：
  - `TypedDict`：V2 `282.11 µs/item` vs Prototype 01.1 `251.14 µs/item` vs Candidate `178.79 µs/item`（Candidate 比 V2 快约 37%）。
  - `Pydantic nested BaseModel`：V2 `278.43 µs/item` vs Prototype 01.1 **`113.34 µs/item`** vs Candidate `120.70 µs/item`（Prototype 01.1 比 V2 快 2.46×；且 Pydantic v2 Rust `model_validate` 略快于 Python 侧 `model_construct`）。
  - `Pydantic custom validator/serializer`：V2 `211.21 µs/item` vs Prototype 01.1 **`86.85 µs/item`** vs Candidate `91.50 µs/item`（快 2.43×）。
  - 复杂大 Context（50 key + 500 Pydantic 模型 + 嵌套 dict）1,000 次小字段更新 + 只读快照共享：`6.00 µs/次`，峰值 `8.8 KB`。
- **E04（2,000 次短调用中位数）**：`inline_sync` `0.04 µs/call`、`async_await` `0.09 µs/call`、`to_thread_pool` `99.85 µs/call`。
- **E05（200 项 Map × ~1KB，真实 SQLite WAL `COMMIT`）**：`node_only` `1 commit / 2.34 ms / 196 KB`（第 150 项崩溃丢 150 项）；`opt_in_unit` `201 commits / 9.81 ms / 392 KB`（第 150 项崩溃可复用 150 项）。

> 统计限制说明：E02 重复 7 轮、E04 重复 5 轮、E05 单次对照，仅用于机制级量级比较，不宣称可靠 P99，也不直接换算为完整 V2 端到端吞吐。
