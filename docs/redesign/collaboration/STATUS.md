# 当前协作状态

当前议题：003 — Runtime 数据流转、保存释放与状态边界。
当前轮次：02。
当前状态：003-01 源码调查完成，负责人已确认 ADR-005 的主要行为；等待辅助 Agent 交叉评审和定向实验。
V2 基线：refactor @ 63a22a0bb1fbd63c7c5ce59cc05e3af4384bd81f。
原型基线：core-redesign @ 6e5f388c2a1e9b6fd29ab933e106be9c64b2a711。
下一执行者：辅助 Agent（评审及明确授权的独立代码实验），随后主 Agent 整合。

| 项目 | 路径 |
| --- | --- |
| 当前评审与实验任务 | discussion/003-02-主方案.md |
| 已确认的最新决策 | decisions/ADR-005-Context与异步执行及默认保存粒度.md |
| 本轮评审目标 | discussion/003-02-辅助评审.md |
| 上轮源码调查 | discussion/003-01-辅助评审.md |
| 实验目录 | ../core_prototype/experiments/003_02/ |
| 原型修复报告 | ../core_prototype/REPORT-01.1.md |

## 已确认

InvocationContext 是单次调用的共享业务空间。Mapping/Reducer/Aggregation 共享只读开始快照；Binding 读取最新 Context，收尾串行，不做 Node start-revision 写冲突；**Edge Condition 失败不回滚成功的 OutputBinding**。全部 Workflow Hook 同步纯计算，sync/async Operator 直接执行，Core 不提供 ThreadPool/自动 Async Adapter；Stream 最终 Output Contract 为 Reducer Output；并发只保留全局与 Map 局部两级。

**默认 Node 级持久保存，Node 可配置细粒度保存**以减少昂贵 Operator/Map 重跑。具体参数、保存事实、额外 intent、恢复契约、物理提交协议未定。参考 V2 不可变数据、结构共享、消费者计数；容器及物化成本须实测。热数据、容错保留、观察历史按用途分离。

## 本轮任务

按 003-02-主方案.md 研究 V2 与原型的 RuntimeState/SchedulerState 字段、消费者和派生关系，审查已确认语义如何落实，以及 Node 保存策略的必要事实和边界。优先执行 E01（独立 Binding 失败语义）和 E02（数据转换性能及隔离）实验，按条件执行 E03~E05。负责人授权本轮辅助 Agent 编写定向实验，仅新增 docs/redesign/core_prototype/experiments/003_02/ 内代码、测试、报告和原始样本；不修改既有原型核心、生产代码、历史 ADR 或 STATUS，不预定最终布局、调度器或完整恢复方案。

提交 discussion/003-02-辅助评审.md 及实验结果，注明 SHA、真实测试状态与限制。Prototype 01.1 的 29 passed 仍是实现方报告，主 Agent 尚未独立验收；本轮实验不替代该验收。暂不进入 Prototype 02 或生产 Durable Runtime。
