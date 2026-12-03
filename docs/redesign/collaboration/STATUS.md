# 当前协作状态

当前阶段：Phase 1 — In-Memory Workflow Runtime（全新实现）。
当前状态：负责人已确认阶段范围，等待辅助 Agent 实现与测试；003-02 评审与定向实验已提交。
V2 固定基线：refactor @ 63a22a0bb1fbd63c7c5ce59cc05e3af4384bd81f。
旧原型/实验参考：core-redesign @ 4027d87d4748c3312526c4ee3931e01440f543ef。
下一执行者：辅助 Agent（实现 Phase 1），随后主 Agent 审查代码和测试结果。

| 项目 | 路径 |
| --- | --- |
| 当前实现任务（优先依据） | design/001-Phase1-In-Memory-Runtime.md |
| 最新阶段决策 | decisions/ADR-006-Phase1纯内存执行范围.md |
| 保留的执行语义 | decisions/ADR-005-Context与异步执行及默认保存粒度.md |
| 上轮评审（已提交） | discussion/003-02-辅助评审.md |
| 上轮定向实验（参考） | ../core_prototype/experiments/003_02/ |
| 新实现目录（待创建） | ../core_phase1/ |
| 实现报告（待创建） | ../core_phase1/REPORT.md |

## 最新已确认要求

从头实现独立纯内存 Core；只实现最基础 Workflow/Node/Edge/Operator/Contract/Hook、Compiler/IR、V2 Graph Scheduler（Join/Loop/Route/Entry/Exit）、Single/Map/Stream、Aggregation、Timeout、Retry。每个 Invocation 一个 RuntimeState，Scheduler 与 Executor 共同使用；一个 Runtime.run 执行入口；标准 logging 即可。

**去掉失败 Edge 与 Error Input、Dynamic Resolver、语法糖、外部资源设施、Runtime 全局并发限制**；只保留 Map 局部并发。所有 Hook 同步纯计算，sync/async Operator/Stream 直接执行，无 ThreadPool。开始快照、latest Binding、Condition 失败不回滚 Binding 继续有效。V2 图语义尽量直接移植，修复 Bug，不重做已成熟规则；多入口每次择一、多出口按 V2 返回。通过普通 async Operator + Loop 可长驻等待（仍遵守结构出口约束）。所有无实际消费者的数据、执行记录、调度身份与索引立即释放 Runtime 引用，重点验证极端规模与长循环不积累历史。

当前不考虑持久化、CommitStore、P0~P8、Checkpoint、Recovery、Fork、Spawn/Suspend/Signal、分布式等；进程终止直接丢失运行状态。ADR-005 的未来保存方向暂缓，不为此添加占位结构。

## 实现任务及授权

同步最新 core-redesign，阅读 ADR-006、design/001-Phase1-In-Memory-Runtime.md（commit 80c155ec07dbaeadc5dc6407f924edadb4591f20）。在新独立目录 docs/redesign/core_phase1/ 实现 Core、测试、示例、性能测试与 README/REPORT。可直接迁移 V2 图分析/调度算法及适用回归测试；不依赖旧原型运行，不修改旧原型、生产 autoagent/、Host、历史 ADR 或 STATUS。目录和关键 API 为建议的实施基线，内部可简化；实质语义变化或限制在报告中明确，不擅自扩展范围。

上轮 E01/E02/E04/E05 报告 4 passed；E03 未执行，主 Agent 已静态审阅报告与主要代码、未独立复跑。旧 Prototype 01.1 的 29 passed 未独立验收。本阶段必须提交完整 Workflow 功能回归和实际生命周期/极端性能测试，注明真实运行规模及限制。主 Agent 后续审查新实现，不把旧实验当本阶段验收。
