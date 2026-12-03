# 当前协作状态

当前阶段：基础领域模型与执行协议交叉设计。
当前议题：002 — 数据流、外部 Context、RuntimeState 与持久化提交协议。
当前轮次：03。
当前状态：等待辅助 Agent 评审。
下一执行者：辅助 Agent。

| 项目 | 路径 |
| --- | --- |
| 当前主方案 | discussion/002-03-主方案.md |
| 本轮评审目标 | discussion/002-03-辅助评审.md |
| 上轮评审 | discussion/002-02-辅助评审.md |
| 已确认范围 | decisions/ADR-001-Core设计范围.md |
| 已确认运行方向 | decisions/ADR-002-Core运行模型方向.md |
| 业务状态边界 | decisions/ADR-003-业务状态与生命周期边界.md |
| 最新已确认方向 | decisions/ADR-004-统一执行与InvocationContext方向.md |
| 协作规则 | README.md |

## 用户已明确方向

完整 Runtime、Graph-first、独立 Invocation、分布式多 Workflow 交互；只设计 Core，不预设外部模块职责。保留 InvocationContext 原命名，Runtime API 可在用户 Operator 内调用或封装为普通节点，持久挂起采用手写 Continuation。不管理 Session、外部业务 Context、Shared Context 或跨实例生命周期联动策略。用户本轮明确：移出 Core 的 SessionContext 等外部数据仍须在实际执行中可读可写，不能因取消所有权就取消访问能力。

## 本轮待评审

详细设计数据所有权、外部 Context 注入与访问、固定快照、Binding 快路径、热状态结构、Prepare/Execute/Finalize、P0-P8 语义提交边界、可靠 API、Continuation、恢复/Fork、Trace 与持久化分离及 benchmark。所有具体机制和提交次数均为候选，尚未批准；无性能实测。OperationExecution 独立实体仍暂缓。

## 下一步

辅助 Agent 同步最新分支、阅读 ADR 和 002-03 主方案，独立核查 V2 源码并提交 002-03-辅助评审.md。重点挑战数据流与外部 Context 访问、持久化失败窗口、状态结构和性能方案。不要修改 STATUS、ADR 或实现代码。用户触发主 Agent 后继续讨论。
