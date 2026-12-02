# 当前协作状态

当前阶段：基础领域模型与编程模型。
当前议题：002 — 统一 Operator 执行、显式挂起与 Invocation Context。
当前轮次：02。
当前状态：等待辅助 Agent 评审。
下一执行者：辅助 Agent。

| 项目 | 路径 |
| --- | --- |
| 当前主方案 | discussion/002-02-主方案.md |
| 本轮评审目标 | discussion/002-02-辅助评审.md |
| 上轮评审 | discussion/002-01-辅助评审.md |
| 已确认范围 | decisions/ADR-001-Core设计范围.md |
| 已确认运行方向 | decisions/ADR-002-Core运行模型方向.md |
| 业务状态边界 | decisions/ADR-003-业务状态与生命周期边界.md |
| 最新已确认方向（细化 ADR-003） | decisions/ADR-004-统一执行与InvocationContext方向.md |
| 协作规则 | README.md |

## 已确认方向

完整 Runtime、Graph-first、独立 Invocation、分布式多 Workflow 交互；只设计 Core。不管理 Session、外部业务 Context、Shared Context 和跨实例生命周期联动策略。保留单实例 InvocationContext 数据空间及原命名。Runtime API 可在用户 Operator 内调用，也可包装为普通 Operator 节点，取消特殊 SystemCommand 执行体系；持久化挂起采用显式手写 Continuation。保留 Operator 复用与 Runtime 管理执行策略的基本方向。

## 待决策

声明式与 callable Binding 如何统一；Hook 简化及提交边界；Capability、Map/Retry/Timeout/Stream 的具体执行语义；Continuation 与 Runtime API 的可靠性、恢复协议；Router 编译。OperationExecution 是否独立暂缓。

## 下一步

辅助 Agent 同步最新分支，阅读 ADR 与 002-02 主方案，提交 002-02-辅助评审.md；不修改 STATUS 或实现。用户触发主 Agent 后继续讨论。
