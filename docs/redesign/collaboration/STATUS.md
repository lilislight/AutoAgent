# 当前协作状态

当前阶段：基础领域模型与编程模型。
当前议题：002 — 节点组合、数据流与逻辑执行身份。
当前轮次：01。
当前状态：等待辅助 Agent 评审。
下一执行者：辅助 Agent。

| 项目 | 路径 |
| --- | --- |
| 当前主方案与框架调研 | discussion/002-01-主方案.md |
| 本轮评审目标 | discussion/002-01-辅助评审.md |
| 上轮评审 | discussion/001-03-辅助评审.md |
| 已确认范围 | decisions/ADR-001-Core设计范围.md |
| 已确认运行方向 | decisions/ADR-002-Core运行模型方向.md |
| 已确认业务状态边界 | decisions/ADR-003-业务状态与生命周期边界.md |
| 协作规则 | README.md |

## 已确认方向

完整 Runtime、Graph-first、独立 Invocation、分布式多 Workflow 交互、只设计 Core。Core 不管理 Session、业务 Context、Shared Context 和跨实例生命周期联动策略；外部 Context 通过普通资源接口访问。以少量正交原语组合高级能力。

## 待决策

Node 是否支持复合操作及如何表达；无 Context 下的数据流、输入输出映射、循环携带与 Join；稳定逻辑执行身份与尝试的语义。OperationExecution 是否独立存在暂缓，具体状态/持久化/调度模型后续确定。

## 下一步

辅助 Agent 阅读 ADR 与最新主方案，独立核查参考框架并提交评审。用户回到主 Agent 后先讨论再提交最终决定，不修改实现代码。
