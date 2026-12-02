# 当前协作状态

当前阶段：高层架构与基础运行模型（Session）。
当前议题：001 — 高层架构、独立 Invocation 与 Session。
当前轮次：03。
当前状态：等待辅助 Agent 评审。
下一执行者：辅助 Agent。

| 项目 | 路径 |
| --- | --- |
| 当前主方案 | discussion/001-03-主方案.md |
| 本轮评审目标 | discussion/001-03-辅助评审.md |
| 首轮辅助评审 | discussion/001-01-辅助评审.md |
| 已确认范围 | decisions/ADR-001-Core设计范围.md |
| 已确认运行模型方向 | decisions/ADR-002-Core运行模型方向.md |
| 协作规则 | README.md |
| 辅助 Agent 启动说明 | REVIEWER_PROMPT.md |

## 用户已明确的方向

完全重构 V2；只设计 Core，不预设外部模块职责；Core 为完整 Runtime；保留 Graph-first；原生面向分布式多 Workflow 协作，不以严格父子关系作为基础；以独立 Invocation 与交互协议为基础模型。

## 待决策

Session 是否属于 Core、串行状态延续与并行共享 Context 的必要语义及一致性、其他高层原则具体细节。单实例跨 Worker 节点执行、持久化方案和 Fork 边界仍未确定。

## 下一步

辅助 Agent 评审最新主方案并提交指定文件，不修改 STATUS。用户触发主 Agent 后再整合。用户要求先在主会话讨论清楚，再更新 GitHub 供辅助 Agent 审查，不必每条想法立即提交。
