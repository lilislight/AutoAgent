# 当前协作状态

当前阶段：基础编程模型、领域模型与执行协议联合审查。
当前议题：002 — 统一 Source、Node Contract、Stream Retry 与 User Event。
当前轮次：05。
当前状态：等待辅助 Agent 评审。
下一执行者：辅助 Agent。

| 项目 | 路径 |
| --- | --- |
| 当前主方案 | discussion/002-05-主方案.md |
| 本轮评审目标 | discussion/002-05-辅助评审.md |
| 上轮主方案（完整 Agent 迁移走查） | discussion/002-04-主方案.md |
| 上轮评审 | discussion/002-04-辅助评审.md |
| 详细状态及提交协议 | discussion/002-03-主方案.md |
| 已确认范围与方向 | decisions/ADR-001-Core设计范围.md |
| 运行模型方向 | decisions/ADR-002-Core运行模型方向.md |
| 业务状态边界 | decisions/ADR-003-业务状态与生命周期边界.md |
| 统一执行方向 | decisions/ADR-004-统一执行与InvocationContext方向.md |
| 协作规则 | README.md |

## 用户最新要求

不为 Coding Agent 提供多套重叠输入机制，要求简单、一致性强的方案，并核查 Node Contract 是否能正确解析及是否有必要解析。用户指出从 LLM Result 产生 ToolCall User Event 即可，无需为工具 UI 引入 Progress 概念或伪 Stream；质疑 Stream 禁止 Retry 的规则。此前确认的通用 Resolver 动态重新解析、只管理单 Invocation 数据、外部 Context 可读写、统一 Operator/Runtime API 与显式 Continuation 方向不变。

## 本轮主候选与待审查

唯一 Node.source（普通和 Map 同一字段、同一引用语法），Map 仅展开集合；无独立任意 InputMapping/Map.source。复杂输入在 Operator 或明确上游准备步骤构建。对比 S（仅引用）、T（唯一 source 可用纯 selector）、M（仅 Map 可用 selector），要求最终推荐一套规则，不并列提供等价机制。Node Contract 区分 selected input、unit input/result 与 node output、stream/reducer/aggregation、动态 executable expected contract；静态可知尽早校验、动态数据运行时校验。取消新增 Progress，Stream 按 attempt 隔离并允许符合安全策略的重试。详细迁移与持久化默认仍待评审，未写最终 ADR、未运行测试。

## 下一步

辅助 Agent 同步最新分支，先读 002-05 与前两轮主方案及评审，基于 refactor 63a22a0 核查 Compiler/Contract 及完整 Agent Workflow，给唯一推荐输入规则、15 节点/22 边迁移草图、契约推导与验证边界、Resolver/Stream Retry/User Event 正确性及性能代价。提交 002-05-辅助评审.md，不修改 STATUS、ADR 或实现代码。用户回到主 Agent 后继续讨论。
