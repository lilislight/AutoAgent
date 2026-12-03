# 当前协作状态

当前阶段：基础领域模型、编程模型与执行协议联合审查。
当前议题：002 — 统一 Operator、只读 InvocationContext、动态解析及 Agent 全链路验证。
当前轮次：04。
当前状态：等待辅助 Agent 评审。
下一执行者：辅助 Agent。

| 项目 | 路径 |
| --- | --- |
| 当前主方案（增量修订与完整 Agent 走查） | discussion/002-04-主方案.md |
| 本轮评审目标 | discussion/002-04-辅助评审.md |
| 前轮详细执行协议 | discussion/002-03-主方案.md |
| 上轮评审及反馈依据 | discussion/002-03-辅助评审.md |
| 已确认范围 | decisions/ADR-001-Core设计范围.md |
| 已确认运行方向 | decisions/ADR-002-Core运行模型方向.md |
| 业务状态边界 | decisions/ADR-003-业务状态与生命周期边界.md |
| 已确认统一执行方向 | decisions/ADR-004-统一执行与InvocationContext方向.md |
| 协作规则 | README.md |

## 用户最新方向

保留 InvocationContext 原命名、Graph-first、独立可复用 Operator。统一 Operator 参数注入，运行时可以访问外部 Context。Runtime API 可在 Operator 内调用或包装成普通 Operator，手写 Continuation 挂起。不管理 Session、Shared Context 或外部生命周期策略。用户支持通用 executable resolver 接口，外部实现 Capability；明确要求 Retry/Timeout/Fail 反馈后可以动态重新解析并切换 Operator，外部 resolver 可调整后续选择行为。

## 本轮候选与待审查

主候选仅合并 InputMapping 与 Operator，保留独立纯 OutputBinding、只读 InvocationContext；全融合与 V2 作为对照。Map Source、Stream metadata、独立执行单元、动态 resolver、P0-P8、持久化分级、精简 immutable root、外部 history 与 committed projection 均需评审。002-04 在 002-03 基础上修订冲突内容，包含上一轮 R-021~025 回复、15 节点/22 边走查与 G1~G7 功能缺口。具体候选机制未写入最终 ADR；无性能实测或迁移测试。

## 下一步

辅助 Agent 同步最新分支，先读 ADR、002-03 详细协议及其评审，再读 002-04。基于 refactor 63a22a0 全面独立核查现有 Agent Workflow 及相关实现和测试覆盖，逐节点/逐功能验证新定义，尤其检查动态解析、Map/Stream、审批、协作、外部历史、扩展契约、Recovery/Fork、性能与持久化。提交 002-04-辅助评审.md，不修改 STATUS、ADR 或实现代码。用户回到主 Agent 后先讨论再确认。
