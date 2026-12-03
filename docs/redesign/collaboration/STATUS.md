# 当前协作状态

当前阶段：Prototype 01 — Execution & Graph Runtime。
当前状态：原型任务已发布，等待项目负责人触发实现 Agent。
下一执行者：由项目负责人选择的实现 Agent；提交后主 Agent 验收。

| 项目 | 路径 |
| --- | --- |
| 当前执行任务（优先依据） | prototype/001-可执行原型任务.md |
| 最新基础模型评审（末尾 R-035） | discussion/002-05-辅助评审.md |
| 前轮完整 Agent 迁移走查 | discussion/002-04-主方案.md |
| 详细状态及提交协议 | discussion/002-03-主方案.md |
| 已确认方向 | decisions/ADR-001-Core设计范围.md、ADR-002-Core运行模型方向.md、ADR-003-业务状态与生命周期边界.md、ADR-004-统一执行与InvocationContext方向.md |
| 协作规则 | README.md |

## 原型基线

项目负责人授权开始简单可执行原型。基础编程模型以 R-035 及本次外部资源讨论为原型基线：唯一 input_mapping（模板/纯函数）、独立 Operator 与 output_binding、Operator 单业务输入输出，不注入 InvocationContext 或其他依赖参数，Operator 内部统一访问外部资源；不要求 ExecutionScope 概念。Capability 外置，Core 通用 Resolver 支持 retry 动态解析；不新增 Progress，Stream 按 attempt 隔离重试。图调度、精简状态与内存原子提交一并验证。原型默认独立 P2，同时试验安全合并；不是最终生产持久化默认决策。

## 下一步

实现 Agent 先同步最新 core-redesign，阅读 prototype/001-可执行原型任务.md，从该分支创建独立实验分支（建议 core-prototype-01），仅在 experiments/core_prototype/ 内完成源码、三个示例、测试、benchmark 和实际运行报告，提交并推送；报告分支及 SHA。不要修改生产 Core、现有 Agent、ADR、STATUS 或历史讨论文件，不合并生产分支。无需先再提交一轮纯 MD 评审。

用户触发主 Agent 后审查实际实现、尽可能独立运行测试与 benchmark，再决定是否迭代。尚无原型实现或实测。议题 002 的基础方向已转入原型验证，生产级状态、调度与持久化细节未定稿，不自动关闭或标为最终 ADR。
