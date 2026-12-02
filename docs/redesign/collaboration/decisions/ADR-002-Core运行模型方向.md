# ADR-002：Core 的运行模型方向

状态：已确认的用户方向；具体机制待设计。

## 已明确

- Core 必须是完整 Workflow Runtime（不是只计算下一状态的纯状态计算器），具备执行 Workflow 实例的能力。
- 保留 AutoAgent 从一开始采用的 Graph-first 主范式：Workflow 是运行前定义的图程序。具体 IR、动态能力和节点内编程语义待讨论。
- 原生面向多 Worker / 多进程的分布式 Workflow 执行及协作。以通用多 Workflow / 跨 Invocation 交互替代严格父子树作为基础模型。父子所有权、生命周期绑定是可表达的业务协作模式，而非所有实例的强制关系。
- 用户认可 Workflow → 独立 Invocation（Identity、Execution State、Context、Lifecycle）→ Interaction Protocol 的高层模型。Invocation 是基础运行实例；协议具体能力与一致性语义待设计。
- 遵守 ADR-001：仅确定 Core 内外边界，不预设任何其他模块承担什么职责。

## 尚未决定

Session 是否属于 Core、Context 的共享接口及一致性、是否支持单 Invocation 的跨 Worker 节点执行、跨实例快照与 Fork、具体持久化机制，均未定稿。用户提出串行状态传递和并行共享 Context 两种 Session 表达方式，作为下一轮候选设计。
