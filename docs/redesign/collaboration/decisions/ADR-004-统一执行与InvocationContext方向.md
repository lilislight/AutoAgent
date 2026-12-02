# ADR-004：统一执行与 Invocation Context 方向

状态：已确认的用户方向；具体执行契约和绑定机制仍待设计。

## 已确认
- 保留原有命名 Invocation Context / InvocationContext，不引入 InvocationData 新名称。它是单个 Invocation 内的数据空间，用于数据流；不代表 Session 或跨 Invocation Shared Context，也不包含外部资源对象。
- 本决策细化并修正 ADR-003 中“不管理 Business Context”的范围：Core 不管理外部业务 Context、Session 或 Shared Context，但可以管理单次 Invocation 的内部数据空间，不理解其业务含义。其他模块职责仍不预设。
- 保留 Graph-first 以及 Operator 的可复用性、Node 的执行声明、Runtime 管理执行策略的基本方向；不以 LangGraph 风格函数取代 Operator 与 Node 的分工。
- Runtime API 是 Runtime 操作的统一调用入口，允许用户 Python Operator 调用；同一 API 也可封装成普通（包括内置）Operator，作为图上的独立 Node 执行。移除 SystemCommand 作为特殊执行类型及重复执行体系，不移除原有操作能力与可靠性语义。
- 持久化挂起采用显式手写 Continuation：Operator 返回挂起描述，Core 保存等待条件、稳定续执行入口及必要状态；恢复执行指定续执行函数，不恢复任意 Python 栈，不默认从原函数开头重放。可支持简单挂起直接生成结果。普通 await 不等于持久化挂起。
- 跨实例生命周期联动策略不属于 Core；通过通用原语组合高级能力。

## 待设计
Invocation Context 更新、绑定表达力、Hook 减少方案、Capability 解析与分布式可用性、Map/Retry/Timeout/Stream 等执行策略粒度、Continuation 状态与等待/恢复协议、操作身份及幂等语义。OperationExecution 是否独立仍暂缓。Router 作为语法糖的具体编译方式待评审。
