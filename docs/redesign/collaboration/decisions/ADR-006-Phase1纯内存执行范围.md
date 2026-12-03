# ADR-006：Phase 1 纯内存 Core 的范围收敛

状态：负责人已确认当前阶段的范围与主要行为（2026-12-03）。具体内部字段、函数签名与性能实现以 Phase 1 设计任务为候选，允许实现方提出更简单的等价实现。
关联：ADR-001~005；完整实现任务见 ../design/001-Phase1-In-Memory-Runtime.md。

## 已确认

- 全新实现 Phase 1 — In-Memory Runtime，不在 Prototype 01/01.1 上增量重构。旧原型及实验只作为参考；V2 已有图调度、Join、Loop、入口出口规则直接移植其算法与回归测试，修复 Bug，不重复发明图语义。
- 只提供最基础的 Workflow、Node、Edge、Operator、Contract、Hook、Map、Stream、Timeout、Retry 定义；快捷构建、Ref/template、装饰器、AgentNode 等语法糖延后。
- 每个 Invocation 一个 RuntimeState，集中持有运行数据及状态；Runtime、Scheduler、Executor 使用同一份状态。不要求不可变状态根；内部状态可用普通 dataclass/dict/deque 等类型，业务数据隔离仍须满足 ADR-005。
- 一个最终运行入口；不引入 Session/Host/Engine 等额外入口或设施。日志采用最小标准 logging 实现，不设计独立 Event 系统。
- 保留同步纯 Hook、同步/异步 Operator 与 Stream，固定业务 Input 的每次 Attempt 隔离、开始 Context 快照、latest Binding 串行更新；Condition 失败不能回滚成功的 Binding。
- 只保留 Map 局部并发控制，不实现 Runtime 全局并发限制。Timeout、Retry 是进程内的执行策略，本阶段必须实现。
- **移除失败 Edge（on=error）及 Error Input**；不再为了错误路由保留 raw_input 或上游大 payload。Node 最终失败由 Runtime 传播；失败详情保留轻量结构化信息，不保留历史异常堆栈对象。
- 暂不实现 Dynamic Resolver、Capability Registry、外部资源访问或管理设施。用户函数可以自己调用外部 Python 库/对象，但 Core 不提供资源注入/查找/作用域/池。
- 多入口、多出口与正常结束沿用 V2。每次 Invocation 只选择一个结构 Entry；单出口返回该出口值，多出口返回实际完成出口 ID 到值的 dict；无完成出口视为失败。等待所有有效分支结束，不因首个出口完成而提前结束。
- 支持通过普通 async Operator 等待外部消息，再通过 Loop 继续执行的长驻内存 Invocation；不是新增持久挂起或消息接口。保留 V2 图约束，长驻示例包含结构出口。
- 所有运行期间数据在最后一个实际消费者结束后立即失效/释放 Runtime 引用，包括业务值、执行中间态、Task、调度身份与索引；不将不再需要的历史状态留至长驻 Invocation 结束。保持 V2 图行为，不能为了释放而误删仍参与 Join/Loop 的事实。
- 进程结束直接丢失全部运行态。当前不实现持久化、CommitStore、Checkpoint、Recovery、Fork、跨 Invocation 控制原语、分布式调度。ADR-005 的默认 Node 级/可选 Unit 级持久化方向仅为后续参考，不在 Phase 1 增加占位参数、保存点或序列化协议。

## 实现阶段边界

下阶段独立实现并验证完整 Workflow；内部 API 为主 Agent 的最小设计建议，具体字段可调整，重大语义变化须注明并请负责人确认。未确定的 Timeout/Retry 细节、类型恢复边界、日志内容及压力测试规模以设计任务中的建议与验收条件为准。没有实际代码验证前不承诺性能指标。
