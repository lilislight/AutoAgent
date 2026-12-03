# ADR-005：InvocationContext、Async Native 与 Node 级默认保存

状态：负责人已确认的语义与方向；具体数据容器、状态布局、提交协议和参数契约待评审。
依据：议题 003-01 源码调查后的负责人讨论（2026-12-03）；补充 ADR-004，覆盖旧候选方案中与本 ADR 冲突的部分，不重写历史讨论。

## 1. InvocationContext

- 同一 Invocation 内不同 Node 显式共享业务数据的空间；不是 Session、跨 Invocation Context 或 Node 长事务。直接前继 Output 可沿图传递，不必进入 Context；非前继数据共享需显式 Binding/Mapping。
- InputMapping 读取开始 Mapping 时的最新已提交 Context 的只读快照及前继 Output。StreamReducer 和 Aggregation 可共享这份快照，不复制整个 Context；最后一个使用者结束后释放引用。Operator 只接收隔离的业务 Input，不注入 InvocationContext；外部资源访问保持原约定。
- OutputBinding 是同步纯函数，基于进入串行收尾时的最新 Context 和 Node Result 生成更新。应用更新必须整体成功或整体失败；失败直接进入 Node 错误处理，不触发 Operator Retry。
- **Edge Condition 读取 Binding 更新后的 Context 和 Node Result；Condition 失败不能回滚已经成功的 OutputBinding。** 正常边激活不得部分发布；失败走既有错误语义。该规则不意味着必须独立持久化 Binding：一次 Node 状态提交也可以同时表达成功的 Context 更新与 routing failure。需要区分业务 Hook 失败与基础设施提交失败，后者不能假称已持久化成功。
- 同一 Invocation 的 Context 读取-计算-应用及路由发布保持串行一致性；同步 Hook 本身不足以解决跨 await、多线程、分布式提交时的交错。具体 Owner/lock/queue、持久化 ACK 边界待设计。
- 不采用 V2 基于 Node started_sequence 的路径写冲突检测，不引入全局 Superstep；开发者通过依赖、显式合并或业务逻辑处理并发业务竞争。共享数据不会隐式建立调度依赖。

## 2. Async Native

- Core 基于异步调度。所有 Workflow Hook（InputMapping、OutputBinding、Edge Condition、Aggregation、StreamReducer 的各方法）同步纯计算，不做外部 I/O。
- 同步 Operator 直接调用、异步 Operator await、同步 Iterator/Generator 直接迭代、异步 Iterator/Generator async for；不引入自动 Async Adapter、Core ThreadPool、同步流线程桥接或线程租约。统一 Unit/Attempt 执行生命周期。
- 同步实现必须短小非阻塞；Core 无法抢占同步代码、只能返回后发现超时。阻塞 I/O/CPU 密集计算由开发者或外部设施自行适配。异步取消也不能保证外部副作用撤销。
- Stream Operator 的最终 Output Contract 为 Reducer 的最终 Output Contract；Chunk Contract 单独描述流元素，不把 Chunk 当最终 Output。
- 仅两级并发配置：Runtime 全局执行容量和 Map 局部并发容量。普通 Unit 与 Map Unit 共享全局额度，不再设独立线程池、Hook 或 Executor 额外额度。名称、数值、默认值、公平性、分布式容量及挂起/内部 await 的额度释放规则待设计；Retry backoff 不占活跃执行额度是既往执行原则，具体实现待验证。

## 3. 数据管理方向

- 正常执行热数据、为容错额外保留的数据、历史/观测数据按用途区分，不是三个必然独立的数据副本/仓库。
- 参考 V2 的 owned immutable value、结构共享和消费者驱动释放。每次 Attempt 使用独立可变业务输入，不能污染固定输入、上下文或其他调用。内部表示/codec 具体选择待实测；不要反复 validate/record/JSON 文本往返，不复制整个 Context。
- 先沿用 V2 保守的下游终态消费者释放思路作为实验基线；未决 Join、Loop 边界、出口结果、错误处理、其他有效引用均须计算。释放 Runtime 引用不等于立即 GC 或数据库删除。循环恒定内存并非无条件成立。
- 历史/观测对外 emit，不作为正常调度的数据来源；恢复和历史重建所需的 canonical state/evidence 与纯 trace 区分。具体保留机制待设计。

## 4. 保存粒度

- **默认 Node 级保存**：普通 Node 的业务完成/失败边界作为默认持久化粒度，不默认为 Prepare、InputMapped、Resolver、每个 Operator Call、Aggregation、Binding、Condition 分别保存恢复点。Node 的最终状态应表达实际已发生的 Context 更新、结果/错误和调度事实。
- **Node 级可选参数**：昂贵 Operator、大 Map 等可按 Node 配置更细的保存粒度（例如完成 Unit/Operator Result），减少崩溃后重复工作。参数名、枚举、粒度是否可组合、额外保存何种输入/身份/结果、写入与回收、是否另提供外部调用授权标记等都待评审，不将此前 P1/P2/P6 方案当最终契约。
- 默认 Node 级保存并不等于所有状态变化只允许一次 commit 或每个 Node 必须创建完整 checkpoint。热状态更新、观测事件、durable ACK、显式挂起/信号等控制事实不是同一概念。
- 默认不保存中间结果意味着未确认工作的结果可能丢失；非幂等副作用不能仅凭 Node 级保存保证安全重放。外部 intent、幂等键、replay safety 的契约另议。已配置的细粒度保存也不自动承诺完整恢复能力或 exactly-once。
- Retry、Recovery、Fork 具体支持范围、合法 checkpoint 装载、Fork 外置、Continuation 及分布式协议继续开放。ADR-004 已确认的显式 Continuation 方向不被 Node 默认保存规则取消。
