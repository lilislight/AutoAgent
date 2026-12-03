# Phase 1 — In-Memory Workflow Runtime

状态：负责人已批准范围，待实现及验收。
决策依据：ADR-006（346b79257860d01b094738df5a33e178394c874f）及 ADR-004/005 中未被收敛范围覆盖的执行语义。
V2 源码基线：refactor @ 63a22a0bb1fbd63c7c5ce59cc05e3af4384bd81f。
旧原型与实验对照：core-redesign @ 4027d87d4748c3312526c4ee3931e01440f543ef。
目标读者：负责人（审查模块边界和关键 API）、辅助 Agent（实现、测试、报告）。

## 1. 目标与范围

重新实现一个真正可以独立使用的纯内存 Workflow Core。先把静态图定义、编译、调度、节点执行、业务数据流转、异常与进程内重试跑通，再逐步添加其他能力。不为未来恢复、分布式或历史记录提前设计状态协议。

| 实现 | 不实现 |
| --- | --- |
| Workflow / Node / Edge / Operator / Contract | 语法糖、Builder、装饰器、Ref/template、AgentNode、内联 SubWorkflow |
| Compiler / WorkflowIR / Graph analysis | Registry、Dynamic Resolver、Capability、资源注入或资源管理 |
| InputMapping / OutputBinding / Condition | 失败 Edge / Error Input |
| InvocationContext、数据隔离及数据生命周期 | Session、跨 Invocation Context、Host、Engine、Kernel |
| V2 DAG / Route / Join / Loop / Entry / Exit | 重做 V2 图调度语义或随意降级其已支持拓扑 |
| Sync/Async Operator、Single/Map、Sync/Async Stream、Aggregation、Reducer | ThreadPool、自动 Async Adapter、Runtime 全局并发配置 |
| Unit 级 Timeout / Retry、Map 局部并发、任务取消与清理 | CommitStore、P0~P8、Repository、持久化、Checkpoint、Recovery、Fork |
| 多 Invocation 并行、普通异步等待的长驻 Invocation | Spawn、Await Runtime API、Suspend、Signal、Mailbox、分布式 |
| 标准 Python logging | Event Bus、Event Store、Trace 历史缓存、强制流式事件 API |

进程关闭则所有状态丢失。不得添加无实际用途的持久化参数、空接口或未来功能框架。既往 ADR-005 的 Node 默认/Unit 可选保存属于以后阶段；本阶段不实现。

## 2. 文件结构与模块职责

新建独立目录 `docs/redesign/core_phase1/`，与旧 `docs/redesign/core_prototype/` 平行；从新设计实现，不在旧原型上重构、不依赖旧原型或生产 Core 作为运行时库。允许迁移适用的 V2 算法和测试、借鉴旧原型的局部代码成果，不要求重新编写已验证算法。以下路径是初始建议，模块粒度比具体文件数重要；实现方可合并小文件或调整名称并在报告说明。

```text
docs/redesign/core_phase1/
├── core/
│   ├── __init__.py                # 最小公共类型与 Runtime.run
│   ├── workflow.py                # Workflow、Node、Edge、Hook、Map/Stream、Retry/Timeout
│   ├── operator.py                # Operator、函数类型
│   ├── contract.py                # Contract、解析、校验、业务对象物化
│   ├── values.py                  # owned/read-only 数据值、共享及隔离
│   ├── compiler/
│   │   ├── __init__.py
│   │   ├── compiler.py
│   │   ├── graph.py               # V2 图分析
│   │   └── ir.py
│   ├── scheduler/
│   │   ├── __init__.py
│   │   ├── scheduler.py           # V2 DAG/Join/Route
│   │   ├── loop_scheduler.py      # V2 Scope/Loop/Boundary
│   │   └── models.py              # Activation、Resolution 等纯数据
│   ├── executor/
│   │   ├── __init__.py
│   │   ├── node_executor.py       # Mapping、Map、Aggregation
│   │   └── unit_executor.py       # Operator/Stream/Timeout/Retry
│   ├── runtime/
│   │   ├── __init__.py
│   │   ├── runtime.py             # 唯一运行入口、协调、收尾
│   │   ├── state.py               # 唯一 RuntimeState 与内部记录
│   │   └── retention.py           # 消费者与释放
│   └── errors.py
├── tests/
├── examples/
├── benchmarks/
├── README.md
└── REPORT.md
```

不用单独的 Event 模块；直接使用标准 logging。不要复制 V2 的 Session/App/Host/Persistence 包。

## 3. 类依赖与所有权

```text
Workflow ──> Operator ──> OperatorContract / ValueContract
    │                             │
    └──────── Compiler ───────────┘
                  │
               WorkflowIR (可复用的静态定义)
                  │
Runtime.run ──────┼────── Scheduler (图状态转换)
    │             │
    │        RuntimeState (每次 Invocation 唯一实例)
    │             │
    └──────── NodeExecutor ──> UnitExecutor ──> Operator.handler
                  │
             Contract / Values
```

- Runtime 创建并持有一次 Invocation 的 RuntimeState，协调 Scheduler 与 Executor；不同 Invocation 不共享运行状态。
- Scheduler、Executor 使用同一 RuntimeState，不各自创建一份完整状态或复制 payload；其内部记录可以是小 dataclass，但不另建 SchedulerState 管理器/ExecutionState 根。
- Scheduler 只负责图决策应用、Activation/Resolution/Scope/Ready 等；不调用业务 Hook、Operator、Executor。
- Executor 负责 Mapping、Unit/Attempt、Map/Stream/Aggregation；不决定边激活，不自行推进图。Runtime 负责 Binding、Condition、完成/失败及清理的协调。
- Workflow/Operator/Contract/Values 不反向依赖 Runtime/Scheduler/Executor；Compiler 不依赖运行中状态；RuntimeState 不依赖 Scheduler/Executor 的具体实现（纯数据类型可放 models.py）。
- 用静态 IR 和纯数据类型消除循环 import。普通本地变量或 Task 运行栈不必强行登记到状态中；需要跨阶段共享、调度或清理的数据只保留一个所有者/引用，不复制为多个状态源。

## 4. 最小 Workflow 编程模型与关键 API

以下为供负责人审查的接口轮廓，不是完整可执行代码。小的签名调整允许实现方说明理由，重大行为变化须提交评审。只定义跨模块关键契约，不预设私有方法。

```python
@dataclass(frozen=True)
class Workflow:
    id: str
    nodes: tuple[Node, ...]
    edges: tuple[Edge, ...]

@dataclass(frozen=True)
class Node:
    id: str
    operator: Operator
    input_mapping: InputMapping | None = None
    output_binding: OutputBinding | None = None
    map: Map | None = None
    stream: Stream | None = None
    retry: RetryPolicy | None = None
    timeout: TimeoutPolicy | None = None

@dataclass(frozen=True)
class Edge:
    id: str
    source: str
    target: str
    condition: Condition | None = None

@dataclass(frozen=True)
class Operator:
    id: str
    handler: Callable
    contract: OperatorContract | None = None
```

Node 仅直接绑定 Operator，无 Dynamic Resolver/ExecutableRef/Capability；Edge 没有 on 字段、失败路由或 Error Input。无隐式 Operator 装饰器、自动节点构建或快捷模板。WorkflowIR 在运行期间只读，Node/Edge 的静态 ID 唯一。

执行策略建议：

```python
@dataclass(frozen=True)
class Map:
    max_concurrency: int  # 正整数；局部唯一并发限制
    aggregate: Aggregation | None = None

@dataclass(frozen=True)
class Stream:
    reducer: StreamReducer

@dataclass(frozen=True)
class TimeoutPolicy:
    seconds: float

@dataclass(frozen=True)
class RetryPolicy:
    max_attempts: int     # 本设计建议含首次调用；>= 1
    backoff_seconds: float = 0.0
    retry_on: tuple[type[Exception], ...] = (Exception,)
```

V2 RetryPolicy.max_attempts 计额外重试次数，Prototype 01.1 计总次数。为新实现建议后者（命名语义更直观），必须在文档与测试明确，不能不加转换复用 V2 次数判断。本阶段无 Recovery replay_safe、retry_after_emit、merge_p2_p6 等标志。后续如需更复杂 backoff 不在首版加语法糖。

### Hook

全部同步纯函数，不 await、不访问 RuntimeState、不执行外部 I/O、不直接改变 Runtime 持有的对象。只提供一种函数式定义。建议使用轻量只读参数记录（具体命名可调整）：

| Hook | 输入 | 返回 |
| --- | --- | --- |
| InputMapping | 开始 Context 快照、选中的 Incoming（edge_id -> output）；入口的 invocation input | 单个业务输入；Map 为有限序列 |
| OutputBinding | 最新 Context、Node Result | Context 更新（设置/删除），或 None |
| Condition | Binding 应用后的 Context、Node Result | bool |
| Aggregation | 开始 Context 快照、按 index 排列的 Unit inputs/results | Node Result |
| StreamReducer.initial/add/finish | 开始 Context 快照与独立 attempt input；本次 reducer state / chunk；finish 必要元数据 | reducer state / 最终业务 output |

Context 删除建议使用简单显式 ContextPatch（如 sets: Mapping[str, Any]、deletes: frozenset[str]），不提供表达式 DSL。Binding 返回结果全量校验及接管后才应用，若失败不允许部分更新。Reducer state 可以是 Attempt 独占的普通对象，不能借共享引用修改 Context/Input/其他 Attempt；每次重试重新 initial。只在需要相关快照的 Hook 存在时保留 snapshot 引用。

### 默认 InputMapping 规则

- 零参数 Operator 不接收业务 Input；区别 no-arg 和单参数值为 None。单参数 Operator 必须有合法 Contract。
- Entry 无显式 mapping 时，使用 Invocation Input（有业务参数时）；单条正常前继且无 mapping 时，直接使用该前继 Output，编译期按 Contract 检查。
- 多条非回边前继要求显式 mapping；Loop Header 的初次入口和后续 Back Edge 属不同 occurrence，不错误合成同一次 Join。Incoming 按选中 Edge ID 提供，不把未选中项伪造成 None。
- Map 的 mapping/默认输入得到有限序列，按 index 展开，再对每个业务输入校验；不允许无限 iterable。空 Map 默认得到空结果，若有 aggregate 仍按空输入/结果调用。
- Invocation Input 访问范围的最小建议：仅入口 mapping 可读取；需要后续共享则显式写入 Context。这样入口消费完即可释放。若实现方认为需要所有 mapping 访问，需报告并解释保留成本，不能隐式延长数据生命周期。
- 默认聚合保持输入索引顺序，而不是完成顺序；自定义 Aggregation 输出有自己的 Node Output Contract。Stream 的最终 Output Contract 是 Reducer.finish 的输出，不是 Generator 类型；Map+Stream 每个 Unit 独立 Reducer。

## 5. Contract 与数据类型

不需要 JSON record、codec、JSON 文本往返、序列化持久化。本阶段 Contract 校验与 Python 业务类型隔离即可。Operator 支持 0/1 个业务参数与 1 个结果（含 None），sync/async 函数和 sync/async Generator；编译期检查签名、注解与显式 Contract 一致性；运行期严格验证必要输入/输出/chunk/aggregate。可参考 Pydantic v2 TypeAdapter，不自行编写复杂类型校验系统。

```python
@dataclass(frozen=True)
class OperatorContract:
    input: ValueContract | None  # None 表示无业务参数，和 NoneType Contract 不同
    output: ValueContract
    chunk: ValueContract | None = None

class ValueContract:
    def validate(self, value: Any) -> Any: ...
    def materialize(self, value: Any) -> Any: ...
```

建议在静态阶段确定实际执行类型（sync/async/sync stream/async stream）与有效 Contract，不每次执行重新反射函数签名。显式 Contract 不能绕过实际签名验证；不解析的注解明确报错，不能静默变成任意对象。

业务类型建议以旧原型的验证范围为起点：

| 用户对象 | Runtime 共享值类型 |
| --- | --- |
| None、bool、int、float、str、bytes | 本身（明确边界） |
| dict / TypedDict | FrozenMap / 等价只读 Mapping |
| list / tuple | FrozenTuple / 等价只读序列（物化时保持原类型或按 Contract 恢复） |
| Pydantic BaseModel | FrozenModel / 等价只读字段表示（保留类型信息） |

`freeze` 接管外部数据、递归隔离嵌套可变对象；已由 Runtime 拥有的冻结值可以直接共享引用。`materialize` 按 Contract 为 Operator 创建独立普通 Python 对象。不要把 Hook 读到的 FrozenModel 冒充原始 BaseModel，不承诺任意 Python class/自定义字段/循环引用都支持；不支持的类型明确失败。Context 不全量 deepcopy，更新只复制必要的 mapping 层，未修改值共享引用。

参考 E02：Prototype 01.1 的模型校验物化并不比手动 model_construct 慢，优先减少冗余序列化/校验，而不是追求绕过 Pydantic 验证。注意旧 FrozenTuple 对 list/tuple 的物化、FrozenModel 私有/extra 字段、自定义 validator/serializer 语义等需要测试，不能照抄当作完整契约。只保证已声明支持的业务类型；冻结不是针对恶意反射代码的安全沙箱。RuntimeState 容器本身采用普通可变 dict/dataclass/deque，与业务值隔离是两件事。

## 6. Compiler / WorkflowIR

```python
class Compiler:
    def compile(self, workflow: Workflow) -> WorkflowIR: ...

@dataclass(frozen=True)
class WorkflowIR:
    workflow_id: str
    nodes: Mapping[str, NodeIR]
    edges: Mapping[str, EdgeIR]
    incoming: Mapping[str, tuple[EdgeIR, ...]]
    outgoing: Mapping[str, tuple[EdgeIR, ...]]
    entry_node_ids: tuple[str, ...]
    exit_node_ids: tuple[str, ...]
    loop_regions: tuple[LoopRegionIR, ...]
```

Compiler 校验结构、引用、可达性、Hook 同步性、Contract、Map/Stream/策略参数及静态循环约束，预先生成邻接表与 Loop Region。IR 仅保留运行实际需要的定义与索引，不实现 workflow revision registry/hash、存储快照或分布式代码发现。可由多个 Invocation 共享，不能被用户修改。

**直接参考/移植 V2 `autoagent/core/compiler/graph.py`（dominator、SCC、natural region、analyze_loops、静态控制校验）和 `compiler/compiler.py:385-475`（边、结构 Entry/Exit、可达性、回边与 Mapping/Contract）。** 不要使用旧原型更窄的单循环分析替代 V2。保留 V2 所支持的嵌套可约循环/边界语义，原本不支持的不可约/非法多入口或同一 region 多独立 Back Edge 等仍明确拒绝。去掉错误 Edge 后不必保留 error-target mapping 分支；其余图语义按 V2 测试对照，不擅自变更。

## 7. RuntimeState：唯一运行数据根

每个 Invocation 只有一个 RuntimeState，由 Runtime 创建，Scheduler/Executor 共同使用。以下字段为候选轮廓，允许根据实际 V2 调度算法补充必要数据或合并索引；不要为历史或未来恢复保留字段。

```python
@dataclass(slots=True)
class RuntimeState:
    invocation_id: str
    workflow: WorkflowIR
    entry_node_id: str
    status: InvocationStatus
    input: Any
    context: FrozenMap
    output: Any
    error: ErrorInfo | None

    occurrences: dict[str, Occurrence]
    resolutions: dict[str, EdgeResolution]
    boundary_resolutions: dict[str, LoopBoundaryResolution]
    ready: deque[str]
    tasks: dict[str, asyncio.Task]

    output_consumers: dict[str, int]
    exit_outputs: dict[str, Any]
```

Occurrence/Unit 是内部数据记录，不另建状态管理模块。Occurrence 包含 id、node_id、scope、status、activations、可选 context_snapshot、prepared input、必要 unit 记录、output、error 等；Unit 包含 index、当前 attempt 编号/状态、必要输入引用与结果。不得同时把整份输入/输出存到各层容器；正常 Single/Map 统一 Unit 执行，但不强制为全部 pending Unit 提前创建 Task 或大型记录。Attempt 独占的 Python 输入、iterator/reducer state 可仅在局部变量中存活。

所有状态是普通可变容器，不要求整树 copy-on-write、不做 Commit Candidate、StateDigest、ContextRevision、ChunkedMap。Context 自身保持只读值及结构共享。SchedulerDelta 若有助移植 V2，可以作为纯内存图变更描述，不是持久化协议。

同一 event loop 内，不跨 await 地完成必要状态转换；异步执行只在 Operator 等真正的业务等待中发生。不要让 Executor 持有跨 await 的整份状态快照，不允许 Scheduler/Executor 通过各自副本覆盖最新 Context。内部字段按职责写入；若图规划失败，不得继续执行部分应用的图状态。业务 Hook 失败和 Runtime 内部不变量错误区分。

## 8. Scheduler：移植 V2 图算法

```python
class Scheduler:
    def initialize(self, state: RuntimeState) -> None: ...
    def take_ready(self, state: RuntimeState) -> str | None: ...
    def complete(self, state: RuntimeState, occurrence_id: str,
                 output: Any, selected_edges: set[str]) -> None: ...
    def fail(self, state: RuntimeState, occurrence_id: str,
             error: ErrorInfo) -> None: ...
```

Runtime 调用 Scheduler；Scheduler 不调用 Hook/Operator/Executor。V2 的纯 planner + SchedulerDelta + apply 可保留内部实现，适配单一 RuntimeState，不需要 Repository/Event Reducer。明确 Node 完成状态、Output 所有权与下游激活的写入顺序。失败无 error edge，直接标记失败，由 Runtime fail-fast 清理；不要再执行旧错误分支传播。

- 每个 Edge 的未决（尚无 resolution）、selected、not_selected 区分；同一静态边在不同 scope 的 resolution 不能混淆。
- Join 等其所需前继决策全部确定；至少一条 selected 才执行，全部 not_selected 则 skip 并传播。不能把 selected 路径当成任一输入到达就执行。
- 使用 V2 Occurrence/ExecutionScope/LoopIteration/Activation/EdgeResolution/LoopBoundaryResolution。Node ID 与 occurrence ID 分离，重复执行与嵌套 loop 正确归属。
- 复用 V2 LoopPlanner 的边界、迭代、退出、skip/复活等适用算法；历史 retained occurrences 并非全部必要，裁剪时保留仍会被算法读到的最小调度事实。不为了删除记录改变图语义。
- 不默认限制整个 Invocation 的步数或 Loop 总次数（要能长驻）；如测试需要用测试侧 timeout 控制。无限纯同步热循环仍是开发者责任，运行器应在合理调度点让出事件循环，避免无 await 短任务造成饥饿。
- 终态前检测实际不可推进的未决依赖，结合 Loop 边界判定，不以 resolutions 非空直接认定死锁。

参考：V2 `scheduler/scheduler.py:30-208`、`scheduler/loop_scheduler.py`、`scheduler/_routing.py`、`runtime/scheduling.py`、`runtime/transitions.py` 中 scheduler delta 应用部分。保留算法、必要记录和测试；删除 error edge、恢复/retired alias、session、event commit 等不适用的周边耦合。

## 9. Executor：Async Native 业务执行

```python
class NodeExecutor:
    async def execute(self, state: RuntimeState,
                      occurrence_id: str) -> Any: ...

class UnitExecutor:
    async def execute(self, state: RuntimeState,
                      occurrence_id: str, unit_index: int) -> Any: ...
```

UnitExecutor 也使用 RuntimeState 的记录（或 RuntimeState 中 Unit/NodeIR/snapshot 的引用）；不创建独立状态源。接口允许调整为传入引用以减少无关依赖。Executor 返回 Node Result 或抛出分阶段错误，由 Runtime 收尾。

### NodeExecutor

1. 获取选中前继 Output、入口输入（如需要）、开始时的最新 Context 只读快照。
2. InputMapping 同步计算一次，生成固定业务输入；接管成 Runtime 共享值。Map 拆分为有限 Unit；完成输入接管且没有其他读取用途后，立即释放 raw incoming 和其消费引用。
3. Single 调同一 UnitExecutor；Map 采用有界 worker/调度方式，只让至多 max_concurrency 个活跃 Attempt 执行。不得为十万 Unit 一次性创建十万 Task。
4. Map 结果按输入 index 收集；有 Aggregation 则共享原 Mapping 快照、读取 inputs/results 同步聚合，否则按 index 返回列表（内部可为冻结序列）。完成后及时清理中间结果和状态。
5. Map 最终某 Unit 失败：停止新 Unit 派发，取消并收集其他在途任务，清除等待/重试记录；Node 失败，不隐式部分返回。

### UnitExecutor

每次 Attempt 从固定 prepared input 按 Contract 构造独立业务对象。同步函数直接调用、异步函数 await、sync generator 直接迭代、async generator async for。Core 不提供线程池/Adapter，不要求用户显式提供 resource scope。

Stream 按 Chunk Contract 校验、Reducer.add、finish，最终按 Reducer Output Contract 验证；reducer 和 iterator 是单 Attempt 所有，错误/超时/取消时尽力正确关闭。Chunk 不积累历史，除非业务 reducer 本身需要累积。最小 logging 记录尝试/流阶段、必要 chunk 序号而非默认记录大 payload。

### Timeout / Retry（仅内存）

- Timeout 针对每次已开始的 Unit Attempt，包括实际 handler/流消费；不含排队、Mapping、Binding、Aggregation、Backoff。用 monotonic clock；async timeout 使用 asyncio 原语；sync 不可抢占，返回或每次 stream iteration 后检查期限并拒绝过期结果。
- 同步 Operator 必须短小非阻塞；阻塞函数由调用方自行处理。异步取消是协作式，不能承诺强制杀死忽略 cancellation 的用户代码。取消/超时后拒绝迟到结果，清理实际结束的 Task/Generator；不要同时重试一个尚未停止的 Attempt。最小实现可等待其结束，不需要历史 attempt fencing 协议。
- Retry 在单 Unit 内执行，按次数、异常类型、backoff 决定。没有策略时只执行一次；每次 Retry 使用同一固定输入的独立副本、全新的 reducer state。重试不重复 Mapping/Binding/Condition，不重跑已成功的兄弟 Unit。
- 候选最小策略：仅业务执行异常和匹配的 Timeout 可重试；Contract/Hook/Reducer/Runtime 内部错误、调用方取消不进入 Retry。Backoff 用 asyncio.sleep 或延时队列，不占 Map 活跃执行额度；待重试记录在不再需要时清除。
- 流式重试：不引入 Progress/Reset 或 retry_after_emit 配置。Phase 1 没有对外 chunk 事件协议，日志按 attempt 区分，失败 attempt 的 reducer state 不复用。建议已结束的失败流可按普通 retry policy 重试，注意副作用仍由用户承担；若以后流式事件对外承诺语义，再设计相应协议。与 V2 的 emitted 后禁止重试不同，需明确测试与报告。
- Retry 不是 exactly-once；外部副作用即使超时或异常也可能已经发生。用户配置策略时自行承担业务幂等责任。

参考 V2 `executor/node_executor.py:90-181,183-354,396-616` 的 mapping、Map、retry、stream、contract、timeout 与异常阶段分类；`workflow/models.py:197-300` 的策略定义。保留执行语义中适用部分，不复制线程租约、native command、持久 call event 或恢复记录。参考旧原型 01.1 的输入隔离及 cancellation 测试，不能依赖其实现。

## 10. Runtime 唯一入口与完成规则

```python
@dataclass
class InvocationResult:
    invocation_id: str
    status: InvocationStatus
    output: Any
    error: ErrorInfo | None

class Runtime:
    async def run(
        self,
        workflow: Workflow | WorkflowIR,
        *,
        input: Any = None,
        context: Mapping[str, Any] | None = None,
        entry: str | None = None,
    ) -> InvocationResult: ...
```

Runtime.run 为唯一执行入口；Compiler.compile 可以独立用于编译检查或复用 IR，不是另一运行入口。一次 run 创建一份 RuntimeState，不创建 Session；同一 Runtime 可并行运行多个 Invocation。返回正常业务类型而不是内部 Frozen wrappers；输出和错误结果转移给调用方后，不继续持有 InvocationState。候选约定：编译/非法入口等调用参数错误直接抛出；运行期业务失败返回 failed InvocationResult；外部 asyncio cancellation 清理后重新抛出，不吞掉取消。错误信息为轻量 stage/type/message、node/occurrence/unit 标识，不默认持有原 Exception/traceback 或 raw_input。

```text
compile (如尚未编译) -> create RuntimeState -> scheduler.initialize
  -> 取 Ready Occurrence 并启动 NodeExecutor Task
  -> 等待任一完成（不是全局 superstep）
  -> 同步收尾：
       latest Context -> OutputBinding -> 原子应用 Context patch
       -> 全部出边 Condition -> Scheduler.complete
       或失败 -> Scheduler.fail -> fail-fast
       -> 数据释放
  -> 继续调度 / 终态判断 -> 返回 InvocationResult
  -> finally 清理所有 Runtime 自持有引用与 Task
```

Binding 读取收尾时最新 Context、Node Result，串行计算并应用更新。Condition 读取已经更新后的 Context、Node Result；先计算全部出边再一次性发布选中结果，不允许部分正常边已激活。**Condition 抛错不能回滚成功的 Binding**；若 Binding 自身失败不应用任何本次更新。并发读改写同 Context key 按实际 finalize 顺序执行，无 started_sequence 冲突检测。业务依赖通过图明确表达。

不需要为了 log 或未来恢复设计 commit。同步收尾中不得 await；异步 Task 结束结果由 Runtime 串行协调。异常路径禁止继续调度正常边，取消/收集剩余任务；内部不可恢复错误终止，不伪装成业务重试。

### Entry / Exit / Workflow 结束（沿用 V2）

Entry = 无入边结构 Node；Exit = 无出边结构 Node。至少一个结构 Entry、Exit；所有节点必须从某个 Entry 可达。每次 Invocation 选择一个 Entry，其他 Entry 标记 skip 并传播。只有一个 Entry 可省略 entry；多个 Entry 时必须显式指定。

| 静态声明出口 | 实际完成 | 返回 |
| --- | --- | --- |
| 单个 A | A | A.output |
| 多个 A/B | A | {"A": A.output} |
| 多个 A/B | A 与 B | {"A": A.output, "B": B.output} |
| 任意 | 无 | WorkflowNoOutput（failed） |

多出口 map 的 key 采用稳定声明顺序构造，不按完成先后选择输出；合法的 None 输出与出口未完成区分（按完成事实或 key presence）。出口结果保留到最终返回。若发现 V2 某合法图可能重复完成同一结构 Exit 并覆盖结果，报告并修复/提出确认，不静默按最后完成顺序丢弃结果。

正常结束：无 Ready/Running Task、无可推进图工作，且无未处理失败/非法未决依赖，至少一个出口完成。到达首个出口不立即终止其他活跃分支。Node 最终失败无 error edge，当前最小版本采用 fail-fast，取消其他 Task 并清理。V2 continue_active_branches 策略不在首版新增配置。

源码：V2 `compiler/compiler.py:407-430`、`scheduler/scheduler.py:40-68`、`scheduler/loop_scheduler.py:30-55`、`executor/workflow_executor.py:892-936`（quiescence/输出）。输出顺序稳定化与额外非法未决依赖检查为本设计建议，需测试，不宣称 V2 已有全部检查。

### 长驻 Workflow

不加 resident/never_finish 配置、不做 Runtime 消息 API。普通异步 Operator 可以等待开发者自己持有的 asyncio.Queue 或其他 I/O：
```python
async def wait_message() -> Message:
    return await queue.get()  # queue 由调用方持有，非 Core 设施
```
图为 Entry -> Wait -> Process -> Wait；增加条件可达的结构 Exit（例如收到 stop 消息）以遵守 V2 编译器对结构出口的要求。等待中的 Operator Task 仍属活跃工作，不进入终态。长驻 Invocation 保留其 Context，处理多条消息时不积累历史 occurrence/结果；停机或调用方 cancel 时清理。普通 await 不等于持久化 Suspend。FastAPI 式每个请求新 Invocation 也可以由外部服务直接调用 Runtime.run，无需 Core 支持服务器。

## 11. 数据生命周期与性能（必须验收）

目标是全部数据在最后一个实际消费者完成后立即失效，而不是等 Node/Invocation 结束才统一清理。移除错误 Edge 后，raw_input 不再为假设的错误消费者保留。复用 V2 consumer ownership 思路，但按纯内存、无历史恢复需求缩短保留时间。

| 数据 | 最晚必要保留阶段 / 释放 |
| --- | --- |
| Invocation Input | 入口 Mapping/默认输入接管完成（若无其他读取契约） |
| 前继 Output | 所有有效下游完成输入接管；待决 Join/Loop boundary 仍是消费者；若映射结果共享子值，则只释放原容器引用 |
| Context | Invocation 内显式业务数据；开发者决定设置与删除，不为历史保留旧值 |
| Context Snapshot | 最后一个需要开始快照的 Mapping/Reducer/Aggregation 结束；没有后续读取者则提前释放 |
| Mapping 临时对象/Incoming view | Mapping 和所有权接管完成 |
| Prepared Input / Map unit inputs | 相应 Unit 最终结束、Aggregation 不再需要后；Retry 使用固定输入 |
| Attempt Input / Iterator / Reducer state | 本次 Attempt 真正结束，iterator 清理完成 |
| Stream Chunk | Reducer 消费及实际读取者完成；若 reducer 累积则属于业务所需 |
| Unit Result | Node Result/聚合接管或已确定失败后 |
| Unit/Attempt 状态 | 当前执行/重试/聚合不再引用后，不留历史列表 |
| Node Output | 上述消费者为零即释放；出口结果转移到 exit_outputs，避免两份所有者 |
| EdgeResolution / Activation | 决策已消费、必要事实已转移且无后续依赖后 |
| Loop Scope / Occurrence / 统计与索引 | 不再被图调度、边界、有效 consumer 引用后；不能按历史轮数无限累积 |
| Task / 错误对象 / 回调 | 完成结果处理后清除；不要让 traceback/闭包/已完成 task 引用大对象 |
| RuntimeState | 结果交接或失败/取消清理后，无历史运行实例缓存 |

消费者计数/索引只记录 ID 和数量。计数从 pending resolution/boundary 转给实际 occurrence 时必须先保证新所有权，不能中途误释放；未选中边不增加 payload 消费者。消费完成点是 Mapping 完成并成功接管，不是仅开始 Mapping。失败/取消同样释放所有原有引用。为了 V2 图正确性仍需保留的少量身份/决策要明示真正的后续消费者，证明过期 scope 可回收；不允许 retired identity table 仅为历史存在。

参考 V2 `runtime/_retention.py`、`runtime/_execution_index.py`、`runtime/transitions.py` 的引用计数与 payload release。V2 下游终态才释放、保留 recovery evidence/历史壳子的策略不直接照搬。新实现优先按实际消费者早释放。Python GC/RSS 受其他引用/allocator 影响，不能把删除 dict entry 直接等同操作系统 RSS 下降。日志默认不持有 payload，外部 logging handler 阻塞/缓存由调用方负责；Core 不积累事件队列。

性能设计要求：Map 有界 task 数，状态更新避免每 Unit 全量 dict 复制/扫描；长循环固定业务 Context 时，过期 scope/occurrence/ready/resolution/task 等数量不应随已结束轮数线性增长；调度算法使用适当索引，不能每一步全图扫描导致明显 O(N²)。如果业务主动累积 history 或 Map 要聚合全部结果，必要业务数据增长是正常的，不能伪称恒定内存。尽早清理而不是引入复杂通用 GC 系统。

## 12. 最小日志

直接使用 logging.getLogger(__name__)，由调用方配置 handler/level。建议 DEBUG：Invocation/Node/Unit/Attempt、scope/index、状态和耗时、stream chunk 序号；WARNING/ERROR：最终失败/异常摘要。默认不打印大输入输出、chunk 正文或秘密，不维护历史列表、事件 ID/sequence/ACK 或单独 Event 模块。日志不能作为 Scheduler 的输入。未来需要 Event/stream callback 时再设计，当前不承诺 UI trace 协议。

## 13. V2 参考索引

均指固定 refactor SHA 63a22a0bb1fbd63c7c5ce59cc05e3af4384bd81f；先确认源码，不以旧设计聊天为准。

| V2 路径 | 复用/参考 | 不复制 |
| --- | --- | --- |
| autoagent/core/workflow/models.py、hooks.py | 基础图、Hook、Map、Stream、Retry/Timeout 定义 | on=error、Capability、Recovery、Signal、资源策略、语法糖 |
| autoagent/core/compiler/graph.py | 直接移植 dominator、SCC、loop region、静态控制校验 | 不降低原有支持范围 |
| autoagent/core/compiler/compiler.py | 结构入口出口、可达性、Contract/Mapping 检查 | snapshot/revision/hash、command/group/resource/signal 编译 |
| autoagent/core/scheduler/scheduler.py、loop_scheduler.py、_routing.py | 直接移植 DAG/Join/Skip、Loop scope/boundary 算法 | error edge、恢复特定分支 |
| autoagent/core/runtime/scheduling.py | Activation、Scope、Resolution、SchedulerDelta 等类型 | 恢复 alias/历史记录要求 |
| autoagent/core/runtime/state.py、transitions.py | 必要事实、delta 应用、消费者所有权 | 整棵不可变根、事件驱动 reducer、session/child/control/recovery |
| autoagent/core/runtime/_retention.py、_execution_index.py | 消费者计数、增量派生索引 | 下游终态保守保留、历史壳子 |
| autoagent/core/executor/workflow_executor.py | Ready dispatch、入口出口与结束语义、latest binding 思想 | repository/sink/command/等待控制、版本写冲突、Binding 与路由共同回滚 |
| autoagent/core/executor/node_executor.py | Unit/Map/Stream、timeout/retry 的阶段区分 | thread/lease/command、持久 call record、JSON 往返 |
| autoagent/core/operators/contract.py、runtime/values.py | Contract 严格校验、owned 值与隔离 | 默认 record/restore JSON 编码 |
| 旧原型 core/values.py、contracts.py 与 experiments/003_02/ | 数据隔离与 E01/E02/E04/E05 验证经验 | 原型执行引擎、P0~P8、CommitStore、旧 Context conflict |

建议移植 V2 测试中对应纯图/执行部分（去除失败 edge、Session、持久化等依赖后按新契约调整）：tests/test_phase1_compiler.py、test_phase1_loops.py、test_phase3_scheduler.py、test_phase4_loop_scheduler.py、test_core_payload_retention.py、test_phase1_contracts.py、test_core_contract_fast_paths.py、test_node_timeout.py、test_workflow_run.py。列出移植的 case、预期语义变化、无法移植的原因。不要将测试改成仅验证实现自身输出。

## 14. 实现顺序与验收

建议按可运行的垂直切片推进，不需要每完成一个文件就找负责人确认私有细节。

1. 基础定义、Contract/Values、Compiler，建立顺序执行最小路径。
2. RuntimeState、Scheduler、Runtime，移植 V2 DAG/Join/Route/Loop，完成入口出口与终态。
3. Node/UnitExecutor 补齐 Map、Aggregation、Stream、Timeout/Retry，确认并行及失败清理。
4. 所有权/retention、长驻 Workflow、压力测试、完整回归；优化实际瓶颈。
5. README 与 REPORT：公共 API、运行示例、依赖方向、V2 移植清单、测试和 benchmark 原始数据、已知限制。

### 功能测试（必须）

- 顺序图：零/一参数、None、TypedDict/Pydantic、默认/显式 Mapping、Context 跨非前继共享。
- Context：Mapping/Reducer/Aggregation 读同一开始快照；并行 Binding 同 key 累加无冲突；Condition 看新 Context；Binding 失败不部分应用；Condition 失败保留 Binding 且不激活部分正常边、不重跑 Operator。
- 图：V2 原有有效 DAG/Join/skip/route/嵌套 Loop/边界用例、非法拓扑拒绝、多个 Entry 选择、单/多 Exit（含 None）、无 Exit 完成、其他活跃分支结束后再返回。
- Map：空输入、Single/Map 共享 Unit 执行、有序结果、并发上界、自定义聚合、Unit 失败 fail-fast；重试不占无意义的活跃额度，不重复成功 Unit。
- Stream：sync/async generator、Map+Stream、chunk/最终输出校验、独立 reducer、关闭、失败重试和超时；仅日志无 chunk event，不保留无用历史。
- Retry/Timeout：异常匹配、次数边界、backoff、输入隔离、同步超时不能抢占、异步取消/迟到结果、外部取消与业务失败区分；不用测试假装可以强制停止不合作 handler。
- 多 Invocation 并行，用户输入/Output/Context 隔离；取消和失败后没有可继续运行的 Core 管理 Task/引用。
- 长驻示例：queue 等待 -> 多次处理 -> 再等待 -> 条件出口；等待时不误结束，Context 保持，停止/取消后清理；没有 Core 资源服务或消息设施。
- 明确不支持的契约、图结构与错误输入在合理阶段报错。

### 性能与生命周期（必须有可复现实测；规模为建议）

| 场景 | 建议规模及检查 |
| --- | --- |
| 线性链 | 1k / 10k Node，编译与执行分开计时，检查超线性调度与释放 |
| 固定 Context Loop | 1k / 10k / 100k 轮，跟踪 live occurrence/scope/resolution/task/payload/index 数、分段耗时与 peak；与主动增长 history 场景区分 |
| 大 Map | 1k / 10k / 100k Unit，固定 max_concurrency，峰值活跃 task、结果保留、每 Unit 成本，检查全量复制或无界任务 |
| 大 Context | 大嵌套数据的小范围更新、多个快照共享，检查无全量 deepcopy |
| 大 Output | 100MB（环境允许）只映射 1KB，慢 Operator 尚未结束时检查上游引用已经释放；Join/Loop 未消费引用仍正确保留 |
| Retry + Stream | 多次 attempt、取消/超时后检查残留 payload、traceback 与 task |
| V2 对照 | 同语义/同输入/trace 关闭的可运行纯内存路径（如可获得公平对照）；若不等价，注明条件，不报告虚假倍数 |

至少记录环境/Python/依赖、固定 SHA、运行命令、规模、warmup/repeats、原始样本、通过/失败数量、是否含编译/数据构造、日志设置、RSS 或 tracemalloc 的适用范围。峰值内存与实际对象存活不是一个指标；用 live count、引用追踪等补充。极端规模可单独 slow benchmark，环境不允许时报告已实际运行的规模和未测项；不为了达标捏造性能阈值。E03 在旧原型未实际执行，本阶段应真实完成生命周期测试。

## 15. 实施授权与交付边界

负责人要求重新实现；主 Agent 选定独立 `docs/redesign/core_phase1/` 目录作为本轮隔离实验/实现位置，不覆盖旧原型，暂不改生产 `autoagent/`、Host、Agent、其他历史文件。辅助 Agent 同步最新 core-redesign 后，可在该新目录创建实现、tests/examples/benchmarks/README/REPORT；不修改 ADR、STATUS 或合并分支。提交代码后由主 Agent 进行实际代码审查，报告中的测试结果不等同主 Agent 已验收。

当前文件中的具体 API 形状、最小 Retry 细节（含流式重试）、入口 Input 范围、错误返回形式、fail-fast、压力测试规模为主 Agent 提出的实施基线/建议，不是负责人逐字段审批。若有重大冲突、无法保持 V2 图语义或发现性能问题，请在 REPORT 说明反例、实际修改及可选方案，避免自行扩展阶段范围。实现者应优先保证基础行为、数据释放和可运行性，不为未来持久化提前搭建协议。
