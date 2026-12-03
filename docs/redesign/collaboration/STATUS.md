# 当前协作状态

当前议题：003 — Runtime 底层数据流转、保存与释放机制。
当前轮次：01。
当前状态：开放源码调查，等待辅助 Agent 独立评审；不预设新 Core RuntimeState、SchedulerState、持久化或恢复粒度。
V2 基线：refactor @ 63a22a0bb1fbd63c7c5ce59cc05e3af4384bd81f。
原型最新实现：core-redesign @ 6e5f388c2a1e9b6fd29ab933e106be9c64b2a711。
下一执行者：辅助 Agent（本轮仅源码研究）；主 Agent 后续整合并与负责人讨论。

| 项目 | 路径 |
| --- | --- |
| 当前调查任务（优先依据） | discussion/003-01-主方案.md |
| 本轮评审目标 | discussion/003-01-辅助评审.md |
| 原型修复任务 | prototype/002-原型分层审查与修复任务.md |
| 原型修复报告 | ../core_prototype/REPORT-01.1.md |
| 基础编程模型评审 | discussion/002-05-辅助评审.md |
| 既往提交协议候选 | discussion/002-03-主方案.md |

## 最新要求

先研究 V2 的业务数据、执行数据和调度事实如何流转，何时保存、何时释放，以及现有机制优缺点；区分热状态、持久记录、历史/trace、真实 checkpoint。暂不确定 Recovery/Retry/Fork 的支持粒度。负责人质疑 Operator 前后是否需要独立保存点，并提出 Fork 可能外置，均为开放问题；此前 P0~P8 等候选不构成本轮预定结论。数据隔离语义保留，但复制/冻结/物化实现与 Context 读取时机待研究。Stream Operator 最终 Output Contract 为 Reducer output。

## 原型进度

实现方已提交 Prototype 01.1，报告称 A01–A06 修复、29 passed、三个示例通过及新增 benchmark。主 Agent 已读取报告，但尚未独立复审该提交，不标记为最终验收通过。B 类底层问题继续开放，暂不开展 Durable Runtime 或擅自修改模型。

## 下一步

辅助 Agent 阅读 003-01-主方案.md，基于固定 V2 SHA 独立调查普通 Node、Map+Stream、并行/Join/Loop 的数据生命周期及 Standard/Debug、sink/ACK、持久化与删除规则，列出源码事实、优缺点和条件式比较，提交 003-01-辅助评审.md。不修改实现、STATUS、历史文档或 ADR，不提前决定新架构。主 Agent 后续整合并与负责人讨论数据语义，再衡量恢复/分支/保存粒度。原型修复验收与本轮调查分开。
