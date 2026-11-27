# HashiCorp ViewBarrier 状态读取优化（2026-11-28）

`hashicorpView` 在完成 `VerifyLeader` 和 `ReadBarrier` 后，原来先做一次
`Node.Status`/标量 Authority 快照，再取得 `raftApplyMu`，随后 `Authority.Status` 又读取一次
`Node.Status`。现在把最终状态读取放到既有 `raftApplyMu` 临界区内，直接用该快照投影完整
Authority 状态并调用 view callback，去掉一次状态锁读取和一次无用标量快照。

最终 term/leader 检查仍发生在 callback 前，`decorateStatus` 继续保留已激活 leader 在
commit→dispatch backlog 窗口的 Ready/Active 语义；VerifyLeader、ReadBarrier、native
watermark、Apply、Sync 和 quorum 确认边界未改变。view 仍串行于 FSM replay/snapshot，未引入
进程内全局锁或分布式 TTL。

验证：`fs/cluster/authority` 普通测试 45.186s、race 测试 56.039s。该步只证明局部状态
读取减少，不提供端到端吞吐或跨机性能资格。
