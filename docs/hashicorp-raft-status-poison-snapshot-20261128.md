# HashiCorp RaftStatus poison snapshot（2026-11-28）

HashiCorp `RaftStatus` 的诊断投影现在只读取一次 process-local poison 状态，并同时用于
`Ready` 和 `Error` 字段。此前同一次状态投影会重复取得同一只读锁；两次读取还可能在
poison 正好发布的窗口产生不一致的诊断组合。

这只影响诊断快照，不参与 `Check`、`ViewBarrier`、`Transact`、VerifyLeader、quorum、
native Apply、Sync 或 RF3 确认。没有新增锁、TTL、wire/卷格式或分布式语义；该步仅属本机
状态轮询的局部优化。
