# TransactBatch domain validation lock scope（2026-11-30）

`Authority.TransactBatch` 现在在编码前一次性读取 `a.domains`，验证完整 caller-planned
range 的 domain 注册、空值和长度，再在无锁循环中复制 payload、计算 hash 和编码。注册表在
consensus/activation 后不可变，因此该顺序不改变 admission 结果，也不跨越
`Lease/Fencing`、term、quorum、native Apply/Sync、RF3 或 indeterminate-prefix 边界。

这是一个极小的本地锁范围优化：它最多移除每个 batch entry 的一次 `RLock/RUnlock`，没有
端到端吞吐资格。`TestTransactBatchPlanRejectionNeverProposesOrReplaysPrepare` 和完整
TransactBatch normal/race 回归仍覆盖缺域、空域、长度、字节上限、取消、native durability
与 crash prefix。
