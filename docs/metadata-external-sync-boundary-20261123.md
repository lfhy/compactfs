# External commit 的后续 Sync 边界

2026-11-23 对未提交的外部 chunk 提交优化进行独立审查后，决定不采用：即使复制事务已通过 Authority/Raft 将元数据及 replay marker 写入并完成 native `Sync`，随后的 `SyncMetadata` 仍是独立操作。`replica.Engine.Barrier` 只执行 Authority 读屏障，而 `replica.Engine.Sync` 还在该门禁内调用 base `Sync`；后者可能检查队列、关闭状态、既有写错误，并在新的 fsync 失败时报告错误。Native/Pebble 的后台 Sync 也可能在两个边界之间发现错误。不能只凭已同步事务或一般 `Barrier` 声称保留这些语义。

候选已从工作树撤回，现有 core 发布后仍调用 `SyncMetadata`。该撤回不改变卷格式、协议或产品行为。候选补丁和当时的测试另存于本机 disk4 的 `cpfs-rejected-external-barrier-20261123.HD1uthLJ`，不是基准结果；补丁 SHA-256 为 `3352eca346cb3f02cfc2db00b40965ce53c7f792a25550a332d4e736e621aeb5`。此前旧 A/B harness 的数字不能用于本候选，未进行有效的性能前后比较，也不宣称性能收益。

## 验证

- `TestWeightedRaftDurableUpdateDoesNotReplaceLaterSync` 使用单节点 weighted Authority/Raft、真实 bbolt 元数据库与 scoped engine。成功 Update 已执行真实 Bolt Sync 后，在后续 Sync 注入错误；读取 Barrier 不调用 base Sync，而显式 Sync 报错，下一次 Sync 可重试。
- `TestExternalCommitReportsPostPublicationSyncFailure` 贯穿真实 core、scope、weighted Raft 和 Bolt：pre-drain 与复制 Apply 成功，第三次 post-publication Sync 注入失败，API 返回该错误且已发布的 inode mapping 仍可见。chunk backend 是内存实现，不能据此声称数据对象的物理持久性或掉电恢复。
- 两个测试 `CGO_ENABLED=0 GOWORK=off go test ./fs/replica -run '^(TestExternalCommitReportsPostPublicationSyncFailure|TestWeightedRaftDurableUpdateDoesNotReplaceLaterSync)$' -count=5` 通过；同一选择 `CGO_ENABLED=1 ... go test -race ... -count=3` 通过。另临时去掉 core 的发布后 `SyncMetadata` 作为负控，外部提交测试按预期失败（返回 `nil` 而不是注入错误）；随后恢复源码并重跑通过。

发布后 Sync 报错是已提交或未提交结果不确定的边界，不能推断修改被回滚；重试方必须先查询当前版本并按协议处理冲突。本验证未覆盖真实介质损坏、掉电或跨物理机故障。
