# Create durable generation（2026-11-27）

`FileSystem.CreateFile` 已经通过命名空间 engine 完成一次成功的 metadata `Update`。对于严格复制的 `replica.Engine`，这个 `Update` 只有在 Authority proposal/native Apply 以及底层 `Sync` 完成后才会成功，并由显式 `meta.DurableReplicatedCommitter` 能力声明。新文件此时没有 backend chunk，因此可以把首个 Handle 的当前代际标记为已覆盖的 durable generation。

该标记只影响同一 Handle、同一代且没有新 mutation 的后续 `ExternalSnapshot`、`Sync` 或 `Close`。它不跳过 Authority quorum、native Apply、backend receipt、RF3、fencing 或任何新写入的确认。`WriteAt`、属性/拓扑修改、external publish、失败的 Sync 都会推进或失效 dirty generation；随后请求重新走原 barrier。没有显式 capability 的 local、eventual、未知 wrapper 仍在 CreateFile 后标 dirty，保守保持旧行为。

本步新增 `fs/core/sync_generation_test.go` 回归：严格 capability 下首个 external snapshot 与重复 Sync 不增加 metadata Sync；创建后写入会让下一次 snapshot 重新建立 barrier。既有普通 engine 的首次 Sync、失败重试和后续 mutation 测试保持通过。

这是一个确认边界不变的局部重复 barrier 修复，当前提交尚未绑定真实多进程端到端吞吐资格。真实 A/B 只使用 `/srv/compactfs-xfs/disk4` 隔离目录；不触碰 `/data1`。
