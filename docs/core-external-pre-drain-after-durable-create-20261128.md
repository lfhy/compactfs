# External publication pre-drain after durable Create（2026-11-28）

`CreateFile` 现在可以把严格复制成功的初始 generation 标为 backend durable。外部 immutable mapping 发布有自己的 pre-drain 边界，不能因为这个标记而跳过。`commitExternal` 在 pre-drain 前只失效当前 durable 标记，不推进 data generation；随后原来的 `sync(ctx, true)` 仍执行 Authority/native durability barrier，并继续报告 Sync 错误。发布成功后原有 `markDirty`、post-publication `SyncMetadata`、durable 标记和失败重试路径不变。

这修复了三条真实边界回归：post-publication Sync 注入失败必须返回、失败后的下一次 `File.Sync` 必须重新取得屏障、History external publish 必须保留全部新 metadata read/Sync rounds。普通 `ExternalSnapshot`/`File.Sync` 对已经 durable 的 Create 仍可复用 generation，不受此路径影响。

验证：三个 `fs/replica` 边界测试、`CGO_ENABLED=0 GOWORK=off go test ./... -count=1`、`go vet ./...` 与纯 Go build 已通过；相关 core/replica race 需在本步提交前重跑。该步不改变卷格式、RPC、Authority quorum、Data RF3 或 native Sync 确认边界。
