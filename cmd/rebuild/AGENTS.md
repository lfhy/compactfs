# cmd/rebuild：离线元数据重建命令

继承[命令约定](../AGENTS.md)。

拥有真实 Init/Run；校验 backend 和 metadata 选项，再枚举 backend snapshot。多卷必须显式 volume-id，指定 snapshot 必须存在；在 writer 锁内恢复并保留旧库，不能静默改选其他卷。

验证：`CGO_ENABLED=0 GOWORK=off go test ./cmd/rebuild`；跨命令接线执行 `go test ./cmd/...`，生命周期或并发变更追加对应包的 `CGO_ENABLED=1 GOWORK=off go test -race`。
