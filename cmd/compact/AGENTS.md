# cmd/compact：离线元数据回收命令

继承[命令约定](../AGENTS.md)。

拥有真实 Init/Run；只复用 storage.MaintenanceConfig schema。取得 writer 锁后 bbolt 重建保留旧库、Pebble 原生 compact、native 事务日志检查点，并报告前后磁盘量。该操作不要求无关 backend 配置通过校验，不启动 core/codec。

验证：`CGO_ENABLED=0 GOWORK=off go test ./cmd/compact`；跨命令接线执行 `go test ./cmd/...`，生命周期或并发变更追加对应包的 `CGO_ENABLED=1 GOWORK=off go test -race`。
