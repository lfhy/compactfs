# cmd/metadata：元数据导出导入迁移命令

继承[命令约定](../AGENTS.md)。

export/import/migrate 的真实流程归本包；export 以 core 处理 raw 依赖，维护策略在原配置校验后应用。源/目标路径不得嵌套、覆盖；迁移裸引擎要求数据已排空。目标引擎必须明确，切换配置不自动执行，新路径使用新 raw owner/cache。

验证：`CGO_ENABLED=0 GOWORK=off go test ./cmd/metadata`；跨命令接线执行 `go test ./cmd/...`，生命周期或并发变更追加对应包的 `CGO_ENABLED=1 GOWORK=off go test -race`。
