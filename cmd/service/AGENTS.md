# cmd/service：开机挂载管理命令

继承[命令约定](../AGENTS.md)。

enable 只解析并校验完整挂载配置，再调用 automount.Prepare/Update，不打开第二个 metadata writer 或立即挂载。disable 不依赖配置内容，配置已删或损坏也可移除本卷条目，不卸载现有卷。测试必须用 crontab 替身。

验证：`CGO_ENABLED=0 GOWORK=off go test ./cmd/service`；跨命令接线执行 `go test ./cmd/...`，生命周期或并发变更追加对应包的 `CGO_ENABLED=1 GOWORK=off go test -race`。
