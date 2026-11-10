# cmd/log：运行事件命令

继承[命令约定](../AGENTS.md)。

实际查询和跟随 daemon 事件，保留 after/errors/limit/json/follow 的边界；共享请求与日志行展示归 control。尊重超时、取消和服务退出，不持有卷或打开第二个 writer。

验证：`CGO_ENABLED=0 GOWORK=off go test ./cmd/log`；跨命令接线执行 `go test ./cmd/...`，生命周期或并发变更追加对应包的 `CGO_ENABLED=1 GOWORK=off go test -race`。
