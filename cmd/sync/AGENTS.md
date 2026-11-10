# cmd/sync：同步命令

继承[命令约定](../AGENTS.md)。

实际调用 daemon backend sync 并报告结果；HTTP 连接复用 control。成功表示后台提交已确认，不与 local fsync 或客户端写返回混淆；失败必须传播，不在命令内重新打开卷。

验证：`CGO_ENABLED=0 GOWORK=off go test ./cmd/sync`；跨命令接线执行 `go test ./cmd/...`，生命周期或并发变更追加对应包的 `CGO_ENABLED=1 GOWORK=off go test -race`。
