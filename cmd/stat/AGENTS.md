# cmd/stat：运行状态命令

继承[命令约定](../AGENTS.md)。

实际查询 daemon 控制接口并管理 watch/detail/json 输出，HTTP 连接和公共统计渲染复用 control。FUSE metadata callback 是 daemon 实际收到的请求计数，不能将客户端 VFS 命中算作数据库命中。

验证：`CGO_ENABLED=0 GOWORK=off go test ./cmd/stat`；跨命令接线执行 `go test ./cmd/...`，生命周期或并发变更追加对应包的 `CGO_ENABLED=1 GOWORK=off go test -race`。
