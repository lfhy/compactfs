# cmd/control：共享诊断传输与展示组件

继承[命令约定](../AGENTS.md)。

没有 CLI Command。Request/JSON 拥有 Unix socket 上的 HTTP 控制请求、上下文/超时与响应体关闭；地址直接使用 fs/diagnostics.SocketPath，保留原有 CLI socket 定位语义。PrintStats/PrintStatsBrief/PrintLogEntry 等实现真实公共结果展示，stat/log/sync/umount 各自执行命令策略。本包不打开存储、启动诊断服务、调整持久性或分派命令名。

验证：`CGO_ENABLED=0 GOWORK=off go test ./cmd/control`；跨命令接线执行 `go test ./cmd/...`，生命周期或并发变更追加对应包的 `CGO_ENABLED=1 GOWORK=off go test -race`。
