# cmd/worker：独立算法 worker 命令

继承[命令约定](../AGENTS.md)。

解析 Unix socket、算法、FPGA 与预测配置并创建实际算法服务；使用 storage 的 codec/PredictionOptions 构造。不在算法库设置 GOMAXPROCS，仅本独立进程可配置；设备打开之前取得跨进程租约。父进程 FD 关闭或信号退出时先停止请求再关闭 codec/设备。

验证：`CGO_ENABLED=0 GOWORK=off go test ./cmd/worker`；跨命令接线执行 `go test ./cmd/...`，生命周期或并发变更追加对应包的 `CGO_ENABLED=1 GOWORK=off go test -race`。
