# cmd/backup：离线备份命令

继承[命令约定](../AGENTS.md)。

create/list 的 Init/Run 实现在本包。create 先校验原 Profile 再禁用原压缩 worker/备份调度器；本地源必须存在，不得初始化空卷冒充备份。用 core 归一化 raw 依赖后建立真实 backend snapshot，创建完成/Runtime 关闭后才返回成功。list 仅打开对象后端。

共享backend配置包含SPDK；list拥有本次打开的连接型backend并在返回时关闭、传播关闭错误。create通过Runtime持有连接，先排空core再释放；不借此初始化或格式化原生设备。

验证：`CGO_ENABLED=0 GOWORK=off go test ./cmd/backup`；跨命令接线执行 `go test ./cmd/...`，生命周期或并发变更追加对应包的 `CGO_ENABLED=1 GOWORK=off go test -race`。
