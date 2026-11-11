# cmd/backup：离线备份命令

继承[命令约定](../AGENTS.md)。

create/list 的 Init/Run 实现在本包。create 先校验原 Profile 再禁用原压缩 worker/备份调度器；本地源必须存在，不得初始化空卷冒充备份。用 core 归一化 raw 依赖后建立真实 backend snapshot，创建完成/Runtime 关闭后才返回成功。list 仅打开对象后端。

list 复用共享 backend 配置；本次打开的后端若实现 io.Closer，返回时关闭并传播错误。create 通过 Runtime 管理自有资源，先排空 core 再释放；注入后端保持借用关系。

验证：`CGO_ENABLED=0 GOWORK=off go test ./cmd/backup`；跨命令接线执行 `go test ./cmd/...`，生命周期或并发变更追加对应包的 `CGO_ENABLED=1 GOWORK=off go test -race`。
