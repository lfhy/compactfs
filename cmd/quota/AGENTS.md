# cmd/quota：容量与压缩比命令

继承[命令约定](../AGENTS.md)。

show/ratio 读取真实 metadata/backend 统计；set 使用默认或显式配置修改 fuse.quota_bytes。与 config 共用 conf 的配置参数选择和安全创建，容量值统一 ParseBytes，不把逻辑 quota 与 raw/cache 占用混淆。

show/ratio复用SPDK等共享backend配置，拥有并关闭本次打开的连接型后端，统计结束/失败后释放池连接并传播关闭错误；set仍只修改配置，不连接对象服务。

验证：`CGO_ENABLED=0 GOWORK=off go test ./cmd/quota`；跨命令接线执行 `go test ./cmd/...`，生命周期或并发变更追加对应包的 `CGO_ENABLED=1 GOWORK=off go test -race`。
