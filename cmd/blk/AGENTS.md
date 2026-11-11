# cmd/blk：块导出命令

继承[命令约定](../AGENTS.md)。

serve、attach、detach、info、list 的真实 NBD/内核设备生命周期归本包；通用数据配置复用 storage.Profile/OpenExport，serve 前显式调用 Export.StartDiagnostics，关闭时先等待 NBD 请求退出，再由 Export.Close 停诊断并关闭引擎。--device 只使用确认空闲且本次归属的设备/别名；退出只能清理自己创建的对象。只读与请求并发、超时、几何检查保持原边界，远程模式不得回退本地卷。

--statfs-mode / block.storage.statfs_mode 复用共享配置，默认 logical，可选 physical；只选择 core.StatFS 显示，不能改变 NBD 卷大小、guest 的 df 或原有配额准入。

验证：`CGO_ENABLED=0 GOWORK=off go test ./cmd/blk`；跨命令接线执行 `go test ./cmd/...`，生命周期或并发变更追加对应包的 `CGO_ENABLED=1 GOWORK=off go test -race`。
