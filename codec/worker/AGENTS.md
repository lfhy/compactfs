# worker：独立算法进程与协议

继承[根约定](../../AGENTS.md)与 [codec 指南](../AGENTS.md)。

## 架构与入口

- `client.go`、`server.go` 提供 Unix socket 上的版本化 HTTP 编解码协议与能力协商。
- `file*.go`、`result.go`、`decode_*.go` 实现可选 FD 输入/输出与普通 body 回退。
- `process.go` 启动、监督和重启算法进程；`device_lock.go` 管理设备租借。
- 生产代码只依赖 codec 等算法组件，不拥有文件命名空间和 backend 持久化状态。

## 开发思路

- 协议变更同时维护版本、能力声明、客户端回退和输出长度验证；新算法不必改变文件系统进程。
- Linux FD 传递明确谁关闭、谁 mmap、何时 unmap；输入必须只读且在事务期间不可变。
- 请求大小、并发、超时和重试都有界；进程退出、取消和重连必须释放连接及文件资源。
- 设备租借与替换进程的顺序要避免两个 worker 同时操作同一板卡；不能提前确认 backend 已提交。

验证：`CGO_ENABLED=0 GOWORK=off go test ./codec/worker ./cmd/...`；并发或进程生命周期变化追加 race 测试。使用与升级见[worker 指导](../../docs/worker.md)。
