# 远程 FUSE 容量可见性（2026-12-14）

远程 `files.Client` 现在实现可选的 `core.StatFSProvider`。Files 服务在
`volume` 握手中从权威 `core.FileSystem` 采样 `FSStats`，客户端的 `StatFS`
会重新读取该样本；FUSE 的 `statfs(2)` 因此可以把真实的逻辑/物理容量转换给
`df -Th`，而不是把“没有容量 RPC”误显示为零容量。

这是一个向后兼容的 JSON 能力字段：旧服务不返回 `statfs`，新客户端返回
`backend.ErrNotSupported`，FUSE 继续显示未知容量；后端真正的 I/O 错误仍然
向上传递。容量样本只读、不扫描目录、不等待后台上传，也不改变写入或 fsync
确认边界。

验证：

```bash
CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/files \
  -run 'TestRemoteStatFSReportsAuthoritativeCapacity'
```

测试使用隔离临时 Local backend，断言总量、空闲量和可用量非零且顺序合法；不
代表 GPU 主机、跨物理机或正式性能资格。
