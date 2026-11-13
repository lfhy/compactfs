# stat：Unix socket 诊断服务

继承[存储层约定](../AGENTS.md)和[根约定](../../AGENTS.md)。

- 本包真正拥有 SocketPath、Unix listener、HTTP 端点和请求生命周期，不是 core 的转发入口。Source 只借用 core 的 StatsSnapshot、Logs 和 Sync；不取得引擎、codec、缓存或数据库的关闭权。core 不反向导入本包，不承担监听或 pprof 服务。
- Listen(path, source) 显式启动服务；Server.Close() 停止 listener、取消请求 context，并等待服务与全部 handler 退出后返回，可并发、重复调用。HTTP Shutdown 的2秒宽限结束后关闭连接，但必须继续 join handler；不以超时为由提前释放 Source，同步回调必须响应 context 取消。
- SocketPath 保留原 mountpoint 绝对路径清理、摘要、用户目录及过长路径回退算法。socket 权限为 0600；拒绝活 socket、普通文件和符号链接，关闭只删除本次创建的 socket inode，不改变 stat/log/sync 定位或接管其他服务。
- 挂载位置和服务开始时间由 Server 拥有，只覆盖返回 Stats 顶层的 MountPoint、StartedAt 和 UptimeNanos，不回写 Source 的引擎状态；core 统计的创建时间与监听服务时间分别管理。
- `/stats`、`/logs`、`/sync` 和 goroutine/CPU/heap/allocs profile 保持各自响应与同步边界。自有 mux 只显式注册所需端点，不接管 DefaultServeMux；heap/allocs 使用标准 pprof.Handler，不修改 MemProfileRate 或 GC 配置。统计和 profile 读取不排空存储队列；heap 的 gc=1 只额外运行一次 GC，不是 Sync/fsync。日志游标和过滤使用 core 的有界 ring；Sync 失败或取消必须传播，不能提前确认 backend。
- 监听生命周期由 CLI 组装方或 SDK 调用方显式拥有。FUSE Mount、NBD 卷、Afero New 和 core.Access 都不要求启动诊断；FUSE 元数据请求观察器留在导出适配器的可选能力边界。
- 测试覆盖真实 Unix HTTP、内存 profile 的 gzip/sample types 与运行时文本、heap 强制 GC、原路径算法、已有服务冲突、Source 借用、取消/阻塞请求的关闭与 join，以及停止服务后的资源释放。临时 HOME 和 socket 仅限测试自己创建的路径，不占用用户已有服务。

验证：`CGO_ENABLED=0 GOWORK=off go test ./fs/stat ./fs/core ./export/... ./cmd/...`；监听、取消、关闭和共享状态变更追加相关包的 `CGO_ENABLED=1 GOWORK=off go test -race`。API 用法见 [README](README.md)，维护当前依赖与流程地图。
