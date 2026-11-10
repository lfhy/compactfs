# 显式启动诊断服务

公开包 `github.com/lfhy/compactfs/fs/diagnostics` 提供 Unix socket 上的 HTTP 统计、日志、同步和 pprof 服务。它借用 `Source` 的 `StatsSnapshot`、`Logs` 和 `Sync`，不负责创建或关闭文件引擎。

CLI 的本地 mount 先打开存储和诊断，再调用 FUSE Mount；二者就绪后才发布挂载成功。诊断启动失败不进入挂载，FUSE 失败由 Export.Close 清理诊断。blk 在开始 NBD serve 前启动诊断；stat/log/sync 仍通过相同 socket 访问。远程 Export 保留原行为，不创建本地诊断 socket。库调用 `core.New`、`fuse.Mount` 或 `afero.New` 都不会隐式打开诊断 listener，SDK 按需调用 `diagnostics.Listen(path, source)`。

`Source` 是一个借用接口：

```go
type Source interface {
    StatsSnapshot() core.Stats
    Logs(after uint64, limit int, errorsOnly bool, pathFilter string) core.LogSnapshot
    Sync(context.Context) error
}
```

本地 `*core.FileSystem` 可直接作为 Source。导入 `github.com/lfhy/compactfs/fs/diagnostics` 后，在已有引擎上显式启动：

```go
server, err := diagnostics.Listen(root, storage) // root 为绝对卷路径
if err != nil {
    return err // storage 仍由原调用方负责关闭
}
// 使用应用视图或导出；退出前先停止新的文件操作并关闭其句柄。
diagnosticsErr := server.Close()
storageErr := storage.Close()
return errors.Join(diagnosticsErr, storageErr)
```

调用方拥有返回的 `Server`，在关闭被借用的引擎前调用 `Server.Close()`：先停止监听并取消请求，再等待 HTTP handler 退出。关闭可并发、重复调用；2秒 HTTP 关闭宽限后会强制关闭连接，并继续等待所有 handler，Source.Sync 必须响应 context 取消。应用也应先停止数据访问和导出句柄，避免关闭时仍有新的引擎使用者。诊断服务不会代为关闭 core、缓存或 codec；同步失败和关闭错误由调用方处理。

`diagnostics.SocketPath(path)` 保留原 socket 定位规则：清理绝对路径并取摘要，默认放在 `~/.compactfs/run`，路径过长时回退到临时目录。socket 权限为 0600，原 stat/log/sync 参数与输出字段保持。服务只覆盖统计响应的挂载位置及服务开始/运行时间，不修改被借用引擎的统计状态。

| 端点 | 用途 |
| --- | --- |
| `/stats` | 累积统计快照，不等待后台队列排空 |
| `/logs` | 有界日志 ring 的游标查询与过滤 |
| `/sync` | 按既有语义封口并等待后台提交，传播失败或取消 |
| `/goroutines` | goroutine 诊断 |
| `/debug/pprof/profile` | 进程 CPU profile |

core 保留统计、原子计数和日志 ring；HTTP、socket 与 pprof 归本包，依赖单向为 `diagnostics → core`。文件语义接口 `core.Access` 不再要求 `StartDiagnostics` 或 FUSE 请求计数；FUSE 在构造时发现可选计数观察器，远程实现不必增加空方法。

调用边界见[目录与 API 迁移](../../docs/layout.md)，开发约定见[本包指南](AGENTS.md)。
