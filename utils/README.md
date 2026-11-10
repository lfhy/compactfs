# utils

通用工具，包含任务池、本地持久化辅助函数和不可变文件只读视图，
父包可独立用于其他 Go 程序，仅依赖标准库。
独立子包 [`utils/raft`](../docs/weighted-raft.md) 实现固定成员加权共识，使用 bbolt/XXH3，
通过 opaque command、Apply 与 Call 接口接入业务，不导入文件系统或网络协议包。

导入路径：`github.com/lfhy/compactfs/utils`。

进程内有界任务池，供文件读写调度使用，只依赖 Go 标准库。独立算法进程由
[`codec/worker`](../codec/worker/README.md) 管理。

- `NewPool(ctx, workers, queue)` 创建固定并发数、有限队列容量的任务池。
- `SubmitContext` 支持取消入队等待，已接收任务的所有权仍由池管理。
- `Wait` 停止接收新任务并等待完成；`Close` 先取消任务上下文再等待。
- 首个任务错误会取消池上下文，后续已入队任务仍会执行以释放资源。任务需要
  处理取消并完成自己持有的缓冲区或其他资源的清理。

```go
import "github.com/lfhy/compactfs/utils"

pool, err := utils.NewPool(ctx, 8, 128)
if err != nil {
    return err
}
defer pool.Close()
if err := pool.SubmitContext(ctx, func(jobCtx context.Context) error {
    return persist(jobCtx)
}); err != nil {
    return err
}
return pool.Wait()
```

本地持久化函数：

- `MkdirAll(path, mode)`：创建缺失目录，并同步新目录及第一个已有父目录，
  保证完整目录链的目录项得到持久化。
- `SyncDir(path)`：同步目录项，供创建文件或原子重命名后建立持久化边界。

backend、元数据日志和原始写回缓存共享这两项工具；函数保留原有目录同步语义。

`LockState(path)` 在 Unix 上为 `path + ".lock"` 取得非阻塞进程间独占锁，
目录和新锁文件分别使用 0700/0600。锁被其他进程持有时返回错误；成功后必须调用
返回的 release 函数释放 FD，可以重复或并发释放。释放保留锁文件，后续所有者继续
锁同一 inode。其他平台明确返回不支持；调用方仍负责业务路径及符号链接校验。

`FileBytes(file, size)` 从 offset 0 借用已验证大小的不可变文件内容，不改变当前 seek offset。
Linux 优先只读 mmap，失败或其他系统复制。成功后必须调用返回的 release 函数一次；
之后不可再访问切片。借用期间可以关闭 FD 或移除文件名，不能修改/截断底层 inode。
chunk 编解码与历史校验共用此工具；这只是文件视图优化，不代表整个文件系统零复制。
