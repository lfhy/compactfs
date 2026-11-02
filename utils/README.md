# utils

通用工具；任务池实现位于 `pool.go`，可独立用于其他 Go 程序。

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
