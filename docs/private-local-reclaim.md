# 独占本地卷的后台块回收

## 适用条件

长期运行的数据库可能反复同步同一日志文件。每次覆盖都会发布新内容地址。旧地址没有引用后仍会占用后端容量。嵌入程序可以用 `option.WithPrivateLocalReclaim(true)` 开启维护，默认关闭。回收在持有卷的 CompactFS 实例中使用一个后台 goroutine，不要求另一个进程打开正在使用的元数据文件。

仅在应用独占元数据、对象目录及整个生命周期，并确保所有内容修改均通过同一个 FileSystem 的文件接口时使用。必须是自管的单一默认命名空间、bbolt、本地 Local 后端、固定块、后端同步，且不启用历史、元数据备份、编码对象缓存或 raw 写回。已有历史和额外对象根会被拒绝。外部直接发布和准备批次也不允许。

**外部元数据副本无法由当前卷发现。** 共享对象池、依赖源对象的外部快照、其他命名空间或绕过文件接口直接更新 Namespace 的调用者必须保持关闭。要做备份，应使用包含数据的自包含备份并实际验证恢复。不能仅复制 metadata.db 再让源卷继续回收。

## 调用方式

```go
// 调用者事先持有整个卷的独占锁。这里的 objects 是 backend.NewLocal 创建的专用后端。
storage, err := core.New(
    option.Config{Chunks: &chunk.Store{Backend: objects, Codec: codec.Raw{}}},
    option.WithMetadata(meta.Options{Path: metadataPath, Engine: meta.EngineBolt}),
    option.WithoutMetadataBackup(),
    option.WithSyncBackend(true),
    option.WithPrivateLocalReclaim(true),
)
```

只有 err 为 nil 时才可使用 storage。先关文件，再关闭 FileSystem，最后释放卷锁。运行期间和关闭后可读取 `storage.LocalReclaimStats()`。接口按本次打开累计，计数包括完成批次、移除块数、移除文件字节数、未入队提示和失败次数。文件字节数不含宿主目录、元数据、文件系统保留空间，也不保证磁盘立即释放同等容量。

这是面向有独占约束的嵌入接口。Afero 可直接使用这样创建的存储实例。FUSE 和块导出的共享配置默认不启用，CLI 和 TOML 不会自动赋予独占假设。远程集群、阵列与有其他保留根的部署不适用。

## 同步顺序与边界

1. 发布新引用或退休最后一个无名 inode 后，只把旧块的内容地址送入容量为 4,096 的内存队列。队列满时放弃提示并更新 Dropped，写线程不扫描对象目录。
2. 每 500 毫秒最多取 1,024 条提示。登记可能回收的内容地址，并等待上一代仍在进行的操作退出。新读写继续执行。
3. 在命名空间读锁内检查当前固定块引用，仍由任一 inode 引用的地址均排除，包含已无名字但仍打开的文件。扫描只访问内存，耗时随当前引用数量增加，可能短暂推迟元数据发布。
4. 物理删除前先完成元数据同步，再次等待可能已取得旧引用的读操作结束。新的写入在去重前撤回同一地址的候选资格。若相同地址恰在删除，则等待该次删除结束后重新探测。不同地址无需等待文件删除。
5. 只按合法内容地址删除已退休的普通文件，然后同步涉及的目录。同步失败会停止维护并记录错误，关闭时返回错误。失败后先检查卷健康，不得仅按文件年龄清理。

此任务不改卷格式，不降低同步强度。它不删除业务记录，不识别数据库 TTL、索引、CDC 或事务语义。队列不会跨进程重建，关闭、崩溃、历史遗留、未发布对象以及满队列都可能留下可回收空间。不要将后台任务当作完整的离线盘点。新一轮打开时是否启用由本次配置决定。

## 验证

```bash
CGO_ENABLED=0 GOWORK=off go test -count=3 ./fs/core -run '^TestPrivateLocalReclaim'
CGO_ENABLED=1 GOWORK=off go test -race -count=2 ./fs/core -run '^TestPrivateLocalReclaim'
CGO_ENABLED=0 GOWORK=off go vet ./fs/core ./fs/meta ./fs/option
```

用例覆盖不同 inode 的重复内容、最后一个无名句柄、延迟读、回收中重新写入同一内容、元数据同步失败、截断、取消、满队列、历史和其他保留根、并发重用，以及元数据同步后和物理删除后终止子进程再重开。进程终止不等价于主机断电。
