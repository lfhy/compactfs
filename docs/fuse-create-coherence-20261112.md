# FUSE 创建句柄的读写一致性

本文保存 `f053efa` 及其前置版本统一 DIRECT_IO 的历史修复与原始验证；下文的“修复版”指该历史版本。后续[数据缓存策略](cache-policy.md)将本地默认改为统一 cached/write-through，新增显式 direct 选项，远端继续强制 DIRECT_IO；历史 JSON 和失败不改写。

`Node.Create` 与 `Node.Open` 现在共用 `fileOpenFlags`，本地、远端及有无 staging 均返回 `FOPEN_DIRECT_IO`；配置 staging 时再追加 `FOPEN_PARALLEL_DIRECT_WRITES`。此前本地无 staging 的 Create 返回 0，而后续 Open 返回 DIRECT_IO，留下同一 inode 的缓存读者与直接写者。共享 core 继续管理可变数据和不可变块缓存；不增加存储选项，不改变确认边界、卷格式或 Afero/NBD 行为。

成功 `pwrite` 返回后，另一个已打开 FD 的普通 `pread` 应看到新字节；这不是必须先 `fsync` 才成立的持久性要求。完整 Pebble 基线的 generic/209 在这条路径报 `reader found old byte at pos 5517312`，Bbolt 同例原先通过，不能由此归因为 Pebble 数据库本身。

## 旧版复现与证据边界

基线为 `ac5cd85cf0943b001b56cd195ae9600d821cf565`。独立回调测试明确发现本地、无 staging 时 Create=0、Open=1；其余三种接入组合原本已一致。

真实内核小测试让 reader 保留首个 Create FD，在另一个 FD 的 WRITE 进入共享 core 前读旧零页，释放后等待 pwrite ACK，再 pread 核对新字节。此受控窗口在旧版也全部通过；普通 prime→write→read 的旧版测试同样通过。debug 记录显示写后属性刷新可以令内核丢弃旧缓存，因此这些小测试不能充当旧 generic/209 的复现。

另在每次新建的独立 Local 后端卷上直接执行上游原版 `src/aio-dio-regress/aio-dio-invalidate-readahead`。上游 checkout 为 `d07dca72d2455f4ba8c660ad4c008541ccccb707`。仅用外部 `LD_PRELOAD` shim 控制两个 `open64` 的先后：reader-first 让 `O_CREAT|O_RDONLY` 完成后，writer 才以 `O_DIRECT|O_CREAT|O_RDWR|O_TRUNC` 打开；writer-first 顺序相反。shim 原样调用实际 open，不修改 pwrite、pread、内容、时间戳、耗时判断或官方程序。旧版 reader-first 在 Bbolt 与 Pebble 均实际读到旧字节；每次 helper 正常关闭，自有挂载清空。

这不是执行上游 `check generic/209`，不修改既有完整报告。原版程序的 8 MiB 数据、页大小读写、线程间已完成写入通知及 30 秒循环保持不变。fixture 使用 raw codec、4 MiB chunk、4 workers、队列32、32 MiB decoded cache、无 staging/history、`SyncBackend=true`；程序不主动 fsync。不清全机缓存，不测试吞吐。

| 元数据引擎 | 旧版 reader-first | 修复版 reader-first | 修复版 writer-first |
| --- | --- | --- | --- |
| Bbolt | 2.61 秒失败，旧字节位置1757184 | 原版30秒循环通过 | 原版30秒循环通过 |
| Pebble | 1.63 秒失败，旧字节位置131072 | 原版30秒循环通过 | 原版30秒循环通过 |

## 验证

修复版的实际回调、双引擎 × staging 开关 × 两种创建顺序的普通读写、现有双引擎共享 mmap 双向可见与卸载重开、真实阻塞 mmap 取消均做独立验证。客户端 I/O 在子 test 进程执行；匿名对齐写缓冲只在 pwrite 返回后释放。父进程持有 FUSE 服务和 core，取消时先卸载本次挂载，再 kill/wait 子进程；服务 join 后才关闭 core/staging，不操作 `/cpfs`。

可在新挂载上运行：

```bash
CGO_ENABLED=0 GOWORK=off COMPACTFS_TEST_FUSE=1 go test ./export/fuse \
  -run '^(TestCreateAndOpenShareDirectIOPolicy|TestMountedCreateReadAfterWrite|TestMountedSharedMmap|TestMountedMmapFaultCancellation)$' \
  -count=1 -timeout=30s
CGO_ENABLED=1 GOWORK=off COMPACTFS_TEST_FUSE=1 go test -race ./export/fuse \
  -run '^(TestCreateAndOpenShareDirectIOPolicy|TestMountedCreateReadAfterWrite|TestMountedSharedMmap|TestMountedMmapFaultCancellation)$' \
  -count=3 -timeout=45s
```

逐轮结果、日志与源码/二进制摘要见 [验证记录](fuse-create-coherence-20261112.json)。独立程序的固定顺序对照与真实字节校验支持这次打开策略修复，不意味着其他 mmap、异步缓存或全部 xfstests 语义已经通过。

上述定向测试通过，含 mounted/mmap/取消的 race 连续3次通过（34.902秒）；全量纯 Go test、vet 和构建通过。首次全量 test 在未修改的 data 网络门禁测试初始化 PUT 时遇250ms超时/EOF；原失败日志保留，同源码全量重跑通过，不将首次失败隐藏成首轮全通过。
