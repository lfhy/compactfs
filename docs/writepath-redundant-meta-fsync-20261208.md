# 写路径：消除无提交时的冗余 meta.db fsync（2026-12-08）

## 问题

`BoltEngine.Sync` 是“确认即持久”的屏障。此前它无条件执行
`db.Sync()`：即使自上一次成功 fsync 之后没有任何 bbolt 事务提交，也会再发一次
file sync。一次 4 KiB direct 写路径里会依次出现 snapshot drain 屏障与 mapping
提交屏障；两者之间没有新提交时，前者的 fdatasync 是纯冗余。

bbolt 以 `NoSync` 打开（`SyncPolicy != SyncAlways`），但事务提交仍会把页写入文件；
显式 `Sync` 才是持久屏障。因此“自上次成功屏障以来没有新提交”可以证明文件字节
已经没有未落盘变化。

## 改动

`fs/meta/bolt.go`：

- 每个成功的 bbolt 事务提交递增 `commitSeq`；`Sync` 在持有 `syncMu` 后读取它；
- 若 `commitSeq == syncedSeq`，直接返回，不再调用 file sync；
- 只有 file sync 成功后才推进 `syncedSeq`；失败保持旧序号，重试会真正再次 sync；
- 首次 `Sync` 强制真实 sync（覆盖 bbolt `Open` 自身写入的元数据）；
- 并发提交与 sync 竞争时，提交会让 `commitSeq` 超过已存序号，下一次边界仍会覆盖它，
  所以不会丢一次已确认写的持久化。

新增测试 `TestBoltSyncSkipsRedundantFileSyncAndRetriesFailure`：首个边界真实 sync、
无提交的第二个边界跳过、同步/异步提交后各需要一个新边界、失败 sync 后的重试必须
真的再 sync。`Sync` 边界、RF3、Lease/Fencing、SyncPolicy 语义与卷格式均未改动。

## 实测（配对 A/B）

- 旧：`e268aa63` 构建的 `fs/cluster/files` 测试二进制；
  新：同一 HEAD + 本改动。
- 同一宿主窗口内 `old → new` 交替三轮；`BenchmarkDirectFixedRawWriteMiss/bytes=4096`
  `-test.benchtime=25x`；`strace -f -y -e trace=fdatasync`。
- 隔离根：`/srv/compactfs-xfs/disk4/writepath-20261208d`；Memory RF3 Data、
  bbolt `meta.db`/`index.db` 落 disk4。

| 轮次 | old meta.db fdatasync | new meta.db fdatasync | old 总计 | new 总计 |
|---|---:|---:|---:|---:|
| 1 | 64 | 36 | 117 | 89 |
| 2 | 64 | 37 | 117 | 90 |
| 3 | 63 | 36 | 116 | 89 |

每轮 25 次计时写：旧约 2.55 次 `meta.db` fdatasync/写，新约 1.45 次/写（约 −43%）。
剩余量对应每次已确认写自己的 mapping 提交屏障，加上 setup/CreateData。

延迟（无 strace，同窗口交替，取 6 个样本中位）：

| | old | new |
|---|---:|---:|
| ns/op | 2,256,000 | 2,299,000 |

本机 XFS/NVMe 单次 fdatasync 占比很小，且该 micro 的 entry chunk 数随迭代增长，
因此没有可宣称的延迟收益；本步只声明可复现的系统调用次数下降与不弱化的持久边界。

## 边界

- 同宿主、单进程、loopback RPC、Memory RF3 Data；不是多进程/跨机、掉电或正式性能资格。
- 不关闭 Sync、不放宽 RF3/Lease/Fence，也不改变“确认即持久”的定义；若两次屏障之间
  确有提交（含其他文件的异步提交），该边界仍会 fsync。
