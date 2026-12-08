# 写路径整文件 scalar/batch 对称 A/B（2026-12-08）

## 结论

在同一个三 voter、真实 bbolt Authority/native/placement/meta、三副本
`backend.Local` Data 的 fixture 上，整文件 K=8 batch 通道把每文件耗时从
14.127 ms 降到 5.179 ms（中位），文件吞吐从 70.78 提升到 193.1 files/s，
比值 2.73x。三轮交替运行（scalar→batch→scalar→batch→scalar→batch）方向一致；
leader native/meta 引擎从每文件 2 commits + 3 syncs 降到每 8 文件 2 commits + 3 syncs。

这是同宿主、HTTP loopback、进程内 Raft link 的控制面/本地落盘证据；不是跨机、
掉电或正式性能资格。没有修改产品代码、Sync、RF3、Lease/Fencing、确认边界或卷格式。

## 被测路径

- 新文件、fixed/raw、单窗口 4 KiB，payload 每个文件唯一（避免 canonical-object
  hit 使 batch 通道以 `EAGAIN` 拒绝）。
- scalar：`Client.CreateDataWriteClose`；
  batch：`Client.CreateDataWriteCloseBatch`（K=8）。
- 两者都要求 `WholeFileCloseDurableClosed`、`Closed=true`，且
  `WholeFileClosePath == combined`；任何 capability fallback 或 ordinary
  fallback 都会直接失败，因此不会把 scalar 路径误记为 batch。
- fixture：`newConsensusFixtureAtRoot`，三个真实 voter，真实
  `authority.db/native.db/placement.db/meta.db`，三份 `backend.Local` Data。
- 每个 sub-benchmark 独占一个 `os.MkdirTemp(CPFS_WHOLEFILE_BENCH_ROOT, ...)`
  目录，结束即删除；不设置该环境变量时 benchmark 直接 skip，防止数据落到非隔离盘。

## 环境

- 源码：`d4da7dc6` + 本测试变更（测试专用）。
- Go 1.26.0 linux/amd64，`CGO_ENABLED=0 GOWORK=off`。
- CPU：Intel Xeon Gold 6336Y @ 2.40GHz（96 逻辑核）。
- 数据根：`/srv/compactfs-xfs/disk4/mw-wholefile-lane-20261208`（XFS/NVMe，
  运行后 fixture 临时目录已清空，保留空根目录作为位置记录）。
- 每轮每 lane 20 次操作，batch lane 即 160 个文件；运行前后目录内无残留文件。

命令：

```bash
CPFS_WHOLEFILE_BENCH_ROOT=/srv/compactfs-xfs/disk4/mw-wholefile-lane-20261208 \
CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/files -run '^$' \
  -bench 'BenchmarkDirectWholeFileWriteLanes/files=1$' -benchtime=20x -count=1
CPFS_WHOLEFILE_BENCH_ROOT=/srv/compactfs-xfs/disk4/mw-wholefile-lane-20261208 \
CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/files -run '^$' \
  -bench 'BenchmarkDirectWholeFileWriteLanes/files=8$' -benchtime=20x -count=1
```

## 三轮交替结果

| 轮次 | scalar ms/file | scalar files/s | batch ms/file | batch files/s | 比值 |
|---|---:|---:|---:|---:|---:|
| 1 | 14.744 | 67.82 | 5.179 | 193.1 | 2.847x |
| 2 | 14.127 | 70.78 | 5.257 | 190.2 | 2.687x |
| 3 | 13.712 | 72.93 | 5.064 | 197.5 | 2.708x |
| 中位 | 14.127 | 70.78 | 5.179 | 193.1 | 2.728x |

活动 leader 的 native/meta 引擎计数（`BoltEngine.CommitCount` 与
fixture 的 Sync 计数）：

| lane | meta commits/file | meta syncs/file | 每 8 文件实际次数 |
|---|---:|---:|---:|
| scalar | 2.000 | 3.000 | 16 commits / 24 syncs |
| batch K=8 | 0.250 | 0.375 | 2 commits / 3 syncs |

即 batch 通道把每批两段有序范围（create+writerlease、placement+mapping）
和对应的 Sync 边界精确摊销到 8 个文件；不是靠跳过提交或同步。

分配（每文件，batch 总量除以 8）：

| lane | B/file | allocs/file |
|---|---:|---:|
| scalar | ~2.53–2.62 MB | ~15,300 |
| batch K=8 | ~1.78 MB | ~11,600 |

## 解释与边界

- batch 通道共享两段有序范围：一次 create+writerlease batch、一次
  placement+namespace mapping batch。每文件仍有独立 begin/prepare、三次 RF3 PUT、
  fresh core Sync/Close，所以“确认即持久”、Lease/Fencing、CAS 和副本数不变。
- 收益来自把两段共识/Raft/bbolt 提交摊销到 8 个文件，而不是关闭或弱化任何同步。
- 每文件仍有独立 begin/prepare、三次 RF3 PUT、fresh core Sync/Close；
  commit/sync 计数只统计 leader 的 native/meta bbolt 引擎，不含 placement.db、
  raft.db 或三副本 Data fsync。
- 没有把该结果外推为 32-writer 或生产集群吞吐。
- 同宿主 loopback、进程内 Raft link、单个 XFS/NVMe 数据根；
  跨物理机、物理掉电、正式性能矩阵、长时间稳态仍为 OPEN。

