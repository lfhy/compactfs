# Direct raw durability isolation (2026-12-14)

这一步只把 direct 控制面与 Data 文件持久化成本分开，不改变产品代码。
测试为 `BenchmarkDirectFixedRawWriteMiss` 的 4 KiB 固定 raw window、20 次、
CGO 关闭、`GOWORK=off`；Local Data 根和临时目录均在 disk2 隔离目录
`/srv/compactfs-xfs/disk2/cpfs-durability-isolation-20261214.161611`。

| fixture | ns/op | MB/s |
| --- | ---: | ---: |
| in-memory Data | 2,705,681 | 1.51 |
| 三个 `backend.Local` Data | 4,339,304 | 0.94 |

同宿主、同一测试 fixture 下，Local Data 增加约 1.63 ms/op（约 60%）。这不是
三台物理机或正式性能资格；它只说明对象文件创建、fsync、目录持久化和 HTTP/RF3
处理确实是确认路径的重要成本。

另一次 `perf stat` 的 50 次 Local 样本（根
`/srv/compactfs-xfs/disk2/cpfs-perf-direct-20261214.161746`）记录 679 次
`fsync`、155 次 `fdatasync`；计数包含 fixture 初始化/关闭，不能换算成每个逻辑
写的固定 syscall 数。`strace -f -c` 版本使 futex 时间膨胀到 82%，属于观测扰动，
只保留 syscall 计数，不采用其耗时结论。

源码路径上，一个 64 KiB direct window 仍依次经历：客户端 `direct.begin` 的
durable writer-lease acquire、三副本 Data PUT/receipt、placement+namespace ordered
range（可选 fused release）以及成功后的本地 lease drop。下一项高收益候选是为连续
窗口设计持久 lease/批量窗口协议，并为每个 crash-prefix 保持精确 lease epoch/fence、
RF3 receipt、namespace CAS、Sync 和 ACK 边界；不能用关闭 Sync、异步确认、TTL 或
进程内锁替代它。该协议尚未实现，也没有把本诊断数字宣称为 100 MB/s。

验证命令：

```text
CPFS_DIRECT_DISK_ROOT=/srv/compactfs-xfs/disk2/cpfs-durability-isolation-20261214.161611/data TMPDIR=... CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/files -run '^$' -bench '^BenchmarkDirectFixedRawWriteMiss(Disk)?/bytes=4096$' -benchtime=20x -count=1 -cpu=1
```

结果 PASS；目录仅含本次隔离测试数据，未接触 `/data1`。
