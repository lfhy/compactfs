# 多目录 Coalescing 写路径 A/B（2026-12-09）

本记录验证 `feat(files): batch creates across multiple parents` 的实际效果。
同一二进制（提交后构建）、同一 `fs/cluster/files` 三 voter + 三 RF3 Local
fixture、同一 disk4 隔离根，32 writers × 10 ops、32 parents、每文件 4 KiB、
coalescer 200µs/max8。A 组通过 test-only
`CPFS_WHOLEFILE_BENCH_DISABLE_MULTI_PARENT=1` 强制旧的单 parent key
（每个 parent 只能形成 singleton group，实际逐项 scalar）；B 组启用
multi-parent capability。

## 结果（3 次独立运行）

| 组 | files/s | proposals/file | entries/file | meta-commits/file | meta-syncs/file | p50 ms | p99 ms |
|---|---:|---:|---:|---:|---:|---:|---:|
| 旧单 parent key | 100.9 | 2.281 | 4.281 | 2.000 | 3.000 | 304.4 | 526.2 |
| 旧单 parent key | 104.6 | 2.275 | 4.275 | 2.000 | 3.000 | 288.4 | 536.7 |
| 旧单 parent key | 106.6 | 2.275 | 4.275 | 2.000 | 3.000 | 283.7 | 529.3 |
| multi-parent | 229.3 | 0.3812 | 2.381 | 0.2500 | 0.3750 | 141.7 | 181.4 |
| multi-parent | 228.7 | 0.3812 | 2.381 | 0.2500 | 0.3750 | 140.2 | 210.3 |
| multi-parent | 241.6 | 0.3812 | 2.381 | 0.2500 | 0.3750 | 135.5 | 173.9 |

中位数 files/s：旧 104.6 → 新 229.3（约 2.19×）；proposals/file
2.275→0.3812，entries/file 4.275→2.381，meta-commits/file
2.000→0.2500，meta-syncs/file 3.000→0.3750。p99 中位数约 529→181 ms。
每个 `benchtime=10x` cell 都检查了 `durable_closed`/读回，0 失败。

## 复跑命令

```bash
CPFS_WHOLEFILE_BENCH_ROOT=/srv/compactfs-xfs/disk4/<isolated> \
CPFS_WHOLEFILE_BENCH_COALESCE=1 \
CPFS_WHOLEFILE_BENCH_PARENT_COUNT=32 \
CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/files -run '^$' \
  -bench '^BenchmarkDirectWholeFileConcurrentWriteLanes/writers=32-files=1$' \
  -benchtime=10x -count=3
```

A 组追加 `CPFS_WHOLEFILE_BENCH_DISABLE_MULTI_PARENT=1`。

## 边界

这是同宿主、三 voter fixture、单次 320 文件/组的诊断 A/B，不是产品多进程、
10k/100k、跨机、掉电、24h 或正式性能。8 writers × 8 parents 的单次诊断中
multi-parent 反而 198.1 vs 219.4 files/s（p99 76.5 vs38.8 ms），说明该优化
只在“多个目录、每个目录低并发”的形状成立；不能宣称所有并发形状净收益。

