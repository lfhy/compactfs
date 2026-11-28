# `4e75209` 当前 HEAD 旧/新对比

## 结果

当前 clean detached source `4e752096819151c254a9ee9a673dd4d42fe85b42`
（tree `cbfe9b14a24025d8d809e60d9f07f21df4b115f0`）完成声明矩阵
3 轮 × `1,000`/`10,000`，并通过独立 verifier：

```text
status=pass
success=true
checks=18
current source detached/clean=true
current/client/product ELF 全部 rehashed=true
```

运行参数为 `CGO_ENABLED=0 GOWORK=off`、`GOMAXPROCS=2`、`GOGC=200`、4 KiB
write payload、1 KiB append payload；原始证据只写在
`/srv/compactfs-xfs/disk4`。legacy 是精确 pre-distributed `f761ef6` native
Afero 单进程；current 是三 Meta、三 RF3 Data、一个 SDK writer 的分布式产品。

代表性聚合中位数如下。`current/legacy` 是吞吐比值，低于 1 表示 current 更慢；这
是同机 loopback 的结构性对比，不是跨物理机、掉电或多 Writer 扩展性结论。

| action | scale | current ops/s | legacy ops/s | current/legacy | current P50 µs | legacy P50 µs |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| write | 1,000 | 116.508 | 2,391.856 | 0.04871 | 8,517 | 366 |
| write | 10,000 | 110.606 | 2,279.090 | 0.04853 | 8,861 | 432 |
| append | 10,000 | 93.648 | 1,858.274 | 0.05040 | 10,590 | 510 |
| random_write | 10,000 | 117.125 | 1,899.205 | 0.06167 | 8,350 | 461 |
| random_read | 10,000 | 335.026 | 71,680.346 | 0.00467 | 2,982 | 12 |
| create | 10,000 | 763.700 | 14,187.369 | 0.05383 | 1,298 | 60 |
| list | 10,000 | 86,501.352 | 3,297,067.785 | 0.02624 | 2,924 | 76 |

当前 10k write 三轮墙钟分别约 610--615 秒；legacy 同规模约 21 秒。报告的
`wall_seconds` 为 2,227.901，包含六个配对和清理。这个差距与 pprof 中观察到的
每操作 Raft quorum、bbolt durable commit/fdatasync、RPC/JSON 和 RF3 路径一致；它
不能通过关闭 Sync、降低 quorum、跳过 Apply 或缓存未复核状态来修复。

## 证据

| 工件 | 路径 | SHA-256 |
| --- | --- | --- |
| final report | `/srv/compactfs-xfs/disk4/cpfs-oldcmp-formal-4e75209-detached/report.json` | `53536cf7b4f91968223b32a5fa756ac68e043f50a2deabf023876233a52b2faa` |
| verifier | `/srv/compactfs-xfs/disk4/cpfs-oldcmp-formal-4e75209-detached/verification.json` | `fd73bdda53df8acfea47266b112baf0011ae665f9809263d0136dcd4d8746dd5` |
| current run root | `/srv/compactfs-xfs/disk4/cpfs-oldcmp-wz9b0rwm` | verifier rehashed all raw artifacts |

verifier 使用的命令为：

```bash
PYTHONDONTWRITEBYTECODE=1 PYTHONINTMAXSTRDIGITS=0 python3 -B \
  scripts/verify-old-singlewriter-formal.py \
  --report /srv/compactfs-xfs/disk4/cpfs-oldcmp-formal-4e75209-detached/report.json \
  --expected-current-commit 4e752096819151c254a9ee9a673dd4d42fe85b42 \
  --expected-current-tree cbfe9b14a24025d8d809e60d9f07f21df4b115f0 \
  --run-root /srv/compactfs-xfs/disk4/cpfs-oldcmp-wz9b0rwm \
  --json-output /srv/compactfs-xfs/disk4/cpfs-oldcmp-formal-4e75209-detached/verification.json
```

第一次从主工作树启动的同矩阵报告被 verifier 以“current source must be detached”拒绝；
该拒绝原件保留在 `cpfs-oldcmp-formal-4e75209-3x2`，没有修改报告字段。合格结果来自
之后从 detached current worktree 重新执行的完整六配对运行。

## 范围

这份结果绑定当前 HEAD 的单 Writer、同宿主 loopback 和声明的 1k/10k 规模；不覆盖
1M 文件资格、多个物理主机、物理掉电、RAID/EC 故障重建或 HashiCorp 多成员 WAL/
native 转换。它确认当前性能差距仍 OPEN，也不授予任何跳过 durability/quorum 的优化。
