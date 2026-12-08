# 整文件写入并发矩阵（2026-12-08）

## 目的

把已有的 scalar/K=8 对称 A/B 扩展到多个并发 writer，回答两个问题：

1. K=8 batch 的 commit/Sync 摊销在并发下是否仍存在；
2. 并发 writer 是否改变到达顺序导致的 mapping commit。

## 方法

- 新基准：`fs/cluster/files/whole_file_batch_concurrency_bench_test.go`
  `BenchmarkDirectWholeFileConcurrentWriteLanes`。
- 每个 cell 使用独立 `<writers>-<files>` fixture：真实 bbolt authority/native/
  placement/meta，三个真实 `backend.Local` Data 树；每个 writer 写自己的唯一
  4 KiB 文件，K=8 时每个 writer 依次提交自己的 8 文件 batch。
- 每个结果必须 `Closed && Outcome=durable_closed && Path=combined`，否则该 cell
  失败；每个 writer 的最后一个文件都按 inode 读回逐字节一致。
- 3 次独立运行、每次每 cell 10 轮；数据只写
  `/srv/compactfs-xfs/disk4/mw-wholefile-concurrency-20261208`，fixture 目录运行后删除。
- 单次矩阵共 3,390 个文件，远低于 1,000,000 上限。

## 结果（3 次运行中位数）

| writers | files/batch | files/s | ns/file | p50 | p99 | meta commits/file | meta syncs/file |
|---|---|---|---|---|---|---|---|
| 1 | 1 | 68.83 | 14,529,000 | 13.9 ms | 20.8–21.8 ms | 2.000 | 3.000 |
| 1 | 8 | 190.5 | 5,249,000 | 5.1 ms | 5.7–8.2 ms | 0.250 | 0.375 |
| 8 | 1 | 85.67 | 11,672,000 | 89–94 ms | 127–138 ms | 2.000 | 3.000 |
| 8 | 8 | 203.7 | 4,909,000 | 22–25 ms | 71–77 ms | 0.633 | 0.758 |
| 32 | 1 | 84.89 | 11,780,000 | 360–369 ms | 543–589 ms | 2.000 | 3.000 |

派生比值：

- 单 writer：K=8 对 scalar 2.768x（files/s 与 ns/file 一致）。
- 8 writer：K=8 对 scalar 2.378x；K=8 的聚合吞吐从 190.5 到 203.7（+6.9%），
  scalar 从 68.83 到 85.67（+24.5%）。
- 32 writer scalar 与 8 writer scalar 基本持平（84.89 对 85.67），说明该 fixture
  在 8 个并发 scalar writer 后已接近控制平面饱和；p50 从 ~90ms 增至 ~365ms。

## 关键边界：生产容量默认

矩阵为了测 lane 本身，显式提高了 fixture 的三个限制，并记录在生产默认值之外：

| 限制 | 生产默认 | 矩阵值 | 位置 |
|---|---|---|---|
| Files `MaxPlans`（活动+排队 plan） | 64 | 1024 | `fs/cluster/files/server.go` |
| Data 服务并发槽 | 16 | 128 | `fs/cluster/data/server.go` |
| writer lease 上限 | 4096 | 4096 | `cmd/server/meta_raft.go` |

在生产默认 `MaxPlans=64` 下，8 writer × K=8 恰好把 64 个 plan 全部占满；后续
item 的 `direct.begin_prepare` 返回 `busy`，batch 客户端因“部分已持有 lease”
不能安全重放，整批 fail closed。实测错误为
`whole-file batch item 1 did not prepare (status=busy errno=0)`，发生在
8 writer × 20 轮的一次运行；这是明确的准入上限，不是数据损坏或 sync 降级。

同一次早期运行还暴露了另一个真实问题：Data 16 槽在 8×8 下返回
`data HTTP 503: data service capacity exhausted`，已由
[capacity-busy retry](writepath-capacity-busy-retry-20261208.md) 修复
（只在确证的前置拒绝上重试）。

## 32 writer × K=8：OPEN

即使把上述三个限制都提高，32 writer × K=8（256 个并发 plan）仍在 fixture 内失败：

- 首次运行：31 个 writer 的 batch 以 `data HTTP 503` 结束（重试预算耗尽）；
- 提高 Data/lease/plan 限制后：3 个 writer 以
  `context deadline exceeded: input/output error` 失败。

因此 32 writer × K=8 没有吞吐结论，保持 OPEN。需要的是客户端准入/排队策略或更高
容量下的真实多进程实测，不能把 8 writer 数据外推成 32 writer 结论。

## 结论

- K=8 的“每 8 文件 2 commit + 3 Sync”在单 writer 上精确成立；并发下
  mapping commit 不再是 0.25/file，而是约 0.63/file（8 writer），符合到达顺序
  造成的多个 batch 各自触发有序区间提交。
- 并发批量的收益仍在（8 writer 下 2.38x 于 scalar），但生产 `MaxPlans=64`
  使 8×K=8 成为边界场景；这需要显式准入设计，而不是放宽 Sync/RF3。
- 全部证据是同宿主、进程内 3-voter fixture + 真实 Local 树；不是跨机 RPC、
  掉电或正式性能资格。
