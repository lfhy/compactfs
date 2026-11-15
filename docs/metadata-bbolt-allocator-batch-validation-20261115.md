# bbolt 分组事务分配器状态合并验证（2026-11-15）

## 目的

批量 create 的每个回调都会确认 `state/next_inode`。bbolt 分组事务内这些读取指向同一事务状态，因此候选在一个事务中缓存高水位：第一次访问从 bbolt 读取，后续 create 只更新事务内的最大值，提交前写回一次。普通 `Tx`、其它引擎、Malformed/缺失状态、读己写和失败重试仍保留原语义；只有 bbolt 的批量 writer 使用该快路径。

## 验证

候选提交为 `d9a1ce1`，包含事务状态缓存和 `TestBoltAllocatorBatchPreservesReadYourWrites`。通过 `CGO_ENABLED=0 GOWORK=off go test ./...`、`go vet ./...`、纯 Go build，以及 `CGO_ENABLED=1 GOWORK=off go test -race ./fs/meta ./export/fuse`。

真实 fresh FUSE 对照报告为 `/data1/cpfs-bolt-state-stats-ab-20261115/report.json`，基线为 966740d，候选独立构建 SHA 为 `3b9379d7...`。每项为独立 bbolt 卷、100,000 次操作、当前 raw/本地 worker，候选与基线随机交错；每个操作前后执行同步并检查队列。所有 12 个样本 helper errors=0，`queue_pending_jobs`、`raw_pending_jobs`、`writeback.dirty_bytes` 最终均为 0。

| 操作 | 并发 | 基线均值 | 候选均值 | 变化 |
| --- | ---: | ---: | ---: | ---: |
| create | 1 | 17,732 | 18,118 | +2.2% |
| create | 16 | 22,598 | 22,913 | +1.4% |
| unlink | 1 | 33,532 | 33,834 | +0.9% |
| unlink | 16 | 33,662 | 32,965 | −2.1% |
| rename | 1 | 15,983 | 15,810 | −1.1% |
| rename | 16 | 21,330 | 20,889 | −2.1% |

更严格的两轮 p16 统计显示 create/unlink/rename 分别约 +1.0%/+1.1%/+0.4%；p1/p16 三轮报告中的离群值已保留。该改动主要减少 allocator 状态读取/临时值分配，FUSE 协议缓冲仍是主分配来源；没有改变确认边界或宣称命名修改达到 XFS。
