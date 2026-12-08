# 写路径：生产 MaxPlans 下 K=8 并发批次的确定性准入（2026-12-08）

## 结论

`direct.begin_prepare_batch` 现在把整个 K 个 item 先作为**一个整体**预占到 Files 的
`MaxPlans` 计划预算，再逐项执行原有 begin/prepare。生产默认 `MaxPlans=64` 下，
8 个 writer 同时提交 8 文件整文件批次（正好 64 个 live plan）全部成功，
全部结果都是 `combined` / `durable_closed`，没有 scalar fallback。

同时修复了一个独立的 permit 顺序问题：create-with-lease 预留已经为每个文件持有
一个 cleanup permit，begin 若在读取该预留**之前**再申请一个 permit，就需要
`MaxPlans+1` 个 permit；预算恰好占满时会返回 item 级 busy。现在只在该文件没有
可复用的精确 create 预留时才申请新 permit。

两项都是进程内准入/许可顺序修复：

- 不改 Sync、RF3、Lease/Fencing 或“确认即持久”边界；
- 不改 wire、卷格式、配置默认值；
- 不把等待实现成 TTL 或全局锁。

## 原问题

上一轮矩阵记录：生产 `MaxPlans=64` 下 8 writers × K=8 会饱和预算，
`begin_prepare` 返回 partial busy，批处理按 fail-closed 失败。把 fixture 上限抬到
`MaxPlans=1024` 后可以跑出 203.7 files/s，但这不是生产默认行为。

原因有两层：

1. 旧实现按单个 item 竞争 `leases + pendingBegins`，没有为尚未开始的 K 个 item
   预留预算。并发批次交错时，后面的 item 在先到者转换完成前就会看到满预算。
2. `cleanupSlots` 容量与 `MaxPlans` 相同。create-with-lease 批次为 K 个文件各持有
   一个 permit（`cleanupReserved` 转移给 create lease）。旧 `directBegin` 在发现
   create lease 之前先申请自己的 permit，于是首次写入瞬间需要 K 个 create permit
   **加** 一个 begin permit；预算满时这一个额外 permit 就返回 busy。

## 实现

### 1. 整批预留（`fs/cluster/files/direct_begin_prepare_batch.go`）

请求通过无锁校验后：

1. `reserveDirectBeginPrepareBatchSlots(ctx, len(items))` 在 `s.mu` 下等待
   `len(leases) + pendingBegins + pendingBatchSlots + need <= MaxPlans`，满足后一次性
   增加 `pendingBatchSlots += need`。
2. 等待不持锁，250µs 指数退避到 5ms，受请求 `context` 和 shutdown/quiesce 约束。
3. 每个 item 调用原 `handleDirectBeginPrepare`，请求内新增的
   `batchReservedSlots`（仅进程内，`json:"-"`，永不由 wire 解码）等于该批尚未消费的
   预留数；单项容量判断改为
   `len(leases) + pendingBegins + pendingBatchSlots - batchReservedSlots >= MaxPlans`。
4. 每完成一个 item 释放一个预留并递减；defer 释放剩余预留。错误、取消、panic
   展开路径都由 defer 归还，不依赖 GC 或 TTL。
5. 等待到期返回确定的 `EAGAIN`，batch 回包仍是 `rejected`，不会变成
   indeterminate 的 RPC 错误。

`directHandle` 的 scalar 写入容量判断也计入 `pendingBatchSlots`，避免 scalar
writer 在批次已预留后超额准入。

等待不是 FIFO，也不承诺无饥饿；它只是把“立即失败”改为“在请求期限内等待确定的
预算”。调用方 deadline 到期就得到确定拒绝。

### 2. cleanup permit 只借一次（`fs/cluster/files/direct_begin_operation.go`、`create_with_lease_operation.go`）

`directBegin` 在 validation 通过、读取 `f.createLease` 的同一个 `s.mu` 临界区内判断：

- 若存在会话/句柄匹配、窗口精确且**自带 cleanup permit** 的 create 预留，则不再申请；
- 否则才申请一个新 permit；池满时仍返回确定 busy/EAGAIN。

`createLeaseMatch` 把“精确可复用”和“同 session/handle 但不可复用”的判定抽成
一个函数，`takeCreateLeaseLocked` 与准入预判共用它，避免条件漂移。这样每个 active
lease 最多持有一个 permit，容量仍是 `MaxPlans`，不需要把 channel 扩成 2×。

## 测试

新增 `fs/cluster/files/direct_begin_prepare_batch_admission_test.go`：

| 测试 | 覆盖 | 实测 |
| --- | --- | --- |
| `TestDirectBeginPrepareBatchSlotReservationIsBoundedAndReturned` | 满预算等待到 ctx、确定 `EAGAIN`、预算不变、释放后可再预留 | PASS 0.16s |
| `TestDirectBeginPrepareBatchNinthBatchTimesOutDefinitely` | 手工占满 64 个预留后运行真实 8-item handler：每项 `rejected` + `EAGAIN`、无 plan/lease、释放后同一请求可准备并 abort/close | PASS 0.85s |
| `TestDirectBeginPrepareBatchReusesCreateCleanupPermits` | `MaxPlans=8` + K=8：create 批次占满 8 个 permit，整批仍能首次写入并 durable close，最终 permit/plan/lease 全归零 | PASS 0.72s |
| `TestDirectBeginPrepareBatchProductionBudgetAdmitsConcurrentWriters` | 生产 `MaxPlans=64`，8 个并发 K=8 整文件批次，64 个文件全部 `durable_closed` + `combined`，`begin_prepare_batch` 8 次、scalar `begin_prepare` 0 次、`publishCloseBatch` 8 次，最终计数归零 | PASS 1.09s |

验证记录：

- 上述前三项 `-count=5`：PASS 10.836s；
- `CGO_ENABLED=1 GOWORK=off go test -race ./fs/cluster/files -run 'TestDirectBeginPrepareBatch' -count=1`：PASS 5.746s；
- `CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/files -count=1`：PASS 115.558s；
- `go vet ./fs/cluster/files`：PASS。

测试 fixture 只把 Data 并发槽和 writer-lease 容量抬高到 128/256，避免 64 个真实
RF3 上传先被 fixture 的测试捷径拒绝；Files 的 `MaxPlans` 保持生产默认 64。

## 同宿主基准

新增 env lane：`CPFS_WHOLEFILE_BENCH_PRODUCTION_PLANS=1` 让
`BenchmarkDirectWholeFileConcurrentWriteLanes` 保留生产 `MaxPlans=64`（默认历史
lane 仍抬高到 1024，历史证据不改写）。bench 输出会记录实际 `files MaxPlans=64`。

运行：

```bash
CPFS_WHOLEFILE_BENCH_ROOT=/srv/compactfs-xfs/disk4/mw-writepath-plans-20261208 \
CPFS_WHOLEFILE_BENCH_PRODUCTION_PLANS=1 \
CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/files -run '^$' \
  -bench 'ConcurrentWriteLanes/writers=8-files=8$' -benchtime=8x -count=3 -v
```

三次 8×/cell（每次 512 个文件）结果：

| run | ns/op | files/s | meta commits/file | meta syncs/file | p50 | p99 |
| --- | --- | --- | --- | --- | --- | --- |
| 1 | 312,606,789 | 204.7 | 0.6602 | 0.7852 | 23.00 ms | 74.63 ms |
| 2 | 288,745,454 | 221.6 | 0.6191 | 0.7441 | 23.87 ms | 66.49 ms |
| 3 | 291,013,379 | 219.9 | 0.6191 | 0.7441 | 20.22 ms | 71.97 ms |

中位数约 **219.9 files/s**、**4.55 ms/file**、**0.619 次 meta commit + 0.744 次
sync/file**。同一台机器、同一 in-process 三 voter fixture、三棵真实
`backend.Local` Data 树；`MaxPlans=1024` 的历史中位数是 203.7 files/s，因此本样本
没有看到生产预算带来吞吐回退。不同提交、不同日期，这不是正式 A/B，也不证明加速。

修复前的同一 lane 曾以约 1/3 的概率失败在
`writer 0 batch 0: whole-file batch item 4 did not prepare (status=busy errno=0)`；
修复后 3/3 通过。该项属于 permit 顺序，不属于 Sync/RF3。

1× smoke（冷启动 64 文件）为 144.4 files/s，仅用于证明可运行，不作为性能数据。

## 未闭合

- 等待不是 FIFO，不保证公平或无饥饿；只有请求期限内的确定拒绝。
- 9 个及以上 K=8 writer（72+ plans）在 `MaxPlans=64` 下仍会等待到 ctx 后确定失败；
  要扩大并发需要新的容量/队列设计，不能靠放宽 Sync。
- 32 writers × K=8 仍无吞吐结论。
- placement.db / raft.db 的 commit attribution、跨物理机、掉电和正式性能资格仍 OPEN。
- 本文件全部数据来自同一台宿主机，不能冒充跨机结论。

