# Create-with-lease cleanup coalescing（父提交 `cb25f087`，2026-12-09）

本记录只覆盖写路径的一个独立调度优化：把**新文件 create-with-lease 的异步
lease 释放**在 worker 内做有界合并。它不是新的共识路径、不是新的持久化边界，也不是
“确认即持久”的变化。

## 1. 问题

8 writer × scalar whole-file 基线（父提交 `cb25f087`，隔离 disk4，三 voter +
三 RF3 Data，`BenchmarkDirectWholeFileConcurrentWriteLanes/writers=8-files=1`，
`-benchtime=64x -count=2`）：

```text
94.60 / 98.37 files/s
10.57 / 10.17 ms/file
proposals/file 3.006
proposal-entries/file 5.006
meta-commits/file 2.000, meta-syncs/file 3.000
```

每文件固定的 proposal 是：

1. `namespace + writer-lease acquire`（create-with-lease，有序 range）；
2. `placement + namespace`（publish/mapping，有序 range）；
3. `writer-lease release`（异步 cleanup）。

第 3 个 proposal 通常只有一条记录：worker 从队列取出首个释放时，其它 writer 的释放还没
入队，于是每次 cleanup 都单独走一个 Raft range。

## 2. 改动

`fs/cluster/files/lease_cleanup.go` 增加 `leaseCleanupWindow = 25ms` 和一个
`coalesce` 标记；`releaseDurableLeaseMode(record, reserved, coalesce)` 保留原
`releaseDurableLease`（永远立即调度）。

只有以下两条同时满足的释放才进入窗口：

- 释放的是 **create-with-lease 为“新文件”预留的 token**（`l.createFirst`、
  create 失败/abandon 路径、batch 未安装 token）；
- 入队时 `len(cleanupSlots) >= 2`，即**另一个 create 仍持有 cleanup permit**，确实
  可能在窗口内到达同类释放。

`direct.begin` / append 的普通 lease、以及**孤立 create**（没有兄弟 create 在飞）都保持
原来的立即调度。窗口只是异步 cleanup 的调度延迟：写确认、Raft commit、lease/fence/
epoch 校验、每条记录的 exact-token 校验、5s 截止时间都没有变化。

worker 仍然：

- 只合并已经队列里、且 deadline 未过的记录，上限为 `writerlease.MaxReleaseBatch`；
- 以最早 deadline 作为 `ReleaseBatch` 的上下文期限；
- 无论成功、失败、取消或已过期，每条记录都释放自己的 permit 和 task 计数。

未新增 server 方法、wire 字段、capability 或卷格式；`ReleaseBatch` 对每条记录仍执行原有
的 exact id+epoch+fence 检查，失败的释放仍由 lease expiry 兜底。

## 3. 可观察边界

- 写 ACK 不再等待 cleanup；这一点在改动前后相同。
- 在并发的 create-with-lease 中，已提交/已放弃的 token 可能在 ACK 后最多保留约 25ms
  才被释放。期间对同一 inode/范围发起重叠 lease 的另一个 writer 会得到确定性的
  lease-held 拒绝，之后可重试；这是既有无锁 cleanup 路径上窗口的放大，不是新的正确性
  边界。
- 单个 create 不进入窗口，普通 rewrite/append 也不进入窗口，因此它们的 post-ACK
  lease 可见期与改动前一致。
- 崩溃语义不变：进程在释放前退出时，token 仍按原 TTL/expiry 被 admission 拒绝或过期，
  不会因为“准备合并”而提前失效。

## 4. 同宿主 A/B 与窗口选择

`leaseCleanupWindow` 只影响异步 cleanup。除窗口值外代码相同，同一台机器、同一
fixture、同一 disk4 隔离根、`-benchtime=64x`：

| 窗口 | files/s（两次） | proposals/file | entries/file |
| --- | --- | --- | --- |
| 无（父提交） | 94.60 / 98.37 | 3.006 | 5.006 |
| 10ms（无条件） | 99.51 / 104.7 | 2.549 / 2.535 | 4.549 / 4.535 |
| 25ms（无条件） | 102.2 / 106.5 | 2.283 / 2.279 | 4.283 / 4.279 |
| 100ms（无条件） | 103.7 / 106.6 | 2.094 / 2.092 | 4.094 / 4.092 |
| **25ms + 仅在兄弟 create 在飞时合并** | **101.1 / 106.7** | **2.285 / 2.279** | **4.285 / 4.279** |

- 选择 25ms：100ms 只再省约 0.2 proposal/file，吞吐在噪声内，但把 cleanup 延迟放大 4 倍。
- 最终版还加了“仅当另一个 create 持有 permit 才等待”，但吞吐与无条件 25ms 相同，说明
  8 writer 下本来就有兄弟 create 在飞；单 writer 则完全跳过窗口。
- 每文件仍是 2.000 meta-commits 和 3.000 meta-syncs，即 RF3/namespace 持久化边未变。
- 32 writer 同 fixture 最终版：104.5 / 107.8 files/s，2.282 / 2.268 proposals/file，
  4.282 / 4.268 entries/file。父提交的 32-writer scalar 记录（`docs/writepath-concurrent-prepared-create-20261209.md`）
  为 95.09 / 97.24 files/s；该数值是历史记录，本次未重跑。

这些是**同宿主 loopback 多进程测试 fixture** 的 control-plane 数字，不是跨物理机、
掉电或正式 1k/10k/100k 产品资格，也没有关闭 Sync、降低 RF3 或放宽 Lease/Fence/CAS。

## 5. 验证

```bash
CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/files -run 'TestLeaseCleanup' -count=3
CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/files -count=1
CGO_ENABLED=1 GOWORK=off go test ./fs/cluster/files -run 'TestLeaseCleanup|TestCreateDataWithLeaseThreeVotersSingleRangeAndFirstWriteReuse' -count=1 -race
```

新增测试：

- `TestLeaseCleanupCoalescesCreateLeaseArrivalsWithinWindow`：两个 create token 在窗口内
  到达时只调用一次 `ReleaseBatch`，两条记录都在，permit/task 无泄漏。
- `TestLeaseCleanupOrdinaryLeaseDispatchesWithoutWindow`：`direct.begin` 的普通 lease
  在 100ms 内被调度，不等待窗口。
- `TestLeaseCleanupIdleCreateLeaseDispatchesImmediately`：只有当前 create 一个 permit 时，
  即使请求 coalesce 也立即调度。

既有的 `TestCreateDataWithLeaseThreeVotersSingleRangeAndFirstWriteReuse` 原先在
`WriteAt` 返回后立刻断言 lease 列表为空；异步释放本来就可能在 ACK 之后完成，加入窗口后
该断言必然偶发失败。测试改为在 5s 内等待列表为空，语义仍是“adoption 后不留下 lease”，
没有删除边界。

## 6. 仍未闭合

- 本次没有消除 release 本身的 proposal；要彻底去掉它，需要把 release 事件与
  `placement + namespace` 发布合成同一个有序 range。writerlease 事件当前携带
  domain-global epoch（必须等于 `state.epoch+1`），直接放进共享 range 会与并发 acquire
  竞争而变成不可重放的毒条目，需要新的可重定位事件语义和崩溃前缀证明。
- 正式 1k/10k/100k 产品矩阵、32+ 尾延迟策略、跨 Client/跨进程、跨机、物理掉电和
  24h 仍 OPEN。
- 本记录不改变 HashiCorp engine、started-rollback、RAID/EC 和 direct/session 的
  acceptance 状态。

