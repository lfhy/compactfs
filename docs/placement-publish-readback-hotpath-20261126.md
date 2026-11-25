# Placement Publish readback hot path

2026-11-26 `ca02b05` 基线后的 placement `Publish` 热路径复核发现：完成
serialized mutation 后，调用方只为返回刚提交的 canonical record 又执行一次本地
bbolt `View`。`Prepared.Record` 已在 Prepare/receipt 校验和同一 mutation 中作为
精确发布值使用，因此本步直接返回它的副本；不改变 authority 提交、RF3 receipt、
fencing、Sync 或后续 Apply 的边界。返回的 `Replicas` 是新切片，调用方修改结果
不会修改 Store 或 Prepared plan。

## 证据

`TestPublishReturnsCommittedRecordWithoutReadback` 使用真实 bbolt/三副本拓扑检查：

- Publish 只增加一个可写 bbolt transaction（发布 mutation 本身）；
- 返回的 reference 与 Prepared record 一致且包含三副本；
- 修改返回副本后，ResolveReference 读回的持久 RAM 路由不变。

受控 A/B 使用 `BenchmarkRF3LocalHTTPPut`，32 KiB payload、RF3 Local HTTP、纯 Go，
`-benchtime=1s -count=5`，测试临时目录位于 `/srv/compactfs-xfs/disk4`。基线为
clean `ca02b05`，当前为本步工作树；5 次样本中位数如下：

| 状态 | ns/op | B/op | allocs/op |
| --- | ---: | ---: | ---: |
| `ca02b05` | 1,500,947 | 845,043 | 1,107 |
| 当前改动 | 1,475,214 | 839,879 | 1,062 |

该样本约减少 1.7% wall time 和 4.1% allocations，但仍是同机 loopback 微基准，
不是跨物理机、掉电或正式性能资格；实际端到端收益受 Data/RF3、Meta quorum、
文件 fsync 与网络影响，不能从此 A/B 外推。

## 组合路径复跑

提交 `9071aae` 的 `bin/compactfs`（SHA-256
`7fd94d3726b98f5c2b56975d047a2d2e5b2f40868d09be6e4d5724a319a0bf02`）在
`/srv/compactfs-xfs/disk4` 隔离根运行 `scripts/benchmark-multiwriter.py --profile smoke`：
33 stages、`success=true`、0 failures，`owned_processes=248` 在结束时
`still_running_owned=[]`。报告 SHA-256 为
`a6279e6be2555f2e36c8d25eccdedeff83acb68b069437db2f4b79015cd20864`，summary
SHA-256 为 `ea8b8adcdd649c24fa8e679eb0a8d07c327540074e4091aa0816a8c2bd578e95`。
该轮只证明同宿主 loopback 的组合正确性和无明显回归，不构成跨物理机、掉电或正式
性能资格。
