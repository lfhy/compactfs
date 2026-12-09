# 写路径：饱和写入下的有界 Data 容量重试预算（2026-12-09）

## 触发

`BenchmarkDirectWholeFileConcurrentWriteLanes` 的 32 writer × K=8 v4
单元在干净 fixture 上仍以
`data HTTP 503: data service capacity exhausted` 失败（writer 26，
batch 0，1.703s）。该响应来自 Data 服务在 `Authorize` 之后、读取 body、
取对象锁或写 staging 之前对 `ErrBusy` 的确定性前置拒绝；同一
`Descriptor`/`UploadID`/`AttemptID` 重发不会产生第二个对象身份。

旧重试预算为 10 次、10ms 起、250ms 上限并带半程抖动，总计约 1.9s。
32 个 writer lane 同时推进 K=8 批次时，Data 的 128 个测试槽位会短暂
饱和；容量在旧预算耗尽后才恢复，因此客户端把可安全重试的背压误报成
持久失败。

## 修改

`fs/cluster/placement/store.go` 只把 `putReplica` 的**确定性容量拒绝**
重试预算从 10 次提高到 30 次；单次退避、250ms 上限、抖动、context
取消和“每次重发新建 reader”均保持不变。30 次的总退避约 6.5s，仍是
有界等待，不是无限重试，也不改变以下边界：

- 仅 `503` 且 message 精确等于 `ErrBusy` 才重试；其他 503、认证失败、
  网络错误和未知结果仍单次返回；
- Data 服务在拒绝前未读 body、未取对象锁、未写 staging，因此重发同一
  immutable transfer 是安全的；
- RF3、receipt 验签、Writer Lease/Fencing、CAS、Sync、确认边界和卷格式
  均未改变。

## 测试与实测

新增
`TestPutImmutableRetriesCapacityBusyBeyondPreviousTenAttemptBudget`：固定
注入 12 次 `ErrBusy` 后成功，证明旧 10 次预算会失败、当前预算可收敛；
既有 transient 3 次和 persistent-busy 有限失败测试保留，persistent
测试仍断言恰好消耗 30 次后返回最后一次 503，且不留下 placement 记录。

focused placement 三项 `-count=3`：PASS 18.949s。

同一台主机、真实三 voter Authority + 三棵 `backend.Local` Data 树、
隔离根 `/srv/compactfs-xfs/disk2/mw-v4-ab-32-recheck30-20261209b`（v4）
与 `mw-v4-off-32-recheck30-20261209b`（off），`-benchtime=64x -count=1`：

| 32 writer K=8 | 结果 | files/s | proposals/file | entries/file | p50 | p99 |
|---|---|---:|---:|---:|---:|---:|
| off（per-lease v3） | PASS | 270.0 | 0.8412 | 2.841 | 134.8 ms | 179.3 ms |
| v4（一个 batch release） | PASS | 262.3 | 0.7903 | 2.915 | 136.3 ms | 205.7 ms |

这不是吞吐提升结论：单次运行中 v4 的 files/s 低于 off，p99 也更高；
它只证明延长**确定性的**容量重试后，32 writer × K=8 v4 单元不再因
瞬时 `ErrBusy` 失败。32 writer 的吞吐/尾延迟比较、产品多进程准入、
跨机、掉电、24h 与正式性能仍保持 OPEN，不能把本表当作正式性能资格。

## 证据边界

- 同宿主、进程内三 voter fixture + 真实 Local Data；不是跨物理机。
- 仅 64 次操作的单次诊断；没有重复轮次或置信区间。
- 30 次预算对真正持续过载会等待约 6.5s 后仍返回 503；生产 Data 默认
  16 槽的容量规划仍需独立压测，不能把 fixture 的 128 槽外推到生产。
- 旧 32 writer v4 失败根与更早的 overload 失败证据不删除、不改写。

