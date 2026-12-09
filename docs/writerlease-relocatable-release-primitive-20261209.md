# writerlease relocatable release primitive（`eb89fbb8` 之后，2026-12-09）

本记录只覆盖一个**尚未接线**的协议原语：允许一条释放事件在任意 Authority sequence
生效，而不消耗 writerlease 的 domain epoch。它是把 create 释放并入
`placement + namespace` 发布范围的必要前提；当前产品路径**不会**发出该事件。

## 1. 为什么普通 release 不能直接塞进 publish range

普通 v1 release 事件的 apply 规则是：

```text
e.Epoch == state.epoch + 1   // domain-global 逻辑时钟
e.Fence == state.fence
旧记录 owner/record-epoch/fence 精确匹配
```

`state.epoch` 只在 apply 时确定。publish range 的 payload 必须在 propose 前编码，
而 range 排进 Raft 之前，其它 writer 的 acquire/renew 可能已经推进 epoch。预先把
`epoch+1` 写进共享 range 会产生一个到 apply 时必然过期的条目：

- native range 是全有或全无 staging，该条失败会让整个 range 停在 Pending；
- 重放仍带同一个过期 epoch，无法自愈，成为毒条目。

因此 fusion 不能复用 v1 release 的 epoch 语义，需要一条**不占 epoch** 的精确释放。

## 2. 原语

`fs/cluster/writerlease/relocatable_release.go`：

```go
payload, err := writerlease.RelocatableReleasePayload(record)
```

事件为 `Version: 3, Operation: "release", Epoch: 0`，携带完整 `Record`。apply 规则：

- `e.Fence <= state.fence` 且 `record.Fence == e.Fence`；
- 该 ID 仍存在时，`e.Fence == state.fence`、`sameOwner`、`record.Epoch`、record fence
  与现存记录必须完全一致；
- 该 ID 不存在时视为**已满足**：它已被更早的 release 删除，或 fence 前进时整体清空；
  仍然只推进 `applied`，不改变任何 lease；
- 该 ID 仍存在但 owner/epoch/fence 不同（包括 fence 前进后复用同一随机 ID）→
  `ErrStale`，绝不删除新 lease；
- 只删除该 ID；`state.applied = authority sequence`；
- **不修改** `state.fence` / `state.epoch`，因此后续普通事件仍用原来的 `epoch+1`；
- 已应用 sequence 的重放是幂等 no-op（沿用 `stageEvent` 的 replay 路径）。

“不存在即已满足”是 fusion 安全性的关键：publish range 在 propose 前编码，apply 时
可能已经历 leader change/fence 前进；此时旧 token 指向的 lease 已被 fence 清空，
release 必须成功而不是让整条 publish range 变成 Pending 毒条目。

脏数据 fail closed：record id/epoch/fence 缺失、event epoch 非零、操作不是
`release`、event fence 超前于当前 fence、现存记录 owner/epoch/fence 不符，全部拒绝
且不改变状态。

这是一条新的 journal 事件版本，不是卷格式变更；snapshot 仍只保存 leases + fence +
epoch + applied。旧二进制不认识 v3，会在 apply 时拒绝，所以当前**没有任何调用方**，
必须先有“全员版本/manifest 能力门禁”才能发出。

## 3. 测试

`fs/cluster/writerlease/relocatable_release_test.go`：

- `TestRelocatableReleaseKeepsDomainEpoch`：在 sequence 11 释放记录 `a`，断言
  `fence=2/epoch=4/applied=11`，只删除 `a`；随后普通 acquire 仍用 `epoch=5` 成功；
  再次应用同一 sequence 是幂等 no-op。
- `TestRelocatableReleaseRejectsNonExactRecord`：record epoch/fence/owner 不符 →
  `ErrStale`；event epoch 非零、操作错误、零 fence → 解码拒绝；所有失败后状态
  逐字段不变。
- `TestRelocatableReleaseTreatsAbsentOrFencedRecordAsSatisfied`：不存在的 ID 成功
  且只推进 applied；fence 事件清空全部 lease 后旧 token 成功 no-op；fence 后复用
  同一 ID 的新 lease 不被旧 token 删除（`ErrStale` 且状态不变）；超前 fence 拒绝。
- `TestRelocatableReleaseEncoderRequiresExactToken`：encoder 拒绝缺 id/epoch/fence，
  编码结果保留 record 与 expiry。

`go test ./fs/cluster/writerlease` 13.770s PASS，focused `-count=3` PASS。

## 4. 仍未闭合（明确标记）

- 没有 capability/manifest 门禁，没有 emitter；生产 proposal 数不变（仍是
  2.28 proposals/file，release 独立成提案）。
- 将 release 与 `placement + namespace` 放进同一个 range，需要把 production 的
  `RegisterNativeRange` 从两域扩展为三域，并给出混合版本成员的拒绝/升级策略。
- 需要 committed/Pending 崩溃前缀证明：range 提交后、release apply 前后的重放；
  namespace 冲突时 release 是否必须随 range 一起不生效；以及 RF3/lease/CAS 边界不变。
- 完成后才能重跑 8/32 writer A/B 并宣称 proposal 下降；跨机、掉电、正式性能仍 OPEN。

