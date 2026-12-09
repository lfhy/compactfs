# Relocatable-release 全员 capability 门禁（2026-12-09）

## 背景

`fs/cluster/writerlease` 的 v3 relocatable release 事件只有新二进制能应用。它要被并入
`placement→namespace` 的 publish range 时，多数派不够：任何一个旧 voter 收到该 range 都会在
apply 阶段失败。因此在任何 v3 事件进入提案前，必须先确认**每个正权重 voter**都广告
`compactfs.writerlease.relocatable-release` v1。

本提交只交付门禁内核，没有产品 emitter；`proposals/file` 与写路径吞吐不变。

## 实现

- `fs/cluster/authority/writerlease_capability.go`
  - 新能力名 `compactfs.writerlease.relocatable-release`，版本 `1`。
  - `(*Authority).RelocatableReleaseReady(ctx) bool`：仅 weighted、当前稳定 leader
    （`Ready && Active && !Pending`，`Last/Committed/Applied` 一致）可返回 true。
  - 通过 `AllVoterRequiredCapabilitiesBarrier(term, required)` 对**全部**正权重 voter 做一次
    新鲜认证探测；不是 quorum、不是本地缓存能力表。
  - 成功结果按 `term + activation` 正向缓存，避免每次 publish 都增加两笔 voter RPC；失败不缓存，
    下一次调用会重试，滚动升级可在同一 leader 上转为可用。
  - HashiCorp、paired、非 leader 与未激活状态一律 false。该方法不授予 lease 或写权限，只回答
    协议版本问题。
- `fs/cluster/authority/weighted_capability.go`
  - `addWeightedAuthorityCapabilities` 独立追加该能力；不并入 migration fence 必需集合，避免
    滚动升级时 fence 被新能力卡住。
- `fs/cluster/authority/authority.go`
  - `Authority` 增加 term/activation/ok 探测缓存字段。

## 真实三分 voter 测试

`TestWeightedRelocatableReleaseRequiresAllVotersAndReprobesNewTerm` 使用真实三 voter
weighted Authority fixture（真实 bbolt、mTLS 认证 RPC、真实 leader 选举）：

1. 隐藏一个 follower 的 relocatable capability；leader 的 readiness 必须 false，且失败探测
   `Last/Committed` 不变（不向 Raft 追加控制条目）。
2. 恢复该 follower 广告后 readiness 变 true。
3. SIGKILL 当前 leader（fixture 关闭该成员）；剩余两 voter 选出 replacement，但第三个 voter
   仍停机时 readiness 必须 false——quorum 可用也不能绕过全员门禁。
4. 同根重启被停成员并追平后，replacement readiness 变 true。
5. follower / 重启成员调用 readiness 必须 false。

负向路径每次都重新探测；正向缓存只在同一 leader term/activation 内生效。运维含义：成员二进制
降级必须伴随 leader term 变化（本仓库当前没有自动检测成员降级的能力；生产接线前必须把这一点
纳入升级/回滚规程，或扩展探测协议）。

## 验证

- focused：`TestWeightedRelocatableReleaseRequiresAllVotersAndReprobesNewTerm` 与既有
  `TestWeightedAuthorityCrossEngineFenceMixedVotersAndLeaderReplacement` PASS。
- 完整 `fs/cluster/authority`、全仓 test/vet/build 见提交记录。

## 仍未完成

- Files publish 携带 exact v3 release、namespace 冲突时 release 不生效、committed/Pending
  崩溃前缀、cleanup 抑制。
- 8/32 writer A/B；未接线前不得声明性能收益。
- 跨机、物理掉电、24h retention、正式性能资格保持 OPEN。

