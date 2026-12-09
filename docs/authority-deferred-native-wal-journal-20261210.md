# Authority deferred native/WAL journal（2026-12-10）

## 目标

CPU profile 显示写路径 Meta leader 的主要成本仍在 Authority apply：每个显式
native range 当前先写一次 committed/Pending journal，再写一次 applied 状态。
本步增加默认关闭的 kernel 选项，把这两笔本地 bbolt 事务合并为最后一笔，同时
保留原 Raft quorum、native Apply/Sync、WAL staging、Lease/Fencing/CAS 与确认
边界。

这不是“异步确认”或“关闭 Sync”。native 数据库仍按原顺序 Apply 并完成 Sync；
Raft 命令在进入 FSM 前已经由 quorum 持久化。该选项只把 Authority 自己的
journal entry 与 applied 水位的本地写入合并。

## 接口与接线

- `Authority.EnableDeferredNativeWALJournal() error`
  - 仅 weighted、consensus 启动前、未 Active、未打开 HashiCorp 时可用；
  - 默认关闭；重复调用幂等；
  - HashiCorp、paired/非 weighted、已启动或已关闭的 Authority 明确拒绝。
- 只影响显式注册的 `RegisterNativeWALSuffix` 与
  `RegisterNativeRangeWALSuffix` 完整匹配路径；其他形状仍走原 scalar path。
- `server meta --authority-deferred-native-wal`
  （TOML `meta.authority.deferred_native_wal`）为独立 opt-in；生产默认保持
  false，未完成产品 A/B 前不改默认。

## 提交顺序与故障边界

1. 解码完整 fresh hash-chain，得到原 journal bytes；RAM 只标 `Pending`。
2. native domain 按原顺序 Apply/Batch，并完成 native Sync。
3. WAL-only suffix 在原 native 全部成功后才 Stage，取得 Publish/Discard owner。
4. 最后一笔 Authority bbolt 事务同时写：
   - 原 JSON journal entry bytes（decision/sequence/hash chain 不变）；
   - 完整 Applied/DomainApplied 或失败时的可恢复前缀；
   - WAL stage completion hook。
5. 事务 durable 后才 Publish staged RAM，最后返回 Apply。

失败路径：

- native Apply 失败：写原 journal + committed/Pending，不发布 native Applied；
- WAL Stage 失败：写原 journal + native 已 durable 前缀，Discard stage；
- 最终事务失败：Discard stage，再写原 journal + native 前缀，保持 Pending；
- 事务成功后发布 RAM 前 SIGKILL：重启保留完整 Applied cut，WAL 可由 journal
  重放；
- 最终事务前 SIGKILL：重启保留旧 Applied cut，Raft 重放原 committed commands，
  native Apply 必须保持原幂等契约。

## Snapshot / log compaction

`applyWeightedBatch` 全程持有 `raftApplyMu`；weighted local snapshot 的
capture 与 restore 也持同一锁。deferred 窗口内 RAM 已标 Pending，snapshot
capture 因而不是“已完成 applied prefix”。因此不会在 native 已前进、Authority
DB 仍是旧 cut 时生成并提交一个可截断这些 Raft 命令的快照。测试在 native Sync
hook 内验证 `raftApplyMu.TryLock` 必须失败，并验证第二次 proposal 不能按旧
cut 规划。

## 测试

`fs/cluster/authority`：

- 单 Authority 事务、native 一次事务/Sync、WAL 一次 stage/publish、原 journal
  bytes 不变；single native+WAL 与 native range+WAL 均覆盖；
- native/stage/final-transaction rollback 原前缀与 scalar replay；
- 窗口内 Pending、snapshot/apply barrier、第二 proposal 拒绝；
- opt-in 仅 weighted/pre-consensus，HashiCorp/active/started/closed 拒绝；
- 真实 SIGKILL 子进程冷文件重放：before native、after native Sync、before final
  transaction、after completion before publish、Apply return；scalar 与 deferred
  两模式。

同宿主 SIGKILL 只证明本地 FSM/文件恢复窗口，不冒充跨机或物理掉电。没有性能
结论；产品 A/B 是下一独立提交。

