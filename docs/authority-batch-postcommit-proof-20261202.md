# Authority batch post-commit proof（2026-12-02）

## 范围

本步为显式 weighted `TransactBatch` 增加可选的 exact applied-range proof：

- `TransactBatchWithPostCommitProof` 保持原 `TransactBatch` 的 proposal、quorum、
  Apply、Sync 和 indeterminate 错误契约。
- 成功后在 Authority gate 尚未释放时，只有当前 runtime/term/activation 与
  `Last == Committed == Applied` 稳定 cut、完整 `DomainApplied`、batch 首尾
  application sequence/Raft index、tail domain/hash 全部匹配，才签发
  `PostCommitProof`。
- proof 仍是一次消费、可撤销、runtime/generation 绑定，不能当 leader lease、
  TTL 或跨请求 admission。后续提交、follower replay、snapshot restore、
  term/activation/reopen 变化都会使它 stale。
- `TryViewAfterCommit` 是不自动 fallback 的版本：只返回 `used=true` 表示
  callback 在同一 Authority gate 和 `raftApplyMu` 下验证了 exact proof 并已
  执行；`used=false,nil` 明确要求调用方走完整 fresh-read/native-Sync 路径。
  原 `ViewAfterCommit` 继续在 false 时执行原 `ViewBarrier`。
- scalar `TransactWithPostCommitProof` 不带 range cut，不能授权 batch-specific
  后续优化。本步没有接线 placement、core、replica 或 Files，也没有减少目前
  任何 endpoint 的 Raft range、RF3、native Apply/Sync 或 fresh read。

## 正确性边界

range proof 的 Raft 指标来自同一次成功的 `ProposeBatchInTerm`：

- 命令数、application sequence 和 Raft index 必须一一连续；
- mint 只使用请求外层 context，不使用随 commit 完成即取消的内部 timeout；
- 若 batch 已成功但 cut 已变化、请求已取消或 migration fence 生效，只返回
  `nil` proof，不把成功改写成错误；
- proof 的 callback 错误直接返回，调用方不得吞掉后重试；
- 消费一次后即使 cut 未变也不能再次复用。

本步不新增 wire capability、卷/Entry/Snapshot/WAL 格式、lease、TOML 或 CLI
参数，也不改变 HashiCorp/paired 路径。测试使用真实认证 TCP/WebSocket 两
voter weighted Authority 和真实本地 bbolt 状态，验证 exact proof 回调看到
完整 cut、重复消费不会隐式 fresh read、后续提交使 proof stale；这是同宿主
机制证据，不是跨机、掉电或吞吐资格。

## 验证

新增定向测试覆盖：

- batch 成功 mint 的 proof 暴露 tail domain/sequence，首尾 application
  sequence 与 Raft range 合法，且两个 native domain 在返回前均已 Apply；
- `TryViewAfterCommit` 一次成功、回调看到 `Last/DomainApplied` 与
  `Pending` 边界；第二次返回 `used=false` 且不隐式读；
- 后续 scalar Authority commit 使原 batch proof stale；
- callback error 非 fallback，nil callback 明确拒绝。

本步运行 Authority 全包 normal/race 定向测试、全仓 test/vet/build 与
`git diff --check`。该 proof 尚无生产 consumer；endpoint 性能和 whole-file
最终 metadata Sync 收敛另步验证。
