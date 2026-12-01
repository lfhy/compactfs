# Whole-file final post-commit range proof（2026-12-02）

## 结论

whole-file `direct.publish_commit_close` 的新对象 final 分支现在可使用一个独立的
ordered-batch proof lane。它只授权省略 placement+namespace exact range 成功、local
namespace RAM 已发布之后，`PreparedExternalCommit.Publish` 原来重复执行的一次 fresh
metadata barrier 与 native metadata `Sync`。

range 内的 placement/namespace 两个 native 命令仍在 `TransactBatch` 返回前各自完成
Apply 和 native Sync。proof 只说明该 namespace command 的 exact application sequence
已经 durable applied；它不替代 RF3 receipt、Lease、Fencing、CAS、proposal quorum、
range partition、RF3 或任何写前 admission。

普通 `direct.publish_commit`、scalar create/update、canonical-hit whole-file、
history/CDC、HashiCorp、paired、旧 peer、缺少新 capability 的 store，以及
`orphansPending` 情况继续走原 `Publish`/`SyncMetadata`。

## 消费链

1. Authority 的 weighted `TransactBatchWithPostCommitProof` 在完整 range 本地 apply
   后签出一次性的 `PostCommitProof`；range cut 绑定首尾 application sequence/Raft
   index、tail domain/hash，完整 `Status` 另绑定 cluster/node/peer、incarnation、
   epoch、term、activation、voting readiness、`Last==Committed==Applied`、head 和完整
   `DomainApplied`，并绑定同 Authority runtime 与完整 Raft status。
2. `placement.PublishBatchWithProof` 保持原 plan、reservation、RF3 和 ordered range，
   仅把 whole-range 成功后得到的 proof 交给 `BatchDependency.PublishWithProof`。
   proof 在 operation 边界无条件 revoke；prepare、提案、扩展、publish、panic 或
   no-op success 都不会泄漏未撤销的 proof。
3. whole-file 新对象分支调用 `PreparedExternalCommit.PublishCommitted`。普通
   `Publish` API 保留。
4. scoped metadata engine 只有在底层 replica engine 显式提供
   `ConfirmPostCommitRange` 时才转发该 capability。replica 先要求静态 native
   durability、batch proof、tail domain=`namespace` 且 tail sequence 等于 prepared
   plan 的 sequence，再由 Authority 的一次性 `TryViewAfterCommit` 在共同 gate 与
   `raftApplyMu` 下复核 live runtime/term/activation/full cut。
5. 只有上述 confirmation 返回 `used=true,nil` 时 core 标记 exact handle generation
   为 durable；proof 缺失、scalar、foreign、revoked、已消费、后续 mutation、fence、
   activation/term/runtime 变化一律返回 fallback，由 core 执行原来的
   `SyncMetadata`。真正 cancellation、Authority 确认错误和 native Sync 错误照常
   返回，不吞错重试。

## 安全边界

- proof mint 不能把“batch 成功”本身当作证明；只有 tail sequence/hash/domain
  applied、完整稳定 cut 和完整 Raft status 全部匹配才可签发。
- proof 在 validation 前先 CAS 一次消费。等待 Authority gate 或 Apply lock 时的
  revoke/cancel 会使它失效。
- `plan.Publish` 后到 proof confirmation 前，任何后续 Authority mutation 都改变
  stable cut，因此 proof 只能安全跳过重复同步，不能作为缓存 read quorum、leader
  lease、跨请求 admission 或 TTL。
- `namespace` RAM publication、时间戳和 handle dirty generation 改变不改变
  Authority cut；namespace command 的 native state 已由 range Apply+Sync 持久化。
- `orphansPending` 时强制走完整 `SyncMetadata`，保留 orphan reap。
- 本步不修改 wire capability、Lease/Fence/CAS 格式、Entry/WAL/Snapshot/volume
  格式、Authority application command 或 native watermark；不减少 range 内
  Apply/Sync、RF3 或 quorum。

## 验证

实现阶段先在 disk4 另一项 A/B 测量窗口内完成，随后在测量结束后运行了定向门禁：

- Authority 全包、`fs/meta`、`fs/core`、`fs/cluster/placement`、`fs/replica`、
  `fs/cluster/files` 和 `cmd/server` 全包 normal 测试通过；
- `fs/meta`、`fs/core`、`fs/cluster/placement` 的 proof/range 定向 race 通过；
- `fs/replica`、`fs/cluster/files`、`cmd/server` 的 exact-range、whole-file
  close 与 registration 定向 race 通过；
- Authority batch proof 定向 race 通过，并新增 runtime 重开负控，证明内存 proof
  不能跨 reopened Authority 使用；
- 上述受影响包的 `go vet` 通过；
- 全仓 `go test ./... -count=1`、`go vet ./...` 与
  `CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/compactfs .` 通过；
- `gofmt` 与 `git diff --check` 通过。

新增测试覆盖 Authority existing exact proof 生命周期、placement proof lane
success/nil/error/unsupported、meta scope capability forward、core
exact/stale/missing/error/orphans fallback、replica exact zero-read/zero-extra-Sync
与 stale fallback，以及 whole-file proof lane wiring。proof 没有持久格式，进程重启
后没有可恢复的 proof；新增的 Authority runtime reopen 负控走完整 fallback。跨机、
真实网络分区、物理掉电和正式性能资格仍不在本记录内，也没有宣称吞吐收益。
