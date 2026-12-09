# Started-rollback target proof: stable target-state projection

日期：2026-12-09
范围：`fs/cluster/authority`、`cmd/cluster`、`cmd/server` 的 started-rollback 离线证据链。
结论：**CLOSED scoped（同宿主单元/包测试）**。生产 24h、跨机、掉电与正式性能仍 OPEN。

## 1. 问题

`MigrationStartedRollbackIntent.TargetStateDigest` 是 prepare 时对完整
`HashiCorpTargetStateInventory` 的 SHA-256，覆盖每个成员的 `raft.db` 全文件与
`snapshots/` 全树。目标进程一旦 serving 并优雅停止，Raft 的 term/vote/log 字节
必然重写，自动快照也可能新增文件，因此 stopped 后的完整 inventory 不可能等于
prepare 基线。

原实现只要求三个成员的 post-stop inventory 彼此一致，**没有把 observed inventory
绑定回 intent**；文档声称已有绑定，但代码与测试明确接受任意 observed digest。这是一条
provenance gap：无法证明被 control-copy/quarantine 的字节来自 prepare 时的同一目标组。

## 2. 修复

新增稳定投影：

- `HashiCorpTargetStateStableSHA256(target, inventory)` 只哈希
  `target_digest` + 按 `node_id` 排序的每个成员的 `identity_sha256` 与
  `bootstrap_sha256`。
- 排除 `raft_store_sha256`、`snapshots_sha256`、`state_sha256` 与 `created_at`：
  这些会在 serving/停止/自动快照时变化。
- 完整 `HashiCorpTargetStateInventorySHA256` 保持不变，继续作为 control-copy 与
  quarantine 的逐字节复现基线。

格式与版本：

| 工件 | 旧 | 新 | 兼容策略 |
|---|---|---|---|
| `HashiCorpTargetStopCompletion` | v1（无 stable） | v2（新增 `target_state_stable_sha256`） | v1 仍可 load/inspect，但 started-rollback proof 拒绝 v1；v2 强制 64 位小写 SHA-256 |
| `MigrationStartedRollbackIntent` | v1 | v2（新增 `target_stable_state_digest`） | v1 仍可读/status，但无法生成 target proof；新 prepare 写 v2 |
| `MigrationStartedRollbackProof` | 不变 | 不变 | proof 通过每成员 `ExitEvidenceSHA256`（completion canonical bytes）间接绑定 stable 字段 |

`BuildMigrationStartedRollbackTargetProofFromCompletions` 现在要求：

1. 每个 completion 都带 full inventory digest 与 stable projection；
2. 所有 completion 的 full digest 相等；
3. 所有 completion 的 stable projection 相等；
4. stable projection 必须等于 `intent.TargetStableStateDigest`；
5. proof 的 `PostStopInventorySHA256` 仍是 observed full digest，供 control-copy /
   quarantine 复现 stopped 字节。

`started-rollback-control` 重新加载 completion 时再次校验 stable projection 等于
durable intent，防止 proof 生成后的 completion 替换。

## 3. 兼容与迁移

- 卷格式、Raft wire、FSM、snapshot envelope、Sync/RF3/Lease 均未改变。
- 这是离线迁移证据格式变更，不是卷格式变更。
- 升级时若存在 v1 started-rollback intent：可以读取状态，但不能推进 target proof；
  必须用同一 migration/target 重新执行 `started-rollback-prepare` 生成 v2 intent。
  该情况 fail closed，不会把未绑定 inventory 的数据带入 control copy。
- `BuildHashiCorpTargetStopCompletionFromAccepted` 保留为 v1 兼容构造器；
  started-rollback supervisor 改用
  `BuildHashiCorpTargetStopCompletionFromAcceptedWithDigests` 生成 v2。

## 4. 验证

本轮实际命令与结果（同宿主）：

```bash
CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/authority -run \
  'TargetStopCompletion|TargetStateInventory|StableProjection' -count=1
# ok 0.075s（含新增 stable projection 漂移/敏感性与 v2 completion 测试）

CGO_ENABLED=0 GOWORK=off go test ./cmd/cluster -run \
  'HashiCorpTargetStop|StartedRollback|InventoryReader' -count=1
# ok 6.687s（含新增 proof stable 漂移拒绝、v1 intent 拒绝）

CGO_ENABLED=0 GOWORK=off go test ./cmd/server -run 'StartedRollback|MigrationStarted' -count=1
# ok 1.933s
```

新增测试：

- `TestHashiCorpTargetStateStableProjectionExcludesVolatileRaftBytes`：修改
  `raft.db` 与新增 snapshot 后 full digest 变化、stable 不变；identity/bootstrap
  漂移时 stable 变化。
- `TestHashiCorpTargetStopCompletionV2RequiresStableProjection`：v2 必填 stable，
  v1 不得携带 stable，v2 可发布/加载。
- `TestBuildStartedRollbackTargetProofFromCompletionsRejectsStableProjectionDrift`：
  成员间 stable 漂移、v1 intent 均被拒绝。

## 5. 未完成 / 边界

- 尚未用新 v2 工件重跑完整产品 ELF 三 Meta + 三 RF3 Data lifecycle；下一提交执行
  B4 post-`closed` 恢复时一并跑。
- 生产 supervisor 驱动、>3 成员、跨物理机、物理掉电、24h retention、正式性能
  **仍是 OPEN**。
- 本记录是单元/包级证据，不是生产资格。

