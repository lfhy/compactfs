# HashiCorp 首启 seed rollback 路由（2026-12-01）

首启 fresh seed 在 `Node.Start` 完成 bootstrap 之前只有 initializing seed inventory；completed target inventory 要等所有成员完成后才发布。此前 `MigrationRollout` 在目标 inventory 缺失时仍调用普通 target-state rollback，因该 API 拒绝 initializing inventory，导致启动失败后的成员目录无法进入 quarantine。

现在 `rollbackHashiCorpTargetStateForState` 先保留已有 rollback inventory 路径；当 completed target inventory 与 rollback inventory 都不存在、且首启 bundle/seed 配置存在时，改调用 `RollbackHashiCorpAuthoritySeedState`。该 API 绑定 target manifest 和 seed inventory，逐成员要求目录或既有 quarantine 恰好存在一侧，检查 initializing bootstrap、identity、raft store、snapshot 与组合 digest，再执行 rename 和目录同步。重复执行只验证已有 quarantine，任何篡改都 fail closed。

首启 rollback 仍是本机逐目录失败隔离。它不转换 weighted WAL，不恢复 native participant，不提供跨物理机、掉电或正式 operator drain/fence 资格；这些边界继续由 rollout 验收记录保持 OPEN。

验证覆盖 `TestMigrationRolloutRollbackQuarantinesFirstStartSeedBeforeCompletion`：三成员 initializing 记录全部进入 quarantine，重复 rollback 成功，篡改 quarantine 中的 `raft.db` 被拒绝。实现位于 [`cmd/cluster/migration_rollout.go`](../cmd/cluster/migration_rollout.go)，底层 API 位于 [`fs/cluster/authority/hashicorp_state_materializer.go`](../fs/cluster/authority/hashicorp_state_materializer.go)。
