# Multi-Writer 迁移 bundle 切换前门禁

日期：2026-11-25。`ValidateMigrationBundle` 是 Authority 与 native domain
目标都完成离线复制后的只读 preflight。它把两个原本独立发布的目录重新绑定到同一个
canonical Authority migration cut，避免只完成一侧就启动新服务。

## 校验范围

`ValidatePreparedAuthorityMigration` 先锁定 source 目录，重新读取
`authority-migration.json`、engine marker 和 `authority.db`，确认 source 仍处于
`Pending=false` 且 `Last==Committed==Applied` 的原始 cut；随后校验 destination 的
manifest、applied stamp、数据库状态、cut 和 marker。它接受 executor 产生的中间状态：
destination marker 仍可暂时是 source engine，但数据库已带 destination 状态和 stamp，等
engine gate 在目标进程启动时原子替换 marker。

`ValidateMigrationBundle` 再读取 native source 清单和目标目录的
`native-migration.json`，要求目标 phase 为 `target_installed`、migration id 相同，
逐字段匹配 Authority source cut、SourceDigest 和目标 engine，并重新锁定 native source
文件核对 size/mode/SHA-256，再核对目标文件完整性。源文件在复制后被改写、目标缺失或
任一 cut/stamp 不一致都会 fail closed。

当目标 engine 是 `hashicorp-raft` 时，`MigrationRollout` 还必须通过
`ValidateMigrationBundleWithHashiCorpTarget`：读取与 Authority manifest 绑定的
canonical target manifest 和 state inventory，按 NodeID 重新检查每个已 materialized
成员目录的 identity/configuration、completed bootstrap marker、非空 `raft.db`、snapshots
及 SHA-256，并把 target migration ID/digest 持久绑定到 rollout state。CLI/TOML 通过
`hashicorp_target_manifest`、`hashicorp_target_inventory` 和
`hashicorp_target_state_dirs` 提供这些输入。它仍不导入/转换 WAL 或启动 Raft；详见
[target preflight](authority-rollout-target-preflight-20261125.md)。

## 未覆盖的切换责任

该 preflight 不停止进程、不执行旧 writer fencing、不证明客户端已经 quiesce，也不提供
跨目录原子发布。生产 rollout 必须在停写、外部 fence、确认 target 尚未接受应用写入后，
依次完成两套 executor、运行本门禁，再切换 Meta/Auth 配置并启动目标。目标尚未服务前
失败可分别使用 Authority/native rollback quarantine；一旦目标接受写入，不得把离线
rollback 当成一致性恢复。

验证：

```sh
CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/authority ./cmd/cluster -count=1
```
