# Migration rollout evidence-file binding (2026-11-26)

`MigrationRollout` 现在要求 operator 配置三条互不相同的 evidence 文件路径：
`meta_quiesce_evidence`、`auth_quiesce_evidence` 和 `native_drain_evidence`（CLI
对应 `--meta-quiesce-evidence`、`--auth-quiesce-evidence`、
`--native-drain-evidence`）。confirm/rollback command 会通过
`CPFS_MIGRATION_*_EVIDENCE_PATH` 环境变量知道写入位置。

target proof 或 rollback proof 先通过原有 migration ID、destination、zero accepted
writes 和 canonical SHA-256 形状校验，再由 rollout 在 Linux 以 `O_NOFOLLOW` 打开稳定
fd，读取并复核三份 bounded regular non-symlink 文件后计算 SHA-256；任一文件缺失、被替换或摘要不匹配都会
`ErrMigrationRolloutProof`，不会进入 serving 或 quarantine。现在 Meta/Auth 文件必须是
`compactfs-migration-fence-evidence` v1 canonical envelope，严格绑定 `kind`、fencing
phase、三类 migration ID、destination 和 authenticated `MigrationAdminResult` 的
quiesce/stable-cut 字段；native 文件必须是 `compactfs-migration-drain-evidence` v1，
绑定 `native_drain`、当前 confirm/rollback phase、同一组 ID、destination、`drained=true`
和非空 JSON payload。详见 [evidence envelope](migration-rollout-evidence-envelope-20261126.md)。
三份文件仍由 Meta/Auth/native operator 负责产生；rollout 不把本地文件校验写成跨节点、
跨物理机或掉电证明。

该步骤不改变 Authority/native 卷格式，也不导入 WAL、复制 native domain 或执行
跨目录事务；它收紧了 operator proof 的可审计输入。`cmd/cluster` 普通/race、
`cmd/server` CLI/TOML 测试和 tamper 回归覆盖新边界。
