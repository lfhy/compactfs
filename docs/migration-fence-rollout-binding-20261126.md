# migration-fence rollout binding（2026-11-26）

`cpfs server migration-fence fence` 在 rollout coordinator 设置 `CPFS_MIGRATION_PHASE=fencing` 时，会把 `CPFS_MIGRATION_META_QUIESCE_EVIDENCE_PATH` 或 `CPFS_MIGRATION_AUTH_QUIESCE_EVIDENCE_PATH` 作为默认 evidence 输出路径；显式 `--evidence-file` 若同时存在，必须与对应环境路径一致。

命令还会把返回 fence 的 `migration_id`、`authority_migration_id` 和 `native_migration_id` 与 `CPFS_MIGRATION_ID`、`CPFS_MIGRATION_AUTHORITY_ID`、`CPFS_MIGRATION_NATIVE_ID` 逐项比较。phase、身份或路径不一致时，命令在 stdout 和 evidence 发布前 fail closed。成功响应仍使用既有 0600 临时文件、fsync、原子 rename 和父目录同步。

这使 rollout 的 fencing argv 可以直接调用 migration-fence，而不必由 wrapper 复制 evidence path 或重新解析 migration ID。它仍只绑定已认证的 Meta/Auth response；native drain、旧 writer 跨节点 fencing、服务 stop/start、跨物理机网络、掉电和生产切换 proof 仍由外部 operator/confirm 流程负责。
