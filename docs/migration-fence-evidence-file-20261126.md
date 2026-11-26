# migration-fence evidence file（2026-11-26）

`cpfs server migration-fence fence` 新增可选 `--evidence-file`。RPC 成功并返回 durable fence 后，CLI 将同一份紧凑 JSON 响应（含末尾换行）写入临时 0600 文件，执行文件 `fsync`、原子 rename 和父目录同步，再把相同字节写到 stdout。已有最终路径若是 symlink 或非 regular file 会 fail closed；证据文件过大也会拒绝。

该文件只记录已认证的 Meta/Auth migration response。只有服务组装层实际提供 quiesce callback 时，响应才含 `quiesced`、`proof_version`、`quiesce_evidence` 和 stable cut；CLI 不自行生成这些字段。它可以作为 rollout 的 Meta/Auth evidence 输入，但 native drain evidence、旧 writer 的跨节点 fencing、三目录切换和 rollback 仍由外部 operator/confirm 流程提供。

回归使用真实 `fs/cluster/auth.Server` 验证 `/v1/auth/control`、RPC NodeID `auth`、admin 身份、响应与落盘字节相同，以及最终 symlink 拒绝。该边界是同宿主 authenticated RPC 与本地证据持久化，不是跨物理机网络、整机掉电或生产切换资格。
