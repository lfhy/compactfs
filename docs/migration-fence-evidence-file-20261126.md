# migration-fence evidence file（2026-11-26）

`cpfs server migration-fence fence` 新增可选 `--evidence-file`。RPC 成功并返回 durable fence 后，CLI 将裸响应写到 stdout；独立调用会把同一份紧凑 JSON 响应（含末尾换行）写入临时 0600 文件，执行文件 `fsync`、原子 rename 和父目录同步。完整 rollout fencing 环境下，落盘内容是下述 canonical envelope。已有最终路径若是 symlink 或非 regular file 会 fail closed；证据文件过大也会拒绝。

在完整 rollout fencing 环境下，该文件记录版本化 `compactfs-migration-fence-evidence` v1 envelope：它绑定 Meta/Auth kind、fencing phase、三类 migration ID、destination 和已认证 response。只有服务组装层实际提供 quiesce callback 时，嵌套 response 才含 `quiesced`、`proof_version`、`quiesce_evidence` 和 stable cut；CLI 不自行生成这些字段。stdout 仍是原有裸 response；没有完整 rollout 环境的独立 `--evidence-file` 调用保留裸 response 文件兼容。native drain evidence、旧 writer 的跨节点 fencing、三目录切换和 rollback 仍由外部 operator/confirm 流程提供。

回归使用真实 `fs/cluster/auth.Server` 验证 `/v1/auth/control`、RPC NodeID `auth`、admin 身份、rollout envelope 中的 response 与 stdout 身份一致，以及最终 symlink 拒绝；独立裸格式场景仍验证响应与落盘字节相同。该边界是同宿主 authenticated RPC 与本地证据持久化，不是跨物理机网络、整机掉电或生产切换资格。
