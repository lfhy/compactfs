# weighted→HashiCorp 非空转换 receipt（2026-11-30）

本步新增 `AuthorityConversionReceipt`，作为未来离线 weighted→HashiCorp 多成员转换的独立、版本化证据记录。它不改 v1 Authority journal、卷格式或 HashiCorp WAL，也不把 weighted term/index/WAL 解释成 upstream Raft 状态；当前只提供严格构造、校验、canonical JSON 读写和 no-replace 发布，尚未授权 `Node.Start` 或 serving。

receipt 必须绑定：

- 非空且稳定的 weighted `AuthorityMigrationManifest` source cut、durable `MigrationFence` 及其 digest；
- 完整 weighted membership/config digest；
- CPFSAIM1 镜像 SHA、长度、journal 数量和 head；
- 每个 native participant 的 applied watermark、大小、mode 和 SHA；
- 完整排序且唯一的 HashiCorp target member 集合、target digest/group/generation/epoch；
- fresh target snapshot anchor `AppliedIndex=1`、`AppliedTerm=1`，以及 `prepared` phase。

`LoadAuthorityConversionReceipt` 使用 duplicate-key 检查、`DisallowUnknownFields`、单值 EOF 检查和 canonical re-encode；版本、身份、digest、成员排序/重复、native domain 集合、水印、UTC 时间和 target drift 任一不符都会返回 `ErrMigrationMismatch`。`PublishAuthorityConversionReceipt` 只允许 exact-byte retry，其他内容不覆盖已有 receipt。

测试覆盖 canonical round-trip、no-replace、unknown/duplicate/trailing JSON、错误版本、fresh anchor、source digest、成员重复和 domain 缺失等负控。主树 authority 包 normal 63.811s、CGO1 race 97.327s 通过；源码来自隔离 clone `cpfs-weighted-hashi-converter-impl-20261130.NWk9pS`，未触碰 `/data1` 或 engine2 worktree。

这一步仍不等于生产切换：尚缺 receipt-aware HashiCorp `Node.Start` restore、逐成员 Authority/native 恢复、operator drain/fence、quarantine/rollback 编排、跨物理机和物理掉电证据。下一步必须在 receipt 完整验证后再实现启动接线，并保留 fresh-seed/旧 weighted 兼容路径。
