# HashiCorp receipt 与 native manifest 绑定（2026-11-30）

receipt-aware `MigrationRollout` 现在读取配置中的 canonical native migration
manifest，计算其 JSON SHA-256，并要求 receipt 的 `NativeManifestDigest` 完全一致；
同时逐域比较 Name、Applied、Size、Mode 和 SHA-256。首次写 rollout state 与 crash
resume 都执行这项检查，native manifest 或 receipt 任一漂移都会在外部 Stop/Fence 前
fail closed。

这只是 native 文件证据的身份绑定。它不把 native 文件复制解释成 Authority WAL 转换，
不产生服务 drain/fence、跨目录事务、跨物理机或掉电资格；正式 native participant
事务和 operator rollback rehearsal 仍待真实环境验证。
