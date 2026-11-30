# MigrationRollout HashiCorp conversion evidence（2026-11-30）

`MigrationRolloutConfig.HashiCorpConversionReceiptPath` 与 CLI/TOML 的
`--hashicorp-conversion-receipt` / `hashicorp_conversion_receipt` 现在可将离线
`AuthorityConversionReceipt` 接入 HashiCorp starting 阶段。首次创建 rollout
state 时会验证 receipt 与 Authority migration、target manifest 的绑定，并把
canonical receipt SHA-256 写入持久 state；恢复时若省略路径、文件缺失或内容漂移，
会在外部 Stop/Fence/Start 命令前 fail closed。

receipt 配置的 starting 路径跳过旧的 target-only 发布，先执行 target state transfer，
再调用 `PublishHashiCorpConversionEvidence` 按 receipt、completed all-member inventory、
target manifest 顺序发布固定 Authority 记录。无 receipt 的旧 rollout 继续只发布
target manifest。state 锁和跨文件发布仍不是跨目录事务；整目录 rollback 会携带已发布
证据，但本步不声称 Node.Start restore、WAL/native 转换、跨物理机或掉电保证。

`server migration-authority-evidence promote` 是独立的 first-start 后置入口：它读取
每个实际成员目录，要求 completed bootstrap marker、非空 `raft.db` 和合法 snapshots，
先生成 completed inventory，再调用同一个 promotion helper。该命令不启动 Raft；seed
产生的 initializing inventory 必须等真实 Node.Start 完成后才能晋级。
