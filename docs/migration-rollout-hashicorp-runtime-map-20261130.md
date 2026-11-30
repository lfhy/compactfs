# MigrationRollout per-runtime HashiCorp evidence promotion（2026-11-30）

`server migration-rollout` 现在支持可选的
`--hashicorp-authority-destination-dirs`（TOML:
`hashicorp_authority_destination_dirs`）。它是 canonical JSON 的
`target member ID -> prepared Authority runtime root` 映射，与
`--hashicorp-target-state-dirs` 分开；后者只是 `hashicorp/` Raft 状态目录，不能
通过 `filepath.Dir` 猜出 Authority 根目录。

配置 conversion receipt 时，三成员或更多成员 target 必须显式列出全部且仅有的
member ID。构造、恢复和 `starting` promotion 都检查成员集合、空键、路径别名和
本机 symlink 路径；外部生命周期命令也会收到
`CPFS_MIGRATION_HASHICORP_AUTHORITY_DESTINATION_DIRECTORIES_JSON`。发布按排序后的 member ID 逐目录调用
`PublishHashiCorpConversionEvidence`，每个目录仍按 receipt → completed inventory →
target manifest 的 no-replace 顺序执行。任一成员失败都会停止后续发布并保持 rollout
未 serving，跨目录操作不声明原子性。

rollout state 还持久化该 map 的 canonical SHA-256；恢复时 map 内容变化会在任何
Stop/Fence/Start 命令前 fail closed。

单成员 target 仍可省略映射并使用旧的 `authority_destination`。没有 receipt 时拒绝
额外映射，避免把 state-dir 映射误当成 serving evidence。此改动只增加 starting 阶段
的小型 JSON/元数据 I/O，不改变写路径、quorum、Sync、Lease/Fencing 或 RF3 边界。

当前 rollback quarantine 仍由既有单个 `authority_destination` 生命周期负责；多 runtime
证据的 operator drain/fence、逐目录 rollback 和跨物理机/掉电演练仍是未完成资格，不能
由本机目录回归外推。

在 `prepared` 阶段就会读取并精确比较所有 runtime 的
`authority-migration.json`；缺失或漂移会在 rollout state 写入以及外部 Stop/Fence 前失败，避免无效映射先造成服务停顿。
