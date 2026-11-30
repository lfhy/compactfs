# HashiCorp conversion evidence promotion（2026-11-30）

新增 `PublishHashiCorpConversionEvidence`，把已经验证的 target manifest、conversion receipt 和 completed `HashiCorpTargetStateInventory` 发布到 Authority 目录的三个保留路径：`hashicorp-target.json`、`hashicorp-conversion-receipt.json`、`hashicorp-conversion-inventory.json`。helper 先严格加载并比对目标目录既有的 `authority-migration.json`，再在首个目标写入前完整加载并绑定 receipt 与 inventory；初始化 seed inventory、receipt/target 漂移、symlink 或非目录目标均 fail closed。

三个文件分别使用既有 canonical/no-replace 发布协议，顺序为 receipt、completed inventory、target manifest；target manifest 是最后的可见标记。跨文件发布不是事务；崩溃留下的部分证据仍不能通过启动门禁，后续重试只能接受相同字节。该 helper 不启动 Raft、不检查或转换 WAL、不宣称跨机或掉电保证；MigrationRollout 接线会在 target state transfer 完成后调用它，作为下一步独立接线。
