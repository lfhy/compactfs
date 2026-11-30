# HashiCorp conversion receipt 启动门禁（2026-11-30）

本步把上一提交的 `AuthorityConversionReceipt` 接到 HashiCorp runtime 的 target-manifest 预检路径。它是显式 opt-in：只有目标 Authority 目录存在 `hashicorp-conversion-receipt.json` 时，启动才要求同目录的合法 target manifest 与完整 `hashicorp-conversion-inventory.json`；普通已物化 HashiCorp runtime 没有 receipt 时保持原兼容路径。

门禁顺序如下：

1. 读取并严格验证 target manifest，并绑定当前 Authority migration、runtime static members、group/generation/epoch 和证书身份。
2. 读取 receipt，验证 canonical schema、非空 source evidence 摘要、fresh `AppliedIndex=1/AppliedTerm=1`、target digest/group/generation/epoch 和完整成员集合。
3. 读取完整 `HashiCorpTargetStateInventory`，验证每个成员记录、组件 digest、bootstrap/snapshot/raft 文件摘要和 target digest。
4. 任一文件缺失、symlink、未知字段、漂移或 partial member set 都返回 `ErrMigrationMismatch`，不会进入 Raft 启动。

该门禁只验证离线转换证据和已物化目标状态，不解释 weighted term/index/WAL，不执行 restore，不改变现有 HashiCorp WAL/Node.Start 语义，也不把 inventory 当作跨机或掉电证明。Receipt 缺少 target manifest 时同样 fail-closed；没有 receipt 的普通旧路径保留兼容性。

新增测试覆盖 receipt 无 target、receipt 缺 inventory、完整 inventory 通过和 inventory 篡改拒绝。后续仍需独立实现 receipt-aware per-member restore、operator drain/fence、quarantine/rollback 演练以及跨物理机/掉电验证。
