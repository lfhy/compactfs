# 恢复与下一步

1. 先读根 AGENTS、CURRENT、ISSUES、最近提交和[验证环境](../../docs/multiwriter-environment.md)，检查 git status。
2. 增加产品侧精确 Writer Lease Revoke/Fence 入口；选择与撤销必须在 Authority prepare 内完成，避免 Snapshot 后逐条 Revoke 的 TOCTOU。
3. 扩展严格故障 runner：三 Meta 进程中暂停已打开旧 writer，隔离/强杀旧 leader，等新 leader FenceAll 后恢复迟到 Data PUT/commit；要求旧提交明确拒绝、新映射与重开数据不变。
4. 验证阵列多进程对象竞争、旧格式迁移以及百万级基准；记录真实性能对照。
