# 恢复与下一步

1. 先读根 AGENTS、CURRENT、ISSUES、最近提交和[验证环境](../../docs/multiwriter-environment.md)，检查 git status。
2. 产品侧精确 Revoke/Fence/List 已接入 admin-only 认证 RPC；选择与撤销在 Authority prepare 内完成，event v2 兼容旧 v1 重放。下一步做真实三进程旧 writer 暂停/选主/迟到提交回归。
3. 扩展严格故障 runner：三 Meta 进程中暂停已打开旧 writer，隔离/强杀旧 leader，等新 leader FenceAll 后恢复迟到 Data PUT/commit；要求旧提交明确拒绝、新映射与重开数据不变。可复用 admin revoke 操作建立确定性旧 token。
4. 为 admin RPC 增加 `cpfs` 管理子命令与受认证的自动化操作文档；验证旧 binary 读取 v2 journal 的 fail-closed 和升级前备份回滚。
5. 验证阵列多进程对象竞争、旧格式迁移以及百万级基准；记录真实性能对照。
