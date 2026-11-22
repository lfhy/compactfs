# 恢复与下一步

1. 先读根 AGENTS、CURRENT、ISSUES、最近提交和[验证环境](../../docs/multiwriter-environment.md)，检查 git status。
2. 提交当前持久 writer lease 垂直功能；随后增加 `direct.renew` 与产品侧精确 Revoke 入口，并验证慢上传续租。
3. 扩展严格故障 runner：三 Meta 进程中暂停已打开旧 writer，隔离/强杀旧 leader，等新 leader FenceAll 后恢复迟到 Data PUT/commit；要求旧提交明确拒绝、新映射与重开数据不变。
4. 验证阵列多进程对象竞争、旧格式迁移以及百万级基准；记录真实性能对照。
