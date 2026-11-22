# 恢复与下一步

1. 先读根 AGENTS、CURRENT、ISSUES、最近提交和[验证环境](../../docs/multiwriter-environment.md)，检查 git status。
2. 已用 `verify-weighted-cluster.py` 完成 SIGSTOP writer、admin 精确撤销后的 ESTALE commit，以及跨多数分区、新 leader FenceAll 和后续 Meta/Data 恢复；见[暂停 writer 验证](../../docs/multiwriter-delayed-writer-validation.md)。
3. `cpfs server writerlease list|revoke|fence` 已接入认证 RPC，exact revoke 强制完整非零三元组，CLI 测试覆盖真实 HMAC 控制面与参数约束。下一步增加续租时对已 prepare 写票的重签能力，明确已准入 Data bearer STS 的 orphan 边界并推进跨 leader 物理 GC。
4. 验证旧 binary 读取 v2 journal 的 fail-closed 和升级前备份回滚。
5. 验证阵列多进程对象竞争、旧格式迁移以及百万级基准；记录真实性能对照。
