# 恢复与下一步

1. 先读根 AGENTS、CURRENT、ISSUES、最近提交和[验证环境](../../docs/multiwriter-environment.md)，检查 git status。
2. 在 admission 基础上注册持久 writer lease Raft domain，接入 acquire/renew/release/revoke 与 direct begin/commit。
3. 扩展严格故障 runner 验证已打开旧 writer 暂停/迟到；验证旧 epoch 无法在门禁处提交。
4. 验证阵列多进程对象竞争、旧格式迁移以及百万级基准；记录真实性能对照。
