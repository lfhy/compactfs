# 恢复与下一步

1. 先读根 AGENTS、CURRENT、ISSUES、最近提交和[验证环境](../../docs/multiwriter-environment.md)，检查 git status。
2. 允许同 inode 的不同固定窗口并行上传并安全合并；增长、截断/覆盖、append 与写租约仍须协调，不能用过宽 CAS 造成 lost update。
3. 扩展严格故障 runner 验证已打开旧 writer 暂停/迟到；补充持久 writer lease/revoke/fencing。
4. 验证阵列多进程对象竞争、旧格式迁移以及百万级基准；记录真实性能对照。
