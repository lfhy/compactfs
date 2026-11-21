# 恢复与下一步

1. 先读根 AGENTS、CURRENT、ISSUES、最近提交和[验证环境](../../docs/multiwriter-environment.md)，检查 git status。
2. 扩展加权故障 runner：支持本机三 Meta 进程，用成对 TCP 中继切断旧 leader 双向 Raft 链路，验证少数派拒绝、恢复和无丢失。
3. 允许同 inode 的不同固定窗口并行上传并安全合并；增长、截断/覆盖、append 与写租约仍须协调，不能用过宽 CAS 造成 lost update。
4. 验证旧 writer 迟到、RF3/阵列故障及百万级基准；记录真实性能对照。
