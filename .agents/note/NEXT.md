# 恢复与下一步

1. 先读根 AGENTS、CURRENT、ISSUES、最近提交和[验证环境](../../docs/multiwriter-environment.md)，检查 git status。
2. 接入 FUSE 真实 WRITE 请求的当次 O_APPEND 标志，验证已打开的两个挂载句柄从同一旧 EOF 连续并发写以及 F_SETFL 的启用/关闭。
3. 允许同 inode 的不同固定窗口并行上传并安全合并；增长、截断/覆盖、append 与写租约仍须协调，不能用过宽 CAS 造成 lost update。
4. 将已有加权故障 runner 扩展为本机多进程可运行，增加多数派丢失、旧 writer 迟到，以及随后未验收的阵列和百万级基准。
