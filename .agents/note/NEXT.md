# 恢复与下一步

1. 先读根 AGENTS、CURRENT、ISSUES、最近提交和[验证环境](../../docs/multiwriter-environment.md)，检查 git status。
2. 已用 `verify-weighted-cluster.py` 完成 SIGSTOP writer、admin 精确撤销后的 ESTALE commit，以及跨多数分区、新 leader FenceAll 和后续 Meta/Data 恢复；见[暂停 writer 验证](../../docs/multiwriter-delayed-writer-validation.md)。
3. `direct.renew` 已改为接受严格前进的 domain 全局 epoch，并以同 lease ID、精确 fence、有效新期限约束；协议测试覆盖其他 Writer Acquire/Release 造成跳号。下一步补 exact revoke 的完整 `{id, epoch, fence}` 校验与认证 RPC 回归。
4. 为 admin RPC 增加 `cpfs` 管理子命令与受认证的自动化操作文档；验证旧 binary 读取 v2 journal 的 fail-closed 和升级前备份回滚。
5. 增加续租时对已 prepare 写票重签的可选能力；明确已准入 Data bearer STS 在撤销/FenceAll 后的 orphan 与请求期限，并推进跨 leader 物理 GC。
6. 验证阵列多进程对象竞争、旧格式迁移以及百万级基准；记录真实性能对照。
