# 恢复与下一步

1. 先读根 AGENTS、CURRENT、ISSUES、最近提交和[验证环境](../../docs/multiwriter-environment.md)，检查 git status。
2. 已用 `verify-weighted-cluster.py` 完成 SIGSTOP writer、admin 精确撤销后的 ESTALE commit，以及跨多数分区、新 leader FenceAll 和后续 Meta/Data 恢复；见[暂停 writer 验证](../../docs/multiwriter-delayed-writer-validation.md)。
3. `writer_renew_objects`/`direct.renew_object` 已实现协议、服务端持久顺序、客户端接线和单测；下一步用真实三进程 runner 在已 prepare 对象后触发重签，证明新 STS 完成 RF3 PUT、publish 和 commit，同时明确已发出慢 PUT 的 orphan 边界。随后实现过期 PUT 的有界重试/上传期间 heartbeat，推进跨 leader 物理 GC。
4. 验证旧 binary 读取 v2 journal 的 fail-closed 和升级前备份回滚。
5. 验证阵列多进程对象竞争、旧格式迁移以及百万级基准；记录真实性能对照。
