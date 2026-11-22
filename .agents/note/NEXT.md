# 恢复与下一步

1. 先读根 AGENTS、CURRENT、ISSUES、最近提交和[验证环境](../../docs/multiwriter-environment.md)，检查 git status。
2. 已用 `verify-weighted-cluster.py` 完成 SIGSTOP writer、admin 精确撤销后的 ESTALE commit，以及跨多数分区、新 leader FenceAll 和后续 Meta/Data 恢复；见[暂停 writer 验证](../../docs/multiwriter-delayed-writer-validation.md)。
3. `writer_renew_objects`/`direct.renew_object` 的协议、服务端持久顺序、客户端接线、单测和真实三进程 proxy 回归已完成；新 STS 完成 RF3 PUT、publish 和 commit，commit 前旧 mapping 保持。下一步实现 Data PUT 鉴权过期后的有界重签重试/上传期间 heartbeat，并推进跨 leader 物理 orphan GC。
4. 验证旧 binary 读取 v2 journal 的 fail-closed 和升级前备份回滚。
5. 验证阵列多进程对象竞争、旧格式迁移以及百万级基准；记录真实性能对照。
