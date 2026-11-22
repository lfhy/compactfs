# 恢复与下一步

1. 先读根 AGENTS、CURRENT、ISSUES、最近提交和[验证环境](../../docs/multiwriter-environment.md)，检查 git status。
2. 已用 `verify-weighted-cluster.py` 完成 SIGSTOP writer、admin 精确撤销后的 ESTALE commit，以及跨多数分区、新 leader FenceAll 和后续 Meta/Data 恢复；见[暂停 writer 验证](../../docs/multiwriter-delayed-writer-validation.md)。
3. 本机 snapshot 核心与 writerlease 完整 domain 镜像已完成。下一步定义 Authority 版本化 opaque payload，把 Cluster/incarnation/epoch、journal Last/Committed/Applied/HeadHash、DomainApplied 和各 domain 状态在同一个 applied/apply 锁边界内捕获；namespace/placement 需先提供 fresh native DB 发布或交换路径，不能在活动库上原地覆盖。仍不裁剪 WAL。
4. 然后实现有界 InstallSnapshot、空盘/落后 follower 真实追赶，最后才启用日志压缩。
5. 实现 Data PUT 鉴权过期后的有界重签重试/上传期间 heartbeat，并推进跨 leader 物理 orphan GC；验证旧 binary 读取 v2 journal 的 fail-closed 和升级前备份回滚。
6. 验证阵列多进程对象竞争、旧格式迁移以及百万级基准；记录真实性能对照。
