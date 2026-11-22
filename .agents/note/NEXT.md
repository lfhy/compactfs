# 恢复与下一步

1. 先读根 AGENTS、CURRENT、ISSUES、最近提交和[验证环境](../../docs/multiwriter-environment.md)，检查 git status。
2. 已用 `verify-weighted-cluster.py` 完成 SIGSTOP writer、admin 精确撤销后的 ESTALE commit，以及跨多数分区、新 leader FenceAll 和后续 Meta/Data 恢复；见[暂停 writer 验证](../../docs/multiwriter-delayed-writer-validation.md)。
3. 本机 snapshot 核心、Authority `CPFSAUS1` participant payload、writerlease 完整域镜像和 namespace fresh DB 安装已完成；placement fresh DB 安装为下一独立步骤。之后注册 namespace/placement participants、增加 pending snapshot 获取/BootEngine，并调整 Meta 启动顺序使 `StartWeightedRaft` 在最终 native 打开前完成 snapshot 校验/安装；随后接入生产 `RestoreSnapshot`。仍不裁剪 WAL、不开放 InstallSnapshot。
4. 然后实现有界 InstallSnapshot、空盘/落后 follower 真实追赶，最后才启用日志压缩。
5. Data PUT 鉴权过期后的有界自动重签已实现（403+`unauthenticated`，每副本一次、三路共享一次 `direct.renew_object`），并有 direct/proxy 真实 httptest 回归；下一步把过期注入放进三进程/跨 leader 场景，补上传期间 heartbeat，并推进跨 leader 物理 orphan GC；验证旧 binary 读取 v2 journal 的 fail-closed 和升级前备份回滚。
6. 验证阵列多进程对象竞争、旧格式迁移以及百万级基准；记录真实性能对照。
