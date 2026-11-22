# 恢复与下一步

- 2026-11-22 更新：本步已增加 admin `authority.snapshot.create` 与 `cpfs server snapshot create`，只创建本机持久检查点，不启用远端安装或 WAL 裁剪。本机 pending-cut 接线已由 `a8ee1e0`/`1951598` 完成；随后启动事务修复补齐 rollback 完成态/旧 journal 迁移、exact-cut 幂等、真实 writerlease validator 和 authority 路径嵌套拒绝。`utils/raft` bounded InstallSnapshot primitive 已由 `b927ef3` 提交，随后独立复核提交补齐 durable commit/发布窗口/restore 失败/有界读取证据。placement 跨路径双身份安装与 participant restore 已由 `57fdf48`/`b623496` 提供；下一步在生产从可信 provenance 传入 source identity、按最终 local candidate Bytes/SHA 校验并完成活动 Store fresh native 替换，之后才启用远端追赶；最后才做 WAL compaction。

1. 先读根 AGENTS、CURRENT、ISSUES、最近提交和[验证环境](../../docs/multiwriter-environment.md)，检查 git status。
2. 已用 `verify-weighted-cluster.py` 完成 SIGSTOP writer、admin 精确撤销后的 ESTALE commit，以及跨多数分区、新 leader FenceAll 和后续 Meta/Data 恢复；见[暂停 writer 验证](../../docs/multiwriter-delayed-writer-validation.md)。
3. 本机 snapshot 核心、Authority `CPFSAUS1` participant payload、writerlease 完整域镜像、pending cut 检查、namespace/placement fresh DB 安装、namespace owner 替换事务、namespace/placement participants 已完成。下一步完成生产 `MetaServer.Run` 接线：early listen/bootstrap/runtime、pending inspect、最终路径规范化、namespace/placement exact-cut 安装与保留 backup、最终打开/注册 participant/writerlease、最后 Start Raft 重放 tail；加真实进程恢复测试。仍不裁剪 WAL。
4. `utils/raft` 的有界 InstallSnapshot transport/core primitive 已完成并通过三节点 HTTP/TCP 与 race：空盘/落后 follower、generation 替换、损坏/超限/取消/丢失 ACK 重试、幂等、snapshot 非投票/非 Append ACK 及安装后提交。`b927ef3` 后的崩溃复核又覆盖 commit 不回退、envelope/bbolt 发布窗口、restore 失败重启、staging 丢弃后 offset 0 重启和精确有界内存读取。下一步只在生产启动接线具备 fresh native cut 后，把该 operation 接到真实 Meta follower 并按 RPC 消息上限启用；WAL compaction/日志压缩仍最后单独一步。
5. Data PUT 鉴权过期后的有界自动重签已实现（403+`unauthenticated`，每副本一次、三路共享一次 `direct.renew_object`），并有 direct/proxy 真实 httptest 回归；下一步把过期注入放进三进程/跨 leader 场景，补上传期间 heartbeat，并推进跨 leader 物理 orphan GC；验证旧 binary 读取 v2 journal 的 fail-closed 和升级前备份回滚。
6. 验证阵列多进程对象竞争、旧格式迁移以及百万级基准；记录真实性能对照。
