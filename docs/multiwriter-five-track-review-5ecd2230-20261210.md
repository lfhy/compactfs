# Multi-Writer 五条线复审与执行计划（HEAD `5ecd2230`，2026-12-10）

本记录只依据当前源码、`go.mod`、git 历史、验收总表和原始测试记录，不新增 PASS。
`/data1` 没有触碰，未停止或删除任何用户负载。同宿主 loopback、netns/veth/iptables、
systemd、SIGKILL、dm EIO 和缩短 TTL 都不能替代跨物理机、物理掉电、24h 或正式性能资格。

## 1. 当前事实

| 线 | 已闭合的 scoped 事实 | 仍未闭合 |
|---|---|---|
| HashiCorp Authority | engine identity、FSM hooks、mTLS、peer pin、三/四进程选主、leader SIGKILL、双 principal 审批、本地审计、v2 证书轮换、systemd、netns 分区成员变更、存活 leader 转移后自移除均有真实多进程 scoped 证据。`server drain preflight` 与 `begin --expect-node` 已防止静默改道。 | 生产默认仍 weighted；follower serving drain / follower 提前排除未实现；跨物理机、物理掉电、K8s/operator、HSM/KMS、远程审计与 24h。 |
| started-rollback | 四成员 migrated target 的 target-stop/proof、control-root 复制、control-only、quarantine、End `closed`、post-closed 读写；`migration→HashiCorp serving→started-rollback→reverse→weighted` 单一真实链已通过。原 weighted source 全程 stopped/fenced。 | `>4` 成员组合、外部 K8s/operator、跨机、物理掉电、24h。原 weighted source 不得隐式恢复。 |
| 写路径 | clean 同一 ELF、三轮交错 off/on；c8 +39.6%、c4 +17.2%、c1/c2 在噪声内。所有 24 cell 均 10,000 `durable_closed`、0 failure、full readback。产品远程 mount/blk 默认 `auto`（25µs/max8），SDK benchmark 需显式开。 | `rf3_verification=not_run`；稀疏 c2、32+ writer、跨 Client/进程、真实 FUSE/Afero/NBD、100k/1M、跨机/掉电/24h/正式性能。服务端每文件仍有多个 Authority/Raft 持久边界。 |
| RAID/EC | 八布局功能矩阵；loop+dm+ext4 单/双成员 EIO、dm-flakey、ENOSPC、重建期持续写、100k 并行重建、清障续跑与逐字节读回均有 scoped 证据。 | 有界 2–4h 重建期持续写尚未形成最终矩阵；物理热插拔、短写/撕裂写、控制器/盘缓存掉电、跨机、24h、正式性能。 |
| direct/session | 真实 supervisor/fence/provision 换主、重认证、旧 session/handle 拒绝、ESTALE、reconnect、fresh 读写回和 500 轮 soak 已通过；3000 轮有界 soak 正在同一真实进程 fixture 上运行。 | 该 3000 轮结果尚未归档；跨机、物理掉电、24h、正式性能。不能把测试端口/keep-alive 修复写成产品吞吐资格。 |

## 2. 当前最高优先级缺口

### 2.1 HashiCorp rollout 的 follower drain

`server drain begin --expect-node` 现在只允许目标是当前 serving leader；目标是 follower
时明确失败。生产滚动维护必须能提前让 follower 退休，而不是等它成为 leader 后改道。
需要的闭环是：

1. follower 在本地 `Files.Quiesce` barrier 内采样 owner proof 和自身 Authority status；
2. barrier 保持期间，把这两项经 Meta 身份 RPC 发给当前稳定 leader；
3. leader 只对同一集群/incarnation/epoch、active-ready follower 提交按 NodeID 分键的
   drain 记录；不能把 leader 自己静默替换成目标；
4. follower 在 barrier 释放前确认自己的 applied record 可见；重启后在 exact End 前
   继续拒绝 serving；
5. leader 继续走既有 exact End，并验证 follower 恢复 serving 只在 End 后发生。

这是下一步的首个生产控制面实现。它仍是同宿主 scoped 证据，不能替代跨机 operator。

### 2.2 写路径

现有 25µs coalescer 已覆盖高并发 whole-file 客户端；剩余性能缺口在服务端四个
Authority/Raft 持久边界。group commit 的共享 domain 冲突与 native `mutationMu` 串行
仍限制收益，旧 8-writer A/B 为负结果。下一改动必须：

- 先证明对当前 lane/range/persist 真正生效；
- 保留 Sync、RF3、Lease/Fencing/CAS、未知 ACK 和 `durable_closed`；
- 有 committed/Pending crash-prefix 与 SIGKILL 冷重放；
- 同一 ELF 交替 A/B，负收益回退。

### 2.3 started-rollback `>4` 成员

现有四成员组合复用三成员不可变 target 与 r2 有效成员投影。五成员不能只扩大测试数组：
必须验证 plan revision、target-proof 成员集合、control roots、control-only quorum、
quarantine 和 reverse native replay 的成员身份一致；任何旧 target manifest 隐式扩张
都必须失败关闭。

### 2.4 RAID/EC 长稳态

现有 `BenchmarkArrayRebuildSustainedWrite` 最多 100,000 个对象，无法覆盖 2–4h。
增加 bounded operation / duration 模式时，每个独立矩阵仍不得超过 1,000,000 个文件或
操作记录；必须保留实际 elapsed、重建状态、0 failed、seed/concurrent full readback，
并明确是否真正覆盖整个重建窗口。不能把 100k 短时结果外推为长稳态。

### 2.5 direct/session

必须先收敛正在运行的 3000 轮结果，记录实际 elapsed、ELF SHA、根目录、PASS/FAIL
原文。之后才决定是否需要 2–4h churn；24h、跨机与物理掉电仍为外部 OPEN。

## 3. 执行顺序

1. **P0 follower serving drain**：实现本地 barrier → Meta 身份转发 → leader 外键 drain
   提案 → 目标 applied 确认；补真实三进程 follower 生命周期和 fail-closed 负例。
2. **P1 direct/session soak 收敛**：轮询既有 3000 轮运行，不重启、不重复启动，记录
   原始结果后独立 commit。
3. **P2 RAID/EC bounded long steady**：给 sustained harness 增加受 1,000,000 操作上限
   约束的 duration/overwrite 模式；真实 disk2/disk4 运行并保留结果。
4. **P3 started-rollback `>4`**：只做可证明的成员投影与 quorum/control 组合，不伪造
   外部 operator。
5. **P4 写路径协议边界**：按当前 profile 选单一阻塞点，crash-prefix + 同 ELF A/B；
   负收益就回退。
6. **P5 codemap/operator 文档**：把 drain preflight、follower drain（若落地）、
   rollout contract 与 started-rollback 控制面纳入地图；外部阻塞持续列为 OPEN。

## 4. 验收纪律

- 每个独立功能单独 commit；更新分层 `AGENTS.md`、`codemap/`、交接笔记和验收总表。
- 不伪造 PASS、性能数据、持久化或多数派保证；失败日志保留。
- 卷格式变更必须带版本、迁移与兼容测试；本轮计划不改卷格式。
- `/data1` 上的活负载不动；测试/基准只写 `/srv/compactfs-xfs/disk2`、`disk4` 隔离目录。
- loopback、netns、SIGKILL、dm EIO 和缩短 TTL 只作为 scoped 证据。
- 未满足跨机、物理掉电、24h、K8s/HSM/远程审计或正式性能时，不得宣称生产完成。
