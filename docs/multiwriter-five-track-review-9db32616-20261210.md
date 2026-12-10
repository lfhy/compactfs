# Multi-Writer 五条线复审与执行计划（HEAD `9db32616`，2026-12-10）

本记录只依据当前源码、`go.mod`、git 历史、验收总表和本目录下的原始测试记录，
不新增 PASS。`/data1` 没有触碰，未停止或删除任何用户负载。同宿主 loopback、
netns/veth/iptables、systemd、SIGKILL、dm EIO 与缩短 TTL 均不能替代跨物理机、
物理掉电、24h 或正式性能资格。

## 1. 当前已闭合的 scoped 事实

| 线 | 当前事实 |
|---|---|
| HashiCorp Authority | engine identity、FSM hooks、mTLS、peer pin、三/四进程选主、leader SIGKILL、双 principal 审批、本地审计、v2 证书轮换、systemd 生命周期、netns 分区期间 AddVoter/RemoveServer、存活 leader 转移后自移除均有真实多进程 scoped 证据。生产默认仍是 weighted；HashiCorp 必须显式 opt-in。 |
| started-rollback | 四成员 migrated target 的 target-stop/proof、整棵 control-root 复制、control-only 选主、quarantine、End `closed`、post-closed 读写已闭合；`migration→HashiCorp serving→started-rollback→reverse→weighted native replay/serving` 单一真实链也通过。原始 weighted source 仍 stopped/fenced，不能被解释为隐式 resume。 |
| 写路径 | 10,000 × 4 KiB 产品 A/B 已给出 c1≈off、c2≈off（最终 +0.86%）、c4≈−14.8%、c8≈−26.3%；单测/race/全仓 test/vet/build 通过。收益来自 per-Client whole-file coalescing，默认仍关闭；server/protocol 的每文件持久边界尚未改变。 |
| RAID/EC | 八布局功能与真实产品矩阵；loop+dm+ext4 单/双成员 EIO、重建期持续写、ENOSPC、dm-flakey、100k 并行重建、清障续跑与逐字节读回均有 scoped 证据。 |
| direct/session | 真实 supervisor/fence/provision 换主、客户端重认证、旧 session/handle 拒绝、ESTALE、reconnect、fresh 写读回与 500 轮有界 soak 已通过。 |

## 2. 仍 OPEN 的可执行缺口

### 2.1 写路径

1. 当前最佳 A/B 是 `ca769605+dirty` 的顺序 fresh-cluster 诊断；需要 clean
   `9db32616` 同一 ELF、off/on 交错重复，量化宿主与 leader 漂移。
2. c2 的最终 +0.86% 仅是稳态重叠结果；稀发、非同步到达、单次两调用仍会先形成一对
   batch。需要可重复的到达分布实验，不能把当前表外推为所有 c2。
3. 32+ writer 尾延迟、跨 Client/跨进程聚合、真实 FUSE/Afero/NBD 形态与 100k 仍
   OPEN。
4. profile 仍显示每 whole-file 四个 Authority/Raft 持久边界；任何服务端协议融合
   必须带 committed/Pending crash-prefix、SIGKILL 冷重放与同 ELF 交替 A/B，禁止
   关闭 Sync/RF3/Lease/Fencing/CAS。

### 2.2 HashiCorp 生产切换

1. 生产默认仍 weighted；切换必须先完成生产 operator drain、跨机/HA 故障演练和
   回滚 runbook，不能靠本机 loopback 结论直接改默认。
2. 尚未闭合：跨物理机、物理掉电、K8s/operator 集成、HSM/KMS、远程审计、24h。
3. 可继续推进但不冒充跨机：把现有 systemd/netns 生命周期收敛为可审计的 operator
   preflight/drain/rollback contract，并要求每个外部前置条件在启动前失败关闭。

### 2.3 started-rollback 真实生命周期

1. 单一真实产品链已 PASS；剩余是生产 operator drain（systemd 之外）、跨机/掉电/
   24h，以及超过四成员时的 live leader/control-only/quarantine 组合。
2. 生产 runbook 必须显式禁止把原 weighted source 启回；reverse migration 是唯一
   已实现的离线返回路径，或必须另行证明 target cut 后零写的显式 resume。

### 2.4 RAID/EC 在线故障

1. 剩余代码可推进项是有界 2–4h 重建期持续写 × 介质抖动/第二故障组合。
2. 物理热插拔、短写/撕裂写、控制器或盘缓存掉电、跨机与正式性能仍属外部阻塞。

### 2.5 direct/session

1. 500 轮有界 soak 已 PASS；剩余 2–4h churn、跨机、物理掉电、24h 与正式性能。
2. 不得把测试 harness 的端口/keep-alive 修复写成产品吞吐或耐久性资格。

## 3. 执行顺序

1. **P0 写路径**：在 clean `9db32616` 上跑同一 ELF 的 off/on 交错重复 10k 矩阵；
   若 c2 稳定不退、c4/c8 收益可重复，再决定是否将 per-Client coalescing 从 opt-in
   提升为特定高并发默认；否则保持默认关闭并记录负结果。
2. **P1 生产切换边界**：审计并实现 HashiCorp/started-rollback 的 operator preflight/
   drain/rollback contract；所有未满足的跨机、power-loss、K8s、HSM/KMS、远程审计
   条件必须 fail closed。生产默认切换继续暂停。
3. **P2 生命周期扩展**：有界验证 >4 成员下的 leader 转移、control-only、quarantine
   与 reverse/readback 组合。只跑同宿主真实多进程，不冒充跨机。
4. **P3 RAID/EC**：有界 2–4h 重建期持续写、介质抖动和第二故障，上限仍是每个
   独立矩阵 1,000,000 个文件对象/操作记录。
5. **P4 direct/session**：2–4h 有界 churn；24h、跨机与物理掉电继续标为外部 OPEN。
6. **P5 外部资格**：跨物理机、物理掉电、全天稳态与正式性能只能在真实环境完成，
   在此之前不宣称 Multi-Writer 生产完成。

## 4. 验收纪律

- 每一步独立 commit；更新分层 `AGENTS.md`、`codemap/`、交接笔记和验收总表。
- 不伪造 PASS、性能数据、持久化或多数派保证；失败日志保留。
- 卷格式变更必须带版本、迁移与兼容测试；本轮写路径改动未改 wire/卷格式。
- `/data1` 上的活负载不动；测试/基准只写 `/srv/compactfs-xfs/disk2`、`disk4` 隔离目录。
- loopback、netns、SIGKILL、dm EIO 和缩短 TTL 只能作为 scoped 证据，不能替代
  跨机、掉电或正式性能资格。
