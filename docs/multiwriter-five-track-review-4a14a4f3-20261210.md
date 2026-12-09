# Multi-Writer 五条线复审与执行计划（HEAD `4a14a4f3`，2026-12-10）

本记录在干净工作树、`HEAD=4a14a4f3` 上复审用户点名的五条线，只依据源码、
`go.mod`、git 历史与已记录的实测，不新增生产资格。任何同宿主 loopback、
netns/veth、SIGKILL、dm EIO 或缩短 TTL 的结果都不等于跨物理机、物理掉电、
24h 保留或正式性能。

## 1. 当前已闭合（scoped，不重复做）

- HashiCorp Authority：engine identity、FSM hooks、mTLS transport、成员
  plan/AddVoter/RemoveServer、双人审批、审计、证书轮换、snapshot/restore；
  三/四 Meta + 三 RF3 Data 的真实多进程选主、leader SIGKILL、换主旧 token
  拒绝、systemd transient unit 均 PASS。见
  [hashicorp-production-combination-systemd-20261209.md](hashicorp-production-combination-systemd-20261209.md)、
  [multiwriter-lifecycle-revalidation-4ebfedb4-20261210.md](multiwriter-lifecycle-revalidation-4ebfedb4-20261210.md)。
- started-rollback：四成员 migrated AddVoter、冷重启、两次 coordinator SIGKILL、
  四份 control、control-only term、quarantine、`End -> closed`、post-closed
  新 term/cut、fence clear、readback 与新写；systemd 组合亦 PASS。见
  [migrated-started-rollback-four-member-20261209.md](migrated-started-rollback-four-member-20261209.md)、
  [started-rollback-source-capture-full-20261209.md](started-rollback-source-capture-full-20261209.md)。
- 写路径：10k×4KiB c8 约 77.5–78.9s、126–129 files/s；profile 归因到每
  whole-file 四个 Authority/Raft 持久边界与有序 range，而不是锁轮询。
  `lockContext` 自适应轮询与 legacy-direct 文件锁外移均为中立/负结果并已回退。
  deferred native/WAL journal（O1）已实现、默认关闭，真实 SIGKILL 冷重放通过，
  同 ELF A/B 仅约 1.17% wall 中位改善，未改默认。见
  [writepath-profile-4ebfedb4-20261210.md](writepath-profile-4ebfedb4-20261210.md)、
  [authority-deferred-native-wal-journal-20261210.md](authority-deferred-native-wal-journal-20261210.md)。
- RAID/EC：八种布局、真实 dm 双设备 EIO、重建期写入、100k 重建窗口长稳态、
  short-source 与部分成员/主 record ENOSPC fail-closed 均 PASS。见
  [array-rebuild-two-device-eio-revalidation-4ebfedb4-20261210.md](array-rebuild-two-device-eio-revalidation-4ebfedb4-20261210.md)、
  [array-rebuild-sustained-bench-20261209.md](array-rebuild-sustained-bench-20261209.md)。
- direct/session：supervisor fence/provision 换主、客户端重认证、旧 handle/plan
  `ESTALE`、孤儿不覆盖已提交 mapping、fresh 写读回、replicated deletion fence
  与在线 GC orphan sweep 均 PASS。见
  [direct-session-revalidation-4ebfedb4-20261210.md](direct-session-revalidation-4ebfedb4-20261210.md)、
  [deletion-fence-three-process-20261209.md](deletion-fence-three-process-20261209.md)。
- 网络隔离：真实 netns/veth/iptables 按 Raft 端口 DROP，覆盖单/双 follower
  隔离、孤立 leader 拒绝写、旧 leader 换主与 stale session/fence 拒绝、恢复后
  精确收敛。见
  [network vs multiwriter 记录](multiwriter-five-track-review-69c4f55f-20261210.md)。

## 2. 仍缺的、可代码推进的缺口

### 2.1 HashiCorp 生产切换（P0）

已有：真实三/四进程迁移后服务、动态成员、审批、审计、证书、leader SIGKILL、
systemd。缺：

1. 迁移后已 serving 的 HashiCorp 目标执行 started-rollback，再回到原始 weighted
   源并读回同字节的**单一多进程组合**；现有 lane 在 rollback 后停在 control/
   post-closed 重启，没有“回到 weighted 源服务”的断言。
2. `migration-authority prepare|rollback` 的进程级中断：prepare 子进程 SIGKILL
   后重试、重复 prepare 的 manifest 字节/摘要幂等、prepared DB 错误摘要、
   rollback 中断后重启重试。
3. 生产默认仍是 weighted。默认切换只有在 1、2 与外部 supervisor/跨机边界有
   可复现证据后才允许；同宿主通过不构成默认切换资格。

### 2.2 started-rollback 真实生命周期（P0，与 2.1 共用一次演练）

缺：统一 operator 编排（drain → approval → fence → stop → control → quarantine
→ End → weighted 恢复）与 >4 成员；现有四成员和 source-capture 已 PASS。
执行时复用 `TestMetaMigratedHashiCorpStartedRollbackProcesses`，追加
“rollback 完成后启动 weighted 源并逐字节读回 pre-cut 文件 + 新写”。

### 2.3 写路径性能（P1）

事实：`cmd/server/meta_raft.go` 只在 weighted 下注册
`RegisterNativeRange(placement, namespace)`、
`RegisterNativeWALSuffix(namespace, writerlease)` 与
`RegisterNativeRangeWALSuffix([placement,namespace], writerlease)`；fused whole-file
lane 正是 `direct.create_data_with_lease_begin_prepare` +
`direct.publish_commit_close`，因此 O1 的注册模式在代码层覆盖该 lane。缺的是
运行期证据：

1. 在真实 fused whole-file 请求上断言 baseline 4 次 Authority bbolt 事务、
   O1 2 次，并保持 RF3/lease/fence/CAS/确认边界与读回一致。
2. 对生产 ELF 10k c8 采集 block/off-CPU，回答 48.6ms p50 中是 Raft quorum
   往返、leader bbolt fdatasync、还是 RF3 Data Sync；Data CPU 0.2 核不能排除
   阻塞。
3. 只有 1、2 指向同一结构成本时，才设计跨 caller/跨 range 的持久边界合并；
   必须带 SIGKILL 前缀、冷重放、同 ELF 两轮交替 A/B；负收益回退并记录。
   禁止关闭 Sync、RF3、Lease/Fencing 或 CAS 换吞吐。

### 2.4 RAID/EC 在线故障（P2）

缺：真实满盘（非注入）、物理热插拔、短写/撕裂写、缓存掉电、在线替换成员、
24h 重建期稳态与正式性能。现有 dm EIO + sidecar 只证明注入路径 fail-closed
与恢复收敛。执行顺序：先用受控 loop+dm 做真实 ENOSPC 与重建中写满，再做
有界（2–4h）重建期持续写；物理项保留为外部阻塞。

### 2.5 direct/session 门禁（P3）

缺：有界 2–4h 的重连/租约抖动与回收边界、真实网络闪断（netns 已有基础）、
生产 operator 交接。24h 与跨机保留 OPEN。执行：在真实三 Meta + 三 RF3 Data
上做持续 reconnect/leader change 循环，断言旧 handle/plan 永不复活、孤儿不入
placement、累计回收无泄漏。

### 2.6 网络与多数派（P4）

缺：分区期间成员变更（隔离 voter 时 plan/AddVoter/RemoveServer 必须 fail
closed 或按 quorum 正确拒绝）、长/部分分区、跨机。执行：扩展现有 netns gate，
在隔离一个 voter 时提交成员 plan 与 AddVoter，恢复后验证 plan/cert/catch-up
与 fresh 写。

## 3. 执行顺序与验收

| 顺序 | 项目 | 验收证据 | 明确不宣称 |
| --- | --- | --- | --- |
| P0 | migration→HashiCorp serving→started-rollback→weighted 单一多进程组合 | 产品 ELF；逐字节读回、cut/fence/control 断言、0 失败 | 跨机、掉电、默认切换 |
| P0 | prepare/rollback 进程级中断与幂等 | SIGKILL 后重试；manifest/DB 摘要不变或明确拒绝 | 跨机、掉电 |
| P1 | fused lane O1 覆盖与 tx 计数 | baseline 4 / O1 2；读回与 RF3 断言 | 吞吐改善、正式性能 |
| P1 | 生产 10k c8 block/off-CPU 归因 | 单 ELF、两轮；定位最大等待项 | 正式性能、跨机 |
| P2 | 真实 ENOSPC/重建期写满 | fail-closed 无可见 commit、清障后收敛 | 物理热插拔、掉电 |
| P3 | 有界 reconnect/lease 抖动 | 2–4h、无孤儿/无复活、回收账本 | 24h、跨机 |
| P4 | 分区期间成员变更 | quorum 拒绝/恢复后 catch-up | 跨机、长分区 |

每项独立 commit；提交前 gofmt、受影响包、`go test ./...`、`go vet ./...`、
纯 Go trimpath build。测试与数据只落在 disk2/disk4 隔离目录。

## 4. 外部阻塞（不得用模拟冒充）

- 跨物理机网络与跨机 quorum。
- 物理掉电、真实块设备热插拔/撕裂写/缓存掉电。
- 生产 Kubernetes/operator、HSM/KMS、远程防篡改审计。
- 24h 保留与正式性能资格。
- `/data1` 活负载：不停服、不清理；本轮不触碰。

## 5. 结论

除上述缺口外，五条线的 scoped 机制已齐。下一阶段以 P0 的单一切换/回滚组合
和 P1 的 fused lane 事务覆盖为门槛；两者未闭合前，不得宣称 HashiCorp 生产
默认切换完成或写路径有实质性能提升。

