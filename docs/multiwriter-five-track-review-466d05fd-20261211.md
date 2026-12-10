# Multi-Writer 五条线复审与执行计划（HEAD `466d05fd`，2026-12-11）

本记录只依据当前源码、`go.mod`、git 历史、验收总表和原始测试记录，不新增 PASS。
`/data1` 没有触碰，未停止或删除任何用户负载。同宿主 loopback、netns/veth/iptables、
systemd、SIGKILL、dm EIO 和缩短 TTL 都不能替代跨物理机、物理掉电、24h 或正式性能资格。

## 1. 当前事实

| 线 | 已闭合的 scoped 事实 | 仍未闭合 |
|---|---|---|
| HashiCorp 生产切换 | engine identity、FSM/snapshot、mTLS peer pin、三 voter 选主、leader SIGKILL、三 voter 全部由生产 `supervise-hashicorp` 托管、systemd `Restart=on-failure`、双 principal 审批、本地审计、v2 证书轮换、netns/iptables 分区成员变更、serving-drain、离线 migration executor、reverse migration 均有真实多进程 scoped 证据。生产 Meta/Auth 可用显式 `--consensus-engine hashicorp-raft` 启动；默认仍 weighted。 | 生产默认切换（需外部决定与跨机演练）；跨物理机、物理掉电、K8s/operator、HSM/KMS、远程审计与 24h。 |
| started-rollback 真实生命周期 | 四/五/六成员 migrated target 的 target-stop/proof、control-root 复制、control-only、quarantine、End `closed`、post-closed 读写；control retirement 窗口 `/v1/control` fallback；`migration→HashiCorp serving→started-rollback→reverse→weighted` 单一真实链 PASS。原 weighted source 全程 stopped/fenced/字节不变。 | 外部 K8s/operator、跨机、物理掉电、24h。原 weighted source 不得隐式恢复。 |
| 写路径性能 | publish-close 服务端 coalescing（显式窗口与 adaptive auto）、K=3/K=8 崩溃前缀、批次 reservation ownership、`PrimePrepareVolumes`、writerlease v4、deferred grants、Data 有界准入队列均有 scoped 证据。clean `b2e5b1f6` 同 ELF off/auto/auto/off 10k×4KiB c=1/8/32 全 PASS，paired wall 中位 -4.21%/-20.78%/-25.63%。 | adaptive auto 的 K=8 crash-prefix 已在本 HEAD 补齐；仍 OPEN：cross-Client/FUSE、32+ writer 长尾、100k/1M 性能矩阵、跨机、掉电、torn write、24h、正式性能。服务端每文件仍有多个 Authority/Raft 持久边界。 |
| RAID/EC 在线故障 | 八布局功能矩阵；loop+dm+ext4 单/双成员 EIO、dm-flakey、ENOSPC、重建期真实并发写、100k 并行重建、清障续跑、逐字节读回均有 scoped 证据。 | 2–4h 有界长稳态、物理热插拔、短写/撕裂写、控制器/盘缓存掉电、跨机、24h、正式性能。 |
| direct/session 门禁 | 真实 supervisor/fence/provision 换主、重认证、旧 session/handle 拒绝、ESTALE、reconnect handover、publish-crash/orphan、3000 轮真实进程 soak（7436s）均 PASS。 | 3000 轮未绑定 soak 起始 ELF SHA；24h、跨机、物理掉电、正式性能。 |

## 2. 本轮已执行的增量

- `466d05fd` 增加 adaptive auto 的 K=8 崩溃前缀：八份独立认证文件、真实
  `group=8 batches=1`、non-fused/fused 四边界 SIGKILL、冷重开校验
  Authority/Raft/native、八份 RF3 payload、mapping、watermark、lease cleanup
  和新写。normal 10.323s、focused race 15.742s。
- 完整门禁：`fs/cluster/files` 162.657s、全仓 `go test ./...` PASS、`go vet ./...`
  PASS、pure-Go trimpath build PASS。第一次全仓运行中既有并发敏感的
  `TestProductInitializationCaptureStrictProtocolAndBounds` 失败一次，单测 3 次
  与 authority 整包均 PASS，随后全仓重跑 PASS；失败未删除或弱化。

## 3. 下一步

1. **HashiCorp 生产切换**：在 clean 当前 HEAD 复跑三 voter Supervisor +
   leader SIGKILL 与完整 migration→HashiCorp serving→started-rollback→reverse
   链；不重跑已闭矩阵，只确认本 HEAD 未回归。生产默认仍保持 weighted，直到
   跨机/operator 边界完成。
2. **started-rollback**：本 HEAD 复跑六成员真实生命周期；只补外部 operator、
   跨机与掉电，不重复四/五成员已闭组合。
3. **direct/session**：为长 soak fixture 增加启动时 ELF SHA 记录与缺失时 fail fast；
   后续 24h/跨机仍为外部阻塞。
4. **RAID/EC**：复跑当前 HEAD 的真实 dm EIO 叠加重建写；2–4h 需单独的
   bounded duration harness，仍受每矩阵 1,000,000 操作上限约束。
5. **写路径**：用至少 direct+FUSE 混合 client 复验 c32/长尾；任何默认化必须
   绑定 crash-prefix、完整回读/校验和同 ELF A/B。

## 4. 验收纪律

- 每个独立功能单独 commit；更新分层 `AGENTS.md`、`codemap/`、交接笔记和验收总表。
- 不伪造 PASS、性能数据、持久化或多数派保证；失败日志保留。
- 卷格式变更必须带版本、迁移与兼容测试；本轮计划不改卷格式。
- `/data1` 上的活负载不动；测试/基准只写 `/srv/compactfs-xfs/disk2`、`disk4` 隔离目录。
- loopback、netns、SIGKILL、dm EIO 和缩短 TTL 只作为 scoped 证据。

