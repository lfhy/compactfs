# Multi-Writer 剩余缺口复核与执行顺序（2026-12-08）

事实源：当前 `main` `70dc7ab3` 源码、`docs/multiwriter-acceptance-matrix.md`、
`.agents/note/{CURRENT,NEXT,ISSUES}.md` 与本次实跑。本文只做状态复核与排序，
不新增 PASS；每个后续步骤仍须独立提交并附实测。

## 0. 一条需要纠正的旧结论

早期笔记写的“HashiCorp engine id 未开放”已经过时，不能再作为阻塞项引用：

- `cmd/cluster/raft.go:AuthorityConfigChecked` 在 `consensus.engine == "hashicorp-raft"`
  时加载 CA/证书/私钥、校验证书 pin 与静态成员，并构造 `cm.EngineHashiCorpRaft`。
- `cmd/cluster/consensus_override.go` 已把 `--consensus-engine=hashicorp-raft`、
  `--hashicorp-bind/-advertise/-ca-file/-certificate-file/-private-key-file/-server-name/-members/-peer-certificates`
  接入真实 `server meta` 命令 schema（`cmd/server/command.go` 调用点）。
- `resolveHashiCorpPeerNodeID` 要求已迁移目录上的 target manifest 与运行时
  ClusterID/GroupID/Generation/Epoch、成员地址、本机 incarnation/epoch、证书 pin 完全一致；
  只有无 manifest 的独立目录才回退 legacy peer id。
- `ensureConsensusEngineOwnership` 在已有 `authority-engine.json`/`authority.db` 的目录上
  换引擎必须走 migration manifest，`ApplyConsensusOverride` 还拒绝把已有 HashiCorp 身份降级。

因此 Authority 生产切换剩下的不是“开关没接”，而是**来源真实性与演练证据**：
真实服务中的 weighted 三节点如何被 operator drain、离线 executor 的多成员产物如何被
真实三进程消费、失败后如何回滚，以及跨物理机/掉电。

## 1. HashiCorp Authority 生产切换

已有（同宿主、真实进程）：

- 三 Meta / 三 Auth 的 HashiCorp netns、veth、iptables 多数派丢失、旧 leader 隔离、
  替代选主、重连拒绝 stale writer：
  `TestMetaHashiCorpNetworkIsolationNetNS`、`TestMetaHashiCorpIptablesNetworkIsolationNetNS`、
  `TestMetaHashiCorpNetworkIsolationRealProcess`、`TestAuthorityHashiCorpNetNSMajorityIsolation`、
  `TestAuthorityHashiCorpNetNSMigrationFenceLeaderKill`、`TestAuthHashiCorpNetworkIsolationProductNetNS`、
  `TestAuthHashiCorpNetworkIsolationNetNS`。
- 迁移产物：`PrepareHashiCorpAuthoritySeed*`、conversion receipt、first-start restore
  bundle、activation hold/readback、target manifest 与 seed inventory，均有 fail-closed 单测。
- 真实产品 ELF 的 weighted→HashiCorp first-start serving、external Start、activation、
  release_pending 由 `TestMetaFirstStartServingWeightedToHashiCorpProcesses`
  （以及 `...RolloutProcesses`、`...ProductRolloutProcesses`）覆盖；但来源是 native helper，
  不是真实 serving weighted 集群的 operator drain。

真实缺口：

1. 来源端仍是 helper 构造的 weighted/native 生命周期；没有“真实三节点 weighted Meta/Auth
   在服务中 → operator drain → 停止 → 同一 cut 的证据”产品链路。
2. 离线 `server migration-authority prepare/rollback` 目前只有包级与参数级测试
   (`migration_executor_test.go`、`migration_authority_test.go`)；没有多成员、真实 ELF、
   准备后由三进程消费、再回滚的完整演练。回滚只能作用于“未被 HashiCorp 启动改写”的
   prepared 目标（`validateMigrationDestination` 会拒绝已产生 raft 状态的目标）。
3. 跨物理机、物理掉电、正式性能：外部阻塞，保持 OPEN。

下一步（按顺序）：

- A1：把 `TestMetaFirstStartServingWeightedToHashiCorpProcesses` 的来源替换/补充为
  真实产品 ELF 启动的三节点 weighted 集群（先 ready → 写一条 → operator drain →
  fence），断言 cut/term/head 与 source capture 字节绑定。仍只算同宿主。
- A2：用 A1 的产物跑多成员 `migration-authority prepare`，逐成员断言 destination 仅含
  authority.db + manifest（无 raft.db / engine-identity），再跑 `rollback` 到 quarantine，
  重开 weighted 并读回同一 committed 状态；另加“已启动 HashiCorp 的目标 rollback 必须
  fail closed 且 quarantine 不创建”的负向用例。
- A3：同一 A1/A2 产物交给真实三进程 `server meta --consensus-engine=hashicorp-raft`
  （mTLS + target manifest）选主、写一条、SIGKILL leader、验证 replacement 与旧 writer 拒绝。
- A4（外部阻塞）：跨物理机重复 A3；掉电矩阵。

## 2. started-rollback 真实生命周期

已闭合 scoped：真实产品 ELF 从 prepare→owner_drained→三 target-stop RPC→target proof→
whole-root control copies→三 `--authority-control-only`→proof-bound quarantine→
control-bound End→`closed`，PASS 11.67s，见
[full lifecycle](started-rollback-full-lifecycle-20261208.md)。

真实缺口：跨机、物理掉电、生产 operator drain（当前 fixture quiesce）、多故障/超过三成员的
脑裂场景、正式性能。下一步沿用 A1 的真实 source，把 D1 的 stop 换为真实 supervisor 停止。

## 3. 写路径性能

本次已提交 `70dc7ab3`：跨设备 `ImportFile` 跳过冗余 staging sync，4 KiB/3 副本
matched A/B 中位 4.229→3.704 ms/op（-12.4%），fsync 878→751，未关闭任何 Sync。

剩余可归因项（按证据强度）：

1. 每次写入约 2.4 次 `meta.db` + 2.0 次 `index.db` bbolt 提交（每次提交两次 fdatasync）。
   先证明哪些提交属于同一逻辑持久边界，能否在同一事务内完成；不能合并的写进台账。
2. 每副本一个 descriptor 对象 + 目录同步；descriptor 是否必须逐 chunk 独立发布。
3. CPU 侧：JSON encode、`ExternalVersion` 重复哈希（旧 profile 16.58% / 9.63%）。
4. 已否决：`syncfs` group commit（+25.3%），不要重试。

约束：任何改动都必须 matched A/B + SIGKILL/重开读回；不得关 Sync、降 RF3、弱化 lease。

## 4. RAID/EC 在线故障

已闭合 scoped：dm-error 真实成员 IO 错误、在线成员目录替换/重建窗口写入门禁、
raid1/5/6/10/50/60/ec 的前台 `Repair` 重建与逐成员分片校验（见
`array-member-device-ioerror-20261208.md`、`array-online-member-rebuild-write-gate-20261208.md`、
`array-local-member-directory-replacement-20261208.md`）。

真实缺口：后台 rebuild（当前只有前台 Repair）、rebuild 期间的持续写入与进度/取消、
degraded write（当前一律 fail closed）、torn write、物理热插拔、部分分片已上传后的回滚、
掉电。

下一步：先做后台 rebuild 的**显式状态机**（idle/rebuilding/complete/failed，持久进度、
重启续跑、写入门禁沿用现有 mutation lock），用现有 7 种布局跑“rebuild 中持续写、
读旧对象、完成后逐成员校验、SIGKILL 后续跑”。不允许把前台 Repair 改名冒充后台。

## 5. direct/session 门禁

已闭合 scoped：门禁台账（`direct-session-gate-inventory-20261208.md`）、真实换主后旧
session/handle 全部 `EBADF`（veth 19.37s、iptables 7.86s）、孤儿 placement index 经真实
`Store.GC` 回收（`RemovedPlacements=1`）。

真实缺口：已发布未提交对象的**物理副本**删除（Data inventory + ProtectionTTL/24h grace）、
崩溃换主与 orphan 回收的组合、跨机、掉电。

下一步：在 `Store.GC` 之上接 Data inventory 的严格 orphan sweep：只删除“placement 已 prune、
所有成员 inventory 均记录且保护期已过、无 namespace 引用”的对象；负向覆盖保护期内、
成员不可达、清单不一致、引用复活。跨机/掉电保持 OPEN。

## 6. 执行顺序（本线程）

1. 写路径第 2 项（bbolt 提交归因）——证据最全、回归成本最低。
2. direct/session 物理 orphan sweep——闭合最后一条 directed 取证。
3. RAID/EC 后台 rebuild 状态机——功能增量最大，需独立设计与格式兼容检查。
4. Authority A1/A2/A3——真实 source drain + 离线迁移/回滚 + 三进程 HashiCorp 消费。
5. 跨机、掉电、正式性能——外部阻塞，记录而不模拟。

## 7. 不构成证据的东西

单机 loopback、netns/veth/iptables 同宿主隔离、进程内假 transport、前台 Repair 改名、
producer-only 对比、超过 1,000,000 文件/记录上限的矩阵，都不能写成跨机、掉电或正式资格。

