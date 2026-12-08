# Multi-Writer 五条优先线的现状与推进计划（2026-12-08）

基线：`main` 上的 `6d6e75ec`（activation readback continuation）+ 本次
`4f23717a`（RAID/EC 在线成员替换写入门禁）。`CGO_ENABLED=0 GOWORK=off` 全量
`go test ./...`、`go vet ./...`、`build` 通过；工作树在该提交后干净。

线程内已有一个 active goal（创建于 2026-11 下旬）：继续完成 Authority 生产
切换与验收、每步单独 commit、持续更新 AGENTS/codemap/交接笔记。本文件把用户
点名的五条线并入该 goal 的执行顺序，不新建第二套目标。

三条贯穿全部条目的边界：同宿主 loopback/netns 不等于跨物理机；进程内 fixture
不等于产品进程 lifecycle；`/data1` 活负载不触碰，测试数据只落
`/srv/compactfs-xfs/disk2|disk4` 隔离目录。

## 1. HashiCorp Authority 生产切换

已完成（scoped）：engine identity、FSM hooks、mTLS transport、migration
manifest；真实三进程 Auth/Meta state-8 rollout（含 leader SIGKILL）；activation
readback 在 partial serving grant 后接受单调应用延续。

引擎开关本身也已接线，不是缺口：`cmd/cluster/consensus_override.go` 提供
`--consensus-engine=hashicorp-raft` 与 mTLS 字段，Meta（`cmd/server/command.go`）
和 Auth（`cmd/auth/command.go`）都在打开任何 listener 前调用
`ApplyConsensusOverride`；默认空值仍是 weighted，且拒绝把已有 HashiCorp 身份
降级。真实三节点产品集群用同一组 CLI 参数跑过：Meta 是
`cmd/server/hashicorp_network_process_linux_test.go`（3 Meta + 3 Data，mTLS，
opt-in），Auth 是 `cmd/auth/hashicorp_network_netns_linux_test.go`。

仍 OPEN：生产 conversion 的**离线 executor 演练**（用真实 `migration-rollout
step` CLI 加真实 stop/fence/start/confirm 外部命令，而不是库调用）；回滚演练
（rollback 命令 + 状态/证据校验）；跨机与掉电。

推进顺序：

1. 复用 first-start serving 的真实转换产物与 weighted source/Meta/Data 进程，
   把现有的库调用路径换成真实 CLI `server migration-rollout step`，外部命令
   指向真实进程的启动/停止 helper；先只跑到 serving，验证每步状态与证据。
2. 同一套真实进程上执行 rollback 演练（`--rollback-command`），验证 quarantine、
   fence 保持、旧 writer 拒绝与重开。
3. 只有在真实多机环境下才宣称跨机；掉电仍单列 OPEN。

验收：CLI 驱动的 stop→fence→start→confirm→serving 与 rollback 均可重放；
默认 weighted 行为不变；跨机与掉电仍 OPEN。

## 2. started-rollback 真实生命周期

已完成（scoped）：prepare / owner-proof / target-proof / quarantine / End 各自
的显式动作与崩溃恢复（token-absent End、retained proof、terminal checkpoint）；
输入 preflight、凭据绑定、helper 可执行身份。

仍 OPEN：**一条**真实 `prepare→owner→target→quarantine→End` 产品进程链；真实
conversion receipt / target inventory / per-member target admin 与 Cancel/Wait
helper / quarantine roots。

推进顺序：

1. 复用 first-start serving 的真实转换产物（真实 target tree、receipt、
   completed inventory、Authority dirs），在 serving 后用 live Authority 执行
   prepare，校验 canonical operation 与 durable HoldStarted；这是链路第一节点。
2. owner-proof：同一 token Status→Begin→Proof，no-replace 保留证据，落
   `owner_drained`。
3. target-proof：为每个成员提供产品级 admin/停服入口与 Cancel/Wait helper
   （目前缺失，是这一步的前置），Stop→Wait→stopped marker→shared inventory。
4. quarantine（whole-root、partial 幂等）→ End（token-absent 恢复）→ closed。
5. 最后再跑一遍从 prepare 到 End 的连贯演练与重启/崩溃点。

验收：全程不合成 proof；artifact/checkpoint 可重放；跨目录原子性、跨机、掉电
保持 OPEN 并以文档标注。

## 3. 写路径性能（group commit）

现状：历史 old/current 写差距约 20× 仍 OPEN；已 adopt 的优化只有本机
+6~8% 级（begin prepare、plan version reuse 等），热点审计结论是“不能在锁内
I/O 未转移所有权的情况下安全旁路”。group commit 尚未实现。

2026-12-08 已补：direct fixed-raw micro 的同窗口配对 A/B 已完成（`c4084307`
vs 当前源码，三对 old→new，中位配对差 −0.73%，1/3 正向）；历史 1.635 ms/op
与新值 2.3 ms/op 的差异来自宿主窗口，不是回归。当前 4 KiB ≈ 2.3 ms/op 作为
group commit 的 before 基线。见
[`writepath-direct-ab-c4084307-vs-f15a8028-20261208.md`](writepath-direct-ab-c4084307-vs-f15a8028-20261208.md)。

推进顺序：

1. 先做 server-side 分段 matched A/B（Authority 命令、JSON、`Sync`、分配/GC、
   direct 上传/发布各段），得到可复现的占比与方差，不跨窗口比较绝对值。
2. 选择可批的边界：只合并**同一个持久化 device 上的 fsync 窗口**，确认仍必须
   在返回前完成该批的 `Sync`；不得关闭 Sync、不得跨 lease/epoch/owner、
   不得让一个失败被同批成功掩盖。
3. 证明三件事：单写 p50/p99 不显著退化；并发吞吐提升可重复（配对、正向轮次
   全正）；崩溃/SIGKILL 矩阵与“确认即持久”测试不变。

验收：matched A/B 正向 + 耐久性测试原样通过 + 无“关 Sync 换吞吐”。

## 4. RAID/EC 在线故障与重建期间写入

本次新增（CLOSED scoped）：`TestArrayRebuildWindowRejectsWritesAndRestoresFullDurability`
在 raid1/5/6/10/50/60/ec 上证明——在线替换一个成员为空后，选中该成员的写入
`ErrArrayUnavailable` 且任何成员无 record；不选中它的 stripe 继续写；旧对象
降级可读；前台 `Repair` 重建 superblock 后同一写入成功且每个选中成员持有分片。
raid0 排除（单成员丢失不可恢复）。

仍 OPEN：物理设备故障/热插拔、真实 IO 错误与 torn write、后台 rebuild/reshape、
降级写（当前明确要求所选组全部成员成功）、跨机。

推进顺序：

1. 把同一门禁换成真实 Local 成员目录 + 实际替换目录（停写窗口与在线窗口各一）。
2. 决定是否支持“重建期间降级写”：若支持，必须先定义确认语义（ack 时保护等级
   下降）与重建完成后的重新保护，并加崩溃矩阵；若不支持，文档化拒绝即结论。
3. 后台 rebuild/reshape 需要独立 owner/quiesce 设计，不能用 TTL 或进程内锁冒充。

## 5. direct/session 全局门禁

已完成（scoped）：session epoch 本地代次、response-written 生命周期、HTTP 写
代次、direct begin/prepare、publish 批次、helper 身份等局部门禁。

仍 OPEN：跨 leader 的 durable admission（direct 打开/写入与 session close 在
换主后的全局一致性）、全局 sync/close 门禁、Store/Raft 门禁。

推进顺序：

1. 把剩余门禁逐条列成表（触发点、必须持久的证据、失败语义），先补负向测试。
2. 只接受共识/持久 lease 支撑的门禁；禁止用进程内 mutex、TTL 或“本机代次”替代。
3. 每关闭一条都补真实多进程回归（leader 切换前后），并保持同宿主/跨机标注。

## 附：activation readback 与 plan 加载顺序的审计结论

先前记录的疑点：`stepHashiCorpInitializationTransition` 在 `planExists` 时先调用
`ensureActivationReadbackEvidence`，此时 `chain.Plan` 仍为空，
`activationReadbackGrantPublished` 会把“已有 serving grant”误判为“授予前”。

审计结论：**该组合在状态机内不可达，因此不改加载顺序**。

- serving authorization 只在 release 阶段发布
  （`fs/cluster/authority/hashicorp_first_start_serving_release.go:305` 的
  `io.PublishGrant`）；
- 进入 release 前，同一函数先把 `phase=release_pending` 与 plan digest 持久化
  （`cmd/cluster/migration_rollout_transition.go:358`）；
- 没有任何状态机路径把 phase 从 `release_pending`/`serving` 退回 `target`
  （全部分配只有 stop/fence/start/target（起始）/serve/roll/closed）；started
  rollback 进入 `rollback_in_progress`，不回 target。
- 因此 `phase=target 且 plan 与 grant 同时存在`只能来自外部篡改；当前代码对该
  状态按“授予前必须完全复现”fail closed（应用水位一旦前进即拒绝），这是正确的
  保守行为。若提前 load plan，反而会把被篡改的状态当作合法续跑。

后续约束：如果将来新增“回滚后重新进入 target”的路径，必须改成“先严格加载
plan，再判断 grant 是否存在”，并为该路径单独加 partial-grant + 重启测试。

## 不在本计划内（真实阻塞）

跨物理机网络、物理掉电、生产级性能资格、真实云 S3 条件写部署、旧二进制在线
互操作。这些需要外部环境或授权，继续以 OPEN 记录，不用模拟替代。

