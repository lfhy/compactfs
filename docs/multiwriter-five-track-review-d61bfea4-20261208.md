# Multi-Writer 五线复核与执行计划（HEAD d61bfea4，2026-12-08）

本文只复核当前源码、最近提交、验收矩阵与交接笔记，不新增 PASS。
最新两个提交是本轮新增证据：

- `85e7b2d9 test(files): measure matched scalar and batch whole-file lanes`
- `d61bfea4 test(array): converge partial commit-record replication on real members`

## 1. HashiCorp Authority 生产切换

已闭合（同宿主、真实进程/真实 bbolt）：

- Meta 与 Auth 都能通过 `--consensus-engine=hashicorp-raft` 打开 engine；
  `AuthorityConfigChecked` 校验 CA/证书/私钥、peer pin、静态成员、target manifest
  与 ClusterID/GroupID/Generation/Epoch/incarnation/epoch。
- 真实三节点 weighted → operator-style capture → conversion receipt/inspect →
  seed/restore sidecar → 三进程 held target → activation → serving release →
  pre-cut 读回与 post-cut 写入 → serving leader SIGKILL → replacement 选主 →
  旧 writer `EBADF`/零 lease → killed member 重启追平。
- veth/netns 与 iptables 的真实网络隔离、多数派丢失、leader 隔离与恢复；
  Auth 与 Meta 都有产品 netns 证据。
- 真实产品 weighted 三 Meta + 三 RF3 Data 的离线多成员
  `migration-authority prepare|rollback` 演练，回滚后 weighted 集群可重开并读回。

仍 OPEN：

- 来源端不是生产 supervisor 的真实 drain，而是 fixture 的 owned-process/capture 窗口；
- 跨物理机、物理掉电、超过三成员的脑裂与多故障；
- 已启动 HashiCorp 目标的多成员回滚演练（当前“已启动后拒绝回滚”只有单节点负向）；
- 正式性能与长时间稳态。

下一步（按依赖）：

1. 把真实 drain 做成可重复的外部编排：停业务/导出 → 确认不再有新 writer →
   同一 cut 采集；仍只算同宿主，除非换机器。
2. 用该来源跑三成员 prepare→rollback→重开 weighted 的完整演练，并保留
   “已启动 HashiCorp 目标必须 fail closed 且不建 quarantine”的负向。
3. 跨机与掉电只能外部执行，不能用 loopback/netns 冒充。

## 2. started-rollback 真实生命周期

已闭合（同宿主、产品 ELF）：

- prepare→owner_drained→三次 target-stop RPC→target proof→whole-root control copies→
  三个 `--authority-control-only` 进程→proof-bound quarantine→control-bound End→closed。
- target-proof 协调者在全部 stopped markers 之后、proof 之前被 SIGKILL 时，
  可从每个 stopped target 的离线 fence 重建 completions/inventory/proof。
- terminal retry（target_stopped 及之后）、End 的 token-absent 崩溃窗口、
  control manifest v2（完整 Authority root）、post-stop inventory 绑定均有回归。
- 两阶段 stop 的 partial failure 与完成重试在 `cmd/cluster` 单测覆盖：
  已停止成员通过 target-owned marker 幂等恢复，不重复 Cancel/Wait。

仍 OPEN：

- 真实产品进程在“只停了一部分 target、尚未全部发布 marker”时被 SIGKILL 的窗口；
  当前只有包级 partial-stop 重试与“全部 marker 后崩溃”的产品证据；
- 生产 supervisor drain、成员数 >3 的多次故障/脑裂；
- 跨物理机、物理掉电、正式性能。

下一步：给 target-proof 增加一个可控的单成员停止屏障（仅测试用 hook，或先让一个成员
endpoint 不可达），在真实 ELF 上证明 partial marker 重试不会重复 Stop 或伪造 completion。
若无法在不改产品语义的前提下注入，则继续标注 OPEN，不用包级测试冒充产品证据。

## 3. 写路径性能

已闭合（同宿主）：

- `BoltEngine.Sync` 去掉无提交时的冗余 fdatasync；失败会重试。
- 同步 `Update` 分组归因：640 次并发调用只产生 61–69 次 bbolt commit，
  证明 barrier 已合并真正重叠的调用者；1/8/32-writer 的 ~1.09 mapping commit/write
  是到达顺序效应。
- `ExternalVersion` 复用 direct 快照镜像，fallback 通道配对 A/B 中位 −8.49%。
- 本次 `85e7b2d9`：同 fixture、同窗口三轮交替，scalar→K=8 batch
  14.278→5.050 ms/file，70.04→198.0 files/s（2.827x）；
  每文件分配 ~2.55 MB/15.3k → ~1.78 MB/11.6k。所有结果都断言
  `combined`/`durable_closed`，Sync/RF3/Lease 未变。

仍 OPEN：

- K=1 与 K=8 的真实 bbolt commit/object 计数（需要导出的诊断计数器或测试 hook）；
- 8/32 并发 writer 下的 batch 矩阵，验证 mapping commit 是否仍由到达顺序主导；
- descriptor/目录同步成本、Data 三副本 fsync 占比的进一步归因；
- 跨机、掉电、正式性能。

下一步：先加一个只读诊断计数器（bbolt commit 数），在 batch benchmark 中按对象报告；
再跑 8/32-writer batch 矩阵。不得通过关闭 Sync 或放宽 batchWindow 换吞吐。

## 4. RAID/EC 在线故障

已闭合：

- dm-error 真实块设备 EIO：选中写入 fail closed、旧对象降级读、
  恢复后 `Repair` 与同写成功。
- 在线成员目录替换、重建窗口写入门禁、后台 rebuild 状态机
  （idle/rebuilding/complete/failed、持久 cursor、重启续跑、RAID0 拒绝）。
- rebuild SIGKILL：cursor 保留、owner marker 导致 fail closed、产品
  `lock inspect/remove` 后可从 cursor 续跑。
- rebuild 期间再失两个成员：fail closed、保留最后成功 cursor、恢复后续跑。
- rebuild 窗口持续写入：真实 Local 成员、4 writer × 12 key 全部成功；
  暴露并修复了 256-slot in-process mutation stripe 的 false busy。
- 部分分片上传 EIO：无 record、不可读、重试复用已落盘分片。
- 本次 `d61bfea4`：7 种布局的真实 Local 成员，全部分片已落盘、
  一个成员 record 发布 EIO → 写入 fail closed、`Stat` fail closed、
  fault 清除后下一次 `Stat` 将同一 record 收敛到所有成员，读回/重开通过；
  相同 immutable 重试返回 `ErrExists`（调用方需读回校对）。

仍 OPEN：

- partial record 与“成员不可读/读取期间失联”的组合、并发降级读；
- degraded write 语义（默认仍拒绝，不应为了可用性弱化确认）；
- 物理热插拔、短写、torn write、真实设备 EIO 下的后台 rebuild 吞吐/延迟矩阵；
- 生产 10 分钟/24 小时保留窗口演练；
- 跨机、掉电。

下一步：做 partial record + 一个成员不可读 + 多 reader 并发降级读；
再评估 degraded write 是否作为显式 opt-in（默认仍拒绝），否则保持 OPEN。

## 5. direct/session 门禁

已闭合：

- 门禁台账：session/handle/read pin/pending begin/writeEpoch 是进程本地视图，
  跨 leader 安全由 durable writer lease、service generation + admission、
  FenceAll 与未知 session 拒绝提供。
- veth 与 iptables 产品网关：换主后旧 `direct.begin`/`commit`/`publish_commit`
  全部 `EBADF`，旧 `session.close` 幂等、mapping 不变、零 lease。
- publish-before-commit 子进程 SIGKILL + replacement instance 重开 + 真实
  `Store.GC` 删除 3 个物理对象；已提交 baseline 与 mapping 保留。
- 真实 `Store.GC` 只 prune 未引用 placement（成员不可用时索引回收），以及
  三成员健康时的物理 orphan sweep。

仍 OPEN：

- “真实 Raft leader change + publish-before-commit 崩溃 + 保留期到期 + GC”
  的组合；当前分别有 leader-change 与 crash/replacement-instance 证据；
- 生产 24 小时保留期演练（测试缩短了 TTL）；
- 跨机、掉电。

下一步：优先在现有产品 netns/iptables 网关里打开 `--maintenance-gc` 并提供一个
显式的保留期覆盖（仅运维配置，不弱化默认），让 replacement leader 在旧 leader
被 fence 后对 published-but-uncommitted 对象执行真实 GC；否则保持 OPEN。

## 6. 执行顺序

1. 写路径：bbolt commit/object 诊断计数 → K=1/K=8 与 8/32-writer batch 矩阵。
2. RAID/EC：partial record + 不可读成员 + 并发降级读。
3. direct/session：产品 leader-change × crash × 保留期 × GC 组合。
4. HashiCorp/started-rollback：真实外部 drain 编排、partial-marker 产品窗口、
   多成员 rollback 演练。
5. 跨物理机、物理掉电、正式性能：外部阻塞，保留 OPEN，不以 loopback/netns 冒充。

## 7. 计数与证据边界

- 每个独立基准矩阵最多 1,000,000 文件对象/操作记录；跨矩阵沿用累计账本时需单独声明。
- 同宿主 loopback、netns/veth/iptables、进程内假 transport 都不是跨机证据。
- in-process fault injection 不是物理 EIO、短写或 torn write。
- 测试缩短 TTL 不是生产保留期演练。

