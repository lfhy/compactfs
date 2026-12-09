2026-12-10 Online snapshot RPC tests use a 10-second per-test SnapshotTimeout instead of 2 seconds. Durable 1 MiB installs on the local test volume were observed at 1.8–5.5 seconds, so the old bound measured host I/O variance rather than protocol correctness. Production default (10 minutes), capture/install ordering, ACK semantics, formats, Sync and RF3 boundaries are unchanged.
2026-12-09 `Engine.ConfirmPostCommitRange` now accepts a real exact batch proof when this native namespace engine's exact sequence is a member of the proven range, not necessarily its physical tail. Fused writerlease v4 releases can follow the namespace command; `RangeDomainSequence("namespace")` must equal the caller's exact sequence, and Authority still validates the whole range cut and every recorded domain watermark. Apply+Sync must already have completed; successful confirmation performs no extra read/Sync; stale/foreign/revoked/one-used proofs return `false,nil` and the caller keeps its original full fallback. Runtime reopen and native durability checks fail closed. See [record](../../../docs/writepath-release-batch-v4-20261209.md).
2026-12-04 namespace classifier 仅消费 owned 输入和 immutable 配置，不读取 live marker/重入 Gate/Capture/Restore；旧 full Verify 负责完整当前内容。 见[实测记录](../../docs/hashicorp-initialization-application-effects-20261204.md)。

2026-12-03 Actual bbolt/native namespace+placement+writerlease tests consume the new durable verifier, force real Raft snapshots/compaction and reject structurally valid persisted snapshot content drift even after live contents are restored. Original source/native and same-marker active corruption assertions remain. This singleton mTLS integration is not RF3, cross-host or migration authorization qualification. See [record](../../docs/hashicorp-durable-state-verification-20261203.md).

2026-12-03 Namespace online Verify is registered by NewEngine and uses snapshotMu only for local ownership while Authority supplies the real consensus/apply window. Full logical reconstruction handles zero/full tails on bbolt/native without changing the live DB or restore receipt. Same-marker record drift must fail. Capture/Restore/startup capability boundaries remain unchanged. See [online verification](../../docs/hashicorp-online-native-verification-20261203.md).

2026-12-03 A new process cannot reuse an old process-local snapshot receipt to accept ahead namespace state. Only the Authority startup capability permits independent original snapshot installation and ordered native Apply/Sync in an owned private engine, followed by full canonical content/watermark equality. Close and remove the shadow before recording success; preserve strict plain-context and same-cut comparisons. See [cold replay record](../../docs/hashicorp-native-cold-replay-20261203.md).

2026-12-02 `Engine.ConfirmPostCommitRange` accepts only a real exact batch proof whose tail domain/sequence match this native namespace engine and whose Apply+Sync already completed. Successful confirmation performs no extra read/Sync; stale/foreign/revoked/one-used proofs return `false,nil`, and the caller retains its original full fallback. Runtime reopen and native durability checks fail closed. See [record](../../../docs/files-whole-file-postcommit-proof-20261202.md).

2026-12-01 `Engine.PrepareReplication` exposes payload capture for a caller that already holds the shared Authority gate; it never opens a second gate, Apply or Sync of its own.

2026-11-29 T 私有副本在原 Engine.Sync callback 记录 native_sync（含 native lock/flush/Sync），后台 Apply 使用生命周期 ctx 未挂 caller；主树无 recorder。

# replica：元数据与应用 Authority 的适配

继承[存储层约定](../AGENTS.md)与[根约定](../../AGENTS.md)。

2026-11-26 `BeginPostCommitSync` 仅供 core 无 history external mapping 的单次 Modify→原 SyncMetadata 使用。

2026-11-28 `EventualSnapshotRPCLostCommitResponseReconcilesReceiptBeforeEvents`
在 durable install 返回后再等待故意丢失的 commit ACK，并以有界 outer
deadline join sender；SnapshotTimeout 仍有限且 receipt/sequence/cursor 断言不变。
该测试稳定性修复不改变在线快照协议、持久边界或跨机/掉电资格。
私有 scope 只接纳一次成功 Update 的 Authority opaque proof，finish/invalid 撤销 issued proof，
包括 Sync 已取走 proof 而尚在等 Authority gate 的窗口；已通过 gate/apply 锁验证的 native Sync
不受 Revoke 取消或等待。多 Update、嵌套 Begin、旧 ctx、并发早到 Sync、失败与不支持引擎走原路。
Sync 始终执行真实 base.Sync 并传播错误；HashiCorp/paired 不 mint proof。旧 public Update/Sync、
普通 core/exporter 与后续 File.Sync/Close 保持原准入，不能将 durable capability 当作省 Sync 的依据。

- `Engine` 真正实现 `meta.Engine`，将 Update 的确定 edits 提交到共享 `authority.Authority`；构造时注册 Apply、native watermark 和 namespace `SnapshotParticipant`。不保留旧 `meta.ReplicatedEngine` API 或转发。
- namespace participant 的 Capture 在 `snapshotMu` 内先核对 `SnapshotDomain` 版本/域名及持久 `clustermeta_applied_v1/namespace` marker 精确等于 cut，再输出完整 canonical bbolt interchange，结束后复核 marker；输出有界并拒绝损坏、尾随页或不支持的嵌套 bucket。Restore 不安装、不重开、不覆盖活动 DB：marker 落后 cut 拒绝；marker 等于 cut 时对 payload 与当前引擎重新快照的完整逻辑 bucket/key/value 树做长度帧化 SHA-256 精确比对（fresh install 会重排 bbolt 页面，不能比较原始文件页）；marker 超前 cut 只能由本 Engine 先验证同一 payload、再通过精确 Authority tail Apply 推进的 process-local receipt 放行，不能只凭 marker。receipt 不写 native DB，Authority Start 后的最终 watermark 校验仍是最后边界。
- 生产启动仍须在打开最终 Authority/native DB 前用 `Authority.InspectLocalSnapshot` 取完整 domain payload，并以 `meta.InstallFreshNamespace` 安装；本 participant 只验证已打开状态，不负责启动顺序或安装。真实 Authority+weighted Raft 测试覆盖 capture cut、规范化安装后的 bbolt/native 重开、snapshot+tail 重启、marker 落后/超前、重复 Restore、坏 identity/payload 以及 Restore 不修改当前 DB。
- `Engine` 识别 `meta.WithCommitAdmission`：检查在 `Authority.Transact` 的 prepare 内执行，因而与持久 Lease 撤销处于同一全局门禁；拒绝时不生成批次，允许时才编码并提案。该可选 precondition 只由会兑现它的严格引擎声明，其他引擎不提供虚假 fencing。
- 批次编码、原子修改及 marker 属于 `meta.PrepareReplication` / `ApplyReplication`；本包只连接 Authority 的注册、串行提交、读屏障和错误边界。`meta.ErrReplicationSequence` 在此转换为 Authority 的序号错误。构造时仅在 base 具有可达原生 Syncer（`meta.HasDurableSync`，会穿透 Scope 的兼容 Sync）时声明 `meta.DurableReplicatedCommitter`：成功 Update 已同步提交 edits+marker 并完成原生 Sync，幂等 Apply 重试也先补 Sync；无 Syncer、leader/term/不确定错误或 Sync 失败都不得被当作可跳过后续 metadata barrier 的成功证明。`meta.Scope` 只在直接委托且 base 显式声明时转发该能力。真实单节点 weighted Authority/Raft + BoltEngine + `replica.Engine` 测试在 Apply 的 Sync 内读取 marker/edits 后阻塞，证明成功 Update 要等真实 bbolt `db.Sync` 返回；成功节点上另以相同 payload/seq 重放，证明幂等分支仍真实进入并阻塞在 bbolt `db.Sync`。注入 Apply Sync 失败时 weighted Raft 会 fail-closed 并取消运行时，因此测试只断言不返回成功、marker/edits 可见、Authority/Raft 不可用且保留 Sync 原因；同 seq 恢复重试由 `fs/meta` 的 fake ApplyReplication 测试覆盖，真实节点必须先重启，不能把直接 `Engine.Apply` 当作 live 恢复。
- `DurableReplicatedCommitter` 不保证可跳过成功 Update 后的独立 Sync：`Barrier` 不调用 base Sync，无法发现其之后的健康或 I/O 失败。weighted Raft+Bolt 回归覆盖 scoped barrier/Sync 的区别，以及真实 `core.CommitExternalBeforeAdmitted` 的发布后 Sync 故障；后者返回错误时已发布 mapping 仍可能可见，不能声称回滚。测试 backend 用内存，不是物理数据掉电证明。[证据](../../docs/metadata-external-sync-boundary-20261123.md)。
- 当前批次为 version 6，包含 DataVolume 定位字段；Home 身份资格检查使用同版本空批次，不允许旧批次绕过格式拒绝。
- 不实现 AsyncUpdater：Namespace RAM 只能在 Authority 确认提交及本机持久 Apply 后发布。namespace 与 placement 继续共享同一个有序应用日志；全局序号跨域/abort 允许跳号。
- 构造成功后 Engine 拥有 base，Close 只关闭一次；Authority 仍由组装方拥有。Base 是借用视图，直接访问绕过准入；Snapshot 必须已经持有 Authority 屏障，不能递归取得 gate。
- 本包不拥有监听端口、文件服务、后台共识或 native 格式。调用方先停请求和共识 Apply，再关闭 Engine。
- `HomeEngine` 将显式 eventual 模式的 `meta.HomeWriter` 适配为 Namespace Engine；元数据与持久 outbox 同事务，并在本机 Sync 成功后才允许 RAM 发布。它不实现 AsyncUpdater，所有 View/Update/Barrier/Sync/Close 经同一准入锁；不确定提交或 Sync 失败后拒绝继续操作，须停止导出后重开恢复。构造成功才拥有 base，Close 释放 Home 所有权并只关闭一次 base；借用 Base 仅供 outbox 交付记账和协调捕获，不允许绕过 Home 修改命名空间。远端 ACK 不属于本机 Sync 边界，strict Engine 的 Authority/Raft 路径保持独立。
- `eventual_rpc.go` 用现有 HMAC WebSocket RPC 显式投递 outbox；EventualSender 每个 peer 最多一个事件在途，状态只作身份/游标核对，精确 event ID/hash 的持久 ACK 才推进源游标。Run/CatchUp 由调用方启动，Close 取消并等待调用；不在 Home.Update 中做网络。EventualReceiver 仅接受固定 Home 和唯一 meta 角色的固定服务身份，先 Sync 再广告 status，Apply 持久后返回 ACK。receiver 借用Engine/ReplicaStore，尚不维护 live Namespace RAM，不能直接作为文件服务副本；调用方先停 RPC/receiver 再关 Engine。身份、顺序、坏 ACK 等永久错误结束 Run，传输等暂时错误有界重试；空 backlog 也检测副本回退，配置 CaptureSnapshot 时同代数缺基线自动捕获安装。
- Home 的 `Position` 与 `Snapshot` 共用准入锁：Position 只证明引擎的持久游标与固定 Home 身份，不保证调用者 Namespace 的 RAM 发布已经完成。Snapshot 委托原生 Snapshotter，不额外执行 Sync；输出失败不毒化 Home，原生 snapshot 的源端同步仍遵守其自身错误契约，Close 必须等待捕获结束。
- `HomeEngine.CaptureMutationSnapshot` 在一次准入锁内借用 base 执行整个 namespace DB 的离线 bootstrap 捕获；组装方必须事先停导出或 quiesce 全部文件服务并排空 backend/staged 写入，不能拿 Home 锁代替 core/RAM 协调。输出 writer 由调用方拥有，Close 等其返回；网络发送须在捕获完成释放锁后执行。源 Sync 失败返回并粘住 ErrHomeUnavailable，目标输出/校验错误不毒化 Home。该方法不自动安装、推进源 ACK 或提升副本。

验证：`CGO_ENABLED=0 GOWORK=off go test ./fs/replica ./fs/meta ./fs/cluster/authority ./fs/cluster/backup ./cmd/...`，复制、取消及关闭回归追加相关包 race。namespace snapshot participant 另跑 `CGO_ENABLED=1 GOWORK=off go test -race ./fs/replica -run NamespaceSnapshotParticipant -count=1`。现有 Authority 集成测试覆盖真实 HTTP、native 重建、完整/单空间恢复及提交失败；目录迁移不改变 wire、批次限制或确认边界。

- `ReplicaStore` 拥有复制专用库的稳定 Engine 入口；native/bbolt 在线替换经统一准入，禁止用于 live Namespace RAM。外层 writer 锁覆盖 Open/恢复/Close；先恢复安装 intent 再打开数据库，缺失活动路径拒绝初始化。候选在自有0700 sibling job 内完整校验、Sync、重开，再关闭旧句柄并单次 EXCHANGE；旧库保留 job/database，两个父目录同步。已发布失败只向前恢复，不能回滚删除；精确 receipt 重试保留 S+1 tail。Apply 跨 Update+Sync，组装方仍须以 receiver gate 覆盖整笔调用。

- `eventual_snapshot_rpc.go` 为可选在线恢复接通有界 begin/chunk/commit 与精确 receipt probe，绑定同一 ReplicaStore。每块≤1MiB、每 receiver一个私有上传，单独 snapshot 总deadline与每次 RPC timeout；新 begin 可替换断线半流。sender 在旧 outbox Read 前确认 durable pending offer，专门 receipt/安装 ACK 校验固定身份、完整 Info 与序列范围后才 AckSnapshot；status 本身不能推进。Capture 回调先释放全部存储门禁，交出的 Reader 由 sender 每条退出路径 close，取消时 Close 解阻并 join；Close 须支持打断 Read。关闭先 RPC join→receiver→store。

- `eventual_*_bench_test.go` 分开测 Home 本地持久提交、逐事件复制、积压追平、loopback Gateway 转发和快照捕获/安装/RPC；不能把一次 event 等同一次文件操作或把 loopback 当物理网络。延迟/追平测试显式设置 `COMPACTFS_EVENTUAL_PERF=1` 才运行。正式比较串行运行各组，使用隔离的 `/data1` TMPDIR，记录 CPU 亲和性、Go/源码/测试二进制与同步边界；数据及游标校验、预热、准备和清理在停表后或计时前完成。快照 discard 测编码下界，磁盘 spool 测源捕获准备，均不包括 core quiesce 排空；RPC 另包含目标原子安装与精确 ACK。

- `eventual_multipeer_test.go` 在 native/bbolt 上运行同一 Home 的两条独立 HMAC WS 复制链路：离线 peer 不阻塞本地提交，快 peer ACK 不允许绕过完整 peer 集合回收；全部库关闭重开后检查完整业务 KV、独立 ACK/position，再以新连接续传 S+1。sender 先取消并 join，再停 RPC/receiver 和关闭借用 Engine；它验证复制/回收边界，不证明多写者、提升或副本文件服务。
