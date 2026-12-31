2026-12-09 Prepared creates can now overlap across names. `PrepareCreateFile`/`PrepareCreateFileBatch` still take topology and quota read gates for the ordered range, but the namespace no longer serializes every plan. Because both callers can progress, a concurrent create-with-lease failure must release its namespace plan before installing the Files-level recovery barrier: taking `Server.mu` while holding the shared namespace gate closes an ABBA cycle with the publish path (which holds `Server.mu` and then takes the namespace write gate). The real 8-writer benchmark hit that deadlock; the handler now releases first, then barriers. See [record](../../docs/writepath-concurrent-prepared-create-20261209.md). Same-host only; cross-host, power loss and formal performance remain OPEN.
2026-12-08 Direct commit version check reuses the owned snapshot image: `Namespace.Get` already deep-copies, so `ExternalVersion` equality can be proven by structural equality against the image that produced the version string, falling back to the canonical hash on any difference (accepted set unchanged). Applies to `commitExternal` and both prepared lanes; the image moves into the in-flight plan and is cleared from the File. Window CAS keeps its own predicate via an explicit `versionMatch` flag — an early `direct`-only condition broke `TestDistinctWindowLeasesMergeWithoutLostUpdate` and is retained as a regression lesson. Matched A/B on the fallback lane: 3/3 pairs, median −8.49% (2.568→2.350 ms/op), allocations −18%. Batch-lane A/B still OPEN; no Sync/RF3/Lease/Fencing change. See [record](../../docs/writepath-external-version-image-20261208.md).

2026-12-03 Linked File Close now retires local references under the existing topology read lock after original successful sync/opMu ownership; orphan observation stays inside that lock, and orphan fallback preserves the original write-lock recheck/reap/retry path. Actual old Create-gate timeout and predicate-outside-lock orphan negative retained; fresh affected normal/race and full test/vet/pure build all pass. No new API/format/durability or throughput qualification. Do not use this private path for asynchronous unsynced Handle.Release; dirty sync and queued topology writers may still block. All exporters keep original confirmation boundaries. See [record](../../docs/core-linked-close-topology-20261203.md).

2026-12-02 Batch `PreparedExternalCommitBatch.PublishCommitted` uses the same exact one-use range proof boundary as scalar Publish. Missing/stale/unsupported/orphan-pending proofs fall back to full Sync; confirmation and Sync errors never mark any member durable. Batch-specific tests bind and apply real namespace commands and check every file generation plus released file/handle/namespace gates, including cancellation and panic. See [record](../../docs/files-wholefile-postcommit-proof-batch-20261202.md).

2026-12-02 `PreparedExternalCommit.PublishCommitted` is the optional exact-range publication path. A one-use `meta.PostCommitRangeProof` may skip only the duplicate post-Publish `SyncMetadata` after the range's namespace command already applied and natively synced at the bound sequence. Missing/stale/foreign/revoked proofs and `orphansPending` keep the original fresh barrier and native Sync; confirmation errors and cancellation fail closed. Proofs are process-local and are never persisted. See [record](../../../docs/files-whole-file-postcommit-proof-20261202.md).
2026-12-02 `ExternalSnapshotForDirectCreatedWithVersion` may reuse only the exact replicated empty-file create barrier: `markCreatedDurable` requires a Handle newly allocated by the create and generation zero; the proof stores generation+1, and snapshot consumes it under `opMu` only after ctx/durability checks and compares the generation again. A concurrent open/write, local/eventual engine, non-fresh Handle, mutation, stale/consumed proof or metadata error keeps the ordinary pre-drain. Successful reuse removes one duplicate first-direct metadata Sync, not Authority Apply/Sync, leases, publication or Close. See [record](../../docs/files-created-direct-snapshot-20261202.md).


2026-12-02 `PreparedExternalDirectSupported` is the optional core capability used to advertise Files whole-file close only when ordered prepared direct publication is available. History returns false; the method does not alter volume format, Sync, quorum, CAS or durable publication semantics. See [record](../../../docs/files-whole-file-close-20261202.md).

2026-12-02 `PrepareCreateFile` is the optional ordered-range create boundary: it preserves topology→quota→namespace mutation order, holds quota/name ownership through one weighted Authority range, publishes the dentry and first handle only after exact Bind/Publish, and rolls back quota on definite prepare failure. Unknown range outcomes conservatively commit quota and skip the prospective inode without replaying create.

2026-12-01 `PreparedExternalCommit` / `PrepareExternalDirectAdmitted` add an optional ordered-range form for one direct window (in-EOF CAS or first-window extension): the snapshot proof, pre-drain, size/CAS validation and quota adjustment still run under the File and handle gates before Authority, `BindWindow` encodes the original namespace payload inside the caller range from the exact canonical placement ref and binds its sequence, and `Publish` installs RAM plus the handle durability mark only after the whole range succeeded. History, non-strict engines and adapters without this capability keep the scalar CommitExternal paths; no volume or wire format changed. Bound three-pair c=1 smoke measured +2.65% median, below the 5% gate, so no throughput adoption claim is made; the 20x gap stays OPEN. See [record](../../docs/multiwriter-placement-namespace-range-20261201.md).

2026-11-30 No-history external single-check candidate NOT_ADOPTED: fixed three-pair c1 median +1.1052% <5%; c8 +0.6485%, 705/705 integrity checks and 12000 measured writes plus12000 fullreads pass. Candidate source/tests stay only in disk4; active code retains original Get/CAS/quota/Modify boundaries. See [screen](../../docs/core-external-single-check-screen-20261130.md).

2026-11-29 `ExternalSnapshotForDirectWithVersion` 返回与 immutable direct snapshot 同一份 `ExternalVersion`；direct plan 可复用该值而不重复 hash。generic ExternalSnapshot、Sync、RF3、Lease/CAS 与确认边界保持，详见[版本复用记录](../../docs/direct-snapshot-version-reuse-20261129.md)。

2026-11-29 `create_topology_test.go` 的 Engine 通知早于 Namespace RAM 发布，测试先 `ViewPublished` 再执行原 Lookup，继续以 openMu 阻止首个句柄注册；topology锁/句柄存活原断言和生产代码保持。强制旧失败、正控及六QA见[报告](../../docs/core-create-publication-fixture-20261129.md)。

2026-11-28 direct immutable publication now has a single-use `ExternalSnapshotForDirect` proof bound to handle generation and `ExternalVersion`; only the matching direct commit/window consumes it. Generic external publication still forces its independent pre-drain, while post-publication SyncMetadata, RF3 receipts, lease/CAS and native Sync boundaries remain. See [`docs/core-direct-snapshot-proof-20261128.md`](../../docs/core-direct-snapshot-proof-20261128.md).

2026-11-28 `commitExternal` 在 immutable mapping 发布前显式失效当前 durable 标记，保留 pre-drain metadata/native Sync 及其错误；只是不推进 data generation。这样严格 Create 的初始 durable generation 仍能优化普通 ExternalSnapshot/Sync，同时外部发布不会跳过独立的健康/持久边界，History 和 post-publication dirty/retry 保持。见[pre-drain 修复](../../docs/core-external-pre-drain-after-durable-create-20261128.md)。

2026-12-02 `PrepareCreateFileBatch` is the bounded ordered-range core create layer for 1..8 same-parent sparse files. One topology/quota reservation covers all prospective inodes; each Meta admission holds a real quota reservation with reverse rollback on definite failure and conservative conservation on mismatch/unknown outcome. No dentry or Handle is visible before the one exact namespace sequence publishes; success commits all quota and opens all Handles while preserving CreateFile lock order. `Abort`, `AbandonIndeterminate` and terminal `FailClosed` release core gates exactly once. Files is not wired yet. See [record](../../docs/core-create-batch-20261202.md).

# core：共享文件读写引擎

2026-11-27 `CreateFile` 在显式 `meta.DurableReplicatedCommitter=true` 的严格复制引擎上把同一成功 Update/native Sync 的初始代际直接标为 durable，避免首个 `ExternalSnapshot`/Close 重复 metadata barrier；unknown/eventual/local engine 仍走原 dirty 路径，后续 Write/属性/失败边界都会失效该代际。见[create durable generation](../../docs/core-create-durable-generation-20261127.md)。

`commitExternal` 仅在无 history 时 namespace.Modify 至原 SyncMetadata（含 orphan reap）期间借用可选
`meta.PostCommitSyncer` scope，并立即 defer finish；保留 post-publication Sync、错误与 dirty generation
处理。scope 不传给后续 File.Sync/Close、普通 exporter 或其他 RPC；多 Update、取消及 owner 结束不能
复用证明。该能力只允许 strict replica 在同请求精确成功 proposal 的线性化点后免重复 quorum read，
不能省掉实际 native Sync，也不把本机 Status 当作当前仍有多数派的证明。History 有自身的
Update/Sync 对，整条历史写入路径保留原准入，不在本步优化范围。

`core.VersionedAccess` 是可选的命名空间 CAS 边界：`EntryVersion` 读取 accepted dentry token，`RenameEntryCAS` 同时比较源和目标的精确 observation，`UnlinkEntryCAS` 删除精确观察的 inode 名称。`VersionedPathAccess` 额外接收 root-to-parent 的 `[]meta.DentryVersion`，在最终 topology 事务中核对祖先路径；Afero 用它并重新解析路径以覆盖采样窗口。本地与远端实现把比较和最终 topology 提交放进同一元数据事务；Afero 只在具体 `*FS` 暴露便捷方法，FUSE/NBD 不伪造 POSIX/CAS 请求。冲突在 core 边界同时保留 typed conflict 与 ESTALE。成功不是 backend 或 metadata fsync 承诺，Bolt/native 异步入口仍可能只完成队列准入；源数据同步和事务后的持久屏障由调用方显式完成，详见[条件命名发布](../../docs/entry-version-cas.md)。

`DirectoryEntryCounter` 是仅供 FUSE child-index 容量提示的可选 sizing 接口；`FileSystem.DirectoryEntryCount` 只返回当前 RAM 目录项数量和错误，不建立快照、不改变 `ReadDirectory` 的分页或同步边界。调用方必须把错误视为提示不可用并继续原路径。真实范围见[child 索引容量提示验证](../../docs/metadata-child-index-reserve-validation-20261115.md)。

可选 `DirectoryNamesProvider` 为本地目录名字扫描提供紧凑页；Access契约保持不变，未实现者走 ReadDirectory。名字页不获取可变属性、不建立持久屏障；FUSE按请求类型选择，Afero仍使用完整属性页，blk不枚举目录。实现与游标语义见[RAM目录](../../docs/metadata-ram.md)。

可选 `DirectoryPageReuseProvider` 只供本地 FUSE 在连续 READDIRPLUS 页之间复用一个有界 `[]meta.Entry` backing；返回页由调用方持有到下一次同 buffer 调用，不能让 Afero/远端 Access 保存或修改它。`ReadDirectory` 的公共所有权、属性合并、取消和同步语义不变；未实现该接口时 FUSE 回退原路径。验证见[目录属性页复用](../../docs/metadata-directory-page-reuse-validation-20261115.md)。

`Access.ReadDirectory` 的属性页合并已存在的 pending 大小/时间并保留实际 parent/name，不返回 chunk/xattr；与 Lookup/Attr 使用同一 currentAttr 边界。没有 staging 且没有打开句柄时，Namespace 页已经是完整属性，ReadDirectory 直接返回；只要存在可能贡献 pending 大小/时间的句柄，仍逐项走 currentAttr。Namespace 失效 cursor 尚未覆盖全部 pending 事件，显式远端缓存的有界陈旧限制见[客户端元数据缓存](../../docs/metadata-client-cache.md)。

继承[根约定](../../AGENTS.md)与 [fs 指南](../AGENTS.md)。

- history_tree.go 的 RestoreHistory 为 Path 下每个历史路径选择 Time<=At 的最新保留镜像（时间相同取大 ID），非快照/事件逆演。停止全部导出后使用，独占 topology；按页读取，摘要有 64 MiB 默认预算。先检查整组路径/配额/对象，再将完整镜像写入 0600 临时文件，避免替换前镜像触发 retention 删除后续源版本；一条版本缓冲，退出关闭并删临时文件。目录原地更新属性/保护前镜像，文件新 inode，保留未选中项，逐项确认并返回部分进度，不承诺树级原子性。单文件恢复按新旧 inode 增量更新 quota，不为树的每一项复制全量 Namespace。CheckpointTree 用有限页遍历，每项独立持久，不提供整树 ID。

## 架构与入口

- `filesystem.go` 定义生命周期并应用 fs/option；Config/ReadConfig/MetadataBackupConfig 是共享类型的别名，`handle.go`、`file.go` 提供协议中立的文件访问。
- `New` 首次打开空卷时写入并同步版本化格式标记，已有卷必须匹配 chunk 边界、哈希与格式版本。
- 共享 Access.Create 接受 meta.KindSocket / KindFIFO，管理零数据的路径元数据；Attr/SetAttr/Remove/Rename、历史与备份复用原有元数据边界。特殊节点不进入 DataFile、raw 状态或 chunk 管线，数据打开和 resize 显式拒绝；IPC 端点、连接与 FIFO 缓冲归当前主机内核，core 不转发或备份其通信。
- 同一 FileSystem 的 Open/OpenFile/OpenData 按 inode 共用一个 Handle 的可变 manifest、pending/active/jobs 与操作锁，所有硬链接可见同一写状态；每个 File 独立保存 closed，不因关闭一个 File 关闭其他打开者。每次成功 Open 借一个引用，Release/Close 成功后归还，失败保留供重试；零引用且无后台任务才移除共享 Handle。File.Stat 包括未落盘大小，SetAttr/Truncate 与共享待提交写入排序。
- `CreateFile` 从 `Namespace.CreateSizedAdmitted` 前取得 `topologyMu` 读锁，直到首个 Handle 在同一 map 中发布才释放；它不按名字重开已提交 dentry。初始 logical size 与 inode/dentry 在同一 namespace 事务发布，不能再追加一次 size `Modify`。quota 的 `BeginCreate` 作为同一 create 的准入回调在名字可见前执行；事务拒绝时 `AbortCreate`，成功返回后才 `CommitCreate`，不存在“已发布但配额拒绝”的中间文件。`quotaSync` 读锁与所有完整 `Reconcile` 写锁互斥，避免重建额度跨越 create admission/publication。这里固定锁序为 `topologyMu` → `quotaSync`，与 orphan reaper 的 `topologyMu` → handle/staging → `reconcileQuota` 链同向；先取 `quotaSync` 再等 `topologyMu` 会闭合 `quotaSync → topologyMu → h.mu/state.mu → quotaSync` 死锁环，gate 测试在旧序上 3.16 s 超时失败。拓扑写者因此不能在 create 与 open 之间 rename/unlink/remove，而多个 create 和普通 Open 仍可共用读锁。锁窗口、配额准入/回滚与全局 reconcile 门禁的回归见[小写延迟归因](../../docs/multiwriter-smallwrite-write-profile.md)和[create_data 锁边界](../../docs/server-create-data-lock-boundary-20261124.md)，以及[create 锁序](../../docs/core-create-lock-order-20261124.md)。
- `openHandleCount` 在共享 Handle map 外维护原子条目数；没有任何打开 inode 时，`currentAttr` 可直接返回已取得的 Namespace 属性而不锁 `openMu`。计数在新 Handle 发布前递增、idle Handle 从 map 删除后递减；只要计数非零仍回到按 inode 查找，loaded 写状态和 `AttrWithWrite` 合并边界不变。它是 core 查询快路径，不提供 FUSE 缓存或一致性租约。
- `mutateDentry` 在持有 `topologyMu` 时，对 `metadataRefs` 为空且 `openHandleCount` 为零的普通文件目标跳过 `openMu` map 查找；拓扑读锁阻止新 Open 发布，原子计数保证没有仍登记的 Handle。计数非零继续检查引用、排空 released handle 并重试，目录引用与持久/退休边界不变。验证见[关闭句柄命名修改路径](../../docs/metadata-mutation-openmap-validation-20261115.md)。
- 关闭句柄、无 staging/history 的 `unlink`、canonical/path `rename`、rename flags 和 inode-only remove 先在 `topologyMu` 内证明没有 owner，再把 `meta.MutationPlan{Retain:false}` 交给一次 namespace mutation；目录引用、打开句柄、history、staging 或 metadata reference 自动回退 `mutateDentry`。Retained API 使用 `Retain:true` 的同一计划接口，避免重复校验；端到端对照见[命名修改候选验证](../../docs/metadata-mutation-plan-validation-20261117.md)，未据此宣称 XFS 达标。
- 无history/staging、无Size且openHandles完全nil的普通文件SetAttr，经4096个固定inode门禁直接UpdateAttributes，避免临时Handle；Open先取同门禁再进入原topology/open锁，nil分支持门禁到事务返回，fallback先放门禁再Open。不得将refs0或空pending当成nil；不得持topology/Handle/Namespace修改锁反向Open。门禁32KiB/FS，同分片其他Open可被反压阻塞，全局openMu/topology不跨事务。契约见[关闭文件属性](../../docs/metadata-closed-setattr.md)。其余SetAttr通过临时Open进入同一共享Handle；topologyMu排序Open注册与最终删除，最后链接仍有打开引用时保留持久orphan，最后owner和任务结束才回收。零引用有任务时在topologyMu/openMu外排空，失败不删除inode。Close仍检查已释放Handle的异步错误，raw退休屏障不变。
- `links.go` 提供 Access.Link/Unlink/RenameEntry/RenameEntryFlags；拓扑操作必须指定实际 parent/name，inode-only Remove/Rename 使用 canonical 名称。非最后链接不移除 quota、共享写状态或 raw pin；最后链接无 owner 时立即退休，有 owner 时保留 orphan 到最后 close/release。逻辑配额/StatFS 按唯一 inode 统计，不按名字重复计量。

`FileSystem.Link` 在无 staging 且无打开句柄时复用 `Namespace.Link` 已返回的完整属性，避免第二次 `Attr` 查询；有 staging 或打开句柄仍通过 `Attr` 合并 pending 状态。该局部 core 基准约减少 6.1%，真实 FUSE hardlink 交错没有稳定端到端收益，不能外推为 FUSE/XFS 提速，证据见 [Link 快路径验证](../../docs/metadata-link-fastpath-validation-20261115.md)。
- `File.Close` 等待 backend；`File.CloseLocal` 在有 raw 层且共享 SyncBackend=false 时确认本地并关闭句柄，后台上传由引擎继续负责；无 raw 层或共享配置要求 backend 时等待后端。共享 `Handle` 记录 dirty/durable generation 与 backend 等级：成功的 `File.Sync`、`Handle.Fsync` 或 external publish 后的 metadata barrier 会标记同一代，随后的 Close/Sync 在没有新 mutation 时复用该已确认边界；初始代际、失败 sync、写入/属性/Discard 和 external post-publish 失败均保持 dirty，不能因代际相同跳过首次或重试确认。
- SetXattr、Link、Unlink、Rename 及 history mutation 在 namespace 成功后只使受影响 inode 的 Handle durability generation 失效；不把无关 writer 的 Handle 全部标脏。barrier 失败时受影响 Handle 仍需重试，external publish 只在 post-publish barrier 成功后重新标记自身代际。
- `staging.go`、`staging_raw.go` 处理 raw 聚合/持久化；`staging_queue.go` 负责异步上传和退休 pin。
- 删除 chunk 引用时只把退休任务交给现有队列；500 ms 维护、缓存压力或显式同步才在元数据屏障后 `Unpin`。不要在每次 unlink 上建立全局 fsync，并把已删除且无在途任务的 `stagedFile` 从索引移除。
- namespace最终 inode 删除成功后立即移除该inode的logical quota，无chunk refs早退、压力同步早退或后续退休同步失败都不能保留已不存在inode的配额；namespace删除失败或仍有其他链接时不释放额度。logical quota释放不替代raw pin的持久屏障，无refs删除仍不增加per-unlink fsync。
- `writeback.go` 还包含未启用原始缓存时的编码写路径；`raw_pool.go` 管理缓冲复用和初始化范围。
- 未启用 raw 写回时，每个编码任务通过 Namespace.UpdateFileChunk 仅提交自己的引用和当时 size/mtime，不复制或 diff 整份 manifest，也不发布缓存中的权限或名字。metaMu 串行同 inode 提交，namespace I/O 前后均检查 active 任务身份，旧任务不得清理后续覆盖；截断与属性变更仍先排空任务。
- 无 raw 缓存的 chunk job 在 namespace I/O 后再次比对 active 指针，只能清理自己的状态；替换任务拥有复制后的 raw，旧任务完成后独立释放自己的映射。
- 无raw缓存的job若没有foreground WriteStamp，发布ref时必须PreserveTimes，不能在后台凭空生成ctime。多chunk写读取后续旧块失败可留下部分raw缓冲；同步仍按原部分错误数据语义处理，但不能在此前GetAttr之后产生未由前台修改触发的新属性。writeback_times_test.go用三引擎的第二块读取EIO、flush及关闭重开验证时间不跳变和数据完整性。
- `read.go`、`raw_refill.go` 处理后端加载、预取和 raw 回填；`result.go` 描述切片/FD 读取结果。
- `File.ReadBorrowed` 是回复适配器可选能力，单个完整不可变范围先尝试 raw FD，再尝试借解码缓存只读切片；普通 Read/ReadAt、空洞、跨块和可变范围沿用原路径。缓存淘汰只删引用，借用结果持有切片到回复后 Done，不得修改或提前回收。按每次借用的完整 backing capacity 计费，上限为本卷解码缓存容量；满额则复制，缩容和关闭不撤销在途结果。`read_borrowed_*` 统计逻辑回复量及保守计费的在途、峰值与上限。
- `attributes.go`、`errors.go`、`diagnostics.go` 分别维护属性、错误映射和统计快照/有界日志 ring；Unix socket、HTTP 和 pprof 服务归独立的 [fs/stat](../stat/AGENTS.md)，core 不反导该包。
- eventual 元数据 outbox 容量拒绝 `meta.ErrMutationBackpressure` 已完整回滚，统一映射 EAGAIN；固定 Home 代数不匹配 `meta.ErrHomeEpoch` 映射 ESTALE。`meta.ErrHomeUnavailable` 可能已提交，必须优先映射 EIO，包括与取消、反压或其他 errno 联合的错误，不能诱导三种导出重放不确定修改。
- SetAttr 的权限、属主和时间通过 Namespace.UpdateAttributes 只写 inode 属性，返回值不含 Chunks；属性发布步骤不复制整份 manifest，启用 history 仍保存原有完整 preimage。stagedEntry 也仅取属性，显式 mtime 在 namespace 接受成功后更新 staged 状态。空 AttrUpdate 仍执行原有 flush/失效与 history 顺序；resize 保留引用截断、raw pin 退休及原有持久化边界。
- `statfs.go` 的 `StatFS` / `StatFSProvider` 是可选容量能力，不扩展 Access。StatFSMode 默认 logical：有 QuotaBytes 时返回独立逻辑额度；无限额时总量为逻辑用量加物理空闲量，空闲/可用保留真实物理采样，容量会随两者变化。后端容量未知且无限额时只报告已知逻辑用量、零可用；逻辑单位为 1 字节，inode 容量未知。physical 模式直接报告物理池，不被 quota 遮盖，单位为 4096 字节。
- 物理容量经 backend.SpaceReporter 按文件系统 ID 去重；未知能力与真实错误区分，后者继续传递。StatFS 不扫描文件、不排空上传、不从缓存或元数据目录推算容量，不改变配额准入、卷格式或同步边界；远程 Access 尚无容量 RPC，保持未知。
- `rename.go` / `links.go` 处理原子替换后的配额和 raw 引用退休；目标仍有其他硬链接时保留 inode，源/目标指向同 inode 时不删除任一名字。RenameEntryFlags 的 NoReplace 不覆盖已有名字；Exchange 保留两 inode 的打开句柄、任务和配额，仅交换名字。开启 history 时为两个实际所选路径记录 exchange preimage，再执行同一原子拓扑交换；不能用两次普通 rename 模拟。

## 开发思路

- 历史日志的本地同步可在后台编码未恢复时完成，显式后端同步必须真的到达并等待编码器。TestJournalPreservesLocalAndBackendSyncBoundaries 用两段独立受控时间检查阻塞、取消、解除阻塞后重新同步与回读，真实设备延迟另测。

- 属性读取只检查已有 stagedFiles，不能为 stat 新建写状态；仍须合并未落盘的 size/mtime。Stats.memory 报告整个 daemon 的 Go 堆、GC 和 staged inode 数，不能当作 metadata KV 独占内存。
- raw写回路径的Read（含EOF、跨窗口）及只读Flush/Close只查询已有stagedFile，不因访问未写inode新增常驻条目。无state的读持stagedMu.RLock完成临时只读规划，与首次writer发布状态排序；已有state仍用state.mu。规划固定引用并打开raw FD后释放锁，backend读取/解码在锁外；单范围FD交给ReadResult.Done关闭，跨窗口FD在范围读取完成或出错时关闭。
- lookup-only flushStaged查无state也不跳过所选确认：durable路径仍同步元数据，backend路径仍等待该inode的恢复上传队列并同步元数据；不能因没有RAM写状态跳过local/backend确认边界。

- 只使用核心类型表达读写和属性，不导入 FUSE/NBD；算法和持久化通过各层接口调用。
- 通用配置定义与构造选项放 fs/option，core 统一校验与填默认值。新增能力同步检查三种 export 的可达性、默认值、CLI/TOML 和指南，不能只接入 mount。
- SyncBackend 是各导出同步操作的最低持久化边界；File.Sync/CloseLocal 的局部请求不得降低该要求。用阻塞编码器验证配置为 backend 时不能提前确认。
- 前台 raw 队列与后台磁盘引用队列分开；不能让压缩直接阻塞每次前台写入。
- 保护并发覆盖：上传完成仅在预期引用仍匹配时替换元数据；同步替换后再解除旧 raw pin。
- 缓冲复用与稀疏写必须正确补零；读锁外加载仍要保持对象/FD 生命周期，不能泄漏旧内容。
- local/backend 同步、正常关闭保留脏任务与重新挂载恢复分别验证；缓存满时允许有界反压。
- raw任务尚未进入有界pool时，当前请求取消只终止准入：在state锁内将仍有效的raw所有权移到新pending记录，已有更晚pending/active或截断则保留新版并释放旧buffer；旧job.done正常结束，不能复用给后续任务，也不能把请求取消写成sticky错误。旧job.err保留此次取消，已snapshot该任务的waitRawStaged必须检查done后的job.err并失败，不能确认退回RAM的字节已经持久化；后续新Sync可重试。恢复pending只增加stagedMutable，释放旧buffer才减少stagedBuffers；后续write/Sync可重新封口，Sync/Close准入仍可超时。真实worker失败继续保留raw并报告；RequestErrno(ctx,err)在健康Handle/协议请求遇到内部context.Canceled时映射EIO，只有当前请求取消才返回EINTR，避免内核永久重放；无请求上下文的Errno保留通用映射。
- `RequestErrno` 对 nil 和精确 `syscall.Errno` 直接转换，健康请求的精确 EINTR 仍映射 EIO；包装、joined、自定义 Is/As 错误继续保留原有匹配优先级。不得把该快路径扩展为先提取任意错误链中的 errno，或跳过 Flush/Release、取消检查与持久化边界。75 项错误语义与真实挂载证据见[状态转换验证](../../docs/metadata-errno-fast-validation-20261113.md)；微基准的分配收益不等于 FUSE 吞吐收益。

- `backup.go` 在快照期间为 staged raw 加独立 pin；持 retireMu 只到 pin 完成，释放后上传并改写副本。周期备份不承诺包含 RAM 尾块，关闭先封口再做最终备份，错误进入 stat/log。

- Config.Chunking 控制后台 fixed/FastCDC；前台 raw 窗口大小不变。New 正规化策略并固化到卷格式，启动 worker 前设置 Store；验证随机覆盖、truncate、稀疏写、重启与备份恢复。

验证：`CGO_ENABLED=0 GOWORK=off go test ./fs/core ./export/... ./cmd/...`。相关并发修改追加 race；性能修改同时记录前台、本地同步、后台排空及缓存命中情况。

- DirectoryPageSize 由 fs/option 统一配置、core 校验（默认 256、最大 4096），供 FUSE/Afero 的目录句柄使用；blk 无目录枚举但共享同一配置入口。

- Stats.fuse_metadata 和 RecordFuseMetadata 为可选导出观察器提供固定原子请求计数，无名字缓存、无逐请求日志；RecordFuseMetadata 不属于必需 Access 接口，FUSE 构造时发现并保存观察器，其他实现不必增加空方法。不引入 go-fuse 类型，不把 READDIRPLUS 内部 Lookup 计为额外内核请求；已有 data/queue 计数不混入这些字段。

- `option.WithMetadata(meta.Options)` 选择 bbolt/Pebble/native，由 core 创建和关闭数据库；注入 Namespace 时所有权仍属调用方。选项不打开资源、同库单 writer；三种导出复用同一 core。跨导出回归覆盖 fixed/CDC、raw 同步和跨引擎备份恢复。

- New 在启动 worker 前用 meta.EnsureBackendIdentity 固定 backend.Array 的布局身份；错阵列不能被本地缓存掩盖。普通 backend 的空身份不能与阵列身份互换。

- history.go 在可选 WithHistory 下串行同 inode 修改，backend 模式先同步 preimage 再修改并同步 backend；journal 模式由 history_journal.go 先记 base、逐写追加范围，保留原窗口聚合；关闭无历史锁/记录/尾块排空。SDK RestoreVersion 仅在导出及句柄停止后调用，新 inode 发布并重算配额；历史只存不可变引用，禁止 staged 数据进入历史。

- 历史 preimage 若无 pending/jobs/active 且全部 refs 已在 backend，不重复执行 raw/backend flush；有 staged refs（包括重启恢复）仍必须排空。已由 flushStaged 同步完成的写不要再加一次相同 fsync。

- history_delta.go 的恢复先验证 base/delta backend 依赖，再逐窗口按顺序回放范围，只重建受影响窗口，校验 packed 对象原文 hash，最后原子发布新 inode。不得忽略 HistoryVersion.Patches；journal 模式产生增量历史，backend 模式仍保存完整引用。

- history_journal.go 的 epoch 有 64 MiB（可配置）、256 次写/256 inode 和 16 MiB 版本估算上限（同时受 retention.MaxBytes 限制）。BeginHistoryJournal 提交原 cache 绑定后追加（Write 不附加 fsync，local/backend 同步必须覆盖绑定）；50 ms 日志同步、1 秒 idle/容量/显式 backend sync/备份/关闭 checkpoint。checkpoint 持 topology 独占锁，压缩打包前先排空最终窗口以利用去重；版本+epoch 原子提交后才能 Reset。丢日志、错缓存、缺 mode 拒绝启动；fsync local 包含日志，SyncBackend 最低要求不可降低。恢复先重置 base 再 redo，失败保留日志重试。

- journal 记录可用纯 Go MinLZ SuperFast block（JournalCodec 默认 minlz，raw 关闭），仅缩小时采用，backend codec 独立。原文预算和物理预算同时限制，patch 数上界进入临时版本估算；原文长度先校验再解码，缓冲有界复用。stat.history 报两种用量/待写数/编码缓冲/checkpoint。大请求/backend 回退的 checkpoint 与写操作持同一 topology 独占 gate，不能夹入新 epoch 后再覆盖它。

- checkpoint 对整个 inode epoch 先判断纯追加；仅此情况可借最终 backend 窗口，逐窗口 hash 校验并比对日志原文，保留单窗口缓冲，不因 epoch 与窗口未对齐而重复压缩。混合覆盖或内容不匹配回到增量打包；合并相邻同 ref/连续源与目标范围时不得修改已发布版本的 patch 切片。fixed/CDC 的各中间版本与无历史相同上传次数均须验证。

- journal 第一遍只校验记录头/CRC 和追加资格，第二遍才解码；raw 窗口通过 utils.FileBytes 一次借用一个只读 mmap，失败时复制。先验 hash 再比对日志；换窗口、出错及退出必须 release，不能把借用数据保存在历史记录内。backend decoded slice 同样只读。只有确需打包时才分配 pack 缓冲。stat.history 的成功 checkpoint 累积耗时分 backend 等待、pack/校验、metadata 和 Reset，不能将各 worker 累积 CPU 时间当成串行墙钟。

- `access.go` 的 Access/DataFile 是 FUSE、Afero、blk 的公共文件语义边界，不包含启动诊断或 FUSE 计数义务；本地 FileSystem 直接实现，远程实现不得暴露通用 metadata KV。Lookup/ReadDirectory 仅传属性；OpenData 的同 inode 共享与生命周期由接入方管理。DataFile.Read 的 FD/切片有效至 Done，Release 仅封口排队，不增加 fsync；Close/CloseLocal 保留各自确认边界。`block_geometry.go` 统一块几何持久化与历史原 inode 校验，导出不能直接读写 Engine。
- Access.Unlink 的 `meta.UnlinkKind` 参数统一区分通用 Remove、unlink 与 rmdir；未知值先拒绝。普通路径在 mutateDentry 的已有目标查询中检查类型，每次排空 released handle 后重试都重新检查，不新增无条件 Lookup；history 路径先在 topology gate 内检查，再 checkpoint/保存 preimage。最终 Namespace 仍原子检查当前 dentry，不能只信调用方预检；历史记录本来是独立先行事务，不能声称后续 I/O 失败会回滚已接受的历史。错类请求不得 flush/drain、提前回收 owner/quota 或追加历史；`unlink_test.go` 覆盖阻塞 release job、三引擎 pending journal、普通/staging 文件与目录 owner。
- Access.Lookup 返回含已有可变写状态的当前 inode 属性，同时保留所请求 dentry 的 Parent/Name；不能只返回 Namespace 的旧 size/mtime，再要求协议层补第二次查询。返回 Chunks=nil、不为只读查询创建写状态；硬链接属性共享但名字按实际查询返回。远端沿同一 Lookup RPC 返回这些属性。`FileSystem.Lookup` 在 `LookupAttr` 已包含完整值、没有 staging 且 `openHandleCount` 为零的常见闭文件路径直接返回该快照；有待写状态或打开句柄时仍调用 `currentAttr`，不能把这个内联分支扩展到其他状态或跳过上下文检查。
- Lookup复用LookupAttr已经取得的有界属性，和Attr共用currentAttr合并已有写状态；无loaded写状态不追加GetChunk查询。有loaded状态仍在state/Handle锁内调用AttrWithWrite，以最新namespace属性及独立mtime/ctime顺序合并，不能用旧快照直接覆盖。stagedFiles只读查询用RLock，指针在移出map后仍由局部引用保活；不新增cache、writer或metadata Gate。
- OpenFile 只通过 LookupAttr 取得 kind/inode，再借用共享 Handle，不为打开动作复制完整 manifest；OpenData 的既有 inode 路径不变。具体 FileSystem 另提供可选的 OpenCreatedData，供 FUSE 在刚完成 Create 且已持有权威 Entry 时沿同一 gate 注册首个句柄；它不扩展 Access，远端和包装实现继续使用 OpenData。BenchmarkOpenFileManifest 用虚拟 refs 和纯 RAM 引擎测 Open/Release，校验别名/引用/零 payload I/O，不能当作 FUSE 或磁盘速度；CREATE 快路径回归见 [创建句柄验证](../../docs/metadata-create-open-fastpath-validation-20261116.md)。
- `BenchmarkHandleLifecycle` 保留打开/释放、别名重叠及读写控制的 RAM 分配证据；延迟 `*Entry` 候选虽减少只读句柄分配，真实 CREATE/UNLINK 未通过采用门槛，当前 Handle 仍内嵌 Entry，锁、失效与后台任务所有权不变。见[验证报告](../../docs/metadata-handle-lazy-validation-20261114.md)及[JSON](../../docs/metadata-handle-lazy-validation-20261114.json)，不把 RAM 收益当作端到端提速。

- ExternalSnapshot/CommitExternal 由网络层持 inode gate；先排空可变状态，以包含 CDC manifest 的完整版本比较发布已验证不可变引用。开启 history 时先走 preimage 路径，失败保留旧引用；调用方拥有上传租约和 receipt 验证。发布后的 `SyncMetadata` 保留独立的健康、队列与新发同步错误检查；此前已同步的复制 Update 不得替代它。发布后 Sync 失败不代表元数据已回滚，调用方应先核验版本再重试。[边界回归](../../docs/metadata-external-sync-boundary-20261123.md)。

- xattr.go通过共享Access提供持久Get/Set/List/Remove；Set/Remove与ctime在meta原子发布，history下先checkpoint并验证flags/存在性/容量后记录preimage，目录历史恢复通过RestoreAttributes整组替换。ExternalVersion显式排序原始name/value字节，不用JSON map键；普通数据发布保留最新属性。无staging首写通过GetDataEntry复制manifest，不复制xattr payload。security.capability暂拒Set、Get按ENODATA隐藏、List过滤，Remove允许清理；在所有写路径完成共享killpriv之前不能开放该能力。SDK不模拟宿主DAC，FUSE负责内核权限，Afero/NBD标准接口无xattr请求；见docs/xattrs.md。

- SetResourceLimits只供组装方在Quiesce后在线调整已有namespace的quota/cache；不创建新缓存、不重建core。缩小quota保留已有用量和句柄；解码块超过新cache容量直接后端读取。ChunkAdmission通过fs/option传入，跨core共用后台chunk任务预算，失败/取消不丢raw。

- inode时间统一保存在meta schema8。普通/staging/direct写、truncate与TRIM维护mtime/ctime；默认noatime，读取不产生元数据持久更新，显式AccessTime/ModTime setter经UpdateAttributes并刷新ctime。前台成功写获得Namespace.WriteStamp，提交和AttrWithWrite对mtime/ctime独立比较运行期顺序，不能用墙上时间max或后台完成now覆盖更晚setter/link。票据绑定Namespace及Load代数，重建前任务拒绝；票据不持久化，Load仍要求先停止导出和任务；journal持久保存旧/新mtime/ctime并按记录顺序恢复，原始buffer/ref所有权和Sync边界不变。

- `orphan.go` 用 topologyMu 排序文件 owner 与可选 InodeRetainer 元数据 owner；目录 FD 归适配器持有 InodeReference，Close 释放。最后 close 失败保留文件 owner 供重试；异步 Release 保留 jobs/pending/active，单个按需 reaper 在任务完成后清理。已关闭目录 owner 的清理失败由 SyncMetadata/reaper 重试。普通无 orphan 的 Release 只查 atomic 标志，不启动维护 goroutine。启动先恢复历史 journal，再删除上个进程无 owner 的持久 orphan；配额/raw pin 到实际 ReapOrphan 才退休，pin 仍等原 metadata 屏障。


- 开启history的RenameEntryFlags先取得history.topology，再做source/target preflight；与Link排序后重新观察名字，NoReplace即使目标为同inode alias也返回ErrExists。拒绝操作不追加history；无history继续由namespace原子校验，不能只靠锁前存在性检查。

- Symlink/Readlink 是共享 Access 能力，target 只占内联元数据，不分配DataFile/raw/chunk、不计普通文件逻辑payload quota。ResolvePath 保留组件顺序、相对目标基于实际父dentry、绝对目标基于当前Access卷根，最多40次；AllowMissingFinal只用于解析完成后的末级创建。路径多次查询不承诺跨并发rename的整体原子快照。FUSE的绝对target仍由客户端内核按主机根解释，不能与SDK虚拟根混淆。

- Access.CreateDevice只创建类型/rdev/属性，无DataFile/raw/chunk，不计文件payload配额；普通OpenData拒绝设备。设备打开由FUSE客户端内核及挂载dev/nodev决定，不经backend或远程文件流，NBD卷仍要求KindFile。

- 无 staging 的 resize 不能按逻辑 EOF 切片短对象或假定 manifest 覆盖所有空洞。截短仅在新 EOF 落入已存对象时完整读取校验并发布短引用；落在短对象后的零区或缺失 ref 中保留隐式洞，裁掉后续引用即可。缓存原文不可变，不向借用切片 append 或写零；File.Truncate/SetAttr 为各导出共用入口，卷格式与同步边界不变。稀疏回归覆盖两原生引擎、有无 staging、原卷重开及再次扩展不复活旧尾。

- `write_range.go` 统一非空 Write 的目标 EOF 与 CreateFile/CommitExternal/SetAttr 大小上限（MaxInt64-raw窗口，与既有truncate一致）；先减法检查再接受quota、history/journal、pending或raw buffer，非法大范围为EFBIG且不得污染sticky error。负Write offset为EINVAL，非负空Write保留no-op。File/Access SetAttr与CommitExternal应在flush已有尾块前拒绝非法size；CreateFile拒绝前不能创建dentry。该整数上限不代表已验证巨大稀疏manifest容量。三导出及直传边界见[写入范围](../../docs/write-range.md)，双引擎staging/history/reopen验证见write_range_test.go。

- 2026-12-14 Raw-first direct plans use the private `compactfs-logical-v1:` token from `ExternalLogicalVersion`: compaction may replace codec/size/locator without invalidating a live direct append, while strict `ExternalVersion` remains unchanged for legacy and ordinary external paths. Hash/raw-size/manifest and metadata changes still fail CAS.

`AtomicAppender` 是远端 DataFile 的可选能力，不扩宽本地接口及其 fsync 合约。外部 chunk 确认通过 `CommitExternalBefore` 在实际 namespace mutation callback 内复核租约期限，再以完整版本 CAS 原子发布全部映射；过期等待者不得发布，已准入的持久事务可晚于期限完成。系统不在网络层重放丢回复的追加。

`CommitExternalWindow` 只发布已存在范围内的一个窗口：同样在实际 mutation callback 复核期限，CAS 比较当时 EOF 与该窗口的完整旧 `chunk.Ref`（空洞为空引用），保留其他窗口与当前属性。调用方必须协调会改变 EOF 或 inode 生命周期的操作；历史记录、引用计数和元数据持久边界不变。

`CommitExternalBeforeAdmitted` / `CommitExternalWindowAdmitted` 可把调用方所有权检查附加到同一元数据事务。只接受声明支持 `CommitAdmission` 的严格引擎；检查与权威日志 prepare 在同一门禁中执行，普通本地引擎显式拒绝而不是静默忽略。旧方法保留无附加检查的兼容路径。

The single pure-Go disk4 A/B for the direct snapshot proof was only a 1k
same-host direction check (append 83.069→85.215 ops/s; write 98.617→101.595);
it is not a qualification result. See [`docs/core-direct-snapshot-proof-ab-20261128.md`](../../docs/core-direct-snapshot-proof-ab-20261128.md).
2026-12-02 `PrepareExternalDirectBatchAdmitted` prepares 1..8 direct mappings on one FileSystem under sorted file/op gates and one namespace mutation reservation. `BindWindows` validates all canonical references and binds the one native namespace command to the range sequence; `Publish` installs all mappings, performs one metadata Sync, and defers gate release on panic with sticky recovery. Scalar `PreparedExternalCommit.Publish` now also defers its file/op gates. RF3, CAS, lease admission and durability levels are unchanged. See [record](../../../docs/files-wholefile-close-batch-20261202.md).
2026-12-09 `PrepareCreateFileBatchMultiParent` is the multi-directory form of the bounded prepared create layer. One topology/quota reservation covers every prospective inode across the supplied parents, Meta encodes one namespace payload with all distinct parent updates, and `Publish` installs every Handle only at the one exact bound sequence. Same-volume behavior, quota admission/rollback and RF3/lease/format boundaries are unchanged. See [record](../../docs/core-multi-parent-create-batch-20261209.md).
2026-12-14 Foreground raw scheduling: stagedQueue briefly yields background uploadStaged while durable raw jobs are pending and the writeback cache is not under pressure. It immediately bypasses the yield when writer.Store.UnderPressure has waiters, so compaction can retire pins and prevent capacity deadlock. The decision is an atomic local scheduling snapshot only; namespace/CAS/Sync/format boundaries are unchanged. Focused core staging tests plus the affected package race are required; unrelated distributed matrices are not.
2026-12-14 Raw/compact scheduling now records raw admission/completion and keeps staged compaction behind a bounded 100ms quiet window after the latest raw activity; a 2ms poll yield handles in-flight jobs and writer.Store.UnderPressure bypasses the delay so pins can retire. This is local scheduling only; namespace/CAS/Sync/fsync and acknowledgement boundaries are unchanged. Focused normal/race core tests cover the delay helper and raw pressure cases.
2026-12-15 Foreground raw scheduling: `FileSystem.foregroundWrites` is an atomic local hint around staged raw admission/submission, not a whole `Handle.Write` that may synchronously flush history; staged compaction polls with the bounded raw yield while raw mutation is active and still bypasses that delay under writeback pressure. The narrow scope avoids a foreground-write→compaction wait cycle in History mode. It never changes namespace/CAS, Lease/Fencing, Sync, fsync, ACK or recovery boundaries. The local-export deployment may select the existing `raw` chunk codec to avoid gzip-worker CPU contention; historical compressed refs remain decoded by the registry. See [record](../../docs/writepath-foreground-compaction-raw-20261215.md).
2026-12-15 Raw foreground quiet-window fix: `Handle.writeBuffered` refreshes `rawLastActivity` for every non-empty staged request, not only when a chunk is sealed. This keeps the existing bounded 100ms quiet window across partial fixed-size writes while `UnderPressure` still permits compaction to retire pins. It is an atomic local scheduling hint only; namespace/CAS, Lease/Fencing, Sync, fsync, ACK, recovery and volume format are unchanged. Focused core normal/race tests pass; do not rerun GPU FIO until the next raw/RAID0 source optimization is complete. See [record](../../docs/writepath-raw-quiet-window-20261215.md).
2026-12-15 HTTP foreground transfer: `FileSystem.BeginForegroundWrite` exposes the optional `core.ForegroundWriteActivity` hint so a local export can cover the body-transfer interval before `DataFile.WriteAt`. It only refreshes the atomic activity timestamp and increments the existing bounded foreground counter; release is idempotent, `UnderPressure` still bypasses the delay, and no namespace/CAS/Lease/Fencing/Sync/fsync/ACK/recovery boundary changes. Focused core and Files tests only; no FIO claim. See [record](../../docs/writepath-http-foreground-transfer-20261215.md).

- [独占本地后台回收](../../docs/private-local-reclaim.md)仅处理本实例交回的已退休引用。新增直接读写或内容发布入口时，核对操作代次、去重前的候选撤销、元数据同步、无名打开文件和关闭顺序。无法保证时拒绝该模式，不得把单次命名空间扫描或文件年龄作为删除依据。

- 未配置 staging、历史或编码对象缓存的 Local 同步卷，在启用解码缓存时最多保留一份已发布的堆内尾块，容量上限 256 KiB。只有当前句柄、严格 EOF 追加、相同引用且哈希验证通过时，才能原子取出复用。不得缓存 mmap，不允许普通读取借用该可变缓冲。句柄退休时必须归还槽位。参见 [追加路径](../../codemap/flows.md#已发布尾块的顺序追加)。

- 私有回收任务由 `FileSystem.Close` 在文件工作池结束后、元数据释放前收尾。正常关闭处理已入队提示，写入关闭失败则取消，超时返回错误。目录同步完成前不能释放底层卷锁。

- 在启动时清理旧进程遗留的无名 inode 前检查私有卷资格。仅在元数据同步成功后，从启动快照交回这些 inode 的退休引用。关闭回收时不处理，不能依据旧文件名删除同名新对象。

- 若对象已经写完、活动槽位却在元数据提交前被后来的写入取代，应交回未采用的引用。不能以同样方式处理不确定的元数据提交，不能跳过活引用和重复发布检查。

- `QueuePrivateLocalRecovery` 只接收独占卷拥有者在持续持锁下盘点过的一份候选清单。使用独立有界队列，不接受文件路径。处理前必须与普通退休提示共用代次、引用、同步和去重屏障。关闭和提交要原子交接。

- `StartPrivateLocalShardCleanup` 只在独占卷持锁盘点并提交启动候选后启用。空闲时与块回收串行处理，使用首字节屏障保护已创建但尚未链接的发布。保持分片预算和轮次冷却，关闭时不追赶未完成的目录清理。
