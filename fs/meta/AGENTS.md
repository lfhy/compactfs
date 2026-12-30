2026-12-09 Concurrent prepared creates: `Namespace.mutationMu` now admits prepared creates through its shared read side, with `pendingCreates[parent][name]` plus a prepare-time `snapshot.NextInode` advance replacing the exclusive prepare-to-publish gate. The short directory lock covers validation and reservation only; structural mutations still take the write side for the whole range, ordinary `Create` refuses a pending name with `ErrExists`, and definite aborts skip reserved inode numbers (the durable high-water mark is already monotonic). Concurrent publishes only move parent times forward. New test covers two concurrent names, duplicate-name refusal, an ordinary create, structural blocking, reversed publish order and allocator advancement; `fs/meta` PASS 8.694s, focused race 23.348s. Group commit now refuses shared-domain callers before proposal. See [record](../../docs/writepath-concurrent-prepared-create-20261209.md). Same-host only; CAS re-prepare/domain chaining and formal performance remain OPEN.
2026-12-08 Added read-only `BoltEngine.CommitCount()` (successful bbolt transactions since open). It exposes the existing `commitSeq` counter for diagnostics only; `TestBoltConcurrentSynchronousUpdatesShareCommits` now uses the public accessor, and the Files whole-file benchmark reports commits per object. No grouping, durability, Sync boundary, format or wire behavior changed.

2026-12-08 Synchronous bbolt grouping attribution: a new `TestBoltConcurrentSynchronousUpdatesShareCommits` runs 32 goroutines × 20 real `Update` calls and observes only 61–69 bbolt commits for 640 updates (0.095–0.108 commits/write), so the synchronous barrier already groups callers that actually arrive together. The raw-write matrix's ~1.09 `meta.db` commits/write is therefore an arrival-pattern effect (each mapping commit follows its own placement commit and RPC round trip), not a missing batch window. No production change, and deliberately no sync delay or `batchWindow` widening; commit count only, no latency/throughput claim. See [record](../../docs/writepath-sync-grouping-attribution-20261208.md).

2026-12-08 `BoltEngine.Sync` now skips its file sync only when no successful bbolt transaction committed since the previous successful file sync (`commitSeq`/`syncedSeq`, first boundary forced). bbolt still writes pages during a NoSync commit, the barrier is unchanged, a failed sync keeps the sequence unsynced so the retry is real, and a racing commit advances `commitSeq` past the stored value. Paired 25x 4 KiB direct A/B: `meta.db` fdatasync 63–64 → 36–37 per round; `Sync` boundary, RF3, SyncPolicy and volume format unchanged. See [record](../../docs/writepath-redundant-meta-fsync-20261208.md).

2026-12-04 ClassifyInitializationReplication 有界私有 staging 验证完整 materialized source，只接受 canonical v6 空批或无 chunk 源 scope 的一次 missing backend_identity 插入；Close/Remove/cancel 错误清空结果。 见[实测记录](../../docs/hashicorp-initialization-application-effects-20261204.md)。

2026-12-02 `PostCommitRangeSyncer` is a separate optional capability from scalar `PostCommitSyncer`: it exposes one exact range-proof confirmation and sequence to a scope only when the base implements it. Scope wrappers must not invent this capability, and the capability grants no native Sync or Authority read of its own. See [record](../../../docs/files-whole-file-postcommit-proof-20261202.md).

2026-12-02 Optional `PreparedCreate` builds the exact ordinary create payload under the namespace mutation reservation, binds one Authority sequence and publishes RAM only after that ordered range succeeds. Quota admission rollback, Publish-before-Bind, one-shot preparation and indeterminate inode skipping are covered; no volume/native format change.

2026-12-01 `ModificationPreparer` reserves `mutationMu` before an ordered Authority range, so a prepared namespace payload can be built inside that range without inverting the scalar order (mutationMu then Authority). `PreparedModification` binds one exact application sequence with `Bind`, publishes RAM only for that sequence, and every Prepare/Abort path releases the reservation once. Payload bytes, bucket edits and the native Apply/marker format are unchanged.

2026-11-30 No-history external single-check candidate NOT_ADOPTED: fixed three-pair c1 median +1.1052% <5%; c8 +0.6485%, 705/705 integrity checks and 12000 measured writes plus12000 fullreads pass. Candidate source/tests stay only in disk4; active code retains original Get/CAS/quota/Modify boundaries. See [screen](../../docs/core-external-single-check-screen-20261130.md).

2026-12-02 `CreatePreparer.PrepareSizedBatch` prepares at most eight same-parent regular-file creates under one namespace mutation reservation. It rejects in-batch duplicates and existing names before allocation, admits every entry with reverse rollback on any pre-command failure, allocates one contiguous inode range, encodes one deterministic namespace command with one parent timestamp update, and exposes no RAM before that command's exact sequence is published. A mismatch/indeterminate outcome conserves admissions, skips the complete prospective range and enters recovery; `FailClosed` is terminal and releases unpublished gates. Two-member groups emit one change-journal record; wider groups reset the journal generation rather than impersonating per-member transactions. See [record](../../docs/files-create-batch-namespace-20261202.md).

# meta：命名空间与事务引擎

可选 `PostCommitSyncer.BeginPostCommitSync` 只借用一次同步 Update 与随后原位置 Sync 的请求作用域；
finish、错误、多 Update、嵌套及并发消费均不生成后续可复用权限。它不是 DurableReplicatedCommitter，
不能省 native Sync/健康检查或吞其错误。Scope 仅在 base 显式实现时选择具备该能力的 wrapper，
与 CommitAdmission 的四种组合独立保留；借用 view Close 不关闭 base，不改变 bucket/卷/复制格式。

`Namespace.EntryVersion` 以实际 dentry 的完整 accepted inode image 加 Nlink 计算 SHA-256；`MutationPlan.ExpectedSource` 与 `Expected` 在同一个 `mutationMu`/`mu` 拓扑事务内比较后才提交。token 绑定实际遍历的 parent/name，所以非 canonical 硬链接也必须可比较；零目标表示名称不存在，零源永远拒绝。`MutationPlan.Ancestry` 可把 adapter 观察到的 root-to-parent 目录 dentry/token 一并纳入同一提交检查，并验证它们恰好是各最终 parent 的可达链；不完整、无关、环或与最终 parent 不连通的列表均拒绝，防止祖先移动后按旧路径名提交到新位置。exchange 必须拒绝所有条件字段。该能力不增 schema 字段、不是单调 revision，也不包含 core pending 数据或 fsync 承诺；语义与持久边界见[条件命名发布](../../docs/entry-version-cas.md)。

`WithCommitAdmission` 为单次元数据事务附加可选所有权前置条件；严格复制引擎必须在共享 Authority gate 内、编码并追加业务批次之前执行。条件被拒绝时不能生成或发布元数据批次。普通内存/eventual 引擎不自行承诺该能力，调用方依靠引擎能力标记确保 FUSE、Afero、blk 与 Native 的外部提交不会被未兑现的 fencing 放行。

RENAME 的 AVL 节点复用与普通文件最终一次属性发布均未采用：[微优化完整筛选](../../docs/metadata-rename-micro-screen-20261117.md)保留 108/24/12 样本与组件两轮，唯一确认配对 +2.58% 未达采前门且 P95 回退；主线仍原目录 delete/insert 与 rename 发布流程，UNLINK 的已采用优化另行记录。

按目录放宽 RENAME/UNLINK 准入的外部候选未采用：[真实 FUSE 筛选](../../docs/metadata-topology-admission-screen-20261117.md)中 100k UNLINK 未复现短窗收益、并发 RENAME 的 P95 变差；主线保留原串行修改及 owner 门禁。不同目录可并行的正确性证明不等于实际吞吐收益。

base-padded 的[正式 FUSE/XFS 筛选](../../docs/metadata-fuse-layout-screen-20261116.md)只测 Namespace 锁布局控制，CREATE 的局部 +4.4%–+5.2% 没有转化成 UNLINK/RENAME 的稳定收益，故不修改 `store.go`、选项、格式或确认边界；统一 inode V1/V2/V3 component 仍未进入 FUSE。原始 manifest、时间戳/alias/hard-link、普通重开和 API/fsync 限制见报告，不能从相邻 NumGC/CPU ticks 推断 Green Tea 或 GC 因果。

统一 Namespace inode 所有权的 V1/V2/V3 仅在外部树筛选，未采用；主线仍保留完整 snapshot 与有界 `directoryAttrs`。其中稳定 record/AVL 借用、公开 Snapshot 深拷贝和失败准入所有权经共同回归，retained 约少 24.7% 但并行读控制回退；V3 与独立 base-padded 控制仍混合，不能因一格恢复直接采用 padding 或归因 children false sharing。后续重试前读[完整筛选](../../docs/metadata-inode-record-screen-20261116.md)及[JSON](../../docs/metadata-inode-record-screen-20261116.json)，保留 14 格配对/CV、query NumGC 与 GC CPU 的区别、每进程布局和来源；本轮没有新 option、格式、确认边界或统一 inode FUSE 测量。

Native 异步更新队列使用 1 ms 合并窗口（原为 100 µs）；窗口只影响已接收异步回调的收集，不改变 RAM 发布、同步更新的 barrier、WAL 接收顺序或 `Sync` 确认边界。真实 fresh FUSE A/B 见[Native 合批窗口验证](../../docs/metadata-native-batch-window-validation-20261116.md)，不能据此宣称达到 XFS。

不可变 value header 的48B节点+24B header候选已做[固定组件筛选](../../docs/metadata-native-value-header-screen-20261116.md)：多回调CREATE、重复覆盖和Range耗时门失败，未采用；amd64当前仍为64B inline value节点。候选单根多8N结构字节和N对象，不能仅凭部分B/op下降重复追测或宣称GC收益。

native 的私有 allocator 推进与 frame 内 descriptor 合并候选已做[V1/V2组件及真实挂载筛选](../../docs/metadata-native-allocator-validation-20261116.md)：组件工作减少未转化为CREATE吞吐，未合入；主线仍由通用Get/Put推进水位。不可只把整个prepare末尾的最大水位写一次，每个可独立恢复frame必须包含对应水位；重复筛选前先核对该负结果。

目录属性分页使用调用方提供的有界 `[]Entry` backing 原地填充，只复制目录页所需字段，保留 symlink target 并清空 chunks/xattrs；容量不足时按原有上限扩容。该路径不改变 Namespace 读锁、游标或目录索引分歧错误边界，实测记录见[目录属性页原地填充验证](../../docs/metadata-directory-page-fill-validation-20261116.md)。

`Namespace.DirectoryEntryCount` 只在短读锁内读取当前目录项数量，作为 FUSE bridge child slice/map 的容量提示；它不是一致性快照，目录变更不等待或绑定该提示。不存在目录、类型错误或 context 取消均原样返回错误，调用方必须回退正常分页。性能及内存边界见[child 索引容量提示验证](../../docs/metadata-child-index-reserve-validation-20261115.md)。

writer独占、lazy capacity256的覆盖暂存复用候选未采用；[筛选及CPU诊断](../../docs/metadata-native-overwrite-scratch-validation-20261114.md)与[JSON](../../docs/metadata-native-overwrite-scratch-validation-20261114.json)保留四primary时间失败、hotP16分配失败和十控制通过。后验CPU只支持继续排查前台编码/准入，不能把writer调用权重下降当吞吐收益或锁等待因果。主线仍原不可变根/COW，无候选scratch、reader租约或私有资源测试；原112行门槛与后验64M API/Sync采样分开，普通关闭/fresh和资源复核保留。

`native_overwrite_test.go` 的共同公共事务回归覆盖旧 View 跨两次发布、error/panic 后继续、点 Get/输入所有权、嵌套遍历、256/257/300写与 SyncAlways 失败重放；ViewExit 不能单独证明内部 reader counter 清零。`attributes_queue_bench_test.go` 保留原八格并新增四个公共 held-View 控制，`native_overwrite_bench_test.go` 的 P1/P16 Create→Unlink 按 cycle 计 ns/B/allocs，另记2N API；完整100k seed、立即Sync、普通关闭/fresh字段校验保留。重复私有fixture的 commit基准现用公共View钉住，明确只测COW控制。[有界覆盖发布筛选](../../docs/metadata-native-overwrite-validation-20261114.md)及[JSON](../../docs/metadata-native-overwrite-validation-20261114.json)保留112行/56配对：四primary时间与−64B分配门均失败、十控制及窗口通过，候选四runtime文件未采用；旧held表示校验失败与cloneSnapshot工具修正分开，无FUSE/XFS或部署结论。

原指针队列的固定批次 collector 候选仅改 writer 暂存，每组提交后按原 collected 长度清引用，descriptor/提交边界不变；[筛选报告](../../docs/metadata-native-batch-buffer-validation-20261114.md)及[JSON](../../docs/metadata-native-batch-buffer-validation-20261114.json)保留64行/32配对。native每格少17–18.5B/op、integer allocs不变，四格时间门全失败，未采用；bbolt控制及正确性/重开通过。本步仅证据，主线Go与baseline逐字相同，无FUSE/XFS或新导出选项；逻辑2KiB暂存和does-not-escape编译记录不等于RSS或吞吐收益。

`native_queue_batch_reuse_test.go` 经真实公共队列覆盖多个同步回调先 Put 后拒绝的回滚、取消、成功前缀重试，以及300/5/257条异步组与同步尾请求，最后普通关闭、fresh 重开核对完整键值集。它检查公共调用完成和回调次数，不证明内部每个 done channel 自身 exactly-once。按值队列候选的编译逃逸记录与实测分配分开：native四格各少1 alloc/op、约65.5–67B/op，但 hotP1/hotP16/wideP1 未过时间门，仅 wideP16 通过，bbolt四控制通过；[报告](../../docs/metadata-native-value-queue-validation-20261114.md)及[JSON](../../docs/metadata-native-value-queue-validation-20261114.json)保留全部配对。主线仍是 pointer queue，未采用候选；其预计额外固定约28KiB/engine是布局代价，不是 RSS 实测，也没有产品 CLI/FUSE/XFS 收益或三种导出 option/default/runtime 变化。

`attributes_deferred_test.go` 验证 UpdateAttributes 的完整校验先于准入、延迟回调输入所有权、失败重试及只写 inode metadata 的契约。`attributes_queue_bench_test.go` 的 `BenchmarkAttributesQueueSync` 使用真实 100k 条目 Namespace、native/bbolt 默认 SyncInterval 队列、hot1024/wide100k 和 P1/P16；计时从 worker 放行到全部 join 后立即 Sync 返回，分别报告写入返回与终端 Sync，完整属性/名字/数据引用/xattr 和 fresh 重开校验在计时外。未额外强制 GC，但 Go 基准框架自身仍会 GC。

`attributes_queue_seed_test.go` 的 `TestAttributesQueuePrepareSeeds` 默认 skip；须先用 baseline test ELF、`COMPACTFS_ATTR_PREPARE_SEEDS=1` 和指向既有空目录的 `COMPACTFS_ATTR_SEED_TEMPLATE_ROOT` 制备模板。工具经公共 Save/Sync、native Compact、关闭及 fresh 全验后记录各引擎文件 SHA、卷 ID 和实际代数。普通基准必须指定同一 template root，各 invocation 仅用 `io.Copy` 把对应引擎的已关闭模板复制到独占新卷，禁止硬链接或在模板上打开引擎；核对复制 SHA/卷 ID 和模板不变，测量与 fresh 校验共两代。native/bbolt 模板不互换。编码移入回调的候选八格耗时门全部失败，运行时未采用；[队列与 Sync 筛选](../../docs/metadata-attributes-queue-validation-20261114.md)保留全部64行及配对。没有新增三种导出选项、默认值或确认边界。

`native_compare_keys_test.go` 通过公共Update/View/ForEach验证二进制键顺序、等键覆盖、functional/private路径、旧View和回调内写入的冻结隔离；期望来自独立map与bytes.Compare。单次strings.Compare插入候选虽有RAM小收益，四项耗时门失败，未采用；[筛选证据](../../docs/metadata-native-put-compare-validation-20261114.md)保留全部96行与48配对，不把静态调用点减半当吞吐或动态比较次数。

`attributes_owned_value_test.go` 用真实 Namespace 回调验证延迟所有权、重试/拒绝及 unknown/Scope 的公共 Put 复制；`native_prepare_attributes_bench_test.go` 分开测实际捕获回调的准备与完整编码/发布/准备路径，保留公共 Put、隐藏可选方法的 unknown-Tx 控制及真实公共 Put 的容量参照。100k 根与小目标 Namespace、零 seed 时间和 RAM 计时范围须明确，slice capacity 不是 RSS。紧凑编码/私有值交付候选未过时间门槛，运行时未采用；[筛选报告](../../docs/metadata-native-owned-value-validation-20261114.md)保留全部72行及拒绝决定，不将分配下降当作 FUSE 吞吐。

`BenchmarkNativeCommitEncodeCallbacks` 使用实际commitUpdates和RAM假Write，包含准备、编码/CRC与根发布，不含入队/真实磁盘/fsync/Namespace发布/FUSE。计时外核对原回调、旧/新根和实际frame长度/CRC/解码/最后键值及顺序。原帧内合并候选未过耗时门槛，主线编码仍保留全部操作；见[负结果](../../docs/metadata-native-wal-coalescing-validation-20261113.md)。勿把编码字节或分配减少当持久吞吐。

`ReadDirNames` 返回 inode/name/不可变Kind 的紧凑 RAM 页，和完整属性页共享有序AVL与名字游标；Kind必须随创建/重建/交换索引保持正确，现有Update/Modify禁止改变live inode类型。不要把可变属性写进有序节点。`directoryAfter` 使用固定栈的迭代中序遍历，`ReadDirNames` 和 `ReadDirPageSnapshot` 使用各自的直接收集路径，避免每个条目的递归帧和闭包回调；保留逐项取消检查、页容量和零项不分配语义；属性页以 AVL 节点的 inode 直接索引 snapshot，避免每项重复查询 children，且两份索引在同一 Namespace 读锁下成对发布，snapshot 缺失 inode 仍返回分歧错误。固定栈只优化已验证的AVL遍历，不改变分页游标或写入索引。测试/基准区分 Names/Full，不把 RAM API 数字写成 FUSE 吞吐，见[目录索引](../../docs/metadata-ram.md)、[遍历优化验证](../../docs/metadata-directory-index-iterative-validation-20261115.md)、[名称页直接收集验证](../../docs/metadata-directory-names-direct-validation-20261115.md)、[属性页直接收集验证](../../docs/metadata-directory-entries-direct-validation-20261115.md)及[child 查询验证](../../docs/metadata-directory-index-child-lookup-validation-20261115.md)。

属性页的热路径还使用 `directoryAttrs` 保存每个 inode 的共享有界 `*Entry`，AVL dentry 直接携带指针；该视图清空 `Chunks/Xattrs`，硬链接只共享一份副本。所有生产属性、拓扑、chunk、xattr、时间、历史和 orphan 发布/删除必须经 `publishEntryLocked`/`removeEntryLocked` 与完整 snapshot 同步更新，并持有同一 `mu`；Load/Open 重建两份结构。缺少该缓存的测试 fixture 可回退 snapshot 查询。它增加一个属性副本和每个 dentry 的指针，换取目录属性页少一次 map 查询；不要把该 RAM 优化当作持久化或一致性边界变化，端到端数据见[目录属性指针缓存验证](../../docs/metadata-directory-attr-pointer-validation-20261115.md)。

`renameEntryLocked` 在读取目标 dentry 后先识别同 inode 的原子 no-op，再创建 `WriteStamp`；该路径不得推进时间排序或 change journal。不同 inode、目标不存在、NOREPLACE 和 EXCHANGE 仍使用原事务及确认边界；见[no-op rename 验证](../../docs/metadata-rename-noop-validation-20261115.md)。

继承[根约定](../../AGENTS.md)与 [fs 指南](../AGENTS.md)，包名统一为 `meta`。

- `change.go` 提供显式 opt-in 的有界 RAM invalidation ring、incarnation/generation/sequence cursor 与原子属性/分页 snapshot；默认无 ring、无 goroutine。每个完整成功 RAM publication 只记一笔，包含后台 ReplaceChunk、truncate/打洞和完整拓扑，不能从 add/removeDentry 中间态发事件；失败/拒绝/CASfalse 不记，写者不等订阅 ACK。最多 4 inode、2 个实际 dentry，名字最多255字节，超长名字成功后以 RESET 代替保留无界字符串。Load/启停/溢出明确 RESET。此 cursor 不含 core pending size/time，不构成 quorum/持久性证明，不授权改变远端默认强一致 Gate。契约见 [metadata-changes](../../docs/metadata-changes.md)。

## 架构与开发思路

- 非空的 UpdateAttributes 请求碰到同一 inode 的相同 UTC 时刻时，等待下一次实际时钟采样，可随上下文取消。空请求和历史回放不重写时间。用 TestAttributeSameTickRefresh 在确定性时钟下核对连续同值操作、取消、重开及日志恢复。

- macOS 用 `RENAME_EXCL` 发布新目录，重建时用 `RENAME_SWAP` 交换已有目录。交换后旧库改名失败必须保留暂存路径，并向上层标注新库已发布。普通 bbolt 文件沿用原逻辑，目录操作不支持时直接报错。见[元数据维护](../../docs/metadata.md#引擎与二进制交换-api)。

- `engine.go` 定义 `Engine`、`ReadTx`、`Tx` 及可选同步/压缩接口；`memory.go` 提供内存实现。
- `bolt.go` 是 CLI 默认引擎，用 bbolt B+tree 直接保存实时键空间；`log.go` 保留为引擎契约和兼容测试实现，新卷不使用操作日志。
- `store.go` 管理 inode、目录及分块引用；bbolt 的 `NoFreelistSync` 在打开时重建空闲页，避免每次事务复制不断增长的 freelist。
- `create.go` 为 Namespace.Create/Symlink/CreateDevice/CreateSized 预编码新 inode 与父目录属性，异步回调独占不可变键和值；只写 dentry、新 inode、父 inode 和 allocator，不克隆通用 manifest 差分或读取既有 inode。`CreateSized` 只允许普通文件携带初始非零 Size，它与 inode/dentry 同一事务编码，不创建 chunk 或把未写范围变成非空洞；`CreateSizedAdmitted` 允许调用方在 mutation 串行仍持有时、RAM/名字发布前做 quota 准入，拒绝时不得提交，成功返回后才转移 reservation 所有权。allocator 仍读取并保留高水位，允许不同父目录乱序准入及回调重试；原 mutationMu/dirLock、父目录时间、RAM 发布与 queue/fsync 边界保持。create_test.go 覆盖三引擎四写形状、逐写回滚/取消、延迟回调所有权和乱序 allocator；`fs/core/create_topology_test.go` 另覆盖一次事务发布 size、配额准入失败无 dentry、pending-create 与 reconcile 串行。
- `links.go` 管理多 dentry 共享 inode：Snapshot.Dentries 必须保留完整名字表，Nlink 由目录索引派生，不写入 inode 二进制。Parent/Name 为活跃 canonical 名称；orphan 保留最后的属性位置而不再有 dentry。Lookup/ReadDirPage 返回实际目录项视图。Link 禁止目录，Unlink/RenameEntry 指定 parent/name；最后链接消失时无 owner 可直接退休；Retained 入口把 inode 与历史路径持久到 orphan bucket，ReapOrphan 才最终删除，数据/属性 Update 不得用旧句柄恢复已删名字。
- 最终无保留的普通文件 UNLINK 在一次独占 mu 内直接移除 dentry 索引和 inode，省去立即会被删除的中间 attrs/timeOrders 发布；父目录时间、返回的 removed ctime、change journal 和引擎回调保持。removeDentryIndexLocked 的调用方必须在释放 mu 前发布完整 inode 或将其删除；retained、多链接、目录仍使用原完整 hook。`unlink_bench_test.go` 的四形状 RAM 基准与[真实 FUSE 长窗对照](../../docs/metadata-unlink-publication-validation-20261117.md)区分组件和端到端收益，不改变三个导出或新增选项。
- `Unlink`/`UnlinkRetained` 通过同一 `UnlinkKind` 参数区分 Any、NonDirectory、Directory；未知值为 ErrInvalidEntry。最终解析当前 dentry 后、时间票据/非空判断/事务前检查类型，错类请求不发布名字、时间、orphan 或 change cursor；非目录删除非空目录也先返回 ErrIsDirectory。inode-only 删除固定 Any，独立 pebble/ 原型 API 不变。`unlink_test.go` 覆盖三引擎、别名/retained/reopen、错类及未知值无副作用、等待期间类型被 Exchange 替换后的最终检查。
- KindSocket / KindFIFO 表示只有路径和属性的特殊节点，Size=0 且 Chunks 为空；创建、更新、解码、快照校验和 RestoreEntry 使用同一类型约束，未知 kind（含整数截断）必须拒绝。history 也仅接受零数据、无 Patches 的特殊节点；生产 bbolt/Pebble、复制、迁移与备份保留类型，不保存内核端点或消息。独立 pebble/ 原型的能力另行界定。
- 新卷根 inode 属主为初始化进程的有效 UID/GID，mode 0755；重开/迁移不按当前进程重写既有属主。FUSE Caller、身份覆盖和掩码属于 export/fuse，元数据继续保存协议无关的 mode/UID/GID。
- `format.go` 持久化并核对卷格式标记；已有 chunk 但缺少标记时拒绝猜 chunk 大小，空卷由 core 首次打开时初始化并同步。
- `punch.go` 实现打洞相关元数据修改，不能把大文件的每次局部写退化为整份 manifest 重写。
- 热路径命名空间更新先进入容量 512 的异步队列，由单个 writer 在 1 ms 窗口内收集、每次最多 256 条并合入一个 bbolt 事务；队列接收后才发布内存索引。同步更新作为 barrier 会立即收集已排队工作，不等待计时器；更新被接收后即使调用方 context 取消也必须提交，回调要可重复执行；后续事务或 fsync 失败会毒化引擎并向调用方报错，不能静默继续写。真实 FUSE/XFS 证据见[合批窗口验证](../../docs/metadata-batch-window-validation-20261115.md)。
- 默认 `SyncInterval` 每 50 ms 建立一次 fsync 边界；显式 `Sync` 在队列尾部插入屏障，等待此前事务并执行 `db.Sync`。普通 create/unlink 成功不承诺崩溃持久，文件 fsync 和 `compactfs sync` 才建立确认边界。
- bbolt 的同步 `Update` 与 native 一样：请求入队前或等待容量时可由 context 取消拒绝，成功入队后必须等待 writer 的最终结果。writer 可在回调执行前拒绝已取消请求，回调也可返回取消并回滚；若回调在取消后仍成功提交，调用方必须取得 nil 并发布对应 RAM 状态，不能提前返回 Canceled 而使数据库与 Namespace 分歧。此等待不增加 fsync，异步 UpdateAsync 的接收与 Sync 边界保持。`bolt_cancel_test.go` 覆盖强制取消后提交/回滚的完整 RAM/持久镜像和满队列拒绝。
- 后台提交使用预期引用比较后替换，避免旧任务覆盖新写入；增删 chunk 与 inode 状态同一事务提交。
- UpdateFileChunk 供有/无 raw 写回共用，按已接受的 Count 截断，单引用与 size/mtime 同事务；保留最新 canonical 名字、权限及 Nlink，不为单块发布复制或遍历整个 manifest。ReplaceChunk 仍是只改预期引用的 CAS，不能拿不带比较的更新替代后台 staged 上传发布。
- attributes.go 的 UpdateAttributes 只接受 Mode/UID/GID/AccessTime/ModTime，只编码并更新一条 inode metadata，不读写 chunk 或 dentry 键；返回独立属性值（Chunks=nil）。预编码内容归异步回调所有，接受前失败不发布 RAM；size、kind、canonical 名称与 Nlink 保留最新状态，不给回调共享可变 manifest。
- bbolt 分组 writer 在单个事务内缓存 `state/next_inode` 高水位并在事务尾部最多写一次；通用 `Tx` 和非 bbolt 引擎继续执行原始 Get/Put。缓存必须保留 malformed/缺失状态、读己写、失败事务回滚和乱序 create 的最大值语义，不能改变队列、Barrier 或 Sync 确认边界。
- UpdateFileChunk、ReplaceChunk、UpdateAttributes、Update、Modify，以及 Link/Unlink/Rename/Exchange、ReapOrphan、RestoreEntry、ClearChunks 跨引擎接收仅持 mutationMu，不在队列反压或同步事务期间持 RAM 索引 mu；RestoreEntry 的 RestoreOrigin Barrier/View 同样释放 mu。acceptPreparedLocked 仅供同时独占 mutationMu/mu 的已准备修改使用，返回前重获 mu；期间不得修改任何已发布的 map 或 chunk slice。读者可见完整旧状态，成功接受后才短暂持 mu 一起发布名字、父链、Nlink、orphan、分配器及时间顺序。所有 Namespace 修改入口遵守 mutationMu → mu，已发布 chunk slice 只在 mu 独占时修改；不能把排队成功改成持久化承诺，也不能跳过修改串行性或 CAS。Modify callback 只操作独立 Entry，返回后不得保留引用；callback/校验/引擎接收失败均不发布 RAM，拓扑仍保留最新 canonical 名称与 Nlink。
- `RenameReplace` 在同一事务移动 canonical 名称，RenameEntry 按指定源名字替换；只在目标最后链接消失时返回 inode 供 core 退休。`rename_flags.go` 提供 RenameEntryFlags：NoReplace 对任何已有目标（包括同路径/同 inode 别名）返回 ErrExists；Exchange 以单条拓扑事务交换两个已存在的 dentry，允许不同类型和非空目录，预演两个目录的新 parent 防止双向成环。交换不删除 inode/chunks、不建立 orphan，别名与 Nlink 保留；普通替换的同 inode 两个名字仍不变。无替换的 canonical Rename 保留目标存在时报错。
- Open(Options) 提供本地 bbolt/Pebble/native 引擎，auto 识别文件/目录格式；默认新库 bbolt。pebble.go 的原生 bucket 引擎实现 Engine/Syncer/RangeReadTx/Snapshotter，和原有 Namespace 共用 schema v8。当前 Namespace 仍加载 RAM 索引，不能套用独立原型的低内存指标。`OpenReadOnly` 是显式诊断入口：路径缺失、外来目录、未知引擎或不完整 native 崩溃尾都拒绝；不创建目录/header/LOCK、不截断尾帧，`Update` 固定返回 `ErrReadOnly`。bbolt 使用原生只读模式；Pebble 先 `Peek` 验证现有 manifest，再以只读 FS 包装抑制其 `LOCK` 创建/截断；native 只读重放不取 owner lock。该函数只保证自身不修改文件，调用方仍须以外部 writer lock/停写保证快照稳定。
- 不改成 JSON 快照存储；新引擎先满足事务契约，再由 cmd 和 fs/option 选择，日志格式变化明确记录。

- `backup.go` 调度版本化 backend 快照及保留；`maintenance.go` 校验、重写快照引用与离线 compact/rebuild。远端快照必须无 staged 依赖；恢复校验 SHA-256、卷 ID、页面、命名空间和 backend 对象，保留旧库后原子替换。

- 当前 metadata schema v8 的 chunk ref 保留 manifest 二进制字符串，Ref 保持可比较以支持 CAS；不读取旧 schema。快照与 rebuild 展开 CDC 叶子后检查 backend 对象，不能查询并不存在的顶层对象。

验证：`CGO_ENABLED=0 GOWORK=off go test ./fs/meta ./fs/core ./fs/quota ./export/blk`；关注不完整 batch、崩溃恢复、并发 Modify/ReplaceChunk、compact 与大文件局部更新。

- OpenNamespace 只 Load 一次；LookupAttr 是不复制 manifest 的路径查询，Lookup/Get 继续返回独立的完整引用副本。性能变更须覆盖大 manifest 和并发首写，不能误把属性快照用于数据读取。

- schema v8 的 dentries 用 parent inode + name 排序，inode/dentry 在同一事务更新，加载时校验完整性；旧卷明确拒绝。directory_index.go 在 Namespace 内维护每目录 AVL，add/remove dentry 原子更新、Open/Load 重建。ReadDirPageSnapshot 仅持短 mu.RLock，按名字 seek 返回当前 RAM 属性与 cursor，不跨 mutationMu/Barrier/Engine.View，不复制 Chunks/Xattrs；分页可见性与 Lookup 相同，显式 Sync 仍排空和持久化。非空页仅分配有限结果 slice，句柄不保留全目录快照。原始持久索引与 Range API 仍供恢复/维护使用；见 docs/metadata-ram.md。

- pebble/ 是独立 inode/dentry 原型，只有 Pebble 按需查询与 block cache，不加载全量索引；默认同步 WAL，NoSync 显式选择。尚未接入当前 Namespace 的 chunk/backup/quota 契约和三种导出，不能在 CLI 中冒充可用替换。实测与限制见 docs/metadata-pebble.md。

- transfer.go 将所有 bucket（包含扩展键）转换成公共二进制 bbolt 镜像，和现有备份标准化共用。Export/Import/Migrate 保留卷 ID、format、稳定 inode 及 chunk；拒绝未落 backend 的裸 staged 引用。导入先在目标盘临时库完整校验、同步，再 NOREPLACE 发布；Linux rebuild 用 EXCHANGE 保留旧库。调用方排除活动 writer，迁移源与目标不得相同或嵌套，失败不能发布半库。

- ValidateTransferPaths 解析已有 symlink 父路径，CLI 在取得两个维护锁前拒绝相同/嵌套路径；Import/Migrate 不覆盖目标。engine 选择与原型路径严格区分。

- engine_crash_linux_test.go 单独验证生产 bbolt/Pebble：Sync 后 SIGKILL，重开核对 format、稳定 inode、chunk 引用和 rename/unlink；默认千项，COMPACTFS_META_CRASH_FILES 可扩到百万。不能套用独立原型的测试当作生产已验证。auto 遇到无 Pebble manifest 的非空目录直接拒绝，不先在其中创建 Pebble 文件。

- 引擎打开及迁移统一 Clean 路径，目录末尾斜杠不能改变所有权锁或导入发布位置。Peek 只读识别现有 Pebble manifest，再由 bucket header 排除其他数据库格式；不要假定 Pebble v2 仍使用 CURRENT 文件。

- format bucket 的 backend_identity 扩展键独立固定对象阵列布局；交换、备份和恢复必须保留。既有 chunk 未绑定阵列时拒绝直接改为阵列，不能猜测数据已迁移。

- history.go 保存操作前的完整 inode/chunk 版本和有界保留索引；禁止 staged 引用，RecordHistory 同步后才允许破坏旧状态。历史不装入 Namespace RAM 索引；备份、迁移、恢复和未来 GC 必须遍历历史引用。历史路径镜像不编码活跃 Nlink 或整组链接关系；RestoreEntry 使用新 inode 原子替换所选 dentry，其他别名继续引用原 inode，只返回失去最后链接的 displaced inode，调用方负责停止导出和配额/缓存退休。

- ReconcileNamespaces仅接受可信Auth目录，允许展示名变化但不得遗漏已持久化的稳定ID；静态配置继续EnsureNamespaces固定名称和ID。在线只同步已初始化scope，不能把尚无format/core的账号提前写进备份catalog。

- RestoreEntry 同一事务保存 flattened restore origin；blk 等不可变 inode 扩展可据此验证原始几何，但不能将 provenance 当成活动 I/O 重定向。

- Bolt.Sync 在 pending=0 时直接同步文件，避免空 B+tree 事务和 batch 窗口；仍检查 sticky write failure。并发到来的新更新不能被错误算成已经确认，已有更新由 pending/队列屏障覆盖。

- ListHistory 除条数外限制每页 8 MiB 编码记录（超大单条独占一页，最大 64 MiB）；大 manifest 不能让 limit=4096 一次放大为巨量堆内存。少于 limit 不表示结束，以空页为 EOF。

- 历史二进制 CPFSHV07 可用 Patches 在不可变 base manifest 上回放打包对象的范围；属性描述最终保存状态。validate/backup/迁移/GC 必须同时包含 base 和 delta 引用。RecordHistoryJournal 将版本与单个最近 epoch 标记同事务提交，重复消费不产生副本；普通 RecordHistory 仍强制 Sync，不改变前台写语义。

- BeginHistoryJournal 在 active 键绑定原缓存 epoch，创建 inode 与绑定均提交后才允许首条日志，local/backend fsync 再同步两者（普通 journal Write 不承诺掉电持久）；RecordHistoryJournal 同一事务清 active 并记最近 committed epoch。Inspect/裸迁移拒绝 active 镜像，必须经 core checkpoint 标准化；不能导出缺本地日志的伪独立备份。

- bbolt 对同步 Update/Barrier 立即提交已有 batch，不等待合并定时器；异步请求使用 1 ms 合并窗口，遇同步请求即结束收集。RecordHistory 对每个 inode 只执行一次保留索引扫描，组内重复写不重复扫描；事务原子性与 Sync 保持。

- 历史校验分开遍历 base/patch，直接 ValidateHash，普通叶子不创建 LeafRefs/后端路径；CDC 仍完整展开校验。编码预留有界容量，解码直接读取 entry 二进制片段，不做 bytes→string→bytes。编码遵守当前 CPFSHV07 字节布局与校验范围；BenchmarkHistoryRecord 的吞吐是序列化字节，不能当成文件数据速度。

- HistoryQuery.Recursive 使用 history_subtrees 的 ancestor SHA256 + ID 索引，逐祖先索引同条记录，根查询复用主表。分页保持 ID 升序与 8 MiB 页边界；追加/删除/保留原子更新，WalkHistory 校验缺失/多余索引。history_state.tree_index=1 标记开发格式，旧非空历史库缺标记时拒绝新增和递归查询，不做升级兼容，不允许静默遗漏旧条目。

- `replication.go` 提供 PrepareReplication / ApplyReplication 和 ReadReplicatedSequence：确定 bucket edits 与 native replay marker 同事务，Apply 后同步；`ApplyReplication` 在一次 native Update 内读取 marker、判断序号并提交新 edits，避免正常新序列先 View 再 Update；已应用或更旧 seq 的幂等重放不重写数据，但仍执行同一原生 Sync，避免先前 Sync 失败被重试误报为 durable。`DurableReplicatedCommitter` 只证明该成功 Update 与 marker 已同步，不证明可省略后续独立 Sync/Barrier 的健康、队列、领导权、取消或新发 I/O 错误检查；调用方必须保留相关边界。marker 是本域最后一次全局 seq，允许其他域/abort 消耗序号。调用方负责有序提交/Apply，本包不导入 cluster、authority 或 Raft；序号错误由本层定义。具体 Engine 复制适配和 base 所有权在 fs/replica，不保留旧 ReplicatedEngine API。
- eventual.go 提供显式 eventual 模式使用的 MutationEvent、XXH3 完整性摘要、持久 outbox 追加/读取、每个副本独立 ACK 游标和幂等有序 ApplyMutationEvent。PutMutationEvent 可在调用方同一 Engine 事务中与命名空间修改一起提交；outbox 不把一次副本 ACK 解释为全局删除，维护任务另行负责回收。Read 优先使用 RangeReadTx 从 domain+sequence 后定位，未实现 Range 的自定义引擎保留 ForEach 回退；页耗尽但未达持久 Head 时必须报缺口，不能当空闲。返回 payload 归调用方所有。它不改变现有 strict/Raft ApplyReplication，也不把内存 ChangeJournal 当作复制日志。

- Scope 在同一个 Engine 的 bucket 名前加版本化、长度分隔的 NamespaceID；默认空 ID 保持原布局。view 只借用 base，Close 不关闭共享库，不暴露 AsyncUpdater/Snapshotter，所有更新仍经过原 base（集群组装使用 replica.Engine）。若 base 自己实现 AsyncUpdater，Scope 即使能转发 DurableReplicatedCommitter 也必须返回 false，因为 view 隐藏 async surface 后没有任何上层可见证据证明某个 Update 等待了原生 Sync；该保守门禁有独立测试。Sync、Barrier、分页 Range 保留原边界；由于 Scope 为兼容性始终暴露 Sync，需要判定“原生持久同步可达”的调用方必须使用 HasDurableSync 穿透 Scope，而不能只做 Syncer 类型断言。空间名称/ID 纯规则直接复用 fs/namespace，EnsureNamespaces 将空名/root 规范为默认空 ID，通过同一事务追加持久 catalog；名称/ID 不可重绑定，遗漏配置保留旧空间，组装方必须完整打开或明确拒绝。
- OpenNamespace 拒绝将包含多个 catalog 空间的原始引擎直接作为单卷打开，必须 Scope（默认空间也显式 Scope）。InspectBoltNamespace 校验指定空间及全部物理 scope 与 catalog 的覆盖；InspectBoltFile、旧单卷迁移/备份/引用重写拒绝多空间镜像，防止只校验默认空间却发布整个共享库。多空间协调备份由 backup 逐空间验证，最终只拍一个共享 namespace DB。
- namespace_transfer.go的ExportNamespaceImage将不可变/离线共享DB的选中scope转为独立逻辑bbolt镜像，不带全局catalog/replication marker或其他空间，保留历史与未知扩展bucket。NamespaceReplacementMutations只生成目标scope的确定复制操作，逐条和总payload有界；只用于新代数、尚inactive且未发布目录的离线WAL追加，不能直接改活动共享DB。backup-protections-v1是运营根，恢复合并current与selected保护，冲突key不同字节拒绝；文件数据和history按备份回退，其他空间完全不变。

- schema v8 每条 inode 保存独立 AccessTime/ModTime/ChangeTime；presence + 有符号 Unix 秒 + 纳秒保留零值、epoch、负秒及 UnixNano 范围外年份，解码拒绝无效presence/纳秒/截断。根和创建节点初始化三时间；命名操作与父目录 mtime/ctime、源及幸存目标 ctime 在同事务更新，失败/noop不发布；RestoreEntry保留原atime/mtime并刷新ctime。历史CPFSHV07、复制batch v6同步拒绝旧编码；卷format版本不变。
- times.go 的 WriteStamp 为前台数据修改发本 Namespace 内票据，发票本身不更新inode。mtime/ctime各自记录已接受order，延迟chunk只更新较新字段，防chmod/link/utimens被旧任务回滚；这些order不编码，只有成功接受后发布，最终inode退休删除。AttrWithWrite在一次短读锁下合并size/时间且Chunks=nil、无manifest复制；恢复按journal扫描顺序ReplayWriteStamp保留精确历史时间。显式空AttributeUpdate与PreserveTimes的clean flush不动时间；ReplaceChunk仅换ref不改时间。

- WriteStamp绑定Namespace指针与Load代数；Load先由调用方停止导出/任务，再替换RAM索引并推进代数。旧代数/其他Namespace的票据在属性合并和chunk发布返回ErrStaleWriteStamp，不能在重建后重放旧任务；journal恢复重新分配本代顺序并保留已记录时间。

- `orphan.go` 的 Retained 拓扑事务在移除最后 dentry 同时保留 inode/chunks 和最后绝对历史路径；Nlink=0 从索引派生。ReapOrphan 只删目标 inode/chunks/marker，不碰旧名字，禁止误删复用名字。普通 canonical Unlink/Rename、Link 及在 orphan 目录创建名字均拒绝无名 inode。Snapshot.Validate/Save/Load、原生快照、Export/Import、备份与引用扫描保留 marker 和所有 chunks；孤儿 inode 的 Path 不再跟随可已删除或复用的旧 parent。owner 生命周期由 core/适配器管理，不在 meta 模拟 FD。

- schema v8 增加 KindSymlink=5 和内联 SymlinkTarget；名称后编码 target 原始字节串，mode 固定0777、size等于target字节数（1..4095，不含NUL）、无chunk/patch，其他类型target必须为空。Symlink原子创建完整节点，Readlink不跟随目标；Update/Modify不能改target。持久化、快照、历史CPFSHV07、复制batch v6、备份和跨引擎迁移必须精确保留非UTF8目标和三时间；拒绝schema3/4，不实现旧卷双读。

- schema v8 增加KindCharDevice=6/KindBlockDevice=7和target后rdev uvarint；值限制uint32，未知类型和溢出拒绝。CreateDevice同事务发布设备号/dentry/父时间，Rdev随后不可修改；设备size=0、无chunk/patch，其他kind的Rdev必须0。历史CPFSHV07、复制batch6及备份/迁移保留设备号；旧schema5显式拒绝。

- topology_progress_test.go 使用两种原生事务引擎的门控提交/回滚/取消及真实 Bolt 512 满队列，核对等待时完整旧态、修改门禁、失败不发布和成功后重开；topology_bench_test.go 仅测 MemoryEngine 的一个写者与并行 LookupAttr 争用，同时记录读者/写者计数，不当作磁盘或 FUSE 吞吐。ClearChunks 仍同步完成 Engine.Update 后才归还 retired refs，不能为减少等待改成异步接收。

- `xattr.go` 将每个扩展属性保存为独立 `xattrs` bucket 的 `BE64(inode) + 原始name字节` 键，value为原始字节；schema v8/history CPFSHV07/replication batch6明确拒绝旧schema6/history05/batch4，volume/codec版本不变。name允许斜杠和非UTF8，必须为1..255字节且无NUL；meta不处理POSIX namespace权限，user/trusted/security准入由core/export完成，system.posix_acl_*不因能存opaque数据而变成已支持ACL。
- 单值最大65536字节；每inode最多4096项且value总量最多1MiB（不把64KiB误作整inode配额），超容量为ENOSPC。名字另受项数和255字节限制；ListXattr返回按原始字节排序的NUL列表，响应超过65536字节返回E2BIG，即使存储未满。Set flags仅0/CREATE=1/REPLACE=2；缺属性ENODATA、重复CREATE EEXIST，空value与缺失不同。
- Namespace发布的Xattrs map及其value不可变。Set/Remove仅浅拷贝map项并复制新value，单key与ctime同事务，不碰chunk/dentry，不在engine等待期间持RAM mu；成功推进change order并发一个属性invalidation，失败/preflight不发布、不变时间。GetXattr返回独立value；完整Get/Lookup/List/Snapshot/history深拷贝Xattrs，Entry.Xattrs标记json:"-"避免非UTF8 map键被通用JSON损坏。LookupAttr/GetChunk/AttrWithWrite/分页、Link与属性snapshot返回Xattrs=nil，stat/目录热路径不遍历或复制属性blob。
- encodeEntryMetadata明确不含Xattrs，普通chunk/权限/拓扑更新保留独立bucket及当前immutable map，不重复编码全部属性；Update/Modify不能用旧句柄或callback恢复旧Xattrs。显式RestoreAttributes才在一笔事务替换mode/uid/gid/atime/mtime与整组Xattrs、刷新ctime并保留数据和拓扑。RestoreEntry新inode复制完整历史属性；Save完整重建属性bucket；最终unlink/替换/Reap按inode删除属性，保留orphan和其他硬链接时保留属性。原生快照、跨引擎迁移、scope替换与确定复制必须保留全部键；Load拒绝未知inode、损坏key、重复/超限属性，不能发布部分RAM状态。
- xattr_test.go覆盖两引擎1000个小属性加64KiB值、非UTF8/斜杠/空value、别名与orphan重开、独立返回所有权、flags/容量/list边界、旧Update/Modify保护、延迟chunk时间顺序、显式恢复、失败回滚/取消时读进展与invalidation、只写单值+有界inode以及history/schema/复制/迁移/备份。纯RAM的65536个虚拟ref只核对元数据操作形状，不是FUSE或磁盘吞吐。

- GetDataEntry供无staging首写取得独立manifest，主动省略Xattrs而不先深拷贝再丢弃；Get继续为历史/恢复/外部版本返回完整独立镜像。返回的chunk slice由调用方拥有，不能从数据镜像恢复或替换属性map。

- `native*.go` 实现独立版本的纯 Go 元数据引擎：AVL bucket 索引、checksummed 原子事务 WAL、目录内稳定进程锁、默认 50ms 后台同步和显式检查点。native_queue.go 的 AsyncUpdater 用 512 有界队列、100µs/256 回调合并，Update 等待提交；Barrier 追平不 fsync，Sync 追平再 fsync。async 准入后不取消，sync 入队后等 done，追加前可拒绝取消、追加开始后不返回可重试取消；Close/Compact 封闭准入并排空，读锁不跨存储 I/O。追加/同步错误 poison；只有物理不完整末尾可截断，完整损坏拒绝。Compact 阻塞 writer 但不跨 I/O 持 RAM 锁；无自动检查点，原始 KV 与 Namespace 双份 RAM 不受 Pebble cache 限额约束。Snapshot 冷路径仍经通用 bbolt 镜像，Scope/复制/扩展 bucket 沿原契约。设计及边界见 docs/metadata-native.md；engine_compare_bench_test.go 的默认 SyncInterval、终端 Sync 与逐操作 API 耗时分开，不当成 FUSE/XFS 速度。

- native Range 的 key/value 是仅限当前 callback 的借用缓冲，每个 Range/nested 调用各自持有；迭代捕获冻结 root，callback 写入只改新代数的私有路径，Get 保留独立返回。nativeKey Builder 一次分配，验证编码键不复制，格式字节与确认边界不变。native_queue_test.go 覆盖真实满队列、同步/异步取消、错误与关闭排空；native_range_test.go 覆盖变长/空值/原始字节、嵌套与所有权。

- native 私有 AVL 节点复用只限尚未发布的 prepare attempt 或整次启动回放，各自独立持有 owner；height 的 uint64 低8位为高度、高56位为进程唯一 owner 代数，不编码入 WAL。全局 CAS 配号饱和后走 functional COW，不能重用旧代数或把 tag0 当私有节点。同一 attempt 的 Tx 连续保留 owner，成功回调的最终状态（包括只读遍历 freeze）必须保留；失败整次重做。prepare attempt 的前4次修改用 functional COW，第5次启用私有代数；writeTx 显式覆盖 Range/ForEach/Buckets 并先丢弃代数/重置计数来冻结，旋转 pivot/删除路径全部先取得私有所有权。prepared frame 仅持独立 ops/value，最后完整提交才发布唯一 finalRoot（允许 nil）。native_ownership*_test.go 覆盖旧快照、跨回调冻结、随机旋转/删除、回滚/取消/分帧和耗尽；微基准精确区分256个单Put回调与单事务多键，不当作 FUSE/磁盘速度。64B节点仅指amd64，32位布局可能增大。

- nativeReplay 在尚未发布的构树期为整次回放持有一个局部 nativeTreeOwner，覆盖同一循环内验证完整的检查点与 WAL 帧，不按帧冻结；没有外部读者/回调，Open 直到回放与 file/dir Sync 成功后才构造引擎。CRC/完整解码/连续序号/检查点边界和 torn-tail 截断规则不变，key/value 仍独立拥有；后续准备取新的进程唯一代数，耗尽回退原 functional COW。native_replay_owner_test.go 覆盖多帧、迟发坏记录/不完整尾、重开后 View+Update 旧根和局部耗尽 owner；BenchmarkNativeReplay 只测暖日志读取/校验/解码/构树，不含 Namespace、fsync 或 FUSE，不据此宣称 API 吞吐收益。

- `native_block_fsync_linux_test.go` 是 opt-in 的真实块层集成测试：外部 `verify-native-block-fsync.py` 在私有 mount namespace 中拥有唯一 loop/dm-flakey/ext4 资源，包内测试复用 `NativeEngine.syncDirectory` seam 精确停在 checkpoint rename 后。`error_writes` 只证明真实目录 fsync EIO、poison 和冷重开；`drop_writes` 的 SIGKILL + loop/dm/ext4 重建只证明调用成功的写 payload 未持久，不证明 fsync 失败、目录项删除、掉电、torn write 或缓存重排。普通测试无环境变量时 skip，不创建宿主资源。

- `native_context_test.go` 在单次 prepare 内覆盖 sync→async→async空→sync→async 的独立 Value、Deadline/Done/Err 与标准 Cause 屏蔽；真实 commit 同步拒绝后整次重试及取消父下嵌套 Range 仍保持原冻结和独立 frame。仅在 callback 生命周期内观察 context，不以指针身份或候选复用布局作为契约。

- native prepare 每 attempt 复用一个 callback-scoped Tx 和延迟增长的 ops 暂存；每回调重置 ctx/root/bytes/opslen，owner 含 freeze 状态连续保留。先 append 描述符到独立 batch backing，下一回调前再 clear 暂存引用；仅保留 cap<=64，超限置 nil，不清 immutable value、不跨 attempt/engine 建池。失败重试丢弃整个准备状态；native_prepare_test.go 覆盖上下文/空回调、变长和大组后的小组、晚编码帧前缀完整性。BenchmarkNativePrepareCallbacks 的1/4/16/256单Put/三op空文件unlink和单回调sync控制只测内存准备与分配，fixture与全键验证不计时，不含队列/WAL/fsync/FUSE。

- `BenchmarkNativePrepareCreateCallbacks` 捕获实际 Create 的3Put/4Put回调，保留allocator读取/高水位分支，分别测1/2/4/16回调及同步、随机、空回调、Range冻结控制；编码/fixture与完整旧根、结果和frame操作检查在计时外。`native_prepare_early_test.go` 覆盖小批次嵌套迭代/跨回调显式冻结及失败整次重做。提前启用多回调owner的候选虽通过RAM筛选，真实CREATE P16仅+0.80%、UNLINK P16一对−6.91%，未采用；当前仍保留前四次functional COW，见[实测](../../docs/metadata-native-early-owner-validation-20261113.md)。

- eventual_home.go 的 HomeWriter 在启动时持久绑定 domain/incarnation/epoch，Mutate 同事务记录 edits、sequence、outbox，并完成本地 Sync 才返回 durable；不等待任何远端 ACK。底层 Engine 必须由组装方独占，进程 owner registry 不是跨机 fencing；Close 只释放 writer。Sync 失败保留不确定 Event 并阻止后续 mutation。默认 outbox 256 MiB 反压，Prune 必须传完整副本集合，落后回收水位明确要求 snapshot；eventual replica cursor 与 strict global sequence 隔离，重复 Apply 也须 Sync。细节见[最终一致模式](../../docs/distributed-consistency.md)。
- `InitMutationReplica` 在 seq0 持久绑定目标 Home；不同代数即使尚无事件也拒绝。新 Home/replica 不覆盖已有无流标记的 Namespace，需显式快照引导。`ReadMutationPosition` 不隐式 Sync、不表示 RAM 已发布。单事件 payload 上限32MiB，为64MiB RPC封装留空间；读取页仍至多64MiB。
- 首次 eventual 绑定在同一事务内检查默认空间与 catalog 的全部命名 scope，不能只看默认 state/version；Scope 与基线检查使用同一私有 prefix 工厂。只有 catalog 尚无已初始化 Namespace 时，才能从第一条初始化事件完整复制基线。
- `eventual_snapshot.go`/`eventual_snapshot_validate.go` 提供同代数、整个 namespace DB 的离线二进制快照捕获和新目标安装。源 Sync 到捕获结束须独占写者，marker/sequence/KV 在同一 View；全部 catalog/scope/format/history/ref 验证，业务扩展保留、复制账本剥离。默认 1GiB/1m records/4096 buckets，单 record 遵守 native 上限，不复用32MiB事件限制；XXH3是完整性而非认证。目标私有 stage 写入 cursor+receipt、Sync/Close/重开验证后 NOREPLACE 发布，目录同步失败必须保留 Published=true/Durable=false 的目标。reader/writer 借用不关闭，不覆盖原路径；receipt 只读不隐式Sync。此原语不包含 placement/Auth/Data，本层不自动推进源 ACK、不切主；在线重建由 fs/replica 协议与 cmd/server 生命周期组装；详见[一致性与恢复边界](../../docs/distributed-consistency.md)。
- `namespace_install.go` 从完整 canonical bbolt interchange 安装 fresh native/bbolt/Pebble namespace：有界流和可选精确 Bytes/SHA-256、完整 catalog/scope/marker/format/VolumeID/history/ref 校验、私有 stage、Sync/Close/重开验证、Linux NOREPLACE 发布。canonical 流只含 active HWM，多出的整页显式拒绝；`MaxManifestSlots` 在 `EngineStore.Load` 前按 namespace 累计稀疏 manifest 槽位，拒绝巨量 index 分配和 `Hash==""` 的非零 `chunk.Ref`。`bolt_precheck.go` 在 mmap 前纯 Go 验证 meta/freelist/HWM、page span、reachable tree、bucket/inline 元素，避免损坏镜像令 `tx.Check` SIGBUS。仅接受既有非 symlink 父目录和目标不存在，已有目标优先返回 `os.ErrExist`，要求调用方持 metadata 所有权锁；返回 Published/Durable，发布后错误不得删除可见目标。read及`tx.Check`不可强制中断，reader 必须响应 context。它不注册 participant 或启动 Raft；外层必须绑定 CPFSAUS1 域长度/摘要并处理恢复意图。
`CheckNamespaceSnapshot` 复用 canonical/marker/format/VolumeID/record 校验，只消费有界流且不创建或发布目标，供启动恢复在已有目标时先验证候选镜像。
- `Namespace.ViewPublished` 仅供握手等冷路径在 mutationMu 排他门禁内采样引擎游标与已发布 RAM；不在普通读取增加锁，也不替 callback 保证持久或健康。callback 可读 RAM 和 Engine，禁止修改 Namespace 或递归进入发布门禁；取消后不得执行采样。

- `eventual_snapshot_ack.go` 保存每 peer 精确快照 offer；IssueSnapshot 持久授权但不推进 ACK，PendingSnapshot 在采样后 Sync 才返回，AckSnapshot 只接受同一已签发 Info，并将 ACK 与 confirmed 同事务持久化。confirmed 保留供丢回复/源 Sync 失败重试；相同镜像可再次签发以重建同序列丢盘副本，sequence/status 本身不授权跳过事件。offer 属保留控制桶，禁止业务 mutation 或快照携入。

- DataVolume 引用使用 schema8/history07/replication batch6；每个叶子在原 manifest 字段后编码可选 DataVolumeID/EncodedHash，两者同空或同为规范 XXH3-128 字符串，Ref仍可比较。CDC-v2 内联保存每个叶子的定位，父引用不能带定位；不将物理NodeID、地址或路由代数写进内容身份。实时chunk bucket、完整Entry、history base/patch、复制及快照都须保留字段。旧schema7/history06/batch5显式拒绝，不做迁移；通用引擎WAL帧版本不变。
2026-12-02 `ModificationPreparer.PrepareBatch` captures 1..8 distinct existing inodes under one namespace mutation reservation and encodes one native namespace command. `PreparedModificationBatch` binds one exact Authority sequence, publishes all K images only for that sequence, defers `mutationMu`/`mu` release on panic, and enters sticky recovery on sequence mismatch or panic. Duplicate inodes, change/admission failures and cancellation release the reservation; no bucket or volume format changes. See [record](../../../docs/files-wholefile-close-batch-20261202.md).
2026-12-09 Multi-parent prepared create: `PrepareSizedBatchMultiParent` accepts up to eight files spread across multiple directories, locks the distinct directory stripes in canonical order, validates and reserves every per-parent name under one `Namespace.mu` critical section, allocates one contiguous inode range in input order and encodes all distinct parent updates into one replication payload. `PreparedCreateBatch` releases names per parent on Publish/Abort/Abandon; the change journal records every distinct parent inode. Two-parent tests cover one payload, exact-sequence publish/reopen, duplicate-in-one-parent rejection and same-name-in-different-parents. No volume or wire format change. See [record](../../docs/core-multi-parent-create-batch-20261209.md).

- `Namespace.ExcludeLiveChunkHashes` 在命名空间锁内排除仍由完整 inode 图引用的固定块。该接口不涉及 I/O、历史和外部快照，也不提供独立删除许可。保留根与同步规则见[独占本地回收](../../docs/private-local-reclaim.md)。
