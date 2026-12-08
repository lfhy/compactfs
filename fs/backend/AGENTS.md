2026-12-08 新增 RAID/EC 在线后台重建状态机：`Array.RunRebuild`/`ReadRebuildStatus` 使用外部 `StateDirectory` 中的 `compactfs-array-rebuild-state` v1 sidecar（idle/rebuilding/complete/failed、游标、总数/已处理/重写数/最后错误），每 key 原子 fsync 进度，取消/重启从游标续跑，失败停在最后成功游标；`Restart` 才重扫已完成状态。key 并集来自任一可达成员的 `objects/` 记录，每个对象仍走原 `Repair`（owner marker/mutation lock/校验和/逐成员分片）；raid0 缺成员直接拒绝。卷格式、superblock、CPFSAO01、part key 和写确认边界未变：选中空成员的写入仍 fail closed，首个 Repair 初始化 superblock 后同组新写入恢复，独立条纹全程可写。新增 `compactfs array rebuild -c ... --state-dir ... [--status|--restart|--json]`，不打开 metadata、不取 metadata writer lock，state dir 与成员目录重叠在打开 backend 前拒绝。backend 七布局替换/续跑/外来状态/raid0/坏片/窗口写测试与 cmd/array 真实 raid5 卷测试 PASS；`cmd/array` 真实子进程在已 fsync 游标处 `SIGKILL` 后，下一次运行在该对象 owner marker 上 fail closed（不偷锁、无 TTL），经 `lock inspect/remove --fingerprint` 条件清理后从游标恢复 162/162、重做窗口 `total - killed.processed`、读回一致（1.88s，`-count=3` 5.58s）。物理热插拔、部分分片回滚、降级写、跨机/掉电 OPEN。见 [`docs/array-background-rebuild-20261208.md`](../../docs/array-background-rebuild-20261208.md)。

2026-12-08 写路径优化：`Local.ImportFile` 在 `source.Sync()` 前先比较源 inode 与目标对象目录的 `Stat_t.Dev`；设备不同则直接 `ErrNotSupported`，由既有流式 `PutImmutable` 在目标目录内完成唯一一次持久化，不再同步注定被复制走的 staging 文件、也不再做注定 `EXDEV` 的 link 尝试。同设备或元数据未知保持 `source.Sync()→条件硬链接→SyncDir` 原顺序，非 Linux 路径不变。disk4 4 KiB/3 副本 strace 计数 878→751（每写 20.5→17.5 次 fsync，staging fsync 126→0）；同窗口 matched A/B 中位 4.229→3.704 ms/op（-12.4%）。未关闭任何 Sync，RF3/quorum/确认边界不变；仅同宿主磁盘证据。见 [`docs/writepath-cross-device-import-sync-20261208.md`](../../docs/writepath-cross-device-import-sync-20261208.md)。

2026-12-08 新增真实设备 IO 错误门禁 `TestArrayMemberDeviceIOErrorFailsClosedAndRecovers`（Linux、opt-in `CPFS_ARRAY_DM_ROOT`、需 root）：一个成员位于 dm-error 背后的挂载 ext4（挂起时把 `linear` 换 `error`），内核只对该成员返回 EIO/EROFS；覆盖 raid1/5/6/10/50/60/ec，写入在成员首次写侧访问（mutation lock 临时文件或 part 目录创建）返回 `ErrArrayUnavailable` 且无成员发布 record，旧对象降级读、不选中条带继续写；卸载→恢复 linear→`e2fsck -f -y`→重挂→`Repair`→同写成功→逐成员分片→重开读回。7/7 PASS 2.15s，disk4 隔离根，无 mount/loop/dm 残留。仅同宿主真实块设备证据，不是热插拔/torn write/后台 rebuild/降级写/部分分片已上传后的回滚/跨机/掉电。见 [`docs/array-member-device-ioerror-20261208.md`](../../docs/array-member-device-ioerror-20261208.md)。

2026-12-08 修复成员被清空后无法重建的可用性缺陷：`Local` 的 `directories` 缓存只表示祖先链曾完成 `SyncDir`，不代表目录仍存在；运维替换成员（整棵树被删）后 `AcquireOwner`/`put` 会命中缓存直接 `Open`/`CreateTemp`，得到 ENOENT 并永久失败。现在只在 `os.ErrNotExist` 时丢弃该条目、重建目录并重试一次，其它错误语义不变；拆出 `createObjectDirectory`/`recreateObjectDirectory`。新增 `TestLocalPutRecreatesRemovedCachedDirectory`、`TestOwnerAcquireRecreatesRemovedCachedDirectory`、`TestArrayLocalReplacedMemberRebuildWindow`（真实 Local 4 成员 RAID5：清空成员→写 fail closed→seed 降级读→Repair 重建 superblock/分片→同写成功→重开读回 2 对象）。仅同进程真实本地文件系统证据，不是热插拔/真实 IO 错误/掉电。见 [`docs/local-directory-cache-member-replacement-20261208.md`](../../docs/local-directory-cache-member-replacement-20261208.md)。

2026-12-08 新增 `TestArrayRebuildWindowRejectsWritesAndRestoresFullDurability`：在线成员替换（阵列不重启、成员空目录）窗口内，选中该成员的对象写入必须 `ErrArrayUnavailable` 且任何成员都不得出现 record；条带布局下不选中该成员的对象写入继续；窗口内旧对象仍可降级读；前台 `Repair` 重建后同一写入成功，且重建成员必须持有 superblock 与分片。覆盖 raid1/5/6/10/50/60/ec，raid0 排除。仅同进程内存成员 + 前台 Repair 证据，不是物理故障/热插拔/后台 rebuild/掉电。见 [`docs/array-online-member-rebuild-write-gate-20261208.md`](../../docs/array-online-member-rebuild-write-gate-20261208.md)。

2026-11-28 新增 `TestArrayConcurrentRepairDifferentKeyWriteProgresses`，在暂停 RAID5/EC 对象 A 的 foreground Repair 分片发布时，验证不同 mutation stripe 的对象 B 可以写入并读回，再完成 A 修复。实现、owner marker、布局、确认边界未变；不宣称后台 rebuild/reshape 或物理故障资格。见 [`docs/array-repair-different-key-concurrency-20261128.md`](../../docs/array-repair-different-key-concurrency-20261128.md)。

2026-12-08 新增 `TestArrayLocalMemberDirectoryReplacement`：同一在线替换门禁改跑真实 Local 成员目录，并用操作员式 `os.Rename` 整棵成员树到 `<dir>.replaced`、原路径换空目录。覆盖 raid1/5/6/10/50/60/ec × online/quiesced（14 子测试）：替换成员上 superblock 确实消失，选中它的写入 `ErrArrayUnavailable` 且无成员发布 record，不选中的条纹继续写、旧对象降级读，前台 `Repair` 重建后同一写入成功并逐成员验分片，保留旧树仍含原 superblock，同组目录重开可读回。raid0 排除。仅同进程真实本地文件系统、前台 Repair 证据，不是物理热插拔/真实 IO 错误/torn write/后台 rebuild/降级写/掉电。见 [`docs/array-local-member-directory-replacement-20261208.md`](../../docs/array-local-member-directory-replacement-20261208.md)。

# backend：对象存储契约

继承[根约定](../../AGENTS.md)与 [fs 指南](../AGENTS.md)。

2026-11-26 Linux Local 对同一对象目录的已发布 link/rename 使用 generation
`SyncDir` barrier，文件/source `Sync` 和失败重试保持；该协调只减少同进程目录
syscall，跨实例/进程仍独立同步，不构造分布式一致性。详见 [hot path 记录](../../docs/local-directory-sync-hotpath-20261126.md)。

## 架构与开发思路

- `backend.go` 定义基础接口、Prefix 视图及可选的 FileOpener/FileImporter/ImmutablePutter/ImmutableOwnerStore；owner marker 的 Release 必须绑定 acquisition token，不能先查后删。
- `owner.go`/`owner_linux.go`/`owner_other.go` 定义 owner lease、条件释放及独立维护能力：Memory 在同锁内核对代次，Linux Local 在对象目录 `flock` 内发布、比较和删除随机 32-byte marker 并 fsync 目录，S3 从 PutObject 响应绑定 ETag 后使用 `DeleteObject.IfMatch`；Afero、非 Linux Local 和不支持该接口的自定义叶不可用于 Array 可变操作，必须 fail closed。Linux inspect/release 先以 `O_PATH|O_NOFOLLOW` 验证普通文件，再以 `O_RDONLY|O_NOFOLLOW|O_NONBLOCK` 重开并复核 dev/inode/size；FIFO、设备、目录和路径替换必须无阻塞拒绝，不能仅为读 32 字节标记而打开可能阻塞的特殊文件。`ImmutableOwnerMaintenance` 只返回完整 marker 的 SHA-256/size，不生成 lease；清理必须重读并比较同一 fingerprint，变化返回 `ErrOwnerChanged` 且保留替代 marker。它无 TTL、无 owner 身份，不是活性探测或在线 takeover。包装器必须显式转发两种能力，不能依赖具体叶方法意外提升而绕过键改写/故障注入。
- `space.go` 的可选 SpaceReporter 报告物理文件系统池，不扫描对象。Linux Local 通过一次临时目录 FD 的 fstat/fstatfs 取得设备/fsid 和容量，返回前释放 FD；Prefix 保留同一池身份，RAID0 按池 ID 去重、重复采样取保守最小值，不能将同盘多个目录相加。所有叶必须支持且成功，否则整次返回不支持或错误；镜像/EC、S3、Memory、Afero 和非 Linux Local 当前不报告物理容量。逻辑配额与未知容量的显示策略由 core/导出负责。
- `local.go` 是本地持久实现，`memory.go` 用于内存场景与测试，`afero.go` 适配调用方拥有的 Fs，`s3.go` 使用 AWS SDK v2 访问 S3 及兼容服务。
- Afero 要求底层原子 Rename 和文件/目录 Sync；同一 root 只允许一个适配器写入，不扩大实例内不可变发布锁的保证范围。能力与所有权见 [README](README.md)。
- 2026-11-22 跨进程负控：`TestAferoImmutablePublicationIsNotCrossProcessAtomic` 用两个真实子进程和两阶段 Stat 屏障证明两个 `PutImmutable` 都返回 nil 而只有一份 payload 存活，且无临时文件残留；`TestArrayRejectsAferoOwnerMembersWithoutMutation` 证明全 Afero 主成员在 Put/PutImmutable/Delete/Repair 上返回 `ErrArrayUnavailable`+`ErrNotSupported` 且对象树零改动。Afero 不是跨进程条件发布叶，也不能作为 Array 变更主成员。
- AferoOptions 可注入 fs/cache 或按目录/容量创建有界对象读缓存；每实例隔离命名空间。填充不得发布部分对象，失败回退必须恢复输入位置，取消须关闭源 FD；修改前持锁失效缓存，失效失败中止修改，缓存不承担写入持久化确认。
- S3 不可变发布必须保留 If-None-Match；条件写失败不能返回 ErrNotSupported 触发覆盖写。保持上传校验，非 seek reader 使用临时文件准备重试，返回前释放临时文件，不关闭调用方输入。
- Local 使用临时文件、原子发布和目录同步；优化硬链接不能改变不可变对象和持久化语义。
- 2026-11-22 旧 Writer 证据：`TestLegacyArrayWriterOverwritesNewCommitNegative` 为 opt-in，必须配合 `scripts/verify-array-legacy-writer.sh` 从固定 `94f72f7` 构建 helper。真实 RAID1 下旧 Writer 在提交 record 前被 publication gate 暂停，HEAD Writer 完成并读回新 payload，释放后旧 Writer 返回成功并把内容恢复为旧 payload，两成员提交记录一致。该测试证明缺少互操作 fencing，不是安全正向保证；禁止用 `bin/` 旧 artifact 或浮动 tag 重放。
- array.go/array_object.go 在编码对象之下提供对象条带、镜像及 Reed-Solomon EC。superblock 固定阵列 ID、成员 ID/顺序与几何；先持久化全部分片，再由主成员条件发布表示，最后复制提交记录。不得把部分上传当成去重命中；Stat 完成中断的记录复制后才成功。支持降级读，写入要求所选组全部成员成功。
- Array 的 Put/PutImmutable/Delete/Repair 在读取、写入和发布前，于所选组主成员的既有 `parts/<layout>/` 空间条件创建 per-object owner marker；并发的独立进程可变修改返回 ErrArrayBusy，Repair 不得覆盖并发 Delete tombstone。释放用 acquisition lease 条件删除，旧 owner 迟到释放得到 ErrOwnerLost 且不能删除新 marker；不支持 `ImmutableOwnerStore` 的成员使变更 fail closed。崩溃/释放失败保持锁现场；锁对象不进 List、不改 superblock/CPFSAO01/指纹或卷格式。同实例不同对象并行，同进程不可变竞争保持等待后 ErrExists；旧二进制忽略锁，升级前不得并发写，Afero 叶仍只有实例级保证。
- 残留锁维护必须是独立、显式的停写流程：`InspectOwner` 只返回 marker 长度与完整 SHA-256；`RemoveOwnerIfUnchanged` 在 acquire/release 同一线性化边界重读并比较 fingerprint，变化返回 `ErrOwnerChanged` 且保留替代者。Array 的 `InspectMutationLock`/`RemoveMutationLock` 返回逻辑 key、物理 lock key、成员身份，并在本进程 stripe 忙时拒绝清理。该能力没有 TTL、owner 身份或活性判断，不构造 `OwnerLease`，不能 fence 仍在执行的旧 writer；CLI 必须要求精确 fingerprint、显式 `--yes` 和 metadata writer lock，并记录全部本地/分布式 writer 已停止这一运维前提。
- S3 兼容部署必须先做显式 `OwnerCleanupProber` 探测：唯一临时 32-byte marker 下重复 `If-None-Match:*` 必须失败，错误 ETag 的 `DeleteObject.IfMatch` 必须返回 precondition failure 且保留 marker，正确 ETag 清理后对象必须消失。任何静默忽略条件或异常结果都 fail closed（能力不符返回 `ErrOwnerConditionUnsupported`）；探测写入不能进入普通读路径，且不得输出临时 key/token/ETag。`array lock probe --yes` 绑定 metadata writer lock、已有卷格式和匹配阵列身份；本地签名服务、模拟忽略条件和服务能力测试不能替代真实云 bucket 部署验证。
- 阵列校验每片和重建全文 SHA-256；损坏片按丢失处理。大对象/备份通过私有临时文件和有界 stripe 流式处理，Get 的临时输出由调用方 Close 删除。Repair 不改变布局，删除使用持久 tombstone 防止回退读复活。Delete 在 tombstone 已存在时仍必须完成残留 part 清理；Repair 读到 tombstone 时先把同一 tombstone 覆写到全部选中成员，再返回 ErrNotFound，防止部分 tombstone 复制失败后主成员丢失而回退到旧正文。`readRecord` 必须比较所有可达选中成员的完整有效记录：所有 live 记录必须字节一致，且 tombstone 仅在与该 live representation 完全匹配时优先以收敛部分 Delete；tombstone 与不同 live 记录并存或 live 记录分叉时返回 `ErrArrayUnavailable` 包裹的 `ErrArrayRecordDivergence`，不得按成员顺序取第一份。`TestArrayDivergentLiveRecordsFromAnotherProcess` 用真实独立 Go 子进程和两个 Local 成员在停写窗口重放旧完整 record，父进程必须对读、Stat、Repair、Put、PutImmutable、Delete 全部 fail closed 并保持两份记录原字节；该负控不是旧二进制在线互操作或自动恢复。CPFSAO01 没有 generation/epoch，这是对历史分叉的 fail-closed 保护而非“最新版本”裁决；恢复必须停写并由运维明确选择副本。独立阵列实例的可变写入由上述条件锁串行化，竞争方返回 ErrArrayBusy；不得绕过锁实现并发修改。
- 2026-11-23 record 顺序边界进一步收紧：tombstone 只有在与所有可达 live 记录具有同一 representation（digest、size、partSize、stripe、modified、shard hashes，仅忽略 deleted 位）时才可优先，这是部分 Delete 的精确中间态；tombstone 与不同的 live 记录同时存在时可能是旧删除早于已确认重建，Get/Stat/Repair 和全部变更返回 `ErrArrayUnavailable` 包裹的 `ErrArrayRecordDivergence` 并保持各成员 record 原字节。多个 tombstone 之间也必须 representation 一致：两份不同 tombstone（例如删除了两个不同 generation）即使没有任何 live 记录也 fail closed，不能按成员顺序或“全部已删除”折叠为 NotFound；`TestArrayDistinctTombstonesFailClosedInEveryMemberOrder` 用真实 Local 成员经 ordinary Put/Delete 产生记录并重放全部成员排列，逐操作核对 record 与整个对象树原字节不变，只有同 representation 的重复 tombstone 继续允许 Repair 收敛。Get/List 可对可比较的降级副本读取，但 Put/PutImmutable/Delete/Repair/Stat 使用严格读：任一选中成员 record Get 或 parse 失败即 fail closed，不能覆盖一个无法比较的记录；`ErrNotFound` 仍表示该成员没有 record，Repair 可补写。该规则不增加 generation/epoch、未改变 CPFSAO01/超块/part key/卷格式，也不会自动判断旧 tombstone 或旧 live 哪一个是权威；离线恢复必须先停写，并把选定的完整 record 原字节显式发布到全部选中成员，不能只覆盖其中一份。

- 2026-11-24 持久边界 SIGKILL 矩阵：`TestArrayProcessSIGKILLMutationBoundaries` 以真实独立 Go 子进程和每个成员独立的 Local 目录，对 RAID0/1/5/6/10/50/60/EC 在“主 record 已发布”“一个副本已发布、另一个副本写入中”“Delete tombstone 已复制、part 清理中”三类边界 `SIGKILL`，父进程重新打开同一目录并核验：崩溃 owner marker 先返回 `ErrArrayBusy`、live record 分叉 fail closed、两份 representation 的 shard 都完整、tombstone 不会复活数据；随后按精确 fingerprint 清理 marker（错误 fingerprint 必须 `ErrOwnerChanged`），由测试显式选择一份完整 record 原字节发布到全部成员后 Repair，或 Repair 收敛 tombstone 并由 Delete 重试完成 part 清理，最后再次重开读回。这是停写后的离线恢复路径，不是自动恢复、旧二进制在线互操作或物理掉电/torn write 证据；RAID0/10 宽度不足时只覆盖实际存在的 record 边界。
- 不同 tombstone representation 也必须 fail closed，不能只保留第一个观察到的 tombstone；相同部分 Delete tombstone 仍按原规则收敛为 NotFound 并可由 Repair 完成。`array_mixed_tombstones_test.go` 用真实 Local 成员重放两个代次的 tombstone 和 live record，覆盖全部成员顺序及只读/变更/Repair；`array_crash_process_linux_test.go` 在 RAID1/RAID5 上真实 SIGKILL 独立子进程，分别停在 primary record 发布、replica 之间和 shard Delete 之间，父进程重开成员后验证 owner marker 阻止写入、分叉记录 fail closed、离线选择完整代次并显式发布后 Repair/重开读回。它不是物理掉电、自动恢复、在线 takeover 或旧 Writer 互操作证据。
- Array spool 的 CopyBuffer 借用共享池中固定 1 MiB 缓冲至复制结束才归还，SHA 与私有文件快照、输入一次消费、错误/取消删除和 Get Close 所有权不变；不是按对象大小缓存。更大的固定缓冲需计入并发内存；可重读输入的双 SHA 候选因微基准退化未启用，不让普通 ReaderAt 隐含承诺不可变。
- `Put` 必须在返回前消费输入，不保留调用方缓冲；不可变导入不得覆盖已存在的并发对象。
- 不支持文件能力时返回 `ErrNotSupported`，让上层回退流式路径，不能偷偷下载再冒充本地零复制能力。
- 对象键做路径约束；新 backend 遵守相同错误、取消、输入生命周期和 List/Stat 语义，不依赖 core 或协议层。

验证：`CGO_ENABLED=0 GOWORK=off go test ./fs/backend ./fs/chunk`；覆盖并发发布、跨盘导入回退、独立链接生命周期及错误传播。

- array_config.go 将可序列化成员配置转换为 Local/S3/Memory 后端；打开前拒绝相同或嵌套的成员目录、重叠的 S3 prefix。Array.StorageIdentity 的布局指纹随 Prefix 传播，由 core 固定到卷元数据。
- ArrayConfig.Open 创建配置指定的临时目录；NewArray 借用 SDK 成员，其生命周期由调用方管理，先停止导出/core 再释放成员资源。增加叶 backend 不改变阵列散列、SHA-256、spool、提交记录或格式。

- Stat/不可变去重在补提交记录前检查全部分片存在与长度，防止修好一个对象的 superblock 掩盖其他对象缺片。Repair 初始化缺失 superblock 前拒绝外来命名空间；初始化中断仅在全部成员除 superblock 外均为空时自动续建。ArrayOptions 成员列表做防御复制。

- ArrayConfig.Open 的叶 backend 构造错误用明确失败的成员占位，已有阵列可降级打开；不得把构造失败当成空成员或格式化成功。修复介质/凭据后重开配置再 Repair；全新阵列缺成员则初始化失败。

- List 只有通过 superblock 校验的成员才能代表组内有效目录；空替换盘的成功空 List 不能证明丢失组不存在对象。任一条带组无有效成员目录时整次枚举失败，防止备份/修复误以为完整。

- 分片上传失败窗口：`TestArrayPartUploadEIOLeavesNoCommitAndRetries` 在真实 Local 成员的其余分片已落盘后，对最后一个成员注入 `syscall.EIO`；要求所有选中成员都无 commit record、逻辑读 not-found，且恰好只有 `width-1` 个兄弟分片；清除故障后同一 `PutImmutable` 必须校验并复用分片、补齐缺失分片并逐字节读回。该测试是确定性注入，不是物理设备 EIO；commit record 复制不完整的回滚策略、rebuild 窗口持续写、降级写、torn write、跨机与掉电仍 OPEN。

- 重建窗口持续写：`TestArrayRealLocalWritesDuringRebuild` 替换一个真实 Local 成员树，在替换成员 superblock 初始化后暂停后台 rebuild，让 4 个 writer 写 12 个新键（选中与不选中替换成员各 6 个）并与剩余重建重叠；全部写入、seed 与重新打开读回通过。`beginMutation` 的 256 槽进程内 stripe 仅是碰撞门禁，不能作为对象所有权证明：只有精确对象持久 owner marker 已存在时才返回 `ErrArrayBusy`，否则等待无关键释放 stripe。跨进程同对象争用仍由 `AcquireOwner` 返回 busy；不得引入 TTL、抢锁或格式变更。
