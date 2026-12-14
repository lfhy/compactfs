2026-12-15 Remote FUSE request window: when `MountOptions.MaxWrite` is zero, `mount.go` follows the optional immutable `RemoteMaxIO` capability exposed by `files.Client`; explicit caller limits win, unknown remote wrappers retain the historical 1 MiB default, and go-fuse/kernel caps still apply. This is only a request-size scheduling hint, with no core, direct-I/O, Sync or durability change. Validate the helper and affected CLI/client tests plus necessary race/vet/build; do not repeat GPU FIO, fixed-replica matrices or long tests.

2026-12-14 Remote `statfs(2)` now receives the optional authoritative `core.FSStats` supplied by `files.Client`; an old peer or unsupported backend remains unknown-capacity rather than being interpreted as a real zero-sized volume. This fixes `df -Th` visibility only and does not alter remote direct I/O or durability.

# fuse：FUSE 适配

SDK 的自动 `noatime` 在依赖 direct-mount 路径转为 VFS 标志，`DirectMountStrict` 不依赖 fusermount 回退。标准 `/dev/fuse` 的真实原失败与修后普通/race EntryNotify 权限正负控见[验证记录](../../docs/metadata-fuse-standard-entry-validation-20261117.md)；隔离 ServeDone 观察器和私有内核候选未进入产品。

PLUS 目录句柄第一次请求可选地调用 `core.DirectoryEntryCounter`，向 compactfs bridge 提示父 inode child index 的容量；该提示只预留 slice/map，计数失败或非 compactfs bridge 均保持原逐项登记，不能作为一致性快照或跳过 lookup/FORGET。范围和真实对照见[child 索引容量提示验证](../../docs/metadata-child-index-reserve-validation-20261115.md)。

PLUS 的普通文件新 child 首登记在权威属性 `Nlink==1` 时可调用 bridge 的 known-unique 路径，跳过 stable-attribute map 的首次查找/写入；如果同一父目录下已经链接了相同 stable inode/type，则调用 `RegisterLookupExisting`，bridge 在一次 parent/child 锁组中复核同一 dentry 和 identity，再增加 lookup 引用；并发替换或校验失败返回 `EAGAIN`，raw 回退普通 Lookup 登记。父子 dentry 检查、NodeID、lookup 引用和 FORGET 仍由 bridge 执行。硬链接、目录、特殊文件、未知或非 1 的 Nlink 回退完整登记，见[单链接验证](../../docs/metadata-readdirplus-single-link-validation-20261115.md)、[已有 child 登记快路径验证](../../docs/metadata-readdir-existing-child-registration-fastpath-validation-20261115.md)和[直接 bridge 验证](../../docs/metadata-existing-child-bridge-registration-validation-20261115.md)。

`metadata_setattr_fields_test.go` 覆盖可选属性指针的跨回调所有权、输入复用、缺省/显式零、双 NOW 取时及拒绝顺序；共同基准只测真实 Node.Setattr 与不保留请求的 Access mock，不代表内核或持久化吞吐。`Node.Setattr` 只在有效字段分支内创建取址副本，缺省字段不再产生逃逸分配；成功回复把局部 `meta.Entry` 原地变换后交给 `fillAttrPtr`，不复制完整属性视图。权限/errno顺序、AttrUpdate所有权和同步边界不变。字段分配与真实 FUSE 对照见[SetAttr 分支分配验证](../../docs/metadata-setattr-branch-allocation-validation-20261116.md)和[回复属性视图验证](../../docs/metadata-setattr-reply-copy-validation-20261116.md)。

默认保持PLUS，显式Options.ReadDirPlusAuto才启用READDIRPLUS_AUTO（保留DisableReadDirPlus/禁用能力），本地普通READDIR优先core.DirectoryNamesProvider，READDIRPLUS直接取得有界完整属性页并在bridge登记前复用每项属性，避免再次逐名Lookup；无provider的普通READDIR和其他Access仍回退属性页。属性页在抓取前记录coherence stamp，整页项目共用该边界，属性失效时收回租约；pending大小/时间仍由Access.ReadDirectory合并。目录句柄只持一种页表示；切换按最后已消费名字续读，失败不推进游标，seek/release同时处理两种表示。已有child仅在稳定inode/type一致时复用，回复仍用当前属性；bridge 在同一父子 dentry 仍链接且 identity 未替换时只增加 lookup 引用，失败回退完整登记；go-fuse负责lookup引用/FORGET，不能改成永久inode缓存。协议和真实内核回归入口见 metadata_cache_test.go、raw_directory_test.go、directory_mount_linux_test.go；属性页候选验证见[READDIRPLUS 属性页报告](../../docs/metadata-readdirplus-attribute-page-validation-20261115.md)。属性页提示筛选、父节点和已有 child 快路径验证见[验证记录](../../docs/metadata-known-parent-lookup-validation-20261115.md)及[已有 child 报告](../../docs/metadata-existing-child-registration-validation-20261115.md)。

连续 READDIRPLUS 页优先使用 core 的 `DirectoryPageReuseProvider`，仅复用当前目录句柄拥有的 `[]meta.Entry` backing；`currentMeta`、wire response 和切换/Seekdir/Release 清理保证下一页覆盖不会改写在途回复。复用只减少页分配，不改变 go-fuse 的 child、lookup 引用、FORGET 或属性租约语义，未实现 provider 时回退 `ReadDirectory`；实测见[目录属性页复用验证](../../docs/metadata-directory-page-reuse-validation-20261115.md)。

`rawFileSystem.readDirectory` 在每个 READDIRPLUS 请求开始时解析普通登记、已有 child 按名称、已有 child 引用和 known-unique 四个可选 bridge 接口；目录项热循环直接调用已解析接口，`READDIR`、缺少父节点、接口缺失和失败回退保持原行为。该优化不缓存属性、不跳过登记或改变 lookup/FORGET 记账，实测见[接口断言验证](../../docs/metadata-fuse-raw-assert-hoist-validation-20261116.md)。

部分 READDIR 回复的重放记录继续保留完整 `gofuse.DirEntry`；名称/cookie 的紧凑记录候选在真实 FUSE 中回退，筛选结果见[回复重放记录验证](../../docs/metadata-fuse-response-replay-screen-20261116.md)。

目录句柄继续保留独立的 `currentMeta` 副本；直接引用属性页项目的候选在完整 FUSE 对照中接近噪声，已撤回，见[目录页指针筛选](../../docs/metadata-fuse-directory-page-pointer-screen-20261116.md)。

READDIRPLUS 在 bridge 提供批处理接口时以最多 24 个条目暂存已有 child 登记；批次在输出边界、容量上限或错误前刷新。每项仍复核父 dentry、stable identity 和 identity-table ownership，失败项回退原有 by-name/child/Lookup 路径；句柄释放和下一次请求不会保留待登记项。验证见[已有 dentry 批处理](../../docs/metadata-fuse-existing-batch-validation-20261116.md)。

READDIRPLUS 的属性格式化沿用目录句柄锁内的 `currentMeta`，通过短期指针传给权限和属性填充，默认权限视图不再复制完整 `meta.Entry`；指针不会越过当前项的回复生命周期，后续 `Readdirent`、seek、模式切换和 release 仍可覆盖句柄字段。该局部优化不缓存 inode 或跳过 child/lookup 登记，实测见[entry 引用验证](../../docs/metadata-readdirplus-entry-ref-validation-20261116.md)。

曾筛选过按属性页保留 `[]*Inode` 并在 READDIRPLUS 重放时提示 `RegisterLookupExisting` 的方案；bridge 仍复核父 dentry、稳定身份和 FORGET 记账，提示失效回退按名登记。三轮真实对照中普通 READDIR 中位下降 7.33%，READDIRPLUS 中位下降 4.85%，已撤回，见[child hint 验证](../../docs/metadata-readdirplus-child-hint-validation-20261116.md)。

raw.OpenDir 复用标准 bridge `ParentInode` 的 `StableAttr` 和目录类型构造有界句柄；`Node.OpendirHandle` 已完成同一 Access 属性校验，因此标准路径不再重复查询，无法解析 bridge inode 的自定义 raw bridge 保留 GETATTR 回退。bridge 的 OpenDir、句柄 retain/release 和失败清理由 go-fuse 继续负责。`TestRawOpenDirDoesNotRepeatAccessAttr` 固定标准路径只查询一次，不能借此跳过真正的目录类型或 inode 验证。

远端元数据可通过共享 RemoteConfig.MetadataCache 缓存在挂载进程的 files.Client；默认 strict 且无客户端缓存。默认 FUSE 内核 TTL 为0；显式启用缓存时，普通 Lookup/Getattr 可发放同一正 TTL 的内核租约，但两层缓存可能使旧值可见接近 2×TTL，且在途响应或 eventual 服务可能进一步延长，不能宣称无条件实时上界。远端 Access 必须显式保留 TTL 能力；仅 `IsRemote=true` 而未报告 TTL 的 wrapper 必须 fail closed；零 TTL 不证明服务端是 strict。失效/断连不会收回已发出的内核租约。远端目录每次新 wire 请求从最后消费名重新读取未消费页，READDIRPLUS 发零 EntryOut/NodeId，不将可能迟到的旧 inode 或属性安装进内核；后续路径访问重新 Lookup，不宣称目录流是跨客户端快照。本地 PLUS 快路径不变；真实远端挂载与性能回归仍须独立验证。生命周期/参数见[缓存说明](../../docs/metadata-client-cache.md)。

继承[根约定](../../AGENTS.md)与 [export 指南](../AGENTS.md)。

## 架构与开发思路

- `mount.go` 配置挂载，`node.go` 映射命名空间操作，`handle.go` 适配 `core.DataFile`。
- Node.Link 为非目录 inode 增加 dentry，返回同一 go-fuse inode，属性报告派生 Nlink；不同 Access 拒绝 EXDEV。Unlink/Rename 必须传实际 parent/name，不能用 Node.Entry 的 canonical 名称猜路径；Lookup/READDIRPLUS 保留所查名字并使用共享 inode 属性，不能为别名新建数据副本。
- Node.Unlink/Rmdir 分别用 UnlinkNonDirectory/UnlinkDirectory 调用同一个 Access.Unlink，不先 Lookup 类型；共享 core/meta 在最终原子删除中校验当前 dentry，服务端在租约/CloseLocal 前也检查。不得以省查询为由让 unlink 删除目录或 rmdir 删除文件。FUSE 协议回调及失效 fence 不变，真实 RPC 次数和性能另行测量。
- Node.Lookup 使用 Access.Lookup 的当前属性快照，不再发送第二次 GetAttr；本地与远端的 Lookup 均须包含 pending 写入大小/时间。真实签名 WS 测试核对一次内核 Lookup 只有一次 metadata RPC，同时覆盖硬链接名字、未提交写入和负查询。
- Create/Mkdir/Mknod/Symlink 仅返回所构造的 child，成功后的 child 安装、协议 NodeID、lookup 引用与 FH 登记由 go-fuse bridge 统一拥有；Unlink/Rmdir 同样只返回权威删除结果，由 bridge 成功后移除 child。不在 Node 回调提前 AddChild/RmChild。Create 已发布名字但 OpenData 失败时保留权威名字，不预装没有成功回复或内核引用的 child；后续 Lookup 正常登记并可由 FORGET 回收。`child_ownership_test.go` 经真实 raw bridge 覆盖三引擎的四种创建、两次引用归还、失败/取消与打开 orphan 后同名重建，原有远端 typed-unlink 测试也走 bridge 核对单 RPC。契约与验证见[child 所有权](../../docs/fuse-child-ownership.md)。
- Rename 将 Linux renameat2 的 0、RENAME_NOREPLACE、RENAME_EXCHANGE 传入共享 Access.RenameEntryFlags；无效组合、未知位及未实现的 WHITEOUT 返回 EINVAL。Exchange 成功后 go-fuse 才交换 dentry 缓存，不能把它当普通替换；真实挂载回归覆盖同 inode 别名、打开 FD、混合类型/非空目录与目录环。
- Node.Mknod 将 S_IFSOCK / S_IFIFO 映射为共享特殊 inode，沿用创建权限、属性类型、目录项和非目录 unlink；字符/块设备经Access.CreateDevice原子保存rdev；Node.Symlink/Readlink经共享Access处理原始目标。Linux 内核拥有同主机、同挂载视图的 Unix 路径 socket/FIFO 通信，不创建 DataFile 或传输 IPC body；重挂、备份及远程元数据只保留路径，不能恢复活端点或提供跨主机通信。
- Mount 只建立并等待 FUSE 挂载，不创建诊断 socket，也不取得传入 Access 的关闭权。本地CLI先显式启动 fs/stat，再调用Mount，二者成功才发布就绪；挂载失败由Export.Close清诊断。SDK自行选择是否启动，并在关闭引擎前停止和等待诊断请求。
- `read_linux.go` 将核心读取结果转换为 FD splice 或向量回复；其他平台保留普通读取路径。
- `statfs.go` 的 Node.Statfs 通过可选 core.StatFSProvider 提供 `df` 容量，不在适配器重复计算物理池或配额。共享 StatFSMode 默认 logical，逻辑统计使用 1 字节单位、inode 容量未知；physical 使用 4096 字节单位。FUSE Bsize 固定 4096，表示首选 I/O 粒度；Frsize 才使用 core 的统计单位，Blocks/free 依 Frsize 计数。不能把 logical 的 1 字节精度同时当成 Bsize，否则 glibc 在原生 fallocate 不支持时会逐字节模拟 posix_fallocate。真实 statfs/df 测试必须同时保留非块对齐用量和 1 字节 quota 的精度。缺少接口（含当前远程 Access）或 ErrNotSupported 保留零容量，真实错误映射为 errno；logical 后端容量未知时仍可由 core 返回已知逻辑用量。
- FUSE 类型和属性 TTL 留在这里，文件语义、配额、缓存和后台上传留在 `fs/`。
- permissions.go 的不可变挂载策略统一处理 UID/GID 覆盖与 umask/fmask/dmask，Lookup/Getattr/Create/Mkdir/Setattr/READDIRPLUS 必须一致。默认增加 default_permissions，NodeFS 必须设置 NullPermissions=true 保留 chmod 000；内核执行 DAC/补充组/sticky 授权，不在数据热路径重复查权限。默认无 mask/固定 UID/GID 时 `permissions.attr` 直接返回值拷贝，配置视图仍走完整变换；这是属性格式化的局部快路径，不是缓存或 TTL。创建使用 FUSE Caller，setgid 目录继承实时父目录 GID/位；显式固定身份时拒绝 chown 改变对应字段。Options 指针值初始化时复制，不污染共享元数据或 Afero/blk 的视图。
- 通用存储选项统一在 fs/option/core.New 设置，Options 只保留 FUSE 挂载参数；CLI mount 与 blk 共用该选项入口。新增共享能力必须同时核对 Afero/blk 的可达性、默认值和示例，不在 Mount 中改已运行引擎。
- 不增加整块数据复制以简化适配；FD 与切片保持有效直到回复 `Done`，所有错误路径也要释放资源。
- Open/Create 发现本地 DataFile 的可选借用读取能力，完整落在单个不可变 chunk 内时将 core 只读切片作为向量回复；成功或失败写回后由 go-fuse `Done` 归还借用额度，空回复或准备失败立即释放。未实现该能力的 DataFile 使用普通读取，FD 仍按原有 splice/复制边界处理。
- 变更异步 direct I/O、并发写入或协商大小时，验证跨 chunk、乱序写、截断和稀疏区间。
- 有请求context的错误转换统一用core.RequestErrno(ctx,err)：当前请求取消返回EINTR，健康请求遇到后台sticky context.Canceled或远端已丢原因的syscall.EINTR返回EIO；覆盖数据及Setattr、打开、创建、目录与Statfs回调，避免内核对无法恢复的后台失败无进展重放。测试用真实core编码器返回Canceled后验证chmod/truncate失败不改属性；真实签名files RPC另注入持久取消，验证errno-only EINTR经过Node.Setattr/Handle.Write后健康请求EIO、当前请求取消仍EINTR。

验证：`CGO_ENABLED=0 GOWORK=off go test ./export/fuse ./fs/option ./fs/core ./cmd/...`；fs/option 通过实际 Node/Handle 检查共同选项与同步，不宣称该测试经过内核挂载。挂载验证使用隔离目录，覆盖 fsync、重挂读回、元数据操作和卸载清理，不干扰已有挂载。

- COMPACTFS_TEST_FUSE=1 的 TestMountedPermissions 需要 root 创建不同实际进程凭据，覆盖 bbolt/Pebble 的读写拒绝、chmod 000、补充组、setgid 和 sticky；不能只以属性回复或 root 访问证明权限已执行。

- 数据库支持的动态节点用 NewInode，Lookup 由 go-fuse bridge 登记；不使用永久 inode 抵消内核 FORGET。稳定编号与内存节点生命周期是两回事，覆盖 Lookup→Forget→Lookup。

- directory.go 实现有界目录页、Seekdir、Releasedir 和 Fsyncdir；raw.go 处理 READDIR/PLUS 回复、打开句柄登记和元数据请求计数，规避 go-fuse v2.12.1 在部分消费后切换模式时丢失重放后缀的问题。每 fh 保留一页和最多一条协议回复，不能增长为全目录缓存；Lookup/属性与 inode 登记、引用计数、FORGET 继续走上游 bridge。cookie 是遍历序号，上一回复内的 seek 按最后消费名称继续，远处 seek 有界重扫，rewind 重新读取。真实内核回归用 COMPACTFS_TEST_FUSE=1 启用，同时覆盖不同 buffer 大小与部分消费。

- `directoryHandle.Readdirent` 复用句柄内的 `current` `DirEntry`，返回指针只在下一次 `Readdirent` 前有效；`raw.readDirectory` 会立即复制到协议回复，不能把该指针保存到下一次调用之后。这样保持 dots、seek、溢出重放的所有权边界，同时避免每项临时 `DirEntry` 堆分配。

- 目录虚拟项 `.`/`..` 分别使用 cookie 1/2，真实名字从 3 开始；不存入 Namespace 或名字游标。`..` 查询当前父 inode，覆盖打开目录后的跨父 rename；根的父 inode 为自身。READDIRPLUS 的虚拟项保持零 EntryOut，不经 Lookup 增加引用；回复空间不足按前一 cookie 回退，不能递减虚拟项不存在的页位置。测试同时覆盖小 buffer、rewind、seek 0/1/2、READDIR/PLUS 切换和两种引擎的真实 getdents64。

- stat.fuse_metadata 只计入 go-fuse 交付的独立协议请求，READDIRPLUS 内部 Lookup 不重复计数；构造时从 Access 发现可选 RecordFuseMetadata 观察器并保存，热路径不重复类型断言，远程 Access 不必实现空计数方法。Afero/blk 不产生这些协议计数。GetXAttr 保留计数并委托 Node；四种 xattr 经共享 Access 持久化，ENODATA 表示缺名字、system.* 返回逐名 EOPNOTSUPP，不能以 ENOSYS 禁用整个挂载。xattr.go 处理 size probe/ERANGE、原始字节名/值、命名空间和 user.* 类型限制；真实内核拥有 DAC/LSM/capability 检查，listxattr 不重做 DAC。trusted.* 列表须按真实 Caller PID 的 CAP_SYS_ADMIN 和 host user namespace 过滤，能力查询失败隐藏，不能把 UID0 等价为特权。当前只支持 host proc/userns；子 PID/user namespace 挂载尚未承诺。security.capability 的 Get 固定 ENODATA、Set 固定 EOPNOTSUPP、List 隐藏，Remove 允许清理；direct/remote 尚无共享 killpriv，不能把该特权属性当普通 security.* 开放。List API 对隐藏前全部名字仍有64KiB上限，可能先E2BIG。POSIX ACL 仍未启用或存储，需另实现 chmod/继承/ACL capability，不接受用普通 system.* 属性假冒。TestMountedXattrs 使用两引擎和真实降权子进程覆盖权限、硬链接、打开 orphan、原卷重开、非 UTF8、64KiB 值和失败 ctime。

- `option.WithMetadata(meta.Options)` 选择 bbolt/Pebble/native，由 core 创建和关闭数据库；注入 Namespace 时所有权仍属调用方。选项不打开资源、同库单 writer；三种导出复用同一 core。跨导出回归覆盖 fixed/CDC、raw 同步和跨引擎备份恢复。

- COMPACTFS_TEST_FUSE=1 的内核分页回归使用两种原生引擎，各 10,000 项六轮；fixture 必须从应用选项后的 storage.Namespace 取得属性，不能继续读被覆盖的内存 Namespace。

- 可选历史由 option.WithHistory 保护；Rename 必须经 core.RenameEntryFlags，不能直接改 Namespace 绕过 preimage。按实际 core 请求记录，内核可合并 write；离线恢复先卸载以清除页/dentry 缓存。

- 共享 HistoryConfig.Mode=journal 需要持久 Staging，Write 追加日志后返回，fsync/Sync/FLUSH/FUA 必须包含日志同步并遵守共享 SyncBackend；backend 同步/备份先提交全部增量。所有恢复先停导出。跨导出用例覆盖 journal + CDC 和 backend 模式。

- Mount/Node 接受 core.Access，Handle 适配 core.DataFile；本地仍沿原 Handle 读结果和 Flush/Fsync/Release 边界，保留 FD 生命周期与异步 close。远端严格挂载属性/目录项 TTL 为 0，显式 MetadataCache 的 *files.Client 可发放正 bounded-stale 租约；远端 wrapper 未显式转发 MetadataCacheTTL 时 Mount 拒绝，禁止用缺失能力推断严格。Open 和 Create 均 DIRECT_IO，不得让创建路径重新启用内核页缓存。目录同步经 Access.SyncMetadata，不直访 Engine。

- Open/Create 共用 fileOpenFlags。Options.DirectIO默认false：本地cached/write-through，两条路径flags均为0，不追加KEEP_CACHE；显式direct或远端强制DIRECT_IO，且仅direct+staging追加PARALLEL_DIRECT_WRITES。Mount将不可变direct策略复制到每个newChild（包括Lookup重建），remote不能以false配置绕过Gate；严格远端属性/目录项 TTL 为0，只有显式转发 MetadataCacheTTL 的远端 Access 才可按其 bounded-stale TTL 发放正属性/dentry 租约，缺失或非法 TTL 必须拒绝挂载。所有模式强制禁用CAP_WRITEBACK_CACHE和CAP_DIRECT_IO_ALLOW_MMAP，SDK ExtraCapabilities不能重开。CLI --direct-io/fuse.direct_io经FUSEConfig/Settings保存，是协议选项，不加入core/Afero/NBD公共option。

- 默认cached要求FUSE拥有数据修改路径；同core外部SDK、Afero、NBD或其他挂载修改需选择direct，不声称有跨导出的内核页失效协议。write-through的普通write等待core接受，后台上传与fsync原边界保留；mmap内存修改须检查msync/fsync。TestCreateAndOpenShareDirectIOPolicy覆盖本地/显式direct/remote×staging与嵌套/Lookup重建；真实TestMountedWriteThroughFailures覆盖quota/EIO拒绝不ACK、不污染size/内容和重开，TestMountedDirectIORejectsSharedMmap验证direct/remote返回ENODEV。

- COMPACTFS_TEST_FUSE=1 的 TestMountedSharedMmap 用两引擎和staging开关覆盖cached的跨chunk映射、同页脏mmap+pwrite不同offset、MAP_PRIVATE同inode源pwrite、msync/fsync及core/raw关闭重开完整读回。客户端映射与普通I/O必须在独立test子进程，先munmap/关闭，父进程再卸载join服务、关闭core/staging；deadline有界，失败先仅强卸自有挂载再kill/wait子进程，未join不可关闭底层资源。TestMountedMmapFaultCancellation保留真实受阻页故障取消。direct-mmap旧能力测试与f053创建句柄证据作为历史保留，不能冒充当前默认或上游整项结果；契约见docs/cache-policy.md。

- Setattr映射显式atime/mtime及UTIME_NOW/OMIT，两个NOW共享同一取时，ctime由共享meta操作维护；fillAttr返回三种时间的秒/纳秒。Mount固定noatime，普通读取不引入metadata写；FUSE不自行补虚拟ctime。COMPACTFS_TEST_FUSE=1的TestMountedTimestamps覆盖两引擎实际utimensat、link、覆盖rename和读后时间不变。

- OpendirHandle 在 Access 支持 core.InodeRetainer 时借一个真实 inode 引用，Releasedir 归还；raw 分页包装不重复取得引用。删除或覆盖打开目录后 Getattr/fstat 仍读真实 Nlink=0，最后 close 才允许 core 回收。普通打开文件经 DataFile 持有同一生命周期；fillAttr 不把零链接伪装为 1。不以 kernel Lookup 引用模拟 owner，cwd/O_PATH 的独立生命周期未在本步扩展。

- Symlink创建沿用Caller属主、fixed ownership及父setgid策略，mode固定0777；Readlink返回原始target字节、无需打开DataFile。内核处理相对/绝对目标和40次遍历上限；远端调用继续由files按认证namespace路由，target不能改变服务端namespace。

- 字符/块设备Mknod沿用Caller身份、掩码及setgid，Attr.Rdev返回持久设备号；实际设备I/O由客户端Linux内核拥有。默认nodev仍允许保存/查询设备节点，CLI --allow-dev / fuse.allow_dev 显式传dev允许打开；不把设备I/O导向DataFile。TestMountedDevicePolicy用两引擎核对nodev拒绝与dev下自建c1:3读写EOF，b7:123仅stat。

- COMPACTFS_TEST_FUSE=1 的 TestMountedSparseTruncate 用两引擎和真实 Local 后端验证短 ref 扩洞再截短、全洞、多窗口尾引用；关闭 FD、卸载并关闭 core 后重开原卷，逐字节核对及再次扩展读零。FUSE 不自行物化空洞或修补 core 引用，截短错误须经共享语义修复。

- Handle.Lseek 通过打开的 DataFile.Stat 实现保守 SEEK_DATA/SEEK_HOLE：逻辑范围视作 data、EOF 为唯一 hole；空文件和 offset>=EOF 均返回 ENXIO。包括 pending/已 unlink 但仍打开的 inode，不 flush、不扫 manifest、不新增 FD；非法 whence 或超过 MaxInt64 返回 EINVAL，Stat 错误沿 RequestErrno。TestSeek 和双引擎 TestMountedSeekEOFAndOpenUnlink 核对真实 Linux 边界，不能把保守结果描述成精确 extent。

- Node.Create 仅在 Access.Create 已成功发布名字后，以保留 Caller/context values 的独立 completion context 打开首个 DataFile；本地使用 WithoutCancel，远端另限 30 秒。不能因原请求随后中断返回 EINTR，令调用方重试 O_EXCL 得到 EEXIST；completion 的真实错误依 completion context 映射，准入前取消仍遵循原请求。TestCreateCompletesOpenAfterCommitCancellation 通过两引擎真实 core/Namespace 定点取消并验证首个句柄、身份与 deadline，另覆盖后台 EINTR/EIO 和准入前取消；这是未挂载协议回调回归，不能冒充原并发 seed 的已证根因。

- Options.ExclusiveMetadataCache 是 SDK 显式的唯一 writer 保证，默认关闭；只允许 Linux、本地 cached I/O、无 staging、无 history（可选 HistoryEnabled 接口可检测时拒绝），调用方不得同时从其他 SDK/导出/进程修改该卷。该模式统一使用 1 小时 entry/attr/negative dentry TTL，同一挂载的创建更新对应目录项，仍由内核回收 inode/FORGET，不保留无限用户态快照。CLI 在实际持有本地独占 writer 且满足条件时单独接线，不把 SDK 默认改成长 TTL；remote/direct 旧策略不变。
- `metadata_parent_wire_linux_test.go` 在整个 raw 缓存包装之外暂停已经获一小时 TTL 的目录 GETATTR，再经内核 mkdir/rmdir，最后发旧回复。`metadata_parent_wire_attempts_linux_test.go` 按实际 Raw 请求逐次核对恰一个 parent prefence，成功通知返回后才可进入 inner bridge；通知失败不能进入 bridge、失败完整 Snapshot 不变、每 API 恰一次目标修改成功。标准库可重试 EINTR，不能把每 API 通知总数写死为 1；Unique 仅连接内唯一，测试窗口不接受重叠或无归属通知。原正常矩阵与定点首次通知 EINTR 矩阵保留全部晚回复检查，见[重试验证](../../docs/metadata-parent-wire-retry-validation-20261116.md)。三引擎正例的普通 fstat 必须匹配 core，记录实际 GETATTR 次数；仅屏蔽 parent 通知的负控仍保留 epoch，本机 6.12 观察到旧 Nlink/mtime/ctime 缓存，未来内核若独立修复则明确记录探针无区分力。不要用存储内部 gate、FORCE_SYNC 后的新属性或目录 i_version 冒充这个窗口的验证；异步查询独占 dup FD 并自行关闭，自有挂载卸载及 client/Serve join 后才关闭 core/engine，异常清理只强卸自有挂载。
- 修改区间 begin 只返回状态；成功路径 defer nil-safe end，通知失败由 begin 自行平衡 active/epoch，调用方不得再次 end。避免逐请求捕获闭包；metadata_coherence_bench_test.go 只测 RAM/mock 包装层，保留 disabled 路径约2.7ns回退，不换算 FUSE 吞吐或放松通知/TTL边界。
- metadata_coherence.go 在拓扑/xattr/WRITE_CACHE或用户O_DIRECT写回进入 core 前，以协议 NodeID 发 InodeNotify(-1,0) 属性版本 fence；不清数据页、不在回调内发送 EntryNotify/DeleteNotify。通知 ENOENT 表示 inode 已遗忘可继续，其余失败在提交前返回，不能先改 namespace 再忽略通知失败。短锁 epoch/active 覆盖所有 mutation（普通 cached write 在 Linux 返回时（包括错误）自行递增版本，仍记录 interval；显式用户 O_DIRECT/WRITE_CACHE 保留 prefence）。Mount 仅对实际具体 *core.FileSystem 记录 SetAttr 失败不发布新stat字段的保证，此时省去 SetAttr 通知，成功靠内核推进版本，失败flush只发布已可见的size/有序时间，零stamp保留时间；unknown/custom/wrapper（包括嵌入core覆写方法）仍 prefence，不用会被嵌入继承的可选接口宣称安全。Lookup 和内部 READDIRPLUS lookup 的快照仍按全局 epoch/active 校验，跨 epoch 或与任意 mutation 重叠时 AttrTTL 为0；GetAttr 按下述统一时钟检查相关修改域，防止提交前旧态获得长租约。SetAttr/Link 的既有 inode 属性回复没有 GETATTR 式旧版本拒绝，exclusive 下保守返回 AttrTTL0；新建 inode 首 reply 前不能被别的该挂载操作命中，正常返回长 TTL。任何 DB/通知 I/O 均不持 epoch RAM 锁。
- GETATTR 开始只取一个 8B 全局 clock；结束要求 generic 与目标协议 NodeID 的固定 256 槽 stripe 均 active=0，且最近 begin/end 时钟均<=开始 stamp。具体 `*core.FileSystem` 的 raw CREATE 使用 parent stripe；经下述完整资格证明的 RENAME 使用 parent/source stripe。unknown/custom/wrapper CREATE、未通过证明的 RENAME 和其他修改入口仍 generic，包括空通知 ids 的 Write/Writev；所有修改仍保留原全局区间，Lookup/PLUS 规则不收窄。开始前已 active 的修改在结束时仍 active 或已推进时钟，两种情况均拒绝旧 stamp；槽碰撞保守降 AttrTTL0。parent `InodeNotify(-1,0)` prefence 保留，失败只由对应 begin 平衡一次；新 child 首 reply 前不可被已有 GETATTR 命中；RENAME 必须独立证明其既有 source 的受影响属性集合。clock 到 MaxUint64 后再次需推进时永久标记耗尽，GETATTR/Lookup/PLUS 的 AttrTTL 为0，EntryTTL 保留原规则。固定数组 4KiB，不新增 map、inode 引用或 goroutine；GETATTR 保留原两次短 mutex，锁不跨 bridge/通知/I/O。没有新增 option 或 core/Afero/blk 共享设置；契约与同轮验证见[统一时钟验证](../../docs/metadata-getattr-clock-validation-20261114.md)及[JSON](../../docs/metadata-getattr-clock-validation-20261114.json)，整体 XFS 目标仍未达。
- `rename_scope.go` 的交接只能由 Mount 在实际 `*core.FileSystem` + 本次直接构造的标准 `NewNodeFS` 组装中显式启用，不能依据可被 wrapper 嵌入继承的接口猜测。raw RENAME 的全局 epoch/active 包围整个 bridge 调用，直至成功后的 `MvChild`/`ExchangeChild` 完成；`Node.Rename` 只选择并平衡本请求的 GETATTR 属性域，不提前结束外层区间。
- RENAME 收窄要求 flags=0、同一个 parent Node、普通文件、权威 `Nlink==1`、source 具有已分配的非零协议 NodeID，且 source Node 的 core/cache、持久 inode 与 stable type/identity 均匹配；目标既没有缓存 child，也由具体 core 的 Lookup 确认不存在。目录、硬链接、已有或不确定目标、跨父、非零 flags、身份缺失/不匹配和未知 Access 均 generic 回退。证明在任何修改前只读完成，依赖 Linux 同父 rename 持有父目录和非目录 source 的排他 VFS 锁，以及原有唯一 writer 契约；不能同时从 SDK、其他导出或另一挂载修改。
- `Node.Rename` 在通知前建立 parent/source 或 generic 属性域，再保留原 parent/source 的 `InodeNotify(-1,0)`，之后才进入 core；通知失败不提交，失败 begin 自行平衡，成功 begin 才 defer end。模式只保存在本请求的局部 sourceID，碰撞只计一个 stripe，不能清掉并发 generic owner。Node 成功返回前 core 属性已发布，随后按 inode 的 GETATTR 可读最终属性，Lookup/PLUS 仍由外层全局区间覆盖 bridge 名字更新。fork 的只读 `Inode.NodeID()` 返回初始化后不变的协议号，不用 StableAttr.Ino 代替，也不增加 lookup/FH 引用或 pin；FORGET 后通知 ENOENT 的原处理保留。
- `rename_scope_test.go` 用实际 core/标准 bridge 验证资格、fallback、通知失败、碰撞、并发 generic 与 Node-to-bridge 间隙。`rename_scope_mount_linux_test.go` 另在三引擎具体路径中验证 raw TTL 校验后的父/源晚 wire 正负控、通知后提交前相关 TTL0/无关长 TTL 和失败时完整 RAM/持久快照不变；Access wrapper 或未启用已知组装交接的旧 mounted fixture 仍走 generic，不能代替该路径资格。初次失败、诊断修改、运行范围和性能判断分别记录于[RENAME 属性域验证](../../docs/metadata-rename-getattr-scope-validation-20261117.md)，不以单元或正确性通过推断提速。没有新 core/CLI/TOML 选项，Afero/blk、存储确认边界、默认 FUSE 与可选 cpfs transport 保持原有策略。
- exclusive 且 FUSE 协议>=7.28 的 OpenDir 才返回 FOPEN_CACHE_DIR|FOPEN_KEEP_CACHE；Linux 用目录 i_version/mtime 校验页缓存，成功拓扑变更推进 i_version，prefence+零TTL窗口防晚旧属性回复恢复旧mtime租约。跨父移动/交换的目录本身mtime/i_version不变，但虚拟`..`变更，必须在core前对该目录发送InodeNotify(0,0)清其只读目录页；VFS已锁住涉及的跨父子目录，提交前不能重新填充旧`..`。保持默认PLUS，AUTO仍显式可选。缓存不是 fsync/多数提交的确认边界，也不提供跨导出失效。TestMountedExclusiveMetadataLateReply 用真实 statx FORCE_SYNC 门控旧快照及 prefence 后/提交前窗口，覆盖父目录、硬链接、rename、xattr、SetAttr和写；TestMountedExclusiveMetadataDirectoryAndMmap 覆盖三引擎×PLUS/AUTO、热重开零READDIR、同FD rewind、并发枚举/修改、跨父移动和 shared/private mmap。只读校验可直接访问 core；修改只通过自有内核挂载，fixture不得触碰/cpfs。
- Node.Create 对具体本地 `*core.FileSystem` 可通过可选 `OpenCreatedData` 复用成功 Create 返回的权威 Entry，并保留同一 open/topology gate；远端、包装类型和未提供该方法的 Access 仍走 OpenData。go-fuse CREATE 的 `O_EXCL` 新 inode 使用 KnownUnique 登记，lookup/FORGET 和句柄所有权不变；实测见 `docs/metadata-create-open-fastpath-validation-20261116.md`。

- 远端普通文件 O_APPEND 读取 WRITE 当前 status flags（包含 F_SETFL 变更），用 core.AtomicAppender 发布整次请求；本地仍按内核给定 offset，NBD 没有 append。收到不确定提交的 EINTR 原因时返回 EIO，避免重放可能已成功的追加。单次应用 write 仍可能由内核拆为多个请求；FUSE reply 不编码 Meta 分配的 offset。见[双挂载真实验证](../../docs/multiwriter-fuse-append-validation.md)。
