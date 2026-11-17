# 本地 FUSE 元数据缓存

CLI 的本地独占挂载可以让 Linux 保留属性、目录项及已读取的目录页，避免每秒过期后重新穿过 FUSE。它与[远端客户端 RAM 缓存](metadata-client-cache.md)是独立机制：这里要求所有修改都经过同一个挂载，由修改操作使内核缓存失效，不以允许一小时陈旧换取命中率。

[按CREATE父目录限制GETATTR失效的外部筛选](metadata-getattr-scope-validation-20261114.md)显示分散目录请求约减半，但共享目录首对回退超过预定门槛，该 R4 候选没有采用。后续 R5 采用统一时钟，独立的同轮 shared/split CREATE 与 XFS 对照见[验证报告](metadata-getattr-clock-validation-20261114.md)及[JSON](metadata-getattr-clock-validation-20261114.json)；两轮实现和样本分别保留，整体 XFS 目标仍未达。

## 入口与适用范围

`cpfs mount` 默认启用 `--kernel-metadata-cache`，实际打开 core 后再检查资格：必须由该命令持有本地 writer 锁、使用 cached/write-through、没有 raw staging，也没有 history。其他组合保留原有策略：本地默认一秒属性和目录项 TTL，远端为零。默认选项不表示每个配置都启用了长缓存。

```bash
cpfs mount -c ~/.compactfs/work.toml --kernel-metadata-cache=false
```

```toml
[fuse]
kernel_metadata_cache = true
```

`cpfs new` 保存相同字段。SDK 的 `export/fuse.Options.ExclusiveMetadataCache` 默认 false；显式启用时，调用方必须保证挂载是唯一命名空间和数据修改入口，不能同时通过直接操作 Namespace、SDK、Afero、NBD 或第二个挂载修改。Mount 拒绝与 remote、direct、staging 或可识别的 history 组合。FUSE 配置解析本身不建立独占保证，CLI 在存储打开之后才作此断言。

staging/history 的部分拓扑操作可能在名字已提交后因后续同步失败返回 EIO。Linux 不会在所有这类失败上清除 dentry，所以这些组合暂不启用长缓存，不能只延长 TTL。此选项只属于 FUSE，不改变 Afero/NBD、数据库格式、quorum 或持久化边界。

## 失效与并发回复

符合资格的 Linux 挂载使用一小时属性、正目录项和负目录项 TTL；同一挂载的创建会更新对应目录项。修改后的有效期由失效控制；内核仍可自行回收 inode/dentry，go-fuse 的动态节点及 FORGET 生命周期保持。SDK 在其他平台显式选择此模式会被拒绝。

创建、链接、删除、重命名、xattr 和 mmap 写回先进入短暂的 epoch/active 记录，再对相关 inode 发送属性专用失效。负 offset 仅推进内核属性版本并清属性，不丢弃脏页或干净数据页。rename/exchange 还处理源和目标；使用真实 FUSE node ID，不将持久 inode 号误当协议号。通知失败时不进入存储修改，已经 FORGET 的 ENOENT 可以继续。

属性专用失效在修改前阻止旧回复恢复长缓存。LOOKUP 和 READDIRPLUS 内部查询仍按全局 epoch/active 检查，快照期间与任意修改重叠或 epoch 变化时属性 TTL 降为零。GETATTR 使用下面的统一时钟和相关修改域检查，同样防止“已经失效、尚未提交”的旧快照重新长期生效。检查不持锁等待 bridge、通知、数据库或磁盘。普通 cached write 只记录修改区间，Linux 在成功或失败时都会推进属性版本；mmap 页写回和应用 O_DIRECT 仍先发失效。已有 inode 的 Link 和 Setattr 回复属性 TTL 为零，避免其快照长期覆盖并发修改。

GETATTR 开始只在原 mutex 下读取一个 8B 全局 clock，结束在同一 mutex 下检查 generic 与目标**协议 NodeID**的 256 槽 stripe：两者均无 active，且最近修改时钟均不晚于开始 stamp，才保留长 AttrTTL。具体 `*core.FileSystem` 的 raw CREATE 把 GETATTR 修改域限于 parent stripe；新 child 首次回复前不可被既有 GETATTR 命中。下面的 RENAME 通过独立证明选择 parent/source stripe。unknown/custom/wrapper CREATE、未通过证明的 RENAME 和其他修改入口仍更新 generic，包括普通 WRITE/Writev 即使没有通知 ids。修改均推进共享 clock 并保留原全局区间，因此 Lookup/PLUS 不因相关属性域收窄；同槽碰撞只会保守降 TTL。

相关修改若查询开始时已 active，校验时仍 active 则拒绝，否则其 end 已把最近修改时钟推进到 stamp 之后，也拒绝旧快照。CREATE 父目录仍在修改前发送 `InodeNotify(-1,0)`；begin 通知失败自行平衡一次，调用方只在成功后 defer 对应 end。统一 clock 达到 MaxUint64 后再次需推进时永久标记耗尽，GETATTR/Lookup/PLUS 不再授属性租约，EntryTTL 原规则不变。每缓存固定 4KiB 槽数组，无新增 map、inode/FH 引用或 goroutine，GETATTR 仍只有原两次短 mutex；不改变 FORGET、通知、确认边界或 TTL 时长，也不增加公共 core/Afero/blk 配置。

RENAME 的属性域交接只由 Mount 在具体 `*core.FileSystem` 与本次标准 `NewNodeFS` 组装中显式开启；不能由未知 Access 或可继承的 wrapper 接口宣称拥有这条回调链。Node 先捕获 source/target，再通过具体 core 的只读 Lookup 核对：flags 为 0、同一个 parent Node、source 是 `Nlink==1` 的普通文件且拥有非零协议 ID，其 Node 所属 core/cache、持久 inode 与 stable inode/type 均与权威结果一致、没有缓存 target，而且权威查询确认目标不存在。其他 flags、跨父、目录、多链接、已有目标或任一不确定身份均回到 generic。

资格证明依赖原唯一 writer 契约，以及 Linux 同父 rename 在整个文件系统回调中持有父目录与非目录 source 的排他锁；同挂载的 hardlink 或名字修改不能插入证明和提交之间。直接调用 core/Namespace、另一导出或另一独立挂载修改会绕过这一前提，原独占模式已经禁止这些组合；此优化没有新增跨 writer 一致性保证。

raw 仍在整个标准 bridge Rename 前后维护全局 epoch/active，覆盖 Node 回调和随后 `MvChild`/`ExchangeChild`。Node 只负责本请求的 parent/source 或 generic 属性域：先 begin，再发送原有 parent/source `InodeNotify(-1,0)`，成功后才进入 core，返回前完成对应 end。通知失败不提交；parent 通知使 begin 失败时由内部平衡，成功 begin 后由 Node defer end，包含后续 source 通知失败的路径，不重复 end。Node 成功返回时 core 属性已完整发布，按 inode 的 GETATTR 可读取最终值；名字映射更新完之前，Lookup/PLUS 仍受外层全局区间保护，不能提前结束该区间。

两个通知仍使用真实 FUSE 协议 ID。fork 的 `Inode.NodeID()` 只读取初始化后不变的 nodeId，不把 `StableAttr.Ino` 当作协议号，也不增加 lookup/FH 引用、pin identity registration 或阻止 FORGET；已遗忘 inode 的 ENOENT 仍按原规则处理。此处只改变 GETATTR 相关修改域，不增加 core、CLI 或 TOML 选项，不改变默认 `/dev/fuse` 与可选 cpfs transport、Afero/blk、存储格式或同步确认。

直接挂载具体 `*core.FileSystem` 时，Setattr 保留修改区间及回复 TTL0，省去额外属性通知：Linux 成功回复会推进属性版本；这里无 history/staging 的 core 失败路径不会发布本次新属性。flush 只提交前台 GetAttr 已经可见的 size/有序时间，失败的零 WriteStamp 则保留原时间。未知或包装的 Access 继续在 Setattr 前通知，包括嵌入 core 后覆写 SetAttr 的类型；只在 Mount 构造时识别具体类型，不接受可被继承的“安全”接口声明。这样不把任意自定义 Access 的提交后错误行为当成本地 core 已证明的边界。

目录项名字仍由 Linux 成功的拓扑操作更新。回调里不发送会取得父目录锁的 EntryNotify/DeleteNotify。协议至少 7.28 时，为独占模式的 OPENDIR 设置 `FOPEN_CACHE_DIR | FOPEN_KEEP_CACHE`，Linux 根据目录 mtime 和 i_version 判断目录页是否失效；重新打开或 rewind 后会检查修改。跨父移动或交换目录时，还在提交前清除被移动目录的只读目录页，避免其虚拟 `..` 留下旧父 inode。默认保持 READDIRPLUS，`--readdirplus-auto` 仍是单独的显式选择。

core 的后台 chunk 提交必须保留前台已观察到的大小和时间。失败的多 chunk 写可能留下部分 raw 缓冲但没有 WriteStamp；其后提交引用使用 PreserveTimes，不在后台生成新的 ctime。`writeback_times_test.go` 覆盖第二块读取 EIO、同步和三引擎重开，保留原来的部分错误数据语义。

## 验证与限制

`metadata_coherence_test.go` 验证通知失败不修改、修改期间回复无长租约及 epoch 并发。真实内核测试在三个元数据引擎上门控旧 GETATTR，覆盖父目录、硬链接、重命名、xattr 和数据属性，另验证目录缓存命中、修改后 rewind/重开、exchange、跨父目录移动及共享/私有 mmap。

`metadata_getattr_scope_test.go`、`metadata_getattr_clock_test.go` 检查协议 NodeID 与持久 inode 不同、相同父目录/碰撞、其他修改的 generic 回退、失败平衡及 clock 耗尽。`TestMountedExclusiveScopedCreateLateWire` 在三个引擎中暂停已经通过 TTL 校验的旧父目录 GETATTR，完成真实 CREATE/Close 后才释放旧回复，普通 fstat 必须匹配 core；保留 CREATE parent prefence 的传输窗口。它与原 mkdir/rmdir 正负控分别覆盖，不能以状态单测代替实际内核版本 fence。

`rename_scope_test.go` 验证真实 core/标准 bridge 资格、generic 回退、通知错误、stripe 碰撞、并发 generic 与 Node 返回到 bridge 名字更新的间隙；`rename_scope_mount_linux_test.go` 明确启用同一组装交接，并制造协议 ID 与持久 inode 不同的三引擎挂载。它在 raw TTL 校验完成后暂扣父/源旧回复，要求正常 prefence 拒绝旧租约、仅抑制对应通知的负控实际观察旧租约；另检查两个通知后/提交前相关 GETATTR 为 TTL0、无关 inode 可保留长 TTL、raw 全局仍 active，以及通知失败没有 RAM/持久提交。旧 Access wrapper 或未开启交接的挂载夹具仍走 generic，不能替代这条窄路径的真实验证。完整范围、首轮失败和后续诊断、源码/ELF 与性能结论分别见[RENAME 属性域验证](metadata-rename-getattr-scope-validation-20261117.md)；正确性通过不等同吞吐收益或完整 xfstests。

`TestMountedExclusiveMetadataParentLateWireReply` 另把门控放在整个 raw 缓存包装层之外：旧目录属性已经通过 epoch 校验、取得一小时 TTL，随后 mkdir/rmdir 完成，最后才写回旧回复。三个引擎均检查普通 fstat 的链接数、mtime/ctime 和实际 GETATTR 次数。本机 Linux 6.12 上，仅屏蔽父目录通知的负控保留 epoch，却会重新缓存旧链接数；因此不能用目录 `i_version` 或操作完成时的属性失效替代 parent prefence。负控是内核行为探针，未来内核若独立修复旧回复，记录为无区分力；正例始终要求属性正确。这是缓存竞态回归，不是吞吐或持久化基准。

2026-11-13 在 `6.12.0-211.73.1.el10_2.x86_64` 上，普通/race 各六个叶子、十二个窗口通过，均正常卸载并 join；十二个负控窗口实际观察旧租约。最终测试源、ELF、日志及清理凭据在 `/data1/compactfs-parent-wire-k4bww8h_/validation.json`，SHA256 为 `09a481b084cfe0ae585ebba61ffdcf3d115af79c9ce5a846277215f56705f4ef`。复验入口为 `COMPACTFS_TEST_FUSE=1 CGO_ENABLED=0 GOWORK=off go test ./export/fuse -run '^TestMountedExclusiveMetadataParentLateWireReply$' -count=1`；race 使用 `CGO_ENABLED=1` 并增加 `-race`。

[目录GETATTR有界重读诊断](metadata-fuse-getattr-reread-diagnostic-20261113.md)另在外部尝试：首快照跨epoch而TTL0，新stamp无active时仅再读一次bridge。受控窗口证明请求在prefence后发出时可以续租；原请求早于prefence时，即使用户态二读新鲜且输出一小时TTL，内核仍可按原attr_version拒绝。自然P16四卷的两个配对GETATTR均未减少，未达5%资格门槛，候选停止、未合入主线。当前实现不重读 bridge，未通过相关修改域检查的回复仍降为TTL0；不能把用户态长TTL计数当作内核租约被接受，也不据此省去parent通知。

`setattr_cache_test.go` 检查具体 core 省去通知、epoch 仍变化及自定义 Access 保留通知；嵌入 core 但提交后返回 EIO 的实现不能误选优化。`setattr_cache_linux_test.go` 在真实内核中将门控放在 raw 回复、元数据引擎和 backend 层，使 Access 保持具体 core，覆盖三引擎的 chmod/chown/utimens/truncate 晚回复、提交前失败和 pending flush EIO。SDK 包装类型的旧路径测试不能代替这条优化路径的实际覆盖。

完整预热后的命中吞吐、第一次填充的代价和修改吞吐必须分别测量；一小时 TTL 与旧的一秒 TTL 是不同缓存机制，不能称参数完全相同。真实对照结果另行记录，不以单元测试或“没有 RPC”推断已经超过 XFS。当前实现也没有跨导出或分布式内核缓存失效协议。

内核机制按 Linux v6.12 的 [dir.c](https://raw.githubusercontent.com/torvalds/linux/v6.12/fs/fuse/dir.c)、[inode.c](https://raw.githubusercontent.com/torvalds/linux/v6.12/fs/fuse/inode.c)、[file.c](https://raw.githubusercontent.com/torvalds/linux/v6.12/fs/fuse/file.c) 和 [readdir.c](https://raw.githubusercontent.com/torvalds/linux/v6.12/fs/fuse/readdir.c) 核对；发行版内核以实际挂载回归为准。
