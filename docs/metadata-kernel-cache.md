# 本地 FUSE 元数据缓存

CLI 的本地独占挂载可以让 Linux 保留属性、目录项及已读取的目录页，避免每秒过期后重新穿过 FUSE。它与[远端客户端 RAM 缓存](metadata-client-cache.md)是独立机制：这里要求所有修改都经过同一个挂载，由修改操作使内核缓存失效，不以允许一小时陈旧换取命中率。

[按CREATE父目录限制GETATTR失效的外部筛选](metadata-getattr-scope-validation-20261114.md)显示分散目录请求约减半，但共享目录首对回退超过预定门槛，候选没有采用；下述主线仍使用全局epoch，不把实验stripe描述为当前能力。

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

符合资格的 Linux 挂载使用一小时属性和正目录项 TTL，负目录项仍不缓存。修改后的有效期由失效控制；内核仍可自行回收 inode/dentry，go-fuse 的动态节点及 FORGET 生命周期保持。SDK 在其他平台显式选择此模式会被拒绝。

创建、链接、删除、重命名、xattr 和 mmap 写回先进入短暂的 epoch/active 记录，再对相关 inode 发送属性专用失效。负 offset 仅推进内核属性版本并清属性，不丢弃脏页或干净数据页。rename/exchange 还处理源和目标；使用真实 FUSE node ID，不将持久 inode 号误当协议号。通知失败时不进入存储修改，已经 FORGET 的 ENOENT 可以继续。

属性专用失效在修改前阻止旧回复恢复长缓存。取快照期间若存在修改或 epoch 变化，GETATTR、LOOKUP 和 READDIRPLUS 内部查询回复的属性 TTL 降为零，防止“已经失效、尚未提交”的旧快照重新长期生效。这个检查不持锁等待数据库或磁盘。普通 cached write 只记录修改区间，Linux 在成功或失败时都会推进属性版本；mmap 页写回和应用 O_DIRECT 仍先发失效。已有 inode 的 Link 和 Setattr 回复属性 TTL 为零，避免其快照长期覆盖并发修改。

直接挂载具体 `*core.FileSystem` 时，Setattr 保留修改区间及回复 TTL0，省去额外属性通知：Linux 成功回复会推进属性版本；这里无 history/staging 的 core 失败路径不会发布本次新属性。flush 只提交前台 GetAttr 已经可见的 size/有序时间，失败的零 WriteStamp 则保留原时间。未知或包装的 Access 继续在 Setattr 前通知，包括嵌入 core 后覆写 SetAttr 的类型；只在 Mount 构造时识别具体类型，不接受可被继承的“安全”接口声明。这样不把任意自定义 Access 的提交后错误行为当成本地 core 已证明的边界。

目录项名字仍由 Linux 成功的拓扑操作更新。回调里不发送会取得父目录锁的 EntryNotify/DeleteNotify。协议至少 7.28 时，为独占模式的 OPENDIR 设置 `FOPEN_CACHE_DIR | FOPEN_KEEP_CACHE`，Linux 根据目录 mtime 和 i_version 判断目录页是否失效；重新打开或 rewind 后会检查修改。跨父移动或交换目录时，还在提交前清除被移动目录的只读目录页，避免其虚拟 `..` 留下旧父 inode。默认保持 READDIRPLUS，`--readdirplus-auto` 仍是单独的显式选择。

core 的后台 chunk 提交必须保留前台已观察到的大小和时间。失败的多 chunk 写可能留下部分 raw 缓冲但没有 WriteStamp；其后提交引用使用 PreserveTimes，不在后台生成新的 ctime。`writeback_times_test.go` 覆盖第二块读取 EIO、同步和三引擎重开，保留原来的部分错误数据语义。

## 验证与限制

`metadata_coherence_test.go` 验证通知失败不修改、修改期间回复无长租约及 epoch 并发。真实内核测试在三个元数据引擎上门控旧 GETATTR，覆盖父目录、硬链接、重命名、xattr 和数据属性，另验证目录缓存命中、修改后 rewind/重开、exchange、跨父目录移动及共享/私有 mmap。

`TestMountedExclusiveMetadataParentLateWireReply` 另把门控放在整个 raw 缓存包装层之外：旧目录属性已经通过 epoch 校验、取得一小时 TTL，随后 mkdir/rmdir 完成，最后才写回旧回复。三个引擎均检查普通 fstat 的链接数、mtime/ctime 和实际 GETATTR 次数。本机 Linux 6.12 上，仅屏蔽父目录通知的负控保留 epoch，却会重新缓存旧链接数；因此不能用目录 `i_version` 或操作完成时的属性失效替代 parent prefence。负控是内核行为探针，未来内核若独立修复旧回复，记录为无区分力；正例始终要求属性正确。这是缓存竞态回归，不是吞吐或持久化基准。

2026-11-13 在 `6.12.0-211.73.1.el10_2.x86_64` 上，普通/race 各六个叶子、十二个窗口通过，均正常卸载并 join；十二个负控窗口实际观察旧租约。最终测试源、ELF、日志及清理凭据在 `/data1/compactfs-parent-wire-k4bww8h_/validation.json`，SHA256 为 `09a481b084cfe0ae585ebba61ffdcf3d115af79c9ce5a846277215f56705f4ef`。复验入口为 `COMPACTFS_TEST_FUSE=1 CGO_ENABLED=0 GOWORK=off go test ./export/fuse -run '^TestMountedExclusiveMetadataParentLateWireReply$' -count=1`；race 使用 `CGO_ENABLED=1` 并增加 `-race`。

[目录GETATTR有界重读诊断](metadata-fuse-getattr-reread-diagnostic-20261113.md)另在外部尝试：首快照跨epoch而TTL0，新stamp无active时仅再读一次bridge。受控窗口证明请求在prefence后发出时可以续租；原请求早于prefence时，即使用户态二读新鲜且输出一小时TTL，内核仍可按原attr_version拒绝。自然P16四卷的两个配对GETATTR均未减少，未达5%资格门槛，候选停止、未合入主线。当前实现仍只将重叠回复降为TTL0；不能把用户态长TTL计数当作内核租约被接受，也不据此省去parent通知。

`setattr_cache_test.go` 检查具体 core 省去通知、epoch 仍变化及自定义 Access 保留通知；嵌入 core 但提交后返回 EIO 的实现不能误选优化。`setattr_cache_linux_test.go` 在真实内核中将门控放在 raw 回复、元数据引擎和 backend 层，使 Access 保持具体 core，覆盖三引擎的 chmod/chown/utimens/truncate 晚回复、提交前失败和 pending flush EIO。SDK 包装类型的旧路径测试不能代替这条优化路径的实际覆盖。

完整预热后的命中吞吐、第一次填充的代价和修改吞吐必须分别测量；一小时 TTL 与旧的一秒 TTL 是不同缓存机制，不能称参数完全相同。真实对照结果另行记录，不以单元测试或“没有 RPC”推断已经超过 XFS。当前实现也没有跨导出或分布式内核缓存失效协议。

内核机制按 Linux v6.12 的 [dir.c](https://raw.githubusercontent.com/torvalds/linux/v6.12/fs/fuse/dir.c)、[inode.c](https://raw.githubusercontent.com/torvalds/linux/v6.12/fs/fuse/inode.c)、[file.c](https://raw.githubusercontent.com/torvalds/linux/v6.12/fs/fuse/file.c) 和 [readdir.c](https://raw.githubusercontent.com/torvalds/linux/v6.12/fs/fuse/readdir.c) 核对；发行版内核以实际挂载回归为准。
