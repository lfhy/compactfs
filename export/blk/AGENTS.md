# blk：NBD 协议与稀疏卷

远端 Access 的可选元数据缓存复用 option.RemoteConfig.MetadataCache / files.Client，nil 为严格查询；CLI使用 block.storage.remote 的 metadata_cache_*。块数据和fsync不走该缓存，镜像属性允许显式TTL的有界陈旧，见[共享说明](../../docs/metadata-client-cache.md)及 option/remote_namespaces_test.go。

继承[根约定](../../AGENTS.md)与 [export 指南](../AGENTS.md)。

## 架构与开发思路

- `protocol.go`、`server.go`、`client.go` 实现 NBD 协商和传输；`volume.go` 将稀疏卷连接到 `fs/core`。
- `attach*.go` 管理 Linux NBD ioctl 与设备挂接；CLI 和 `/dev/cpblk01` 别名管理在 `cmd/`。
- `Config` 是协议服务配置，`VolumeConfig` 是存储卷配置；保持用途明确，不为它们新增中间包。
- 通用存储能力由 fs/option/core.New 配置，VolumeConfig 保留名称、几何、只读及更强的同步要求；FLUSH/FUA 不得削弱共享 SyncBackend。新增共享能力时同时核对 FUSE/Afero、CLI/TOML 和本层用例。
- 卷大小与几何持久化，按 sector/chunk 边界处理随机读写、洞、TRIM 和 WRITE_ZEROES。
- NBD 镜像仍必须是普通文件 inode；共享 namespace 支持 socket/FIFO 不改变卷数据协议。guest 内的 IPC 由 guest 文件系统/内核处理，不将 compactfs 路径节点作为块数据端点。
- namespace 硬链接共享原 inode 及其固定块几何，不因增加名字复制镜像或容量；NBD 协议不新增路径链接操作。guest 文件系统内部的硬链接由 guest 自行管理。
- NBD 对外容量仍由 VolumeConfig 与 EnsureBlockGeometry 固定，不随 backend 物理可用空间或逻辑配额变化。共享 option.WithStatFSMode / --statfs-mode（block.storage.statfs_mode）只选择 core.StatFS 的逻辑/物理显示，默认 logical；SDK 可独立查询，不替代块几何，也不决定 guest 文件系统的 `df`。
- FLUSH/FUA、只读、多连接、失败传播和取消必须覆盖；core 未确认持久化时不得返回成功。
- 内核设备只操作本次拥有且空闲的资源，不依赖 go-fuse、cgo 或外部 nbd-client。
- NBD 服务和卷不负责诊断 listener。CLI 在开始 serve 前通过 storage.Export 显式启动本地 fs/stat；SDK 可单独使用 stat.Listen。诊断通过 Source 借用引擎的统计/日志/同步能力，不要求通用 Access 暴露统计；必须先停止并等待诊断服务，再关闭卷所借用的引擎。

验证：`CGO_ENABLED=0 GOWORK=off go test ./export/blk ./fs/option ./fs/core ./cmd/...`；fs/option 覆盖相同选项下的卷读写、同步和无原缓存的备份恢复。真实设备验证使用新建卷，明确盘符归属后再创建测试文件系统；使用说明见[块模式](../../docs/block.md)。

- DirectoryPageSize 通过统一 fs/option/core 配置可达，CLI 位于 block.storage.directory_page_size；NBD 本身没有目录枚举，该设置不改变卷数据和同步语义。

- `option.WithMetadata(meta.Options)` 选择 bbolt/Pebble/native，由 core 创建和关闭数据库；注入 Namespace 时所有权仍属调用方。选项不打开资源、同库单 writer；三种导出复用同一 core。跨导出回归覆盖 fixed/CDC、raw 同步和跨引擎备份恢复。

- 共享 WithHistory 保护 WriteAt 和 TRIM/WRITE_ZEROES；历史对象是整个稀疏镜像，不保证 guest 应用事务一致。离线恢复分配新 inode，Volume.Open 通过 meta.RestoreOrigin 校验原始不可变几何；不得因新 inode 缺几何而猜测有数据卷可直接初始化。

- 共享 HistoryConfig.Mode=journal 需要持久 Staging，Write 追加日志后返回，fsync/Sync/FLUSH/FUA 必须包含日志同步并遵守共享 SyncBackend；backend 同步/备份先提交全部增量。所有恢复先停导出。跨导出用例覆盖 journal + CDC 和 backend 模式。

- VolumeConfig.FileSystem 接受 core.Access，卷句柄使用 core.DataFile；EnsureBlockGeometry 在共享存储端校验创建资格并持久校验几何，包含历史 RestoreOrigin 的原 inode 记录。blk 不读取 Namespace/Store/Engine，远端与本地遵循相同只读、TRIM 和 FLUSH/FUA 边界。

- NBD 不暴露目录项或 renameat2；共享 core.Access 的 RenameEntryFlags 属于路径导出语义，不改变块协议、块文件 inode 或同步确认。

- 字符/块设备kind及Rdev是共享namespace路径元数据；NBD卷仍必须KindFile，不增加宿主设备节点打开或passthrough。FUSE allow_dev不适用于本层。

- NBD标准协议不提供inode扩展属性请求；卷数据更新沿共享core保留既有Xattrs。应用需要属性时通过自己持有的core.Access调用，不在NBD适配器增设独立属性存储或权限系统。

- NBD WRITE 自带明确块偏移，没有 O_APPEND 或 EOF；远端文件追加不更改块几何、写入、确认或刷新边界。多主机普通块文件系统不可仅凭共享 NBD 就安全并发挂载。
