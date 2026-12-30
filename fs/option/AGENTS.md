# option：共享存储配置与选项

2026-12-09 `RemoteConfig.WholeFileCoalesce`：远程 scalar whole-file 聚合策略（`Window` 1ns..25ms、`MaxItems` 2..8、`Optional` 控制缺 capability 时 scalar 降级）。`cmd/storage` 的远程 mount/blk 默认构造 25 µs/max 8 的 optional 配置；显式 `on` 为 strict。nil 仍保持 scalar lane，不改变 wire、卷格式、Sync 或 `durable_closed`。`WithRemote` 在安装和每次 apply 时深拷贝，caller 与不同 runtime 不共享可变策略。

远端 `RemoteConfig.MetadataCache` 使用共享 `MetadataCacheConfig`；nil 关闭客户端元数据缓存，但服务端是否严格仍由独立的一致性策略决定。`RemoteConfig.Consistency` 默认 `strict`，可显式设为 `eventual`；`HomeEpoch`/`MinSeq` 是连接和重连时的 authority fence，不启动本地 outbox，也不改变 fsync 边界。`WithRemote` 复制策略值，选项本身不启动订阅；FUSE/Afero/blk 均由 files.Client 执行同一缓存。FUSE 普通路径的内核租约与该缓存可能叠加；TTL 不是无条件端到端时限。条目/字节预算、TTL 和跨导出验证见 metadata_cache_test.go、remote_namespaces_test.go 与[使用说明](../../docs/metadata-client-cache.md)。

继承[根约定](../../AGENTS.md)与 [fs 指南](../AGENTS.md)。

## 架构与开发思路

- `Config`、`ReadConfig` 和 `MetadataBackupConfig` 是 FUSE、Afero、blk 共用的存储配置；`Option` 在 `core.New` 启动引擎前应用，按传入顺序覆盖同名设置。
- 生产代码不依赖 core、export 或 cmd，不创建引擎、不打开资源、不启动后台任务；默认值、跨字段校验和卷格式核对由 core 完成。跨导出集成测试使用外部 option_test 包。
- `With*` 只设置配置；资源指针由调用方提供并保留所有权，不能为修改 codec/backend 复制含锁和计数器的 chunk.Store，也不能修改已经运行的引擎。
- 可重用的选项不能在应用后共享可变的 Read/MetadataBackup 配置副本；缓存、命名空间、chunk.Store 等实际资源仍须遵守各自的并发与单所有者约束。
- 新增通用能力必须在这里提供明确选项，并检查 `export/fuse`、`export/afero`、`export/blk`、CLI/TOML 的可达性、默认值、持久化边界及验证覆盖；协议专属参数留在对应导出包。
- CDC 必须显式启用，零配置保持 fixed；备份 nil 关闭，显式开启后采用 core/meta 的默认调度。
- socket/FIFO 复用 core.Access.Create 的节点类型，不新增 With/CLI/TOML 开关；FUSE Mknod 提供宿主内核入口，Afero 识别和管理元数据并拒绝普通数据打开，blk 仍只导出普通稀疏镜像。通信状态不进入 chunk、历史或备份，只有节点元数据沿原确认边界保存。
- 硬链接复用 Access.Link/Unlink/RenameEntry，无新增 With/CLI/TOML 开关；FUSE 提供 ln，具体 Afero FS 提供 Link，blk 继续打开普通文件 inode，链接不会创建另一份块几何或重复计入逻辑 quota。三种导出仍共用原格式和同步边界。

验证：`CGO_ENABLED=0 GOWORK=off go test ./fs/option ./fs/core ./export/... ./cmd/...`；涉及资源生命周期或同步边界时追加相关 race。新增选项同步更新 [README](README.md)、各导出示例及 codemap。

- WithDirectoryPageSize/Config.DirectoryPageSize 设置 FUSE/Afero 的每句柄分页，默认 256、最大 4096；CLI mount/blk 绑定各自 storage.directory_page_size。NBD 不使用目录页，但不能再在导出侧另设一套存储参数。

- `option.WithMetadata(meta.Options)` 选择 bbolt/Pebble/native，由 core 创建和关闭数据库；注入 Namespace 时所有权仍属调用方。选项不打开资源、同库单 writer；三种导出复用同一 core。跨导出回归覆盖 fixed/CDC、raw 同步和跨引擎备份恢复。

- RAID/EC 通过 WithChunks 注入 backend.Array，三个导出共用，不新增转发选项。array_export_test.go 覆盖无缓存降级读取与错阵列拒绝；同卷备份同样走阵列。
- Config.StatFSMode / WithStatFSMode(string) 统一容量显示，默认 logical，可选 physical；CLI --statfs-mode 和 storage.statfs_mode / block.storage.statfs_mode 共用接线。logical 有 quota 时显示独立额度，无 quota 时总量为已知逻辑用量加物理空闲，后端容量未知只返回逻辑用量/零可用；physical 始终报告真实物理池，不被 quota 遮盖。仅影响显示，不改变配额准入、格式或 NBD 几何；FUSE 映射 Statfs，Afero SDK 查询 core，blk 也可通过同一 option 查询 core。

- WithHistory/WithoutHistory 共用 HistoryConfig，默认 nil；Mode 默认 backend，逐次确认远端；journal 需要持久 Staging，有界追加增量并遵循普通 fsync 边界，JournalBytes 默认 64 MiB。值按应用复制；未提交日志不能直接禁用，先 backend sync。跨导出测试覆盖两模式、CDC、双引擎和无原缓存备份恢复。

- HistoryConfig.JournalCodec=minlz/raw 仅控制本地日志 block，默认轻量 MinLZ 只保留更小的输出；按原文计 JournalBytes，主 chunk/worker 算法保持独立，不能误报其吞吐为 gzip 编码吞吐。

- WithRemote/RemoteConfig 统一三个 export 的服务地址和角色凭据；由 files.Open 选择远程 Access，core.New 显式拒绝 Remote，不能误开本地元数据。远程连接不启动本地 namespace/backend/cache；CLI mount/blk 使用 storage.remote / block.storage.remote。
- 远端使用文档须明确 SDK 不读取全局 -gw/TOML；DataVolume 的 bytes/objects/slots 属于 Meta 服务配置，不增加客户端 With*。Afero 完整连接/逆序关闭示例与本地异步同步表分开，成功写入窗口仍遵守 RF3/Meta 提交及 eventual Home 边界。

- RemoteConfig.DataRoute 默认为 direct，proxy 经接入服务的 /nodes 转发；三个 export 和 mount/blk 共享参数，不引入客户端 Namespace。

- RemoteConfig.NamespaceID仅核对已认证归属，不能选择其他空间；凭据文件自动传递固定scope到files.Client，同一Remote入口用于FUSE/Afero/blk。客户端不创建本地metadata.Namespace。

- WithChunkAdmission是所有export共用的可选后台chunk准入回调，构造前应用；nil保持原路径。多namespace组装方共享全局预算并绑定各自scope，不在FUSE/Afero/blk重复实现。

- `WithPrivateLocalReclaim` 默认关闭。仅自管单默认命名空间、本地独占后端、固定块和后端同步可以使用。新配置不能隐式为共享目录开启回收。约束见[使用说明](../../docs/private-local-reclaim.md)。
