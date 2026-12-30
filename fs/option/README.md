# 各导出共用的存储选项

远端 `WithRemote` 可配置 `MetadataCache: &option.MetadataCacheConfig{TTL: time.Second}`，默认 4096 条、8MiB；nil 关闭客户端元数据缓存，但不单独决定服务端一致性。`RemoteConfig.Consistency` 默认为 `strict`，需要放宽读策略时显式设为 `eventual`，并可提供 `HomeEpoch`/`MinSeq` 作为 authority fence。客户端在初次 volume 握手和重连时拒绝旧代或未达到序列的服务；这只是连接门禁，不实现 durable outbox，也不改变写入或 fsync 确认。FUSE/Afero/blk 共享 files 客户端的属性、Lookup、目录页缓存及异步失效。显式缓存允许陈旧；FUSE 普通 Lookup/Getattr 可叠加内核 TTL，在途响应或 eventual 服务可能进一步延迟可见性，配置、生命周期及限制见[客户端元数据缓存](../../docs/metadata-client-cache.md)。

`github.com/lfhy/compactfs/fs/option` 定义公共 `Config` 与 `With*` 选项。
在 `core.New` 中配置一次，再选择 Afero、FUSE 或 blk 导出；切换导出时复用同一份配置代码。
本包不打开资源、不启动 worker，不依赖 core 或具体导出协议。

```go
import (
    "github.com/lfhy/compactfs/fs/chunk"
    "github.com/lfhy/compactfs/fs/core"
    "github.com/lfhy/compactfs/fs/option"
)

// namespace 与 chunks 由应用创建；chunks 包含 backend、codec 和可选 CPU 回退。
shared := []option.Option{
    option.WithChunkSize(4 << 20),
    option.WithChunking(chunk.ChunkingOptions{Mode: chunk.Fixed}),
    option.WithRead(option.ReadConfig{CacheBytes: 128 << 20, Workers: 4, Ahead: 4}),
    option.WithDirectoryPageSize(256),
    option.WithQuotaBytes(100 << 30),
    option.WithStatFSMode("logical"), // 默认 logical；physical 查看真实后端空间
    option.WithMetadataBackup(option.MetadataBackupConfig{}), // 显式开启，需 bbolt 等支持快照的引擎
}
storage, err := core.New(option.Config{Namespace: namespace, Chunks: chunks}, shared...)
if err != nil { return err }
// 停止并关闭导出后，再关闭 storage；最后关闭 raw cache、metadata 和算法资源。
```

选项从左到右覆盖 Config 中的同名设置，最后一个生效；校验与默认值在 core 中统一处理。
`core.Config`、`core.ReadConfig` 和 `core.MetadataBackupConfig` 是这里类型的别名，原来的结构体配置仍可使用。
共享的配置值可复用，实际 namespace、chunk.Store、缓存等资源仍遵守各自所有权约束。
每个活跃引擎独占自己的 chunk.Store；不要把一个正在服务的 Store 重新交给另一个 core 初始化。

| 能力 | 共享 Go 选项 | mount / blk CLI |
| --- | --- | --- |
| 本地元数据引擎 | `WithMetadata(meta.Options{Path: path, Engine: "pebble"})` 或 `Config.Metadata` | `--metadata-engine`、`--metadata-cache-bytes`，storage/block.storage 同名下划线键 |
| 命名空间与对象/算法 Store | `WithNamespace`、`WithChunks` 或 `Config.Namespace/Chunks` | `--metadata`、backend、codec/worker 参数 |
| raw 寻址窗口 | `WithChunkSize` | `--chunk-size` |
| fixed / FastCDC | `WithChunking` | `--chunking`、`--chunk-min/avg/max` |
| 编码对象磁盘缓存 | `WithCache` | `--cache`、`--cache-bytes` |
| 持久 raw 写回缓存 | `WithStaging` | `--writeback`、`--writeback-bytes` |
| 解码内存缓存、预取和 raw 回填 | `WithRead` | `--read-cache-bytes`、`--read-workers`、`--read-ahead`、`--read-raw-refill` |
| 目录句柄分页 | `WithDirectoryPageSize`（默认 256，最大 4096） | `--directory-page-size`，storage.directory_page_size / block.storage.directory_page_size |
| 工作并发与有界队列 | `WithWorkers`、`WithWriteQueue` | `--workers`、`--write-queue` |
| chunk 重试默认值 | `WithChunkRetry` | `--chunk-attempts`、`--retry-backoff` |
| 逻辑容量上限 | `WithQuotaBytes` | `--quota` |
| 容量显示模式 | `WithStatFSMode("logical")` / `Config.StatFSMode`，默认 logical，可选 physical | `--statfs-mode logical\|physical`，storage.statfs_mode / block.storage.statfs_mode |
| 同步至少等待 backend | `WithSyncBackend(true)` | `--sync-mode backend` |
| 远端一致性与 Home writer fence | `WithRemote(RemoteConfig{Consistency: ConsistencyConfig{Mode: "strict"/"eventual", HomeEpoch: "...", MinSeq: n}})` | `--consistency`、`--home-epoch`、`--min-seq`（storage.remote / block.storage.remote） |
| 文件历史（默认关闭） | `WithHistory(HistoryConfig{})` / `WithoutHistory()` | `--history`、`--history-max-versions`、`--history-max-age`、`--history-max-bytes`、`--history-mode`、`--history-journal-bytes`、`--history-journal-codec`，见[文件历史](../../docs/history.md) |
| 自动元数据备份 | `WithMetadataBackup` / `WithoutMetadataBackup` | `--metadata-backup` 及 interval/timeout/retain/prefix 参数 |

`WithCache(nil)` 不注入引擎级编码缓存；若直接在 `chunk.Store.Cache` 上另配了缓存，需同时保持其配置一致。
`WithChunkRetry` 为 Store 中未设置的重试字段填默认值；Store 自身显式设置的值优先。
`WithRead(option.ReadConfig{})` 关闭解码缓存和预取；省略 Read 则采用 core 的默认值。

默认仍为固定分块。需要内容分块时，把共享选项中的 WithChunking 改为：

```go
option.WithChunking(chunk.ChunkingOptions{
    Mode: chunk.FastCDC,
    MinSize: 64 << 10,
    AvgSize: 256 << 10,
    MaxSize: 1 << 20,
})
```

CDC 在固定 raw 窗口内进行，窗口及分块策略在新卷创建时固定，详见[内容分块](../../docs/chunking.md)。
库用户省略 MetadataBackup 默认不启动调度；显式 `WithMetadataBackup(option.MetadataBackupConfig{})`
选择 5 分钟、10 分钟超时、保留 7 份，详见[元数据维护](../../docs/metadata.md)。CLI 默认开启备份。

## 选择导出

| 导出 | 共享引擎入口 | 留在导出层的选项 |
| --- | --- | --- |
| Afero | `compactafero.New(storage, compactafero.Options{...})` | 接口 Context、额外的 SyncBackend 要求 |
| FUSE | `compactfuse.Mount(storage, mountpoint, compactfuse.Options{...})` | 挂载参数、AttrTTL、UID/GID 映射及权限掩码；[权限指导](../../docs/fuse-permissions.md) |
| blk | `blk.Open(ctx, blk.VolumeConfig{FileSystem: storage, ...})` | 卷名、大小、只读、额外同步要求；NBD 网络参数在 blk.Config |

`WithSyncBackend(true)` 是所有导出的最低确认边界；Afero Options 或 blk VolumeConfig
中的 false 不能把它降回 local。共享设置为 false 时，单个适配器或请求仍可要求更强的 backend 同步。
普通 Write 不因此变成同步压缩，要求作用于 fsync / File.Sync / FLUSH / FUA 等同步操作。

各适配器保持原来的生命周期：先停用导出和句柄，再关闭 core，最后关闭注入的资源。
同 inode 不能交给多个独立前端同时维护可变内容；切换导出前应停止旧入口并完成所需同步。
新建另一引擎时重用选项值并重新提供该引擎独占的资源，不能借选项在线改已有卷策略。

## 容量显示

`Config.StatFSMode` / `option.WithStatFSMode(string)` 统一选择 core.StatFS 的统计口径，空值采用默认 `logical`，也可设置 `physical`。它只影响显示，不改变 `WithQuotaBytes` 的写入准入、NBD 卷几何、卷格式或同步边界。

logical 模式使用 1 字节统计单位，inode 容量未知。有逻辑配额时，总量为 quota，空闲和可用均为 `max(quota - logicalUsed, 0)`；未设配额时，总量为 `logicalUsed + physicalFree`，空闲和可用分别采用真实物理空闲和普通用户可用空间，使 `df` 的 Used 对应命名空间逻辑大小。总量随逻辑量和物理占用变化，不是固定压缩倍数预算。后端不支持容量查询且无配额时，仅报告已知逻辑用量和零可用；空卷容量仍未知。

physical 模式使用 4096 字节单位，始终显示真实后端物理池，即使设置了 quota。Linux 和 macOS 的 Local、Prefix 及 RAID0 的池发现/去重及未知能力边界见[对象阵列容量](../../docs/storage-arrays.md#容量与-df)；物理统计包含同文件系统其他使用者，不承诺压缩后的可写量，真实 I/O 错误继续返回。

FUSE 将可选 `core.StatFSProvider` 映射为 Statfs；Afero 没有原生 Statfs 接口，SDK 查询所持 core。blk 同样接受该共享选项，NBD 对外容量仍由持久几何决定，guest 的 `df` 不采用该统计。远程 Access 尚无容量 RPC，保持未知。CLI 使用 `--statfs-mode logical|physical`，TOML 使用 `[storage] statfs_mode` 或 `[block.storage] statfs_mode`。

## 新能力维护

新增共享能力必须提供 Config 字段及相应选项，逐项检查三种导出、CLI/TOML、默认值、持久化边界与示例；
更新根、fs/option 和各 export 的 AGENTS.md 与 codemap。协议专属参数保留在各自导出包。

`export_test.go` 使用同一组选项验证默认 fixed、显式 fixed、FastCDC 三种配置，
通过 Afero、FUSE Node/Handle、blk 卷实际读写，以阻塞编码器检查 backend 同步，
并验证自动备份恢复到新数据库、无原 raw 缓存时的完整读回。FUSE 用例不挂内核文件系统，blk 用例不挂接 NBD 设备。

```bash
CGO_ENABLED=0 GOWORK=off go test ./fs/option ./fs/core ./export/... ./cmd/...
CGO_ENABLED=1 GOWORK=off go test -race ./fs/option ./fs/core ./export/... ./cmd/...
```

目录分页作用于 FUSE 和 Afero 的有限数量读取，blk 通过同一 core 接收设置，但 NBD 无目录枚举请求。
Afero Readdir(-1) 明确请求全部剩余结果，返回切片仍按结果数占用内存；Readdir(n>0) 只在句柄保留一页。

## 元数据引擎与所有权

`option.WithMetadata(meta.Options{Path: "/data1/app/metadata", Engine: "pebble", CacheBytes: 128 << 20})`
允许 core 创建并拥有本地数据库，`storage.Close()` 在 workers 和最终备份结束后同步关闭它。
`Engine: "auto"` 根据已有文件/目录格式识别 bbolt/Pebble/native，新路径默认 bbolt；选择与已有路径不匹配时报错，不能在线转换。
Pebble 的 CacheBytes 仅限制 block cache，当前 Namespace 仍有全量 RAM 索引。

该选项与 `WithNamespace` 互相替换，最后一个生效；直接同时设置 Config.Metadata 和 Namespace 会被拒绝。
选项自身不打开资源；应用须保证同一数据库只有一个活跃写入实例。
继续注入 Namespace 时，core 不会关闭其引擎，由调用方在 core 关闭后释放。
FUSE/Afero/blk 均复用这一入口，切换导出不需要重配元数据。

跨导出测试覆盖三种引擎的 fixed/FastCDC、raw writeback、backend 同步和最终备份，
再恢复到另一种引擎并在无原缓存条件下读回数据；另验证失败初始化与并发 Close 的资源释放。

## RAID / EC 与三个导出

用 `backend.ArrayConfig.Open(ctx)` 或 `backend.NewArray(ctx, options)` 创建对象 backend，
再通过 `WithChunks(&chunk.Store{Backend: objects, Codec: algorithm})` 注入。
FUSE、Afero、blk 都使用此共享 core；无需单独的协议层 RAID 参数。
自动元数据备份也写入该阵列。配置示例和容错边界见[后端指导](../backend/README.md#raid-与-ec-对象阵列)。

`array_export_test.go` 验证三个导出在 EC 成员丢失、进程资源重新打开且无原缓存后仍可读回 gzip 数据，
并拒绝元数据绑定到另一个阵列。FUSE 此处测试 Node/Handle，内核挂载验证另行记录。

## 文件历史与恢复

```go
option.WithHistory(option.HistoryConfig{Mode: "journal", MaxVersions: 64, JournalBytes: 64 << 20})
```

在 core.New 启动前加入共享选项，Afero、FUSE、blk 都生效。默认关闭；开启后每次实际到达 core 的 Write/WriteAt、截断、属性修改、删除、替换重命名和 TRIM 保留操作前版本。Mode=backend 时 Write 返回前等待 backend 和元数据同步；示例选择 journal，保留窗口聚合、追加本地增量，Write 不等待压缩，持久性由 fsync/backend sync 确认。

`storage.CheckpointFile(ctx, inode, label)` 保存当前内容；`storage.HistoryVersions(ctx, meta.HistoryQuery{Path: "/file"})` 分页查询，已删除路径仍可查询。停止导出和所有句柄后，`storage.RestoreVersion(ctx, versionID, parent, name, replace)` 恢复为新 inode；replace=false 拒绝覆盖。直接操作 Namespace 或底层 Engine 不受自动历史保护。关闭 recording 不删除已有记录。

历史保存每个文件的完整引用列表，版本间复用数据对象；不是整个目录树的原子快照，也不是 POSIX unlink-open/hardlink 的补全。块卷保护整个 `/.blk/<name>` 镜像，不能将单个 sector 版本当成 guest 文件系统的一致快照。默认 64 版本/7 天/256 MiB **记录**上限，不包括 backend 历史数据；尚无物理 chunk GC。恢复、备份与限制详见[文件历史](../../docs/history.md)。

HistoryConfig.Mode 默认 backend（每次写远端持久）；journal 需要 Staging，将每次写追加本地日志，fsync 确认本地，Sync/backend/backup/关闭才确认远端历史。日志默认 64 MiB、每 epoch 最多 256 次写，满时 checkpoint 反压；所有导出复用相同逻辑。详细同步、恢复与缓存绑定见[文件历史](../../docs/history.md)。

JournalCodec 默认 minlz，仅压缩本地日志且仅在变小时采用，raw 关闭；backend 算法独立。日志按原文记预算，避免高压缩率导致回放工作无界；stat.history 区分两种字节数。

## 远程文件卷

远程入口包为 `github.com/lfhy/compactfs/fs/cluster/files`。远程卷使用 `files.Open(ctx, option.Config{}, option.WithRemote(option.RemoteConfig{Server: "http://gateway:7420", CredentialsFile: "client.json", DataRoute: "direct"}))`，返回同一个 `core.Access`，可传给 FUSE、Afero 和 blk；停止导出后调用返回值的 Close。远端决定 chunk、缓存、压缩和 fsync 最低边界；客户端不创建本地元数据。CLI 使用 `--server`、`--cluster-credentials`、`--data-route direct|proxy`（TOML `storage.remote`，blk 为 `block.storage.remote`）。Meta/Auth 默认使用独立加权 Raft 自动选主，Gateway 提供入口和跨区域转发，见[运行说明](../../docs/distributed-runtime.md)。

SDK 不读取 CLI 的全局 `-gw` 或 TOML；显式设置 `RemoteConfig.Server`，或使用凭据内的 MetaServer。不要把 `WithRemote` 传给 `core.New`，也不要在远端配置中混入本地 Namespace/Metadata/Chunks/Staging/Cache。完整错误处理和关闭顺序见 [Afero 集群示例](../../export/afero/README.md#连接分布式集群)。

远程凭据可绑定独立命名空间，`files.Open` 自动将 JSON 中的 NamespaceID 与签名卷响应核对。直接传 AK/SK 时同时设置 `RemoteConfig.NamespaceID`；该字段只核对归属。FUSE、Afero、blk 复用同一认证边界，见[多用户隔离](../../docs/namespace-multiuser.md)。

DataVolume 定位与命名空间内容去重在共享 files/chunk 层透明处理，三个导出都不增加 DataVolumeID 或去重参数。卷容量、对象数和分配槽由服务端 `[meta.data_volume]` / `--data-volume-*` 管理；命中跳过编码和上传。direct/proxy 对成功写入窗口保持 RF3 与 Meta 提交边界，eventual Home 不等待全部副本 ACK。读取仍需要 Meta 计划和 STS，格式与容量限制见[逻辑数据卷](../../docs/data-volume.md)。

`Engine: "native"` 使用自研有序 RAM 索引和事务 WAL；所有导出沿同一确认边界，内存与检查点限制见[原生引擎](../../docs/metadata-native.md)。

### 独占目录中的已退休块

嵌入式调用者在能够证明不共享对象、没有外部物理快照且独占元数据时，才可显式开启 `WithPrivateLocalReclaim(true)`。默认关闭，普通挂载、块设备和远程服务不自动启用。参见[配置、回收边界与验证](../../docs/private-local-reclaim.md)。
