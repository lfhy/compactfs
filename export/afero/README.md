# 在应用内使用 Afero

`github.com/lfhy/compactfs/export/afero` 将 `core.Access` 导出为 `afero.Fs` / `afero.File`，可接本地 `*core.FileSystem` 或远端 files 客户端。应用直接调用文件接口，复用 compactfs 的分块、压缩、去重、缓存和备份，不需要 FUSE 挂载或 daemon，支持 `CGO_ENABLED=0`。DataVolume 引入后，Afero 的文件操作 API 保持不变。

## 先运行一个持久化示例

在 compactfs 仓库根目录执行：

```bash
CGO_ENABLED=0 GOWORK=off go run ./examples/afero /data1/compactfs-afero-demo
```

输出 `hello compactfs`。完整代码在 [examples/afero/main.go](../../examples/afero/main.go)，它使用：

| 设置 | 示例取值 |
| --- | --- |
| 对象 backend | `backend.NewLocal(root/backend)` |
| 元数据 | `WithMetadata` 打开 `root/metadata.db`；auto 新库默认 bbolt |
| 算法与分块 | `codec.NewGzip(1)`，固定 4 MiB raw 窗口 |
| 配额 | 10 GiB 逻辑文件大小 |
| 备份 | 显式启用，上传至同一 backend |
| raw/编码对象磁盘缓存 | 不启用，文件关闭等待 backend |
| 退出 | 先关闭 view，再关闭 core；汇总关闭错误 |

接入独立 Go 模块时添加 `github.com/lfhy/compactfs` 依赖。本文以当前源码 API 为准；使用尚未发版的本地代码时，可在**应用自己的 go.mod** 加本地 replace，无需上级 go.work：

```bash
go mod edit -replace=github.com/lfhy/compactfs=/path/to/compactfs
go get github.com/lfhy/compactfs
```

## Afero 文件操作

下面代码放在成功创建 `view` 之后；引擎初始化、导入和完整错误处理见可运行示例。

```go
if err := view.MkdirAll("documents", 0o750); err != nil {
    return err
}
if err := afero.WriteFile(view, "documents/hello.txt", []byte("hello compactfs"), 0o640); err != nil {
    return err
}
data, err := afero.ReadFile(view, "documents/hello.txt")
if err != nil {
    return err
}
fmt.Println(string(data))
```

支持 `afero.ReadFile`、`WriteFile`、`Walk`、`NewBasePathFs`、`NewReadOnlyFs` 等。使用 `afero.NewIOFS(view)` 可接入标准库 `io/fs`、`fs.WalkDir`、模板或 `http.FS`；适配器文件也实现 `io/fs.ReadDirFile`。

## 连接分布式集群

本地用 `core.New`，远端用 `files.Open` 连接已经部署的 Gateway/Meta，之后仍使用相同的 `compactafero.New` 和 Afero 文件 API。下面是包含导入、错误检查和逆序关闭的函数：

```go
package app

import (
    "context"
    "errors"

    compactafero "github.com/lfhy/compactfs/export/afero"
    "github.com/lfhy/compactfs/fs/cluster/files"
    "github.com/lfhy/compactfs/fs/option"
    "github.com/spf13/afero"
)

func WriteRemote(ctx context.Context) (err error) {
    storage, err := files.Open(ctx, option.Config{},
        option.WithRemote(option.RemoteConfig{
            Server:          "http://127.0.0.1:7420",
            CredentialsFile: "credentials/client.json",
            DataRoute:       "proxy",
        }),
    )
    if err != nil {
        return err
    }
    defer func() { err = errors.Join(err, storage.Close()) }()

    view, err := compactafero.New(storage, compactafero.Options{Context: ctx})
    if err != nil {
        return err
    }
    defer func() { err = errors.Join(err, view.Close()) }()

    if err := view.MkdirAll("documents", 0o750); err != nil {
        return err
    }
    if err := afero.WriteFile(view, "documents/hello.txt", []byte("hello cluster"), 0o640); err != nil {
        return err
    }
    return view.Sync(ctx)
}
```

凭据由集群初始化或账号管理生成；`client.json` 可读写，reader 凭据受服务端只读授权限制。SDK 不自动读取 CLI 的全局 `-gw`、`~/.compactfs/config.toml` 或网关实例 TOML；上例显式给出入口，Server 留空时可用凭据中的 MetaServer。`DataRoute` 默认 `direct`，示例 `proxy` 经入口转发数据，二者的完整性和持久确认边界相同。

NamespaceID 自动取自凭据；显式 `RemoteConfig.NamespaceID` 只核对归属，不能选择另一个用户空间。同空间的多个 AK、多个 Afero/FUSE 客户端可以共享文件，不直接共享本地元数据库；不同空间的文件树、对象和授权隔离。多个独立客户端间的复合操作仍遵守[接口边界](#接口边界)，不能由共享空间推导跨客户端原子追加。

DataVolumeID、编码 hash、canonical codec 和节点位置由共享 files/chunk 层维护，应用不传这些字段，也没有额外的去重开关。写入先按命名空间和原始内容探测，命中直接复用，miss 才编码并上传 RF3；同一内容不会因文件名、压缩算法或物理节点变化而改变去重键。Meta 配置 `[meta.data_volume]` 控制卷分配，不属于客户端 With* 选项。读取仍向 Meta 获取计划和短期 STS，O(1) 只指 RAM 卷路由，见[DataVolume 说明](../../docs/data-volume.md)。

远端不要同时传本地 `Metadata`、`Namespace`、`Chunks`、`Staging` 或 `Cache`；`files.Open` 会拒绝这类混合配置。远端决定卷分块、编码和最低同步边界。客户端元数据缓存默认 nil、严格查询；需要 TTL 时显式设置 `RemoteConfig.MetadataCache`，见[缓存说明](../../docs/metadata-client-cache.md)。连接显式 eventual Home 时设置 `Consistency: option.ConsistencyConfig{Mode: "eventual"}`；默认 strict 不会自动放宽。

远端写入对每个成功窗口确认 RF3 对象和 Meta 提交；多窗口写入出错时仍需处理部分成功。`view.Sync(ctx)` 可显式同步，eventual Home 的成功提交与同步均不表示全部元数据副本已 ACK。停止应用请求、关闭文件句柄后依次关闭 view 和 storage；ctx 应保持有效到同步与关闭完成。`view.Close()` 不会关闭连接、停止 Meta 或关闭 Data 服务。

服务部署见[加权 Raft 部署](../../docs/weighted-deployment.md)与[最终一致模式](../../docs/distributed-consistency.md)。当前 DataVolume 的[卷格式边界](../../docs/data-volume.md#格式和验证范围)要求客户端/服务端版本匹配，旧格式明确拒绝，没有隐式迁移。

## 在哪里配置

**SDK 不读取 `~/.compactfs/config.toml`**。以下表格描述本地应用通过 `core.New(option.Config{...}, options...)` 配置的资源；`compactafero.New` 只负责适配接口。远端使用上一节的 `files.Open`，不在客户端重复创建存储资源。公共选项在 [`fs/option`](../../fs/option/README.md)，FUSE/Afero/blk 共用。

| 能力 | Go 配置 | 默认或边界 |
| --- | --- | --- |
| 元数据 | `WithMetadata(meta.Options{Path: path, Engine: meta.EngineAuto})` | 必须提供元数据；新路径 auto 为 bbolt，已有库自动识别；可选 EngineNative |
| Pebble block cache | `meta.Options{Engine: meta.EnginePebble, CacheBytes: 128 << 20}` | 128 MiB；不是进程 RSS 上限 |
| Backend/算法 | `option.Config.Chunks: &chunk.Store{Backend: objects, Codec: algorithm}` | 由应用创建；`codec.Raw{}` 关闭压缩 |
| 固定窗口 | `WithChunkSize(4 << 20)` | 默认 4 MiB，必须匹配已有卷 |
| 分块策略 | `WithChunking(chunk.ChunkingOptions{Mode: chunk.Fixed})` | 默认 fixed；FastCDC 显式开启 |
| 原始 NVMe 写回 | `WithStaging(raw)` | 默认关闭，需 `writer.Open` 创建 |
| 编码对象磁盘缓存 | `WithCache(encoded)` | 默认关闭，需 `cache.New` 创建 |
| 解码内存缓存 | `WithRead(option.ReadConfig{CacheBytes: 128 << 20, Workers: 4, Ahead: 4, RawRefill: true})` | 省略时采用这些默认值；`ReadConfig{}` 关闭 |
| 并发、排队 | `WithWorkers(8)`、`WithWriteQueue(128)` | 有界队列；默认值由 core 根据运行环境确定 |
| Chunk 重试 | `WithChunkRetry(3, 50*time.Millisecond)` | Store 未显式设置时使用 |
| 容量限制 | `WithQuotaBytes(10 << 30)` | 默认不限，按逻辑文件大小 |
| 后端同步 | `WithSyncBackend(true)` | 有 raw 缓存时默认允许本地恢复边界 |
| 自动元数据备份 | `WithMetadataBackup(option.MetadataBackupConfig{})` | SDK 默认关闭；零配置开启后每 5 分钟、保留 7 份 |
| 目录分页 | `WithDirectoryPageSize(256)` | 默认 256，范围 1..4096 |

`WithMetadata` 由 core 创建和关闭数据库；使用 `WithNamespace` 注入已有命名空间时，元数据库仍由应用负责。不要把同一个数据库交给多个活跃引擎；切换到 Pebble 不会移除当前生产 Namespace 的全量 RAM 索引。

## 开启 NVMe 异步写回

在示例 `run` 中，`root` 已经是绝对路径。在创建 core **之前**打开 raw 缓存并注册关闭：

```go
// 额外导入 github.com/lfhy/compactfs/fs/cache/writer。
metadataPath := filepath.Join(root, "metadata.db")
raw, err := writer.Open(filepath.Join(root, "raw-cache"), 8 << 30, metadataPath)
if err != nil {
    return err
}
defer func() { err = errors.Join(err, raw.Close()) }()
```

给随后原有的 `core.New` 增加选项，其余代码和两个 Close defer 保持原顺序：

```go
option.WithStaging(raw),
option.WithWorkers(8),
option.WithWriteQueue(128),
```

这样注册 defer 后，关闭顺序为 view → core → raw。owner 使用与 `WithMetadata` 相同的元数据绝对路径；容量至少能容纳一个 raw 窗口。core 会在启动时恢复缓存中的待提交数据，不需要应用重新实现队列。

写入先进入有界队列，本地同步后可以由后台继续压缩和上传。clean raw 数据保留为读缓存，需要空间时才淘汰；dirty 数据必须等到 backend 提交和元数据持久化之后才可淘汰。详细边界见[写回指导](../../docs/writeback.md)。

编码对象缓存可独立选择，用 `cache.New(root, bytes)` 创建后传入 `WithCache`；关闭缓存前先停止使用它的 core。通常不需要同时在 chunk.Store 和 backend.Afero 再放重复的编码缓存。

## 启用 CDC 或更强同步

默认固定分块不执行 CDC 扫描。在**创建新卷**时可以加入：

```go
option.WithChunking(chunk.ChunkingOptions{
    Mode: chunk.FastCDC,
    MinSize: 64 << 10, AvgSize: 256 << 10, MaxSize: 1 << 20,
}),
```

raw 寻址窗口保持 4 MiB，后台按内容切分子块。重开时必须匹配原分块参数，见[内容分块](../../docs/chunking.md)。

`compactafero.Options` 仅控制接口 context 和额外同步要求：

```go
view, err := compactafero.New(storage, compactafero.Options{
    Context: ctx,       // 默认 context.Background()
    SyncBackend: true, // 文件同步/关闭等待 backend
})
```

共享 `WithSyncBackend(true)` 会要求所有导出至少等待 backend；适配器不能降低该要求。本地 core 的普通 Write 可能只进入异步提交队列；下面的同步表描述本地路径，远端成功窗口的确认见[分布式接入](#连接分布式集群)。

| 操作 | 有 raw 缓存，默认本地同步 | 无 raw 缓存，或要求 SyncBackend |
| --- | --- | --- |
| File.Sync / File.Close / O_SYNC 写入 | raw 与元数据本地可恢复 | 等待该文件 backend 持久化 |
| FS.Close | 关闭适配句柄，按本地边界同步 | 关闭适配句柄并等待 backend |
| FS.Sync(ctx) | 显式等待后台提交到 backend | 同样等待 backend |

迁移、停用缓存或交给另一个导出前，先停止应用写入并调用 `view.Sync(ctx)`，再关闭 view 和 core。有取消 context 时先关闭再取消。File.Close 失败可检查并重试；FS.Close 开始后句柄失效，未完成同步可再次 FS.Close 重试。

Afero 不隐式监听诊断接口。如需通过 stat/log/sync 或 pprof 观察 SDK 引擎，显式调用 `stat.Listen(path, storage)`，关闭顺序为停止应用请求和关闭 view → `stat.Server.Close()` → core → raw/codec 等依赖。诊断只借用引擎，完整 API 见 [fs/stat](../../fs/stat/README.md)。

## 再用 FUSE 访问同一本地卷

示例使用的持久卷可以直接交给 CLI，不用重新导入文件。应用关闭 view/core 后运行：

```bash
make install
mkdir -p "$HOME/mnt/compactfs-afero"
cpfs mount \
  --backend-type local \
  --backend /data1/compactfs-afero-demo/backend \
  --metadata /data1/compactfs-afero-demo/metadata.db \
  --metadata-engine auto \
  --cache /data1/compactfs-afero-demo/fuse-cache \
  --codec gzip --gzip-level 1 --chunk-size 4MiB --chunking fixed \
  --quota 10GiB \
  "$HOME/mnt/compactfs-afero"
```

`make install` 安装 compactfs 并创建相对 `cpfs` 符号链接；自定义安装路径见[项目 README](../../README.md#快速使用)。在另一终端读取 `~/mnt/compactfs-afero/documents/hello.txt`。挂载内写入后运行 `cpfs sync "$HOME/mnt/compactfs-afero"` 和 `cpfs umount "$HOME/mnt/compactfs-afero"`，等待挂载进程结束，应用即可重开读取。

2026-11-04 已在 `/data1` 的独立测试卷验证以上 bbolt/gzip/fixed 流程：Afero 写入 → FUSE 读写 → sync/卸载 → Afero 重开，双向内容检查通过；项目 README 的 TOML 也经过实际挂载读写验证。这是功能验证，吞吐指标另见[性能总览](../../docs/performance.md)。

| 必须对应的设置 | Afero → CLI |
| --- | --- |
| 数据对象 | `chunk.Store.Backend` → 同一个 `--backend-type` / `--backend`，S3 还需同 bucket/prefix |
| 元数据 | `meta.Options.Path/Engine` → `--metadata` / `--metadata-engine` |
| raw 窗口 | `WithChunkSize` → `--chunk-size` |
| CDC | `WithChunking` → `--chunking` / `--chunk-min/avg/max` |
| 逻辑配额 | `WithQuotaBytes` → `--quota`，策略由各入口配置 |
| 新写入算法 | 示例 gzip level 1 → `--codec gzip --gzip-level 1`；已有对象按引用格式解码 |

新缓存目录要求源卷先排空到 backend。原应用已经启用 raw 写回时，不能在脏数据尚未提交时丢开它；也不能让两个进程同时写同一个元数据库。CLI 有进程所有权锁，SDK 应用须自行排除其他使用者。完整操作也见[项目 README](../../README.md#把-afero-写入的卷用-fuse-挂载出来)。

## 接口边界

- 同一 core 的数据句柄按 inode 共享可变状态；应用内建议共享一个 Afero 实例或其 wrapper。追加等先查属性再写入的复合操作仍由该实例的锁排序，不承诺多个独立适配器间的原子追加。
- 绝对与相对路径都以虚拟根 inode 1 为起点；按组件解析 `..` 与符号链接，保留 `link/..` 的先跟随后退语义，不能越过根，不使用宿主当前目录。
- 支持 OpenFile 标志、追加、定位读写、Seek、Truncate、属性、目录枚举与重命名。`ReadAt` / `WriteAt` 不改偏移，追加句柄不允许 WriteAt，扩展区域读零。
- Remove/RemoveAll 和覆盖 Rename 移除最后名字后，已有文件句柄继续读写和 Stat（Nlink=0）；打开目录保留属性到最后 Close。最后前端 owner 与可变 RAM/raw 持久化任务完成后，core 统一回收 orphan、逻辑配额和缓存 pin。
- 目录按名称排序，有限数量的 Readdir/ReadDir 使用有界页；全部结果请求仍会分配完整结果。跨页不维持数据库快照，Seek(0) 重新枚举。
- mode/uid/gid 与 atime/mtime/ctime 会保存；Chtimes 设置访问和修改时间，修改操作维护 ctime。默认 noatime，读取不更新时间；不执行宿主权限检查。
- 实现 `afero.Symlinker`：`SymlinkIfPossible(target, name)`、`ReadlinkIfPossible(name)`、`LstatIfPossible(name)`。Stat/Open 跟随目标，Lstat/Readlink/Remove/Rename/Link 保留最后链接；中间链接始终跟随。相对目标从实际父目录解析，绝对目标从当前 Access 根解析，最多 40 次，循环返回 `ELOOP`。`O_NOFOLLOW` 拒绝最终普通链接，`O_CREATE` 可创建悬空链接的已解析目标，`O_EXCL` 对已有链接返回存在。目标按原始字节往返（1..4095 字节、无 NUL），链接 mode 固定 `0777`，无独立数据句柄。
- 具体 `*FS` 的 `Link(oldname, newname)` 为同卷非目录 inode 创建硬链接；所有名字共享数据与属性，删除一个名字保留其他链接。`afero.Fs` 没有硬链接方法，`afero.Linker` 是符号链接接口，不能用于此操作。完整备份保留链接关系，按路径历史恢复生成新 inode。
- Stat/Readdir 以 `os.ModeSocket` / `os.ModeNamedPipe` 标识共享元数据中的 socket/FIFO，支持其属性与路径管理；Open/OpenFile 明确拒绝把它们作为普通文件流打开。afero.Fs 没有 Mknod 或内核 IPC 接口，应用需通过 FUSE 路径使用当前主机的 socket/FIFO；[路径持久化不恢复通信状态](../../docs/setup.md#unix-路径-socket-与-fifo)。
- 路径错误为 `*os.PathError`，Rename 为 `*os.LinkError`，可用 `errors.Is` / `os.IsNotExist` 判断。

`export/afero` 是“把 compactfs 作为 Fs 使用”；`backend.NewAfero` 则是“把已有 Fs 作为对象存储”，两者方向不同。后者配置见[后端指导](../../fs/backend/README.md)。备份与双引擎迁移见[元数据维护](../../docs/metadata.md)，开发规则见 [AGENTS](AGENTS.md)。

## 可选文件历史

在共享 `core.New` 中加 `option.WithHistory(option.HistoryConfig{})`，随后 `afero.WriteFile`、WriteAt、Truncate、Remove、Rename 自动保存操作前版本。默认关闭；`HistoryConfig{Mode: "journal"}` 配合持久 Staging 使用本地增量日志，Write 异步聚合、Sync 确认本地（或更强的共享配置）、backend sync/备份提交远端。Mode 默认 backend，每次写等待远端。关闭 Afero 和所有句柄后可通过 `storage.RestoreVersion` 恢复，再创建新 view；同卷 FUSE/NBD 也必须停止。完整用法见[文件历史](../../docs/history.md)。

设备节点可通过所持 `core.Access.CreateDevice` 保存，`Stat/Readdir` 返回 `os.ModeDevice`（字符设备另含 `os.ModeCharDevice`），`FileInfo.Sys().(*meta.Entry).Rdev` 为 Linux 编码设备号。Afero 普通 Open 明确拒绝设备，不访问宿主设备；FUSE 的 `--allow-dev` 仅控制挂载客户端内核。

远端 `OpenFile(..., os.O_APPEND, ...)` 的一次 `Write` 通过 Meta 原子选择 EOF；多个独立客户端可以追加到同一 inode。超过协商的请求上限（默认 4 MiB）会失败；旧 Meta 不支持时也会返回错误。连接中断可能丢失已提交的回复，应用应核对记录 ID 后决定是否重试。参见[原子追加协议](../../fs/cluster/files/README.md#原子追加)。
