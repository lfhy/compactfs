# 在应用内使用 compactfs

导入 `github.com/lfhy/compactfs/export/afero`，将已有 `*core.FileSystem` 适配为真正的
[`afero.Fs`](https://github.com/spf13/afero/blob/v1.9.5/afero.go)。不需要 FUSE 挂载、NBD 设备或 daemon；
继续复用 chunk 去重、codec、缓存、配额和异步上传。产品可 `CGO_ENABLED=0` 构建。

```go
import (
    compactafero "github.com/lfhy/compactfs/export/afero"
    "github.com/spf13/afero"
)

// storage 是应用已创建的 *core.FileSystem。
view, err := compactafero.New(storage)
if err != nil {
    return err
}
defer view.Close() // 生产调用方应检查关闭错误。

if err := view.MkdirAll("documents", 0o750); err != nil {
    return err
}
if err := afero.WriteFile(view, "documents/hello.txt", []byte("hello compactfs"), 0o640); err != nil {
    return err
}
data, err := afero.ReadFile(view, "documents/hello.txt")
```

支持 afero 的 `ReadFile`、`WriteFile`、`Walk`、`NewBasePathFs`、`NewReadOnlyFs` 等工具。
也可以通过 `afero.NewIOFS(view)` 接入标准库 `io/fs`、`fs.WalkDir`、模板和 `http.FS`。
适配器文件还实现 `io/fs.ReadDirFile`。

## 创建持久存储引擎

应用通过公开包组装引擎；下面使用 bbolt 元数据和本地 backend，默认 gzip level 1：

```go
import (
    "context"
    "path/filepath"

    "github.com/lfhy/compactfs/codec"
    compactafero "github.com/lfhy/compactfs/export/afero"
    "github.com/lfhy/compactfs/fs/backend"
    "github.com/lfhy/compactfs/fs/cache"
    "github.com/lfhy/compactfs/fs/chunk"
    "github.com/lfhy/compactfs/fs/core"
    "github.com/lfhy/compactfs/fs/meta"
    "github.com/lfhy/compactfs/fs/option"
)

ctx := context.Background()
engine, err := meta.OpenBolt(filepath.Join(root, "metadata.db"), meta.BoltOptions{})
if err != nil { return err }
defer engine.Close()
namespace, err := meta.OpenNamespace(ctx, engine)
if err != nil { return err }
objects, err := backend.NewLocal(filepath.Join(root, "backend"))
if err != nil { return err }
algorithm, err := codec.NewGzip(1)
if err != nil { return err }
encoded, err := cache.New(filepath.Join(root, "encoded-cache"), 1 << 30)
if err != nil { return err }
storage, err := core.New(option.Config{
    Namespace: namespace,
    Chunks: &chunk.Store{Backend: objects, Codec: algorithm},
    Cache: encoded, // 编码对象的本地磁盘缓存，1 GiB 上限。
},
    option.WithRead(option.ReadConfig{CacheBytes: 128 << 20, Workers: 4, Ahead: 4}),
    option.WithChunking(chunk.ChunkingOptions{Mode: chunk.Fixed}), // 默认固定分块
    option.WithMetadataBackup(option.MetadataBackupConfig{}), // 显式开启 backend 快照
)
if err != nil { return err }
defer storage.Close()
view, err := compactafero.New(storage)
if err != nil { return err }
defer view.Close()
```

上例没有 raw 缓存，文件同步/关闭会等待 backend。需要异步压缩时，在 `core.New` 前
打开 `fs/cache/writer.Store`，通过 `option.WithStaging(raw)` 注入；owner 使用 metadata.db 的绝对路径，
raw 容量至少容纳一个 chunk。上例的编码读缓存通过 `Config.Cache` 注入，设为 nil 可关闭。
原始层不依赖 FUSE，应用内同样先本地持久化，再由后台编码上传，详见[写回说明](../../docs/writeback.md)。
FPGA 或独立算法进程通过 `chunk.Store.Codec` 注入，连接方式见[worker 指导](../../docs/worker.md)。

应用内 afero 直接复用 core 的三类缓存，构造引擎时通过公开配置注入：

| 缓存 | 选项 | 默认值与关闭方式 |
| --- | --- | --- |
| 编码对象本地磁盘缓存 | `option.WithCache` / `option.Config.Cache`，用 `cache.New(root, bytes)` 创建 | 默认不启用；Store.Cache 单独配置时保持一致 |
| 原始 chunk 持久写回缓存 | `option.WithStaging` / `option.Config.Staging`，用 `writer.Open(root, bytes, owner)` 创建 | 默认不启用，nil 关闭；脏数据不可直接删除 |
| 解码内存缓存与顺序预取 | `option.WithRead` / `option.Config.Read` | nil 为 128 MiB/4 workers/4 块预取；`WithRead(option.ReadConfig{})` 关闭缓存与预取 |

`compactafero.Options` 控制 context 和额外同步要求，存储能力统一在 core 创建时配置。
CDC、备份、配额、缓存和重试等使用 [fs/option](../../fs/option/README.md) 的同一组选项；
换成 FUSE 或 blk 导出时复用配置代码。`core.Config` 等原类型是公共配置的别名，仍可使用。

默认 fixed 不执行 CDC。需要内容分块时，在 `core.New` 中显式选择：

```go
option.WithChunking(chunk.ChunkingOptions{Mode: chunk.FastCDC,
    MinSize: 64 << 10, AvgSize: 256 << 10, MaxSize: 1 << 20})
```

`option.WithMetadataBackup(option.MetadataBackupConfig{})` 选用默认自动备份策略；
库用户省略时不调度，`option.WithoutMetadataBackup()` 可覆盖之前的开启选项。
备份包含在 core 的生命周期内，`view.Close` 不会停止它，随后应关闭 core。
分块参数须匹配卷格式，详见[内容分块](../../docs/chunking.md)与[元数据维护](../../docs/metadata.md)。

如果对象 backend 本身也是 Afero，另有可选的 `backend.AferoOptions` 对象缓存，
详见[后端用法](../../fs/backend/README.md)；通常选择一处编码对象缓存即可。

这些 defer 用于展示所有权和逆序关闭；生产应用应汇总各个关闭错误。
`view.Close` 只关闭适配器并使其句柄失效，不关闭传入的 engine。停用顺序是
应用句柄 → view → core → raw cache → metadata → 算法资源；保持算法与元数据可用直到 core 停止。

## 接口与同步

`FS` 实现全部 afero.Fs 方法：Create、Open/OpenFile、Mkdir/MkdirAll、Stat、Remove/RemoveAll、
Rename、Chmod、Chown、Chtimes 和 Name。`File` 实现顺序/定位读写、Seek、Stat、Sync、Truncate、
WriteString、目录枚举和 Close。

- 支持 `O_CREATE`、`O_EXCL`、`O_TRUNC`、`O_APPEND`、`O_SYNC` 和访问模式，保留每个句柄独立的偏移。
- 同 inode 的句柄在一个适配器中共用 core.File；追加位置与实际写入按 inode 同步，普通定位 IO 可并发。
- `ReadAt`/`WriteAt` 不改变偏移，追加句柄的 WriteAt 返回错误；截断扩展区域读零。
- 目录按名称排序，分批读取共用游标；`Seek(0, io.SeekStart)` 重新枚举。
- 路径错误使用 `*os.PathError`，Rename 使用 `*os.LinkError`，可通过 `errors.Is`/`os.IsNotExist` 判断。

```go
view, err := compactafero.New(storage, compactafero.Options{
    Context: ctx,       // 接口没有 context 参数时使用；默认 Background。
    SyncBackend: true, // 如需每次文件同步/关闭都等待 backend。
})
```

| 操作 | 默认有 raw 缓存 | SyncBackend=true，或无 raw 缓存 |
| --- | --- | --- |
| 普通 Write | 接收/入队，不代表已持久化 | 接收/入队，不代表已持久化 |
| File.Sync、File.Close、O_SYNC 写入 | raw 与元数据本地可恢复，压缩仍可后台执行 | 等待该文件后端持久化 |
| FS.Close | 关闭所有适配句柄，本地状态可恢复 | 关闭句柄并等待后台提交 |
| FS.Sync(ctx) | 显式排空到 backend | 同样排空到 backend，无 raw 缓存也可调用 |

共享 `option.WithSyncBackend(true)` 会要求上述同步操作至少等待 backend；
适配器 `Options.SyncBackend=false` 不能降低该要求。

File.Close 失败后句柄可继续检查并重试关闭。FS.Close 开始后所有适配句柄失效，
未成功同步的状态仍可通过再次 FS.Close 重试。使用带取消的 Options.Context 时，先关闭再取消；
迁移或移除 raw 缓存前，应先在停止写入后调用 `view.Sync(ctx)`。

## 当前语义边界

- 这是虚拟根目录。绝对与相对路径都从 inode 1 开始，路径按当前平台分隔符转换并词法清理，`..` 不会越过虚拟根；不读取宿主当前目录。
- 一个 core 使用一个此适配器，应用共享该实例或其 afero wrapper。多个独立适配器，或其他导出同时修改相同 inode 的可变内容，目前没有跨前端的统一打开句柄管理。
- Remove/RemoveAll 以及 Rename 覆盖目标遇到打开句柄返回 `EBUSY`。源文件可在打开时重命名；目标不存在或已关闭时支持原子替换。尚未提供 POSIX 的 unlink 后继续访问语义。
- RemoveAll 会先检查打开目标；`RemoveAll("/")` 清空虚拟根内容并保留根 inode，`Remove("/")` 返回错误。
- 元数据记录 mode/uid/gid/mtime；不实施宿主用户权限检查，不存储 atime，Chtimes 只更新 mtime。FileInfo.Sys 返回无 chunk 列表的 `*meta.Entry` 副本。
- 不实现符号链接、硬链接或额外的 afero 可选链接接口。backend 内部的不可变硬链接导入不等于应用层文件硬链接能力。

开发约定见 [AGENTS](AGENTS.md)，架构与流程见[项目地图](../../codemap/README.md)。

目录分页在创建 core 时通过 `option.WithDirectoryPageSize(256)` 配置（1..4096，零值取默认）。
Readdir(n>0)、Readdirnames(n>0)、ReadDir(n>0) 只保留一页；请求所有剩余结果仍会按结果数分配返回切片。
每页有一致读取边界，整个遍历不维持数据库快照；并发修改后的新名字可能出现在后续页，cursor 之前的新名字需 Seek(0, io.SeekStart) 重读。

也可用 `option.WithMetadata(meta.Options{Path: path, Engine: "pebble"})` 替代注入 Namespace。
此时在 Config 中省略 Namespace，由 core 打开数据库并在 Close 时同步关闭；Afero 本身仍不拥有 core。
`Engine: "auto"` 可识别 bbolt 文件或 Pebble 目录，新库默认 bbolt。备份可跨引擎恢复，详见[元数据维护](../../docs/metadata.md)。
