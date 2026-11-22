# afero：应用内文件系统适配

远端 Access 的可选元数据缓存复用 option.RemoteConfig.MetadataCache / files.Client，nil 为严格查询；不在适配器重复实现。TTL允许有界陈旧，修改/fsync边界不变，见[共享说明](../../docs/metadata-client-cache.md)及 option/remote_namespaces_test.go 的三导出往返/隔离覆盖。

继承[根约定](../../AGENTS.md)与 [export 指南](../AGENTS.md)。

## 架构与开发思路

- `FS` 实现 `github.com/spf13/afero.Fs`，`File` 实现 afero.File 与 io/fs.ReadDirFile。
- Remove/RemoveAll 用共享 Access.Unlink 的 UnlinkAny，保留可删除文件或空目录的语义；FUSE 的文件/目录类型门禁不改变 Afero 的标准接口，blk 无路径删除操作。
- 具体 *FS.Link(oldname,newname) 通过 Access.Link 创建共享 inode 的硬链接；afero.Fs 没有硬链接方法，afero.Linker 指的是 symlink，不得混用。路径删除/改名使用 Unlink/RenameEntry，Stat/Readdir 刷新共享属性后仍保留实际 dentry 名称。
- socket/FIFO 可通过 Stat/Readdir 识别 ModeSocket / ModeNamedPipe，属性与路径操作继续经 Access；OpenFile 对特殊 inode 明确拒绝，不得将 nil DataFile 当普通文件使用。afero.Fs 没有 Mknod 或内核 IPC 接口，SDK 可用 core.Access.Create 保存节点元数据，但不由此创建通信端点。
- afero.Fs 没有原生 Statfs 接口；需要容量的 SDK 调用方可查询所持 core 的可选 StatFSProvider，不在适配器另造容量计算或改变引擎所有权。通过 option.WithStatFSMode("logical") 或 option.WithStatFSMode("physical") 选择共享显示模式，默认 logical；沿用 core 的逻辑用量、配额与物理空间边界。
- `fs.go` 管理命名空间、共享 inode 和适配器生命周期，`file.go` 处理打开标志、偏移、目录游标和同步，路径与错误转换留在本层。
- 不挂 FUSE、不启动 daemon、不复制存储管线；同 inode 在一个 FS 实例中共用一个 core.File，句柄各自保存偏移。
- 通用能力用 fs/option 在 core.New 时设置，包含 fixed/FastCDC、三类缓存、备份、配额和重试。Options 保留 Context/SyncBackend，不能覆盖或削弱共享 core 的持久化要求。新增 core 能力时更新本层示例并与 FUSE/blk 一起验证，不只增加 CLI 参数。
- 普通 I/O 不持有整个 FS 的命名空间锁；共享 inode 锁协调追加、截断、属性与重命名。
- Close/Sync 按配置确认本地或 backend，FS.Close 不关闭调用方传入的引擎；调用方之后依次关闭 core、缓存、元数据和 worker。
- New 不隐式启动诊断；SDK 如需 stat/log/sync 或 pprof，通过 fs/stat.Listen 显式借用引擎。先停止应用及适配句柄，并在关闭 core 前关闭和等待诊断服务；诊断服务不会代为关闭 core。
- Remove/RemoveAll/覆盖 Rename 允许移除已打开 inode 的最后名字；数据句柄通过共享 core.DataFile 保留 orphan，目录通过可选 core.InodeRetainer 保留引用，最后 Close/FS.Close 释放。Stat 继续返回真实 Nlink=0，逻辑配额与 raw pin 由 core 最终回收，不能用保存的假 FileInfo 替代真实生命周期。
- 可运行接入示例维护在 `examples/afero/main.go`，README 区分 SDK With* 与 CLI TOML；更新配置时同步说明 Afero/FUSE 同卷切换所需的 backend、元数据、分块与关闭/排空顺序，并在隔离目录验证双向读回。
- README 的分布式示例通过 files.Open/WithRemote 取得同一 core.Access，显式提供 Gateway 或凭据内入口，不读取 CLI 全局配置；DataVolume 和内容去重由共享层透明处理。本地异步 Write 与远端成功窗口的 RF3/Meta 确认分开说明，不能将本地单数据库 writer 限制套用于多个远端客户端。

验证：`CGO_ENABLED=0 GOWORK=off go test ./export/afero ./fs/option ./fs/core ./fs/meta`，包含实际 afero helpers、io/fs fstest、并发追加、重开与同步失败；fs/option 的跨导出用例覆盖共同选项、阻塞编码器同步和无原缓存的备份恢复。并发变化追加 race。新入口同步更新 codemap 与使用示例。

- 路径遍历使用 Namespace.LookupAttr，避免只查名字却复制完整 chunk 引用；真实 Stat 仍经 core 合并尚未落盘的属性。

- 有限数量的 Readdir/Readdirnames/ReadDir 共用 core.DirectoryPageSize 和 Namespace.ReadDirPage，不预载目录全部 FileInfo。每页单独一致，跨页允许观察并发变化；Seek(0) 重置游标。刷新尚未落盘的打开文件属性并保留页内名字，跳过刷新时已不存在的 inode；并发改名或删除别名后，本页仍可能返回先前观察到的名字。

- `option.WithMetadata(meta.Options)` 选择 bbolt/Pebble/native，由 core 创建和关闭数据库；注入 Namespace 时所有权仍属调用方。选项不打开资源、同库单 writer；三种导出复用同一 core。跨导出回归覆盖 fixed/CDC、raw 同步和跨引擎备份恢复。

- 通过共享 option.WithHistory 开启逐次 WriteAt/截断/删除/替换 preimage，默认关闭；Mode=backend 逐次远端确认，Mode=journal 复用有界增量和既有 Sync/Close 边界。恢复前关闭 FS 和所有句柄，再调用 core.RestoreVersion 或离线 CLI。

- 共享 HistoryConfig.Mode=journal 需要持久 Staging，Write 追加日志后返回，fsync/Sync/FLUSH/FUA 必须包含日志同步并遵守共享 SyncBackend；backend 同步/备份先提交全部增量。所有恢复先停导出。跨导出用例覆盖 journal + CDC 和 backend 模式。

- New 接受 core.Access，同 inode 的共享内容使用 core.DataFile；路径遍历、分页、元数据同步经 Access。RemoveAll 按页收集后序删除项，不要求远端返回完整目录。适配器仍不拥有 Access 生命周期。

- Chtimes精确设置atime/mtime，ctime经共享core/meta更新；Stat.Sys返回meta.Entry包含三时间。默认noatime，Read/ReadAt和目录枚举不产生时间持久更新；不能给读取额外添加每次事务。

- afero.Fs.Rename 只定义普通替换，沿共享 RenameEntry 的 flags=0；没有 renameat2 标志接口。需要 NoReplace/Exchange 的 SDK 调用方使用同一 core.Access.RenameEntryFlags，不能在适配器以两次 Rename 拼装交换。
- 具体 `*FS` 另提供 `EntryVersion`、`RenameCAS`、`RemoveCAS`，走可选的 `core.VersionedPathAccess`；标准 `afero.Fs` 不获得条件语义。`RenameCAS`/`RemoveCAS` 从实际 root-to-parent 链采集目录 token，再重新解析源/目标路径，随后在一个携带 ancestry 的 core 事务中比较祖先与最终 dentry。该事务是提交边界；路径在采样后消失或祖先被移动/替换均返回 typed conflict 与 ESTALE，不能提交到数值 parent inode 的新位置。`RenameCAS` 必须同时传源/目标 token，且不能在这里 flush 源句柄，否则会提前推进客户端观察的 token；调用方先 Sync 到所需 backend 边界再取 token。旧 Access 返回 ENOTSUP。详见[条件命名发布](../../docs/entry-version-cas.md)。

- 实现 afero.Symlinker（LstatIfPossible、SymlinkIfPossible、ReadlinkIfPossible），路径解析复用 core.ResolvePath；中间链接始终跟随，Stat/Open 跟随最后链接，Lstat/Readlink/Remove/Rename/Link 保留最后链接。相对目标从实际 dentry 的父目录解析，绝对目标从当前 Access 根解析，最多跟随 40 次；不得先 path.Clean 折叠 link/..。不执行宿主权限检查。

- Stat/Readdir以ModeDevice（字符另加ModeCharDevice）识别设备，Sys的meta.Entry包含Rdev；Open/OpenFile拒绝设备数据流。SDK可用所持Access.CreateDevice创建元数据，不在应用进程打开宿主设备。

- afero.Fs标准接口没有xattr；应用通过所持core.Access的GetXattr/SetXattr/ListXattr/RemoveXattr访问，不在适配器增加第二份属性存储。Afero普通写入/截短/权限修改保留同inode的现有xattrs，SDK不模拟宿主DAC；边界见docs/xattrs.md。

- 远端 `O_APPEND` 依赖 `core.AtomicAppender`，每次非空 Write 用 Meta 选择的 EOF 和单次提交更新 handle 偏移。远端不支持时返回 EOPNOTSUPP；本地共享 inode 追加、O_SYNC 和 WriteAt 拒绝 append FD 的语义保持。
