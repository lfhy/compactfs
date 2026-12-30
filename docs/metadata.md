# 元数据引擎、迁移、备份与重建

本地元数据是文件名、目录、inode、属性和 chunk 引用的权威索引。bbolt 使用单个文件，Pebble 和 native 使用各自的数据库目录。
只扫描内容哈希对象无法还原文件名、目录层次和原来的文件偏移。
CLI 的 mount/blk 默认自动备份元数据到当前 backend；旧 `metadata.log` 不读取、不迁移。

本地文件系统行为的验证入口见 [xfstests 元数据兼容性](xfstests-metadata.md)，写入/同步瓶颈的分层测量见[定位工具](storage-bottleneck-diagnosis.md)。兼容性结果和性能结果分别记录。

Meta 专精元数据的职责、当前 direct/代理路径中的等待和后续拆分顺序见[高性能元数据设计](metadata-design.md)；其中目标能力与当前已实现范围分别标注。

## 选择引擎

mount、blk、backup/compact/rebuild、format、quota 支持 `--metadata-engine auto|bbolt|pebble|native`，
以及 `--metadata-cache-bytes 128MiB`（Pebble block cache；0 选默认值）。
默认 auto：已存在的普通文件识别为 bbolt，目录按原生格式识别为 native 或 Pebble；新路径使用 bbolt。
路径与显式类型不一致会报错，修改配置不能直接转换已有数据库。

```toml
[storage]
metadata = "/data1/compactfs/meta-pebble"
metadata_engine = "pebble"
metadata_cache_bytes = "128MiB"
```

块模式使用 `[block.storage]` 的同名字段；维护命令用 `--block`，或直接指定元数据路径。
`compactfs format --json` 与挂载 `stat --json` 都返回实际 `metadata_engine`。
Pebble 的缓存预算不含 MemTable、Namespace、Go runtime 和数据缓存，不能当作总 RSS 上限。
当前生产引擎共用 Namespace 的 RAM 索引，选择 Pebble 不会自动变成按需查询；
`fs/meta/pebble` 仍是独立的低内存研究实现，不可直接使用其数据库目录。
可选的 [native 引擎](metadata-native.md)以自研 RAM 有序树和事务 WAL 替代在线数据库，默认 50ms 同步间隔；其原始键值也在 RAM 中，缓存选项不限制这部分内存。检查点当前需要显式 Compact，期间修改串行等待。

## 双向导出与迁移

先停止写入，`compactfs sync <挂载点或 blk 状态目录>` 等待 backend，再卸载 FUSE 或停止 blk。
迁移期间源库和目标都禁止挂载，命令对两者取得与运行进程相同的所有权锁。

```bash
# bbolt → Pebble；保留源库，只创建新目标
compactfs metadata migrate --config /etc/compactfs.toml \
  --metadata /data1/compactfs/metadata.db \
  --to /data1/compactfs/meta-pebble --to-engine pebble

# Pebble → bbolt
compactfs metadata migrate --metadata /data1/compactfs/meta-pebble \
  --to /data1/compactfs/meta-bbolt.db --to-engine bbolt

# 可独立复制和保存的元数据二进制镜像；配置须匹配源卷 chunk/CDC/cache/backend
compactfs metadata export --config /etc/compactfs.toml --output /data1/backups/volume.db

# 同一镜像可选择任一引擎导入（目标必须不存在）
compactfs metadata import --input /data1/backups/volume.db \
  --metadata /data1/compactfs/imported-pebble --metadata-engine pebble

# 确认迁移结果后切换后续挂载使用的配置；--config 可指定独立配置文件
compactfs config set --key storage.metadata --value /data1/compactfs/meta-pebble
compactfs config set --key storage.metadata_engine --value pebble
compactfs config set --key storage.cache --value /data1/compactfs/cache-pebble
```

metadata export/import/migrate 支持 `--block`、`--timeout` 和 `--json`。
导出、导入及迁移均不覆盖已有目标；失败不会暴露半导入库，源路径与目标不能相同或互相包含。
CLI 不会自动改写配置。新元数据路径应使用新的 raw 缓存目录，原缓存 owner 与旧元数据路径绑定；
迁移后从同一 backend 读回，源库与原缓存保留供核对。不要同时挂载迁移前后的副本进行写入。

保留卷 ID、inode 编号、属性、目录索引、format、fixed/CDC chunk 引用及扩展 bucket 的键值。
完整目录项索引包含硬链接的全部名字；迁移、备份和重建保留多个名字指向同一 inode 的关系，
不会将它们展开为独立文件。逻辑用量和 chunk 引用按唯一 inode 计算，新增名字不重复计费。
Unix 路径 socket/FIFO 的类型与路径属性也随元数据保留；它们没有数据 chunk，恢复不会重建监听进程、连接或 FIFO 消息。导入和检查仍拒绝未知节点类型，以及含 size/chunk 数据的特殊节点，见[格式说明](format.md#命名空间)。
迁移不改 codec、不重新压缩数据、不复制 backend 对象；换 backend 时还须单独复制其对象。
裸引擎 migrate 遇到 staged 引用会拒绝，须先排空；export 通过 core 能 pin/上传残留 raw，
但也需要原 cache/backend 配置，不能恢复从未落盘的 RAM 写入。

镜像保留为二进制 bbolt 容器，不是 JSON。Import 先检查镜像，再在目标磁盘创建原生库、校验、同步后原子发布；
需要镜像、临时工作库和最终库的磁盘空间，当前是离线全量迁移，没有增量追赶或在线双写。
export JSON 的 size/sha256 是镜像字节数/摘要；migrate 中 path 是新库路径，其 size/sha256 仍描述转换所用镜像，
不能用它校验 Pebble 目录或重建后的 bbolt 文件。backend 备份的 SHA-256 在 rebuild 时会验证。

## 自动备份

默认启动后立即运行一次，每 5 分钟再运行一次，正常关闭时处理尾块后再生成最终快照。
同一时刻只执行一个备份任务，失败在下个周期重试。一次默认最多 10 分钟，每卷保留最近 7 份。
通过 `compactfs stat` 查看 `metadata_backup`，`compactfs log` 查看 metadata/backup 事件。

```toml
[storage.backup]
enabled = true
interval = "5m"
timeout = "10m"
retain = 7
prefix = "metadata/backups"
```

块模式配置放 `[block.storage.backup]`。对应参数是 `--metadata-backup`、
`--metadata-backup-interval`、`--metadata-backup-timeout`、`--metadata-backup-retain`
和 `--metadata-backup-prefix`；例如 `--metadata-backup=false` 关闭自动调度。
库用户通过 `core.Config.MetadataBackup` 显式启用，nil 不启动调度。
统一选项为 `option.WithMetadataBackup(option.MetadataBackupConfig{})`，通过 `core.New` 应用于 Afero/FUSE/blk；
`WithoutMetadataBackup()` 关闭调度，详见[公共选项](../fs/option/README.md)。

对象键为 `metadata/backups/<volume-id>/<UTC时间>-<随机数>-<SHA256>.db`。
volume ID 在新命名空间中随机生成并持久保存；不同卷独立保留备份。
两种引擎都输出统一的二进制 bbolt 镜像：bbolt 使用 `Tx.WriteTo`；Pebble 持有一致 Snapshot、以约 8 MiB 的有界批次复制记录到私有镜像。先写临时文件再上传，不直接复制活动 mmap、WAL 或 SST 目录。
快照中 staged 引用的 raw 数据取得独立 pin，上传为 backend chunk，再只修改快照中的引用。
最终发布的备份没有本地 raw 缓存依赖，原卷可继续写入。
生成快照期间的额外 pin 在成功、失败或取消后都释放；pin 不会随 backend 网络速度阻塞元数据退休锁。
bbolt 的实现依据见 [Hot backups](https://github.com/etcd-io/bbolt#hot-backups)。

恢复点只包含已发布到元数据的写入；RAM 中尚未封口的写入不在其中。
`fsync local` 仍然只确认本地持久化，不等待远端备份。
需要可控的远端恢复点时停止写入、`compactfs sync`、卸载，再执行 `backup create`。
备份是完整数据库镜像，需要临时磁盘空间和 backend 带宽，当前没有增量 WAL 备份。
若 backend 与 metadata 位于同一块物理盘，备份不能覆盖整块磁盘损坏；可把 backend 配置为其他盘或 S3。

## 显式备份和查看

```bash
# 列出当前 backend 的全部卷备份；也可 --volume-id 过滤
compactfs backup list --config /etc/compactfs.toml --json

# 停止挂载后手动备份；复用 storage/cache 配置，能处理残留 staged 引用
compactfs backup create --config /etc/compactfs.toml

# 块模式选用 block.storage 与其 backup 配置
compactfs backup list --block --config /etc/compactfs.toml
```

`compactfs format` 显示卷 ID。手动创建、compact 和 rebuild 都取得与 mount/blk 相同的
元数据进程所有权锁；源卷运行时拒绝操作，不绕过正在使用数据库的进程。

## compact：回收空闲页

```bash
# 先卸载 FUSE 或停止 blk
compactfs compact --metadata /data1/compactfs/metadata.db
```

bbolt compact 检查数据库页面、命名空间和卷格式，使用 bbolt Compact 重写活跃键到同目录临时库，
同步、再次校验后原子替换。保留 `metadata.db.pre-compact-<时间>` 供回滚；
输出替换前后字节数。删除空闲页会缩小新数据库文件，回滚副本仍占磁盘空间，确认后由操作者删除。
Pebble 使用原生 Flush/Compact，不复制整个库，不另外生成 pre-compact 副本；SST/WAL 总大小不一定立即变小。
两种引擎都要求离线并持有所有权锁，也不做 backend chunk GC。

## rebuild：从 backend 恢复

```bash
compactfs backup list --backend s3://bucket/myvolume
compactfs rebuild --backend s3://bucket/myvolume \
  --metadata /data1/compactfs/metadata.db --volume-id <32位卷ID>

# 恢复特定历史备份，snapshot 使用 backup list 返回的完整对象键
compactfs rebuild --config /etc/compactfs.toml --snapshot metadata/backups/.../....db
```

默认 `--snapshot latest`。backend 存在多个卷且没有指定 ID 时拒绝猜测。
先下载临时二进制镜像，校验 SHA-256、大小、bbolt 页面、文件树、卷 ID、格式和 codec，
确认所有 fixed chunk 或 CDC 叶子对象在 backend 存在后再替换；CDC 顶层没有独立对象。
任一检查失败，原文件保持可用。
在目标盘构建、校验并同步新库。Linux 用原子 RENAME_EXCHANGE，macOS 对目录数据库使用 RENAME_SWAP。
正常完成时，旧文件或目录保留为 `<metadata>.pre-rebuild-<时间>`。交换后旧库改名失败时保留原暂存位置，并返回错误与旧库路径。
通过 `--metadata-engine pebble` 可把 bbolt 来源备份恢复为新 Pebble 目录，反向亦可；已有目标须保持其原生类型，要换引擎请指定新路径。
对象存在检查不等于对全部 chunk 数据重新解压/哈希校验，数据读取时继续执行相应校验。

本地 metadata 缺失而 backend 已有备份时，mount/blk 提示先 rebuild，避免静默创建空卷。
确实要在同一 backend 创建独立新卷时显式使用 `--new-volume`。
重建恢复的是选定备份的时间点，晚于该点的文件名/目录变更无法只靠 chunk 哈希补回。

当前 metadata schema v6 保存三种 inode 时间、symlink 原始 target、设备类型/rdev 和持久 parent/name 目录索引，目录分页先等待已接收的修改提交，
不为每一页 fsync。每页使用短事务，避免目录句柄长期阻塞 bbolt mmap 扩容或旧页回收。
索引和 inode 的原子性随数据库快照一起备份、compact、rebuild；加载会校验索引完整性。
开发阶段旧 schema 直接拒绝，不自动迁移；请使用新建的测试卷。

## 引擎与二进制交换 API

`meta.Open(meta.Options{Path: path, Engine: "bbolt" 或 "pebble"})` 提供同一 Engine 合约。
`auto` 根据现有普通文件/目录识别；新路径默认 bbolt。bbolt 是文件，Pebble 是独立数据库目录，
不能通过更改 engine 字符串直接打开另一种格式。生产 Pebble bucket 引擎与 `meta/pebble` 的
独立低内存研究 Store 不是同一种数据库格式，带格式标记检测，不能混用目录。

两种生产引擎均支持已有 Namespace/chunk、卷格式、范围目录读取与 Snapshotter。
Pebble 修改用串行 indexed batch，读取用 snapshot；默认每 50 ms 同步 WAL，Sync 明确建立确认边界。
当前 Namespace 的完整 RAM 索引仍保留，不能将独立原型的内存和查询数据套到这个路径。

`meta.Export(ctx, snapshotter, imagePath)` 生成独立二进制镜像，
`meta.Import(ctx, imagePath, meta.Options{...})` 导入新路径，
`meta.Migrate(ctx, sourceOptions, destinationOptions)` 双向转换，
`meta.RestoreBackup(ctx, backend, backupInfo, destinationOptions)` 可将任意来源的 backend 备份恢复到任一引擎。
镜像采用 bbolt 二进制容器，保存所有 bucket 而非 JSON，不要求目标也运行 bbolt。
导出不会覆盖现有镜像，Import/Migrate 也不会覆盖目标库；Migrate 保留源库。
导入在目标盘私有临时库复制和校验，同步后原子发布，不暴露部分导入。
Linux 上新目录通过 RENAME_NOREPLACE 发布，macOS 使用 RENAME_EXCL，目标已存在时拒绝替换。重建已有目录要求原子交换能力。
macOS 上的普通 bbolt 文件仍走已有的文件安装逻辑。文件系统不支持所需操作时直接返回错误，不能删除目标或改用覆盖式 Rename。
交换成功后如果旧库改名或目录同步失败，应先核对新旧两库和返回的实际位置，保留暂存区。其他平台仍不支持目录数据库的原子安装。

在 macOS 临时卷验证并发创建、重建、备份名称冲突及跨引擎恢复可运行以下命令。

```bash
GOWORK=off go test -race -count=4 ./fs/meta -run '^TestDarwin(ExclusiveMetadataPublish|MetadataRebuildPreservesBothVersions)$'
GOWORK=off go test -race -count=1 -timeout=35m ./fs/meta ./fs/option
```

裸 Engine 迁移若引用本地 raw cache 会被拒绝，先 sync backend；core.FileSystem 的 Snapshot
仍可 pin/上传残留 raw 并只改写快照。跨引擎数据对象仍位于同一 backend，迁移不复制 backend 内容。
调用这些维护 API 的应用须取得与挂载相同的独占所有权，不在活动 writer 下替换数据库。

真实挂载双向迁移、跨引擎恢复和百万文件 SIGKILL 验证见[验证记录](verification-metadata-engines-20261104.md)。
