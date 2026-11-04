# 元数据备份、压缩与重建

`metadata.db` 是文件名、目录、inode、属性和 chunk 引用的权威索引。
只扫描内容哈希对象无法还原文件名、目录层次和原来的文件偏移。
CLI 的 mount/blk 默认自动备份元数据到当前 backend；旧 `metadata.log` 不读取、不迁移。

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
使用 bbolt `Tx.WriteTo` 的一致只读事务快照，先写临时文件再上传，不直接复制正在修改的 mmap 文件。
快照中 staged 引用的 raw 数据取得独立 pin，上传为 backend chunk，再只修改快照中的引用。
最终发布的备份没有本地 raw 缓存依赖，原卷可继续写入。
生成快照期间的额外 pin 在成功、失败或取消后都释放；pin 不会随 backend 网络速度阻塞元数据退休锁。
实现依据见 [bbolt 的 Hot backups](https://github.com/etcd-io/bbolt#hot-backups)。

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

compact 检查数据库页面、命名空间和卷格式，使用 bbolt Compact 重写活跃键到同目录临时库，
同步、再次校验后原子替换。保留 `metadata.db.pre-compact-<时间>` 供回滚；
输出替换前后字节数。删除空闲页会缩小新数据库文件，回滚副本仍占磁盘空间，确认后由操作者删除。
不是在线 compact，也不做 backend chunk GC。

## rebuild：从 backend 恢复

```bash
compactfs backup list --backend s3://bucket/myvolume
compactfs rebuild --backend s3://bucket/myvolume \
  --metadata /data1/compactfs/metadata.db --volume-id <32位卷ID>

# 恢复特定历史备份，snapshot 使用 backup list 返回的完整对象键
compactfs rebuild --config /etc/compactfs.toml --snapshot metadata/backups/.../....db
```

默认 `--snapshot latest`。backend 存在多个卷且没有指定 ID 时拒绝猜测。
先下载到目标目录临时文件，校验 SHA-256、大小、bbolt 页面、文件树、卷 ID、格式和 codec，
确认所有 fixed chunk 或 CDC 叶子对象在 backend 存在后再替换；CDC 顶层没有独立对象。
任一检查失败，原文件保持可用。
存在的数据库保存为 `metadata.db.pre-rebuild-<时间>`，通过硬链接保留副本后原子 rename，
不会先移走原文件造成目标路径短暂缺失。
对象存在检查不等于对全部 chunk 数据重新解压/哈希校验，数据读取时继续执行相应校验。

本地 metadata 缺失而 backend 已有备份时，mount/blk 提示先 rebuild，避免静默创建空卷。
确实要在同一 backend 创建独立新卷时显式使用 `--new-volume`。
重建恢复的是选定备份的时间点，晚于该点的文件名/目录变更无法只靠 chunk 哈希补回。

当前 metadata schema v3 额外保存持久 parent/name 目录索引，目录分页先等待已接收的修改提交，
不为每一页 fsync。每页使用短事务，避免目录句柄长期阻塞 bbolt mmap 扩容或旧页回收。
索引和 inode 的原子性随数据库快照一起备份、compact、rebuild；加载会校验索引完整性。
开发阶段旧 schema 直接拒绝，不自动迁移；请使用新建的测试卷。
