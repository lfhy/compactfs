# 条件命名发布与 Entry Version

状态：已实现 Native Go、`core.VersionedAccess`/`core.VersionedPathAccess`、远端 `files.Client`、Afero 便捷接口和应用级条件 rename/unlink。它不是原地整文件 CAS，也不改变 POSIX 路径操作或磁盘 schema。成功只表示 metadata 层的 accepted-image 条件事务，不自动建立 fsync 边界。

## 公开接口

Native 实现位于 `*core.FileSystem`，可选接口为：

```go
type VersionedAccess interface {
    EntryVersion(ctx context.Context, parent uint64, name string) (meta.EntryVersion, error)

    RenameEntryCAS(ctx context.Context,
        parent uint64, name string,
        newParent uint64, newName string,
        source, destination meta.EntryVersion) error

    UnlinkEntryCAS(ctx context.Context,
        parent uint64, name string,
        kind meta.UnlinkKind, expected meta.EntryVersion) error
}
```

`VersionedPathAccess` 在此基础上增加 `RenameEntryPathCAS`/`UnlinkEntryPathCAS`，多接收一组 `[]meta.DentryVersion`。每项记录从根到最终 parent 的一个实际目录 dentry 及其 token；这些比较与最终比较在同一 metadata mutation 中完成。非空列表必须恰好是源、目标最终 parent 的 root-to-parent 链的并集：缺失组件、无关组件、重复、环或与最终 parent 不连通的 token 均返回冲突。

远端条件 rename 即使源与目标指向同一 inode，也必须调用最终 CAS/PathCAS，不能把前置检查视作原子提交；服务端只对不同 inode 的目标执行独立关闭，避免对源文件锁重复加锁。受控竞态与真实 RPC/Local 测试的范围见[同 inode 重命名回归](server-rename-same-inode-20261123.md)。

Afero 具体 `*export/afero.FS` 额外提供：

```go
version, err := view.EntryVersion("/target")
err = view.RenameCAS("/temp", "/target", sourceVersion, targetVersion)
err = view.RemoveCAS("/target", targetVersion)
```

Afero 在最终 CAS 前从实际 root-to-parent 链采集目录 token，并重新解析源/目标路径；若祖先在采样窗口移动或替换，返回 `ESTALE`，而不是把操作提交到解析后的新位置。final CAS 再在同一事务检查这些祖先与源/目标。

标准 `afero.Fs`、FUSE 系统调用和 NBD 没有“带期望版本的 rename/unlink”请求。它们继续使用原有无条件语义；本功能不伪造 POSIX CAS。

## Token 语义

`meta.EntryVersion` 是：

```go
type EntryVersion struct {
    Inode  uint64
    Digest string
}
```

摘要由实际被访问 dentry 的 canonical inode image 计算：

- inode、实际 parent/name、kind、mode、UID/GID、size；
- atime/mtime/ctime；
- 完整 chunk manifest；
- 全部 xattr 的原始 name/value；
- 当前 Nlink。

因此 token 描述“这个路径当前指向的精确状态”，不是 inode 分配代次、单调 revision 或 fsync 凭据。相同状态得到相同 token，元数据引擎重开、复制重放和 canonical snapshot 恢复不改变它。若应用先修改再恢复出一模一样的完整状态，token 会重复；需要严格发生顺序时使用 Authority/history 的持久序号，而不是把该摘要解释为单调版本号。token 也不绑定 VolumeID；跨卷复用必须先拒绝。

Token 不包含 core 打开句柄中的未接收 pending 数据、内核页缓存或远端 FUSE 内核租约。调用方必须把准备发布的数据推进到已接受且需要同步的边界后再取 token。

## 发布流程

推荐的应用发布方式是：

1. 在同卷创建唯一临时 inode，写入完整新内容。
2. 对临时文件执行 backend 级同步；远端 Native/Afero/API 应使用实际能等待数据进入所选后端的那一级同步。
3. 读取临时名称和最终目标的 token。
4. 调用一次 `RenameEntryCAS`；目标 token 为零表示 create-if-absent。
5. 需要命名空间持久确认时再执行 `SyncMetadata` 或 `FS.Sync`，并区分提交成功与同步失败未知结果。

```text
temp inode + synced immutable refs
             |
             | source token + destination token
             v
    one namespace transaction
      compare source
      compare destination
      replace destination dentry
             |
             v
      accepted namespace image
```

源 token 与目标 token 缺一不可。源 token 防止临时路径在应用观察后被另一个 Writer 替换，避免把未观察的 inode 发布到目标；目标 token 防止覆盖观察之后的更新。零源 token 非法，零目标 token 只表示目标名称必须不存在。

## 线性化点与冲突

本地线性化点在 `fs/meta.Namespace` 的同一 namespace mutation lock 中：

1. 按实际 parent/name 解析源；
2. 在同一 `mu` 下比较源 token；
3. 按实际目标 dentry 比较目标 token；
4. 对 path API，逐项确认每个祖先目录仍位于观察到的 parent/name，并检查这些项恰好覆盖源、目标最终 parent 到 root 的完整链；缺失、无关或不连通组件均拒绝；
5. 在同一 topology 事务中删除/替换目标名称并把源名称移入；
6. 只有引擎接受事务后才发布 RAM 索引。

ancestry 把“路径解析”与“最终 parent inode”绑定，避免另一个 Writer 在 adapter 解析 `/pub/x` 后把 `/pub` 移走，导致操作成功但 `/pub/x` 实际未发布。Afero 额外的 re-resolve 关闭 ancestry 采样窗口；最终 meta 事务仍是唯一提交边界。

预检查可以提前拒绝明显陈旧请求，但不能替代最终事务内检查。两个 Writer 用同一目标 token 竞争时，最多一个条件替换能成功；失败方得到 `meta.ErrVersionConflict`，core 边界同时映射 `ESTALE`。普通、无期望的 rename/unlink 保持原行为。

同 inode 两个硬链接之间的 rename 仍是 no-op，但条件请求也会比较客户端观察的目标 token；它不会因 canonical 名称与遍历 dentry 不同而误判。

## 远端协议

`files` 增加：

- `entry_version`：reader 可重连重试的只读查询；
- `rename_entry` 的 `source_expected`/`expected`；
- `unlink` 的 `expected`；
- `VolumeInfo.entry_versioning` capability；
- `VolumeInfo.entry_path_versioning`、`path_guarded` 和 `ancestry` 的可选路径守卫；
- typed version-conflict 标记，使 RPC 错误同时保留 `meta.ErrVersionConflict` 和 `syscall.ESTALE`。

条件 rename/unlink 是不可自动重放的 mutation。响应丢失时调用方不知道是否已提交，必须重新读取并决定是否继续，不能盲目重发。旧服务不声明 capability 时客户端返回 `ENOTSUP`；重连时两个 capability 都不得升降级后静默继续。`path_guarded` 不能发给只声明 `entry_versioning` 的旧 peer。

默认/namespace 文件协议版本仍为 13/14，因为字段和能力是向后兼容的可选扩展；旧 peer 不使用路径守卫。

## 持久化边界

`RenameEntryCAS`/`UnlinkEntryCAS` 成功表示条件在 metadata mutation 中被接受并完成线性化，不自动等于远端数据已上传，也不自动等于本地/后端 fsync。Bolt/native 的异步引擎可以在队列准入后先返回；因此“accepted token/CAS”不是“durable CAS”。

- 临时正文必须在调用前完成所需 Sync；
- 有 raw 写回时，仅 local sync 后仍可能有后台元数据推进，token 会随后台发布变化；
- 需要 backend durable 时等待 backend sync；
- 需要命名空间 crash-durable 时在成功后执行 `SyncMetadata`/`FS.Sync`；
- 同步失败可能发生在已提交之后，调用方必须先回读状态，不能假定未发布。

这与项目既有 `fsync local`、`fsync backend` 和 `compactfs sync` 分层一致，没有把本地接受冒充远端持久化。

## 兼容与验证

没有修改 metadata schema 或卷格式，因此旧卷不需要迁移。验证覆盖：

- bbolt/Pebble/native 的 token 稳定、重开稳定、xattr/link 变化失效；
- 非 canonical 硬链接目标、源 token 陈旧、零源 token、损坏 token；exchange 拒绝 `ExpectedSource`；
- 祖先目录移动后路径 CAS/conditional unlink 在最终事务失败；Afero 在解析窗口内移动祖先时拒绝提交；
- meta、真实 files RPC 和 Afero 都验证两级目录下非空完整 ancestry 的路径发布/删除成功；meta 另覆盖缺失祖先和无关额外祖先拒绝，files/Afero 覆盖移动祖先拒绝；
- core direct/staged 的真实写入、Sync 和条件发布；core 冲突同时匹配 typed conflict 与 `ESTALE`；
- Afero 真实路径替换、消失的已观察名称映射为冲突、stale unlink、backend 同步边界；
- 真实 `net/http + WebSocket` 两客户端竞争：create-if-absent 和已有目标替换都只有一个提交成功，失败方的源名称与正文不受影响；
- 远端 ancestor token 失败负控、同 inode no-op 陈旧 CAS 拒绝、条件 unlink、重连 token 稳定、两个 capability 降级、条件 mutation 丢失回复不重放和 malformed reply 拒绝。

未覆盖：原地整文件 CAS、跨卷 token、Byzantine 元数据源、FUSE ioctl helper、NBD 条件语义、物理掉电下的 fsync 故障注入。需要严格单调对象代次或 exactly-once 重试时，仍应增加持久 revision/idempotency 记录，不能从当前摘要推断。
