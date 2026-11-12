# 原子重命名标志

FUSE、共享 `core.Access` 与远端 `files.Client` 支持 `RenameEntryFlags(ctx, parent, name, newParent, newName, flags)`。`flags=0` 是普通替换；`meta.RenameNoReplace` 对任何已有目标返回 EEXIST，包括同路径和同 inode 的另一个硬链接。`meta.RenameExchange` 要求两个名字都存在，在一个元数据事务中交换名字，可以交换不同类型和非空目录。组合标志、未知位及尚未实现的 WHITEOUT 返回 EINVAL。

交换前模拟两侧目录的新 parent，拒绝任一方向形成的祖先环；失败不会发布部分目录树。交换不删除数据引用、不产生 orphan、不释放 quota。两个 inode 的 ctime 与去重后的父目录 mtime/ctime 使用同一 WriteStamp，在同一事务提交；inode 的 atime/mtime 保留，延迟数据任务不能回滚交换后的 ctime。两个 inode 的其他硬链接、打开 FD、共享写状态与后台任务继续归原 inode；之后的数据提交不会恢复旧名字。原生数据库与 Namespace RAM 都只发布完整交换后的拓扑。开启 history 时记录两个实际路径各自的 `exchange` preimage，采用原有 history 同步与保留策略；历史版本记录和随后的拓扑操作仍是两个事务，与普通 rename 的确认边界一致。

远端沿既有 `rename_entry` 控制操作携带 `rename_flags`，只允许 writer，namespace、authority/Gate 和会话验证保持不变。任一侧活动 direct lease 都会阻止实际交换并返回 EAGAIN，已有目标的 NoReplace 直接返回 EEXIST。没有新增数据传输协议或配置项。FUSE 将 Linux `renameat2` 标志传给共享层，仅在成功后由 go-fuse 更新 dentry 缓存。Afero 标准接口只定义普通 Rename；SDK 可直接使用同一 Access 的标志接口。blk 没有目录项重命名操作。

元数据测试覆盖 bbolt/Pebble 的不同类型、非空子树、别名、同路径、两向目录环、真实 native 事务失败回滚、关闭重开以及并发 RAM/native 快照的完整可见性。schema v4 集成回归还比较同/跨父目录时间、延迟写不能回滚 ctime，以及失败事务不提前发布 WriteStamp fence。core 测试覆盖 direct/staging 的打开 FD、写入发布、配额和两种 history 模式的 preimage 恢复；远端测试覆盖角色、旧 FD 和两侧 direct lease。真实内核测试 `TestMountedRenameat2NoReplaceAndExchange` 在两种引擎通过，使用独立临时挂载，不访问已有 `/cpfs`。基于 `c999b685d9a2889f4448ed481e107dc264291627` 加完整 orphan 集成后，全仓纯 Go test/vet/build 与 meta/core/files/FUSE/Afero 完整 race 均通过。本步没有吞吐测量；本组独立测试没有覆盖 symlink，不能由这些测试推导上游 generic/024、025 的所有类型组合已通过。

```bash
CGO_ENABLED=0 GOWORK=off go test ./fs/meta ./fs/core ./fs/cluster/files ./export/fuse
CGO_ENABLED=1 GOWORK=off go test -race ./fs/meta ./fs/core ./fs/cluster/files ./export/fuse \
  -run 'TestRename|TestExchange|TestRemoteRenameFlags|TestDirectLeaseBlocksEitherSideOfExchange' -count=1
COMPACTFS_TEST_FUSE=1 CGO_ENABLED=0 GOWORK=off go test ./export/fuse \
  -run TestMountedRenameat2NoReplaceAndExchange -count=1
```

开启history时，目标检查在history拓扑锁内执行，排在先取得该锁的Link之后。同inode别名也属于已存在目标，`NOREPLACE` 返回 `EEXIST`，不会按普通rename的同inode规则返回成功，也不为这个拒绝操作追加版本。无history的目标检查仍由命名空间事务最终确认。
