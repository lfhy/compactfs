# /data1 46 个旧 CompactFS 测试根清理记录（2026-11-24）

日期：2026-11-24（Asia/Shanghai）。操作主体为 root 主代理；本记录与
[docs/data1-cleanup-20261124a-roots.txt](data1-cleanup-20261124a-roots.txt) 绑定，
该清单由 [顶层安全快照](data1-top-level-safety-snapshot-20261124.md) 前的只读审计确定，
共 46 个历史 CompactFS/cpfs 测试目录，全部不属于受保护的 `datanext2`、jcache、
xfstests、media-gateway、FPGA/QZ、AI/模型、现有 worktree 或活动引用。

## 边界

- 本次是**跨盘可恢复归档 + 精确删除**，不是物理擦除。归档与恢复演练副本都位于 disk4，
  占 disk4 空间；`/data1` 的空间回收只对同一文件系统有效。
- 目标列表是**静态 46 个顶层目录**；操作期间未处理任何其他 `/data1` 项，未触碰
  活动负载、受保护数据、符号链接、worktree 或 UNKNOWN 项。
- 归档完成后不再依赖 `/data1` 源；如需要恢复，以 `restore` 副本或 `data` payload
  为准重新复制回新目录，并逐根核验 SHA。

## 方法与工具

执行器为临时脚本 `/srv/compactfs-xfs/disk4/data1-cleanup-20261124a-state.LCl5Ifj6/relocate.py`
（随状态目录保留，未提交到仓库）：

- 固定列表逐项 `O_NOFOLLOW` 打开，拒绝符号链接根、特殊文件、深度超过 64 的目录。
- 目录经 `/proc/self/fd` 以 `O_NOATIME` 重新打开，读取过程不更新 atime。
- 每个普通文件计算 SHA-256；记录 mode/uid/gid/mtime_ns/size/nlink/rdev 与 xattr。
- 多链接文件要求完整组都在候选集合内，复制时用 `link(2)` 保留硬链接组。
- 复制阶段逐文件写后整体 `sync -f`；删除阶段在删除前再次比对全部 manifest，
  并对 46 个根逐根核对 (dev, ino, mode) 身份后才 `unlink`/`rmdir`。
- 每个阶段失败即停止并保留现场；不做覆盖、不做交换、不删除清单外对象。

## 执行前检查

- 46/46 候选目录存在且为普通顶层目录；扫描无符号链接、无特殊文件。
- 顶层 `/proc` 活动引用复核：候选根命中 0 条。
- `/proc/self/mountinfo` 与 `findmnt -rn` 复核：`/data1` 之下无子挂载。
- 候选中的硬链接组全部自洽（组内成员完整、无指向候选集合之外的硬链接）。
- 归档目标根 `/srv/compactfs-xfs/disk4/data1-cleanup-20261124a.0Ju29uaj`
  为本次新建、复制前不存在同名目录；disk4 为独立 XFS，复制前可用约 3.2 TB。

## 执行与结果

| 阶段 | 结果 |
|---|---|
| scan | 204,561 entries（2,827 目录 / 201,734 文件 / 0 符号链接），449,154,102 logical bytes，5.9 s |
| copy | 201,725 个 inode（9 个硬链接组成员以 `link(2)` 复用），430 MiB 分配，6.6 s |
| verify（源↔归档） | 204,561/204,561 条 SHA、元数据、xattr、硬链接组一致，exit 0 |
| restore 演练 | 复制为 `restore` 后再次 204,561/204,561 一致，exit 0 |
| remove | 46 根身份复核后精确删除 204,561 条，exit 0 |

空间与 inode（df -B1 / `stat -f`）：

| 指标 | 删除前 | 删除后 | 差值 |
|---|---:|---:|---:|
| `/data1` used | 2,281,070,055,424 B | 2,280,463,855,616 B | -606,199,808 B |
| `/data1` free inodes | 380,324,789 | 380,472,788 | +147,999 |

说明：逻辑 449,154,102 B 与分配差值 606,199,808 B 来自块分配与目录/小文件元数据；
同一磁盘上还有其他活动负载（压力采样器、jcache 等）在写，二者不能严格一一对应。

## 归档与状态位置

- 归档 payload：`/srv/compactfs-xfs/disk4/data1-cleanup-20261124a.0Ju29uaj/data`
- 恢复演练副本：`/srv/compactfs-xfs/disk4/data1-cleanup-20261124a.0Ju29uaj/restore`
- 状态/日志/manifest：`/srv/compactfs-xfs/disk4/data1-cleanup-20261124a-state.LCl5Ifj6/`
  （含 `manifest.json`、`log/scan.log`、`log/copy.log`、`log/verify.log`、`log/restore.log`、
  `log/predelete.log`、`log/remove.log`、`log/df-before.txt`、`log/df-after.txt`
  与执行器 `relocate.py`）。

## 未完成与限制

- 本次不处理 `/data1` 上其他数据；主体占用仍是活动的 `datanext2` 系列、jcache 缓存、
  AI/模型与 FPGA/QZ 等受保护负载。
- 归档与恢复副本都在 disk4 同一磁盘上，disk4 单盘故障会同时影响两者；长期保存
  需要额外的第二介质或远端副本。
- 活动引用复核是快照，不能围栏扫描后的新打开；本批根是静态测试目录，运行期间
  未观察到任何候选命中，且删除前最后一次完整 manifest 复核通过。
- 大空闲区间在目录项层面已释放，但 XFS 的块/元数据碎片整理需要单独的 `xfs_fsr`
  或离线处理；本轮未执行。
