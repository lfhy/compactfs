# `/data1` safe-P 可恢复迁移：2026-11-23

本轮只处理 14 个已明确归属的历史测试根，共 10,475 entries / 7,688 普通文件 / 2,780 目录 / 7 symlink / 0 special / 0 hardlink group。普通文件逻辑量为 1,064,745,886 B，xattr pair 为 1。归档根为：

`/srv/compactfs-xfs/disk4/data1-safe-p-20261123.92xlFs0V`

归档中的 `README.md`、`summary.json`、`source-inventory`、`archive-inventory`、`source-final`、`restore-inventory`、四份零差异 compare JSON、删除日志和源清单是当前数据所有者与完整恢复依据；不得作为 scratch 目录。归档根模式为 0700。

## 验证与删除

- 复制前对源做完整 inventory：每普通文件 SHA-256、size、mode、uid/gid、mtime、xattr、硬链接成员和 symlink target；`special=0`。
- 用 `cp -a --reflink=never` 复制全部根到归档，`fsync` 7,688 文件/2,781 目录并 `sync -f`；`SHA256SUMS` 7,688/7,688 通过。
- 源→归档、归档→独立 restore 副本、删除前源→归档共四组 compare 均为 `pass=true`、零 mismatch，compare JSON 字节一致，SHA-256 为 `87ff9a35...91674`。compare 不比较 atime/ctime/dev/ino。
- 删除前两次独立进程/fd 扫描为零命中，`findmnt -R /data1` 候选范围内零挂载，Git worktree 零登记；再次 inventory 与复制前清单完全一致。
- 7 个 symlink 先按清单 target 逐项复核后精确 `unlink`；其余 entry 由精确 manifest 删除器按 size/SHA 复核逐项 `unlink`/`rmdir`，删除日志计 10,468 entries，加 7 symlink 等于源清单 10,475。14/14 源根现均 ABSENT。
- `/data1` `df -B1` used `2,284,899,819,520 → 2,281,361,911,808`，减少 `3,537,907,712 B`；inode `332,475 → 322,000`，减少 `10,475`。这是可恢复跨盘迁移，不是物理擦除，也不是全盘清理完成。

## 访问时间限制

源为 `relatime`。本轮之前人工 `du`、`os.walk` 和 `readlink` 可能已修改部分目录/符号链接 atime，且未记录操作前值；复制与 inventory 也读取了源。因此本轮不声称 atime 保持不变，也不猜测恢复，详见[人工审计记录](data1-manual-audit-atime-20261123.md)。内容、size、权限、uid/gid、mtime、xattr、硬链接成员和 symlink target 已比较。

## 恢复

先停止所有可能引用目标路径的进程并确认目标路径不存在，再用 `cp -a --reflink=never --` 从归档 `data1/<root>` 恢复到 `/data1/<root>`。恢复后重新 inventory，并与 `source-final/manifest.jsonl` 做零 mismatch 比较；不得覆盖既有路径，也不得只凭 `cp` 返回成功宣称恢复完成。归档 `restore/` 当前保留为恢复演练副本，可根据空间策略独立复核后移除，但不能影响主归档。

14 个根和精确数字、工具 SHA、前后容量均见归档内 `summary.json`。`/data1` 仍约 2.28 TB used，主体为活动/受保护数据，不能把本轮 3.28 GiB 的释放外推为已清空磁盘。
