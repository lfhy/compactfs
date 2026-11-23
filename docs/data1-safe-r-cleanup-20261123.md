# `/data1` A 级可恢复清理（2026-11-23，round r）

本轮只处理上一轮只读审计列出的 A 级 8 个精确路径。它们先完整复制到 disk4
的唯一 no-replace 归档并验证，然后才从 `/data1` 删除。全程没有遍历或机械清空
父目录，没有触碰 B 级 registered worktree、C 级历史证据或 D 级活动/用户数据。

## 结论

- 归档：`/srv/compactfs-xfs/disk4/data1-safe-r-20261123T062319Z-3c2135ae`
- 8 个根、12 个普通文件、117,682,725 logical bytes、117,706,752 B 源分配块。
- 删除前 payload SHA-256 12/12；独立删后复核仍 12/12，`payload-SHA256SUMS` OK。
- 归档 `checksums.sha256` 27/27 OK；归档是当前数据所有者，不是 cleanup 垃圾。
- `/data1` used：`2,285,239,664,640 -> 2,285,121,892,352 B`，观测减少
  `117,772,288 B`；inode：`338,204 -> 338,188`，减少 16。
- 8/8 源根 ABSENT。B/C/D 未处理；`/data1` 仍是约 2.285 TB，主体是受保护/活动
  用户数据，不能把本次小回收写成全盘清理完成。
- 这是跨文件系统可恢复迁移，不是物理擦除。

## 首次执行的失败保留

runner 的第一次删除阶段先成功 unlink 了 12 个文件，然后在删除第一个空
`__pycache__` 时主动停止：unlink 子文件改变了父目录 mtime，目录身份复验因此失败。
该失败没有被覆盖或改写成“一次全成功”：

- 归档 `SUMMARY.json` 保存 `delete_failures`；
- 归档 `evidence/delete-failures.txt` 原样保存该失败路径；
- 独立复核确认四个目录已空、payload 12/12 在归档中存在且哈希一致后，只对四个
  精确空目录执行 `rmdir`；没有 recursive source removal、`rm -rf` 或 `find -delete`。
- 最终结果和新旧 df 记录在 `COMPLETION.json` / `COMPLETION.md`，原 failure evidence
  继续保留，不能把最终完成写成首次命令零错误。

## 处理的精确路径

| 原路径 | 类型 | 分配块 B |
|---|---|---:|
| `/data1/compactfs-eventual-fuse-aeb8-j0oc6m54/__pycache__` | 生成缓存目录，1 文件 | 40,960 |
| `/data1/cpfs-mw-evidence-329bfab-kSU5Cw/src/scripts/__pycache__` | 生成缓存目录，1 文件 | 147,456 |
| `/data1/spdk-array-raid0-validation-173v3d_u/__pycache__` | 生成缓存目录，5 文件 | 77,824 |
| `/data1/xc-ipafw3d9/__pycache__` | 生成缓存目录，1 文件 | 16,384 |
| `/data1/cpfs-mw-evidence-a29db58-BKI20a/bin/compactfs` | 重复 ELF | 57,221,120 |
| `/data1/cpfs-mw-evidence-329bfab-kSU5Cw/client-check` | 测试 ELF | 30,076,928 |
| `/data1/cpfs-mw-evidence-bd7d4b6-Uh5vCi/client-check` | 相同测试 ELF | 30,076,928 |
| `/data1/cpfs-weighted-crosshost-20261109-final-attempt1.json` | 无引用旧完成件 | 49,152 |

`a29` 顶层 ELF 与保留的 `src/bin/compactfs` 同为
`b5a066b4419838c54fc86e35283dea6251d051850328bc9a5c3a0d2ead5c57e8`；两份
`client-check` 同为
`d71ad55daf1fff4926dc2faf9a26543d999f1d73938d51b96bed708ded9f2895`。

## 安全门禁

复制前和发布后删除前都重新核对了：

- 12 个文件均为 regular、non-symlink、`nlink=1`；4 个目录只有普通文件子项；
- 源与归档的 SHA-256、size、mode、mtime ns、UID、GID、xattr 一致；
- 无候选 process cwd/root/exe/fd/maps/cmdline 精确引用；
- 无候选子树额外 mount；`/data1` 为 `/dev/nvme3n1` XFS；
- 当前跟踪的 `fs/ cmd/ conf/ export/ codec/ utils/ scripts/` 与 `go.mod/go.sum`
  没有这 8 个精确路径的生产引用；
- disk4 与 `/data1` 为不同设备，归档 root `0700 root:root`；
- 发布后再次复核 source manifest，才允许 unlink/rmdir。

第一次失败的 staging 没有被误当归档：在确认其 12/12 payload 与已发布归档逐文件
SHA 相同后，用精确文件 unlink/目录 rmdir 删除；记录在 `ABANDONED_STAGING.json`。

## 可复核哈希

| 文件 | SHA-256 |
|---|---|
| `checksums.sha256` | `070619d7d7883f5a76a23a135110e94db64897ae3c0392c42e7bcf1e0602bf0d` |
| `checksums.pre-completion.sha256` | `bc068609a71a3e2b27ee41a76a319a7a2d6c7381bab81cdef7f7fdbf0aab5c0f` |
| `SUMMARY.json` | `a32dff73cccb1c99eb12075644d0dbad085a21f0f4dbfbf8afcfa52f6767a6e7` |
| `COMPLETION.json` | `e3f8f92dd133a3e1ec8562b878b9ee2e2db408b081a1d5122e1914e26925f31a` |
| `COMPLETION.md` | `15899c4558e086484479f993bc6d63992f8ded8363ce1173948da3934b3289c3` |
| `ABANDONED_STAGING.json` | `15674fdf3f11578cdd29d50ce9adb1f36e2a5dc19f9e0fb5be5f359cf22c8e70` |
| `REPORT.md` | `531b5df8f33214bc39e03626bebf61881bbbf820b1f9a72e0da9433bb7596f25` |
| `payload-SHA256SUMS` | `44f8b4b8cc8684f37ba8ab377aa775e465a1328495ad0e67c282ebfd8b00dddc` |
| `RESTORE.sh` | `2bf28b16c92f1fb70c885ca5d10ca0974c0e6d44fcadb0f8dd0c3e9b8c812a36` |
| `VERIFY_RESTORE.sh` | `cc57a6a8a0b75224bc0a9ad70b53760e7bd88590fe6abd89a7da0bcd16c5ebec` |

一次性 runner 在仓库外，SHA-256：
`5437619ed2650247066828c57de0a468829f166b11f41206728b42d1a0aeea88`。

## 恢复

确认原路径仍不存在、相关业务已停止后运行：

```sh
/srv/compactfs-xfs/disk4/data1-safe-r-20261123T062319Z-3c2135ae/RESTORE.sh
/srv/compactfs-xfs/disk4/data1-safe-r-20261123T062319Z-3c2135ae/VERIFY_RESTORE.sh
```

`RESTORE.sh` 拒绝覆盖任何已存在的精确源根；只从归档 payload 用 `cp -a --parents`
恢复。两个脚本均通过 `sh -n`，本次没有执行真实 restore。

## 边界

- formal old-singlewriter benchmark 仍在 disk1 运行；本次只在小范围内读取 `/data1`
  并写入 disk4，没有启动第二个 benchmark、FUSE、RAID、NBD、VM 或块层故障注入。
- `/data1` 仍有活动 jcache、datanext2、media-gateway 和受保护用户/AI/FPGA/xfstests
  数据；这些路径零删除、零移动、零 chmod、零 kill。
- B 级三个 smoke evidence 根仍需整根归档并先解除 Git worktree；C 级仍被文档或
  证据生命周期引用；本轮没有扩大这些边界。
- `df used` 会受到活动用户写入和 XFS 延迟回收影响；回收量以精确归档/删除清单和
  同一窗口 df 快照共同记录，不保证物理擦除或全系统等量回收。

机器可读摘要见 [data1-safe-r-cleanup-20261123-summary.json](data1-safe-r-cleanup-20261123-summary.json)。
