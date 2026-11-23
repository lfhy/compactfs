# `/data1` SAFE 精确清理（2026-11-23，audit-2）

本轮只执行已审计、用户再次逐项授权的 4 个 SAFE 文件，以及其唯一空
`__pycache__` 父目录。没有扩大到任何 UNKNOWN 根、worktree、symlink 或受保护数据。
归档先完成、同步、校验和恢复演练，源文件哈希、身份与 `/proc` 引用在删除前再次
通过，随后才逐文件精确 `unlink`。

## 结论

- 归档：`/srv/compactfs-xfs/disk4/data1-safe-audit2-20261123T1648Z.BkuVMCJQ`
- 4 个普通文件：27,659 logical bytes、32,768 B `st_blocks * 512`；另精确
  `rmdir` 一个只含 `support.cpython-314.pyc` 的空 `__pycache__`。
- 5/5 精确路径删除后 ABSENT；父 `harness/` 及四个 Python 源文件仍在。
- 删除前 payload SHA 4/4；删后归档 payload SHA 仍 4/4，`SHA256SUMS` OK。
- 删除前、删除后各做一次恢复演练，另用可迁移脚本从 `/` 再演练一次；三次均
  4/4 SHA 与 size/mode/uid/gid/mtime 一致，演练副本已按精确路径移除。
- `/data1` used：`2,284,899,917,824 -> 2,284,899,852,288 B`，观测减少
  `65,536 B`；inode：`332,480 -> 332,475`，减少 5。
- 上述 `df` 差额发生在 formal benchmark 持续写入期间，不能全部归因于本批；
  可逐文件核对的精确源分配为 32,768 B 加一个目录 inode。
- disk4 归档自身当前占 65,536 B 分配块，因此这是可恢复迁移，不是全系统新增
  等量空闲空间或物理擦除。
- formal old-singlewriter supervisor PID `3445735` 全程仍在运行；没有启动 FUSE、
  RAID、NBD、VM、第二个 benchmark 或块层故障注入。

## 精确处理路径

| 原路径 | 类型 | logical bytes | 分配块 B | SHA-256 |
|---|---|---:|---:|---|
| `/data1/compactfs-opendir-fastpath-raw.go` | 普通文件 | 7,549 | 8,192 | `9ad7d3fff820e4be86d9e57ee5f69aed0c533d745ef57da20a6358e65e482657` |
| `/data1/compactfs-opendir-fastpath-raw-used.go` | 普通文件 | 7,227 | 8,192 | `243410dacb883dc5fd577d4bac02067a3647aeb8cb66697a33359a1f824b716f` |
| `/data1/raw-head.go` | 普通文件 | 7,227 | 8,192 | `243410dacb883dc5fd577d4bac02067a3647aeb8cb66697a33359a1f824b716f` |
| `/data1/compactfs-fuse-coexist-offline-build-lz405gmy/harness/__pycache__/support.cpython-314.pyc` | Python 生成缓存 | 5,656 | 8,192 | `ba68cbca71a396b02f60504b06e7ae77027d1dbc1b168266e4998159e7a99bbe` |
| `/data1/compactfs-fuse-coexist-offline-build-lz405gmy/harness/__pycache__` | 空目录 | 37 | 0 | — |

前三个源码快照可由同一仓库的 Git blob 恢复，审计映射为
`32c374a313818578cec81a17d89cbea2ccf0ced2` 与
`99ef86ac527c170d271fab8a6d38d81ac5aedec0`，历史路径均为
`export/fuse/raw.go`。归档仍保留这三个文件以及 pyc 的精确 bytes、mode、mtime、
uid/gid 和 xattr 清单；不要只依赖 Git object 的可用性。

## 安全门禁

1. 归档用 `mktemp -d` 在 disk4 独占创建，目标此前不存在；根目录 mode `0700`。
2. `cp -a --parents --preserve=all --no-dereference` 保留原相对路径、mode、
   uid/gid、mtime ns 和 xattr。四个源文件均无 xattr。
3. `METADATA.tsv` 记录每个文件的 size、blocks、mode、uid/gid、mtime 与 SHA；
   `PARENT-METADATA.tsv` 记录被删除目录及唯一子项；`SHA256SUMS` 覆盖 4/4 payload。
4. 复制后执行 `sync -f`，随后 `sha256sum -c SHA256SUMS` 4/4 OK。
5. 删除前再次核对四个固定 SHA、size/mode/uid/gid/inode/nlink、源归档逐字节
   `cmp`、pyc 父目录只有唯一子项；任何一项不同都会在 unlink 前退出。
6. 删除前 `/proc` 精确扫描 `cwd/root/exe/fd/maps/cmdline` 为 0 命中。扫描排除
   自身及祖先进程，没有因命令行自匹配产生误报。
7. 删除仅使用四个精确 `unlink`；pyc 父目录重新确认无子项后才精确 `rmdir`。
   没有 `rm -rf`、glob、父目录搬移、`chmod` 或在 `/data1` 创建任何文件。
8. 删后再次验证归档 4/4、5/5 精确路径 ABSENT；`SHA256SUMS`、元数据、演练日志、
   结果说明和恢复脚本由 `CONTROL-SHA256SUMS` 覆盖并复核通过。

## 恢复演练

`restore.sh` 位于归档根，mode `0755`，先验证 payload checksums，拒绝覆盖任何
已存在目标，再用 `cp -a --preserve=all` 恢复四个精确路径并复验。

```sh
/srv/compactfs-xfs/disk4/data1-safe-audit2-20261123T1648Z.BkuVMCJQ/restore.sh /data1
```

实际恢复演练使用磁盘上的临时目标，而非 `/data1`：

- 删除前演练：4/4 SHA、size、mode、uid/gid、mtime ns 一致，PASS。
- 删除后演练：从归档恢复 4/4 并复核一致，PASS。
- 从 `/` 调用重定位后的脚本再演练：4/4 一致，PASS；证明脚本不依赖当前目录或
  原始源文件仍存在。
- 三个临时恢复根均通过精确 `unlink`/`rmdir` 清除；正式归档保持完整。
- 演练与元数据记录在归档 `RESTORE-REHEARSAL.txt`、`METADATA.tsv`、
  `PARENT-METADATA.tsv`、`CLEANUP-RESULT.md`。

## 归档控制哈希

| 文件 | SHA-256 |
|---|---|
| `SHA256SUMS` | `0edf0f1668227da4500f6d1fe46c9adce9184ef48ba438d60deaab08de042aae` |
| `METADATA.tsv` | `1e1834e15bf832b11243614c258f997031bfa531f73716c63d2c0e020fa5643d` |
| `PARENT-METADATA.tsv` | `c121a7436c815968da1a1bc4239d3501b66b3db671f425cd2e5706f7eefb930d` |
| `RESTORE-REHEARSAL.txt` | `9752999c83785a9a655c776926abbb2b139ef5d88349cbdc8f479bb8fd46a3c4` |
| `CLEANUP-RESULT.md` | `0ca51b1f10a2beb101b05e87d62eb02dd489bc3afa25849cc63e459bb0f59a8f` |
| `restore.sh` | `e04a062ccf22def96dcd66585edee3629c76b7305d772029f19a4647df86e03d` |
| `CONTROL-SHA256SUMS` | `38a9e03ca461079dcb4e48481e39af789ccbd770da83ce75df8b276e9fb83916` |

归档是当前数据所有者，不得再次作为垃圾删除。恢复时以归档为权威源，不以
`/data1` 已不存在路径的状态或 Git object 是否仍可访问代替恢复验证。

## 未处理边界

本轮没有处理、移动或改写以下审计 UNKNOWN：

- 约 2.798 GiB 的 `xc-ipafw3d9`、`cf27-v55hg4z6`、`cpfspebble`、
  `csx-h2184v17`、`cpfs-weighted-local-h5x_dl7l`、
  `spdk-array-raid0-validation-173v3d_u` 等文档引用证据根。
- 约 558.7 MiB 的八个 `compactfs-eventual-*` 证据根。
- 约 238.6 MiB 的 `cpfs-mw-evidence-bd7d4b6-Uh5vCi`、
  `cpfs-mw-evidence-dca050b-6f82NH`、`cpfs-mw-clean-446c27b`。
- registered worktree / 脏历史、RAM-FUSE 冻结证据、约 0.84 MiB 顶层无路径引用
  小文件，以及其它 10–50 MiB 旧 CompactFS benchmark 根。
- `/data1/datanext2-s3-2t-20261118`、`tiered-vgpu`、`jcache*`、AI/models/
  checkpoint、FPGA/QZ/Vivado/Vitis、xfstests、media-gateway、用户数据、76 个
  迁移/证据 symlink，以及 disk1/disk2/disk4 的归档和正式 benchmark 数据。

本记录没有 `git add` 或 `git commit`；只更新文档与研发交接笔记，未触碰现有
未提交的 core/replica/scripts 修改。
