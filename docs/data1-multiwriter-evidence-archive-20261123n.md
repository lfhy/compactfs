# `/data1` Multi-Writer evidence archive (2026-11-23, round n)

## 结论

三个已明确批准的 Historical CompactFS Multi-Writer 证据根已整根、跨文件系统、
可恢复地迁移到 disk4。每个根先复制到同一目标文件系统上的 no-replace staging，
完成全量 SHA、元数据、xattrs、硬链接组和目标内 checksum 校验并 `fsync` 后，
才用 `renameat2(RENAME_NOREPLACE)` 发布。最后使用
`renameat2(RENAME_EXCHANGE)` 原子地把源目录与指向归档的绝对 symlink 互换，
在归档再次全量验证后精确删除退役目录。

- 归档根（当前数据所有者）：
  `/srv/compactfs-xfs/disk4/data1-evidence-20261123n.A7Olr67s`
- 载荷根：`<archive>/data1/`
- 总范围：12,249 entries、4,151 regular files、8,098 directories、
  1,506,696,049 logical file bytes；`du -sb` 为 1,502,501,745 B
- 0 symlinks、0 special files、0 xattr entries；恰好 1 个两路径硬链接组
- 4,151/4,151 SHA-256 在源、staging、发布目标、交换后目标和最终目标均一致
- 3/3 原路径为指向 `<archive>/data1/<name>` 的绝对 symlink，代表性文件可读
- 现有准备目录确有创建记录，原 4,151 条 SHA 全部通过；准备目录不是替代目标，
  本次继续使用同一个唯一根并正式发布载荷

这是可恢复的跨盘迁移，不是物理擦除。disk4 归档是当前数据所有者，不得作为
清理对象删除。

## 候选与结果

| 原路径 | 归档路径 | Entries | Files | Logical bytes | Source `du` | Hardlink groups | Result |
| --- | --- | ---: | ---: | ---: | ---: | ---: | --- |
| `/data1/cpfs-multiwriter-Racp62` | `<archive>/data1/cpfs-multiwriter-Racp62` | 11,817 | 3,824 | 1,127,498,929 | 1,123,304,625 | 1 | PASS |
| `/data1/cpfs-renewed-UfI09I` | `<archive>/data1/cpfs-renewed-UfI09I` | 230 | 177 | 210,688,336 | 210,688,336 | 0 | PASS |
| `/data1/cpfs-exact-fence-Ujjj8i` | `<archive>/data1/cpfs-exact-fence-Ujjj8i` | 202 | 150 | 168,508,784 | 168,508,784 | 0 | PASS |

`cpfs-renewed-UfI09I/report.json` 与
`cpfs-exact-fence-Ujjj8i/report.json` 均为 `success=true`；分别记录功能回归
`2026-11-22T06:10:39Z..06:11:48Z` 与 `05:21:55Z..05:23:03Z`。`Racp62` 没有
顶层 report，但其顶层历史 test/race/vet、gateway、quorum、window 与
Multi-Writer 日志按原始布局完整保留。三棵树的最后写入时间均早于本次迁移，
且迁移前 `/proc` 精确引用为 0。

## 现有准备目录复核

`.../data1-evidence-20261123n.A7Olr67s` 的
`evidence/creation.txt` 记录 `2026-11-23T05:05:28Z`。重建前检查结果：

- `roots.txt`/`paths.txt` 精确列出上述三根；载荷目录当时为空，三根最终目标
  均不存在，尚无已发布载荷
- 原 `manifest.tsv` 12,249 行、`SHA256SUMS` 4,151 行、xattr 记录覆盖全部
  12,249 entries；原 SHA 对 `/data1` 重验为 4,151/4,151 OK
- 原 `counts.txt` 的 `regular_files=3680`、`special=471` 是汇总脚本未识别
  GNU `stat` 的 `regular empty file` 所产生；471 个实际是普通空文件，不是
  special。独立新清单更正为 4,151 regular files、0 special files
- 新清单位置、mode、UID/GID、nanosecond mtime、nlink、SHA、xattrs 与原
  `manifest.tsv` 比较 12,249/12,249 无差异；源没有在准备与实际迁移之间变化

原清单和工具保留不改；复核与更正证据在
`<archive>/evidence/preexisting-audit-20261123n.json`、
`<archive>/evidence/source-current-20261123n/`。

## 安全门禁

每个候选在复制、发布和退役边界均复核：

- 目标是 `/data1` 顶层真实目录，不是 symlink；没有嵌套 mount、Git worktree
  注册或 `.git` 元数据
- `/proc/*/{cwd,root,exe,fd,maps,cmdline}` 对该候选的精确引用为 0；未使用会在
  XFS mount root 误报所有访问进程的 `fuser`
- 候选变化在复制前后用独立全量清单比较为 0 mismatch；发现变化会停止
- 最终目标在同文件系统 staging 中校验、逐文件/目录 `fsync` 并 `sync -f`
- 发布与源退役分别使用 `RENAME_NOREPLACE` 和 `RENAME_EXCHANGE`；没有覆盖式
  rename、`mv -f`、`rm` 或 `rm -rf`
- 源退役用唯一绝对 retiring 路径；删除前后均有精确路径、类型、realpath、
  原 symlink target、嵌套 mount 与活动引用守卫

比较覆盖 type、mode、UID/GID、文件 size、nanosecond mtime、nlink、文件
SHA-256、symlink target、每个 xattr 的名称和 base64 值、硬链接组成员。目录
`st_size` 是跨 XFS 分配实现差异，不参与字节比较；目录 mode、UID/GID、mtime、
nlink 与 xattr 仍逐项一致。

## PASS/FAIL 证据

| 门禁 | 结果 | 主要证据 |
| --- | --- | --- |
| 原准备清单与 `/data1` 一致 | PASS 4,151/4,151 | `<archive>/evidence/source-before/SHA256SUMS` |
| 原清单 vs 新源清单 | PASS 0 mismatch | `evidence/source-current-20261123n/baseline-comparison.json` |
| 每个源 vs staging | PASS 0 mismatch | `evidence/migration-20261123n.A7Olr67s/<name>/source-vs-stage.json` |
| staging 内 SHA | PASS 4,151/4,151 | 每个候选的 `stage-checksums.txt` |
| staging 发布 | PASS no-replace | `published-inventory/` 与 `source-vs-published.json` |
| 发布目标内 SHA | PASS 4,151/4,151 | 每个候选的 `published-checksums.txt` |
| 源稳定性与交换前目标 | PASS 0 mismatch | `source-stability.json`、`pre-retire-target-vs-source.json` |
| 交换后目标 | PASS 0 mismatch | `post-exchange-target-vs-source.json` |
| 交换后目标内 SHA | PASS 4,151/4,151 | 每个候选的 `post-exchange-target-checksums.txt` |
| 原有路径可读 | PASS 3/3 | `final-original-path-reads.txt` |
| 最终归档 vs 迁移前源 | PASS 12,249/12,249 | `evidence/final-payload-inventory-20261123n/` |
| 最终归档内 SHA | PASS 4,151/4,151 | `evidence/final-payload-inventory-20261123n/checksums.stdout.txt` |
| 归档元数据 checksum | PASS 254/254 | `<archive>/ARCHIVE-METADATA-SHA256SUMS` |
| 活动引用、mount、worktree | PASS 0/0/0 | migration 目录内 `final-process-refs.tsv`、`final-mountinfo.txt`、`final-worktree.txt` |

原准备、迁移前源和最终归档的 `SHA256SUMS` 文件 SHA-256 均为
`ce4702b2892213113403f6b5563695d7e0ee17af542113c7ae02c58e8edf748b`，
即最终文件集合与准备时的 4,151 条内容清单完全相同。

## 空间与 inode

以第一个候选复制前和全部归档证据写完后实测 `df`：

- `/data1` used：`2,286,746,558,464 -> 2,285,239,664,640 B`，减少
  `1,506,893,824 B`
- `/data1` available：`1,552,133,836,800 -> 1,553,640,730,624 B`
- `/data1` inode：`350,449 -> 338,204`，减少 12,245
- disk4 used：`582,120,697,856 -> 583,663,808,512 B`，增加
  `1,543,110,656 B`
- disk4 available：`3,256,759,697,408 -> 3,255,216,586,752 B`
- disk4 inode：`9,934,017 -> 9,946,512`，增加 12,495
- 最终载荷 `du -sb`：1,502,501,745 B，与三份源 `du -sb` 之和完全一致
- 最终归档总 `du -sb`：1,551,133,412 B；其中 evidence 48.6 MB 左右

inode 净变化不必等于源 entries 数，因为原路径新增 3 个 symlink，且操作窗口内
还写入了归档 evidence 和其他独立文件系统活动；上表只报告实测值。

## 恢复方法

恢复会重新在 `/data1` 建立一份目录副本；disk4 归档继续保留，不做删除。先停止
使用目标路径的 writer/FUSE/诊断进程，并确认无 mount/worktree/open fd。以下命令
以 `cpfs-renewed-UfI09I` 为例，另外两个只需替换 `NAME`：

```bash
ARCH=/srv/compactfs-xfs/disk4/data1-evidence-20261123n.A7Olr67s
NAME=cpfs-renewed-UfI09I
STAGE=/data1/.restore-evidence-20261123n
INV=/data1/.restore-evidence-20261123n-inventory

test -L "/data1/$NAME"
test "$(readlink "/data1/$NAME")" = "$ARCH/data1/$NAME"
test ! -e "$STAGE" && test ! -e "$INV"
mkdir -m 700 "$STAGE"
cp -a --reflink=never --one-file-system --sparse=auto \
  "$ARCH/data1/$NAME" "$STAGE/$NAME"

printf '%s\n' "$NAME" > "$STAGE/root.txt"
"$ARCH/tools/evidence_archive.py" inventory \
  --base "$STAGE" --roots "$STAGE/root.txt" --out "$INV"
"$ARCH/tools/evidence_archive.py" compare \
  --left "$ARCH/evidence/migration-20261123n.A7Olr67s/$NAME/source-recheck/manifest.jsonl" \
  --right "$INV/manifest.jsonl" --out "$INV/restore-compare.json"

"$ARCH/tools/evidence_archive.py" fsync --root "$STAGE/$NAME"
sync -f "$STAGE/$NAME"
"$ARCH/tools/renameat2_tool" exchange "$STAGE/$NAME" "/data1/$NAME"
sync -f /data1

# 交换后原路径恢复为目录；$STAGE/$NAME 是旧归档 symlink。
test -d "/data1/$NAME" && test ! -L "/data1/$NAME"
test -L "$STAGE/$NAME"
unlink "$STAGE/$NAME"
rmdir "$STAGE"
```

`INV/restore-compare.json` 必须为 `pass=true` 且 0 mismatch；否则不要执行
exchange。`INV` 保留为恢复复核证据，可按精确路径 archiving 后再删除。
不要为恢复删除或改写 disk4 归档。

## 边界、失败与未做项

- 未触碰 `datanext2-s3-2t-20261118`、`tiered-vgpu`、AI/models/checkpoint、
  FPGA/Vivado/Vitis/qz01、media-gateway、xfstests、cpfs-xfs、现有 worktree、
  其他用户文件或正在运行的数据
- 未运行 benchmark、Go 全仓测试、FUSE/RAID/EC/NBD/VM、块设备初始化、全盘扫描
  或全仓 Git 扫描；只对三个候选和 disk4 归档执行目标化元数据、SHA、复制、
  fsync 与精确删除
- 三个候选均完成；没有保留候选或失败门禁。未执行物理擦除、archive 删除、
  性能判断或证据内容重写
- 已退役目录：`/data1/.data1-evidence-retire-20261123n.A7Olr67s/<name>`；
  删除后该唯一 retiring 根已为空并 `rmdir`。原路径只剩绝对 symlink
- 原始带身份的日志、测试凭据与配置不进入本文；归档内核验保持原样，继续按私有
  测试证据处理

## 证据索引

- 归档所有者说明：`<archive>/ARCHIVE-OWNER.md`
- 准备目录审计：`<archive>/evidence/preexisting-audit-20261123n.json`
- 迁移前 12,249 项清单：`<archive>/evidence/source-current-20261123n/`
- 每候选 before/after `df`、复制、比较、checksum、fsync、进程与 mount 门禁：
  `<archive>/evidence/migration-20261123n.A7Olr67s/<name>/`
- 最终载荷清单与 4,151 文件 SHA：
  `<archive>/evidence/final-payload-inventory-20261123n/`
- 归档元数据 SHA：`<archive>/ARCHIVE-METADATA-SHA256SUMS`，其 SHA-256 为
  `d6baa3531b034c30e39451def95ed513b998d0e05411da6139b98051705a7856`
- 初版工具 SHA 在 `<archive>/evidence/tools-20261123n.sha256`；后加的精确
  `/proc` 扫描器 `process_refs.py` SHA-256 为
  `5de25826bc469c689296061d1eb948ada45e6afebc2ebbd90ca482da322479c0`
