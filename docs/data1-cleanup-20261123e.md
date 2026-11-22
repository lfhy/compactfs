# `/data1` 第六轮 SAFE 归档后清理（2026-11-23）

本轮把上一轮只读盘点确认的 51 个 SAFE 叶路径先完整归档到 disk4，再逐叶删除源路径。
它不删除活动业务、模型、AI 数据、FPGA 源码/bitstream/报告或未归因目录，也不把归档移动说成
物理擦除。

机器可读精简结果见[summary JSON](data1-cleanup-20261123e-summary.json)。

## 结论

- 执行时间：2026-11-23 05:57:43 至 06:07:33 +08:00，约 9 分 50 秒。
- 源码基线：`bd163cac35034511bfab0c32ac1cf1d4c527fcde`；本清理未修改产品源码。
- 归档根：`/srv/compactfs-xfs/disk4/cpfs-evidence-archive/data1-cleanup-20261123e-1795383371-exact`。
- 51/51 叶已确认 ABSENT；2,529 个文件、5,307 entries 已归档。
- 内容、SHA-256、size、mode、mtime、symlink target、硬链接组和父目录证据校验均为 0 失败。
- `/data1` used 从 `2,370,395,242,496` 降至 `2,330,020,675,584` B，实际净释放
  **40,374,566,912 B**；inode used 从 `8,989,306` 降至 `8,984,118`。
- 这是可恢复归档而非物理擦除：归档仍占用 disk4；G2 的 df 净释放低于 inode 去重 allocated，
  差额未完全归因，不能把 `49,118,388,224 B` 全部声称已从 `/data1` 回收。

## 候选来源

上一轮只读盘点：

```text
/srv/compactfs-xfs/disk4/cpfs-data1-inventory-20261123e-1795383371/
```

- `report.md` SHA-256 `467542c6e5e723aab84b11a3870d310ea45e985a208b57143ff0afd1c9d48fd8`
- `safe-leaves.tsv` SHA-256 `2d3b2cbae054c5dfda980fed039ca26f40273e193fe4d08a1ebcd8c15a4aef8b`
- `safe-groups-summary.tsv` SHA-256 `b06a76e2aa52be594eb28bf5bde812da3e650ca546bdf6407143da38b4d6dd5b`

该盘点只读，按 inode 去重得到三个 SAFE 组。候选叶在本次执行前重新做了活动引用、deleted fd、
inode/nlink/mtime 和父目录证据检查；复制前与删除前各复核一次。

## 实际结果

| 组 | 删除叶 | 文件 | inode 去重 allocated | 归档 allocated | 观测 df 释放 | inode 释放 |
|---|---:|---:|---:|---:|---:|---:|
| G1 RTL/FIO 可再生成输入 | 10 | 10 | 29,170,376,704 B | 29,170,376,704 B | 29,170,376,704 B | 10 |
| G3 旧 CompactFS cache/backend | 10 | 810 | 2,410,319,872 B | 2,410,319,872 B | 2,410,418,176 B | 2,790 |
| G2 Vivado `.cache` | 31 | 1,709 | 17,537,691,648 B | 17,537,708,032 B | 8,793,772,032 B | 2,388 |
| **总计** | **51** | **2,529** | **49,118,388,224 B** | **49,118,404,608 B** | **40,374,566,912 B** | **5,188** |

源与归档各执行 2,529 项 `sha256sum -c --strict`，合计 5,058 项通过、0 FAILED。G1/G3/G2 的
`compare.json` 均为 `passed=true`，`archive_missing`、`archive_extra`、`archive_sha256_mismatches`、
`archive_metadata_mismatches`、`archive_hardlink_group_mismatches`、`source_mutations` 等数组均为空。
G1 30 行、G3 89 行、G2 37,266 行父目录证据快照在删除前后逐字节相同。

### G2 容量核算差异

G2 的源 unique allocated 为 `17,537,691,648 B`，但 `/data1` df 净释放只有 `8,793,772,032 B`，
差 `8,743,919,616 B`。31/31 叶已 ABSENT，全部文件归档并 SHA 校验通过，因此这不是复制或删除
部分失败。`/data1` 为 `reflink=1` XFS，且其他非候选业务在执行期间继续写盘；删除前没有做
XFS shared-extent 归属扫描，无法从已删除 inode 反证差额来源。后续容量规划必须采用实际
df 数值，不得把 inode 统计相加当作可回收空间。

## 方法与安全边界

- 归档根在复制前不存在；使用 `cp -a --parents --no-clobber`，每组一次调用保留组内硬链接，
  未覆盖旧归档。
- 每组顺序为：复制 → 源/归档 manifest 与 SHA 双向校验 → 元数据与父证据复核 →
  只删除显式叶路径。任一步失败即停止，不继续下一组。
- 候选叶内活动 cwd/fd/mmap/cmdline 引用为 0；`/data1` deleted fd 为 0；`findmnt -R /data1`
  仍只有一个 XFS 根挂载，没有子挂载。
- 119 个硬链接组（G2 55、G3 64）均整组归档；没有组外或跨组链接。
- 只删除 `all-leaves.paths` 中的 51 个精确叶，未使用顶层通配符，未删除父证据树。

## 未触碰集合

`datanext2-s3-2t-20261118`、`tiered-vgpu`、`models`、AI/Codex 数据、`jcache*`、
`media-gateway`、xfstests、`cpfs-xfs`、FPGA 源码/bitstream/report/log/manifest、证书及未知或
活动路径均未触碰。

仍保留为 `NEEDS-REVIEW` 的主要项：

- `/data1/fpga-*/*/project/*.gen`：约 12.44 GB，混合生成 HDL 与未知构建产物。
- `/data1/fpga-*/*/project/*.runs`：约 13.71 GB，混合 bitstream/report/log。
- `/data1/fpga-algorithm-test-20261030`：约 1.86 GB，FIO 输入与日志/空输出混合。
- `/data1/cpfs-multiwriter-Racp62`：约 1.13 GB，证据与运行态混合。

这些目录本轮没有删除。若继续清理，必须为每个叶重新建立内容清单、活动引用、父证据和
no-clobber 归档，不得直接删 `.gen`、`.runs` 或证据父树。

## 证据与恢复

原始证据目录：

```text
/srv/compactfs-xfs/disk4/cpfs-data1-cleanup-20261123e-1795383371/
```

主要文件：

- `report.md`，SHA-256 `8d28f478797f797370f3419976c9aa288866b2e81f24274300daf0cd363867b2`
- `machine.json`、`commands.log`、`results.tsv`
- 51 路径清单、每组源/归档 manifest、`SHA256SUMS`、`sha256sum -c` 日志
- 每组 `compare.json`、guard JSON、父目录前后快照、df/inode 前后记录、ABSENT TSV
- `SHA256SUMS` SHA-256 `ea428b8074d40a9298bc0a871bcef72ef9f12ce7cf4923adeb67affe98b5135a`
- `SHA256SUMS.check.txt`：106 项通过

恢复某个叶时，从归档根的 `data1/<原绝对路径>` 复制回同一路径，先保存当前目标并重新做
内容/元数据校验；不要直接移动整个归档根，也不要删除归档作为“回收”手段。归档与源叶的
对应关系以 `all-leaves.paths`、`safe-leaves.tsv` 和各组 manifest 为准。

## 证明边界

本记录证明指定 51 个叶已在真实 XFS 上完成归档、逐文件校验和删除，并记录实际 df 与 inode
变化。它不证明：

- G2 的 inode 去重 allocated 全部可从 XFS 回收，或差额的具体 shared-extent 来源。
- 归档是物理擦除、异地备份或不可变保留；disk4 故障仍会同时影响归档。
- 活动业务、模型/AI 数据或其他 `NEEDS-REVIEW` 目录可安全删除。
- 清理期间没有无关业务写入；df 变化包含并发业务 I/O 的影响。
