# /data1 清理 round f（2026-11-24）：旧 FPGA/分析草稿迁移

本轮响应“`/data1` 明显需要清理”的要求，在 no-atime 复测之后只处理了确认停止、
无进程引用、且不是活动负载的旧测试根；迁移采用“归档 + 兼容 symlink”，不是物理销毁。

## 变更前实测

- no-atime 扫描：顶层 378 项，文件 22,735，分配 2,054,915,313,664 B。
- `datanext2-s3-2t-20261118`（1.20 TB）与 `tiered-vgpu`（837.9 GB）为活动负载，
  合计 96.1%，本轮完全未触碰。
- `fpga-gzip-eightgb-20261101-ll4j3905`：8.57 GB、17,793 文件、STATUS 停在 2026-11-02，
  `/proc` 无 cwd/fd 引用；`ipdiff`、`xdma-signal-fix`、`fpga-algorithms-20261101-snkvnq9w`、
  `fpga-rtl-validation-20261031` 为 2026-10-30/11-01 的旧草稿。

## 迁移结果

归档根 A：`/srv/compactfs-xfs/disk4/data1-cleanup-20261124f.Sxt84y/archive/data/`

| 根 | 分配字节 | 文件 | 条目 |
|---|---:|---:|---:|
| fpga-gzip-eightgb-20261101-ll4j3905 | 8,565,157,888 | 17,793 | 19,319 |

归档根 B：同目录 `archive2/data/`

| 根 | 分配字节 | 文件 |
|---|---:|---:|
| ipdiff | 37,220,352 | 1,695 |
| xdma-signal-fix | 10,973,184 | 54 |
| fpga-algorithms-20261101-snkvnq9w | 5,316,608 | 49 |
| fpga-rtl-validation-20261031 | 3,313,664 | 30 |

五个 `/data1/<name>` 现为指向归档的 symlink；另删除顶层 43 个 0 字节文件
（失败压缩输出与空日志），未动任何非空证据文件、`.patch`、`.bak` 或既有 symlink。

## 校验

- 逐文件 SHA-256、mode/uid/gid/mtime_ns/xattrs、硬链接组的 manifest：
  A 19,319 条目、B 1,854 条目；归档 `verify` 全部 `ok`。
- `remove` 阶段重新扫描源树与 manifest 全量比对，并复核每个根的
  `(st_dev, st_ino, st_mode)` 身份后才删除。
- 恢复演练：最大对象 `prefetch-image/reference.dcp`（152,904,084 B）删除前源/归档
  SHA-256 相等，删除后经 `/data1` symlink 读回的 SHA-256 仍为
  `720cd6928f57bd714f6e5e207364abd94cd918fc65b4a2a6b00a062f4cfc31ee`。
- 顶层名称守恒：378 − 43 = 335，与实际一致，无未解释消失名称。

## 空间效果

| 指标 | 前 | 后 |
|---|---:|---:|
| /data1 used | 2,078,113,020 KiB | 2,070,076,040 KiB（−7.66 GiB） |
| /data1 inodes | 26,170 | 4,959（−81%） |
| /data1 顶层项 | 378 | 335 |

归档保留在 disk4（余量 2.9 TiB），是当前数据所有者；在完成恢复演练前不得删除
`archive*/`。恢复方法见
`/srv/compactfs-xfs/disk4/data1-cleanup-20261124f.Sxt84y/report/report.md`。

## 与既有记录的关系

`docs/data1-size-map-20261124.md` 的尺寸表代表 2026-11-24 00:34 的时点；此后
`codex-ai-suite-20261119`、`models`、`ai-bench`、`codex-ai-ckpt-20261119`、
`compactfs-xfstests-full-5yu7jf78` 已先后迁移为 symlink，本轮又迁移上表的五个根。
当前 `/data1` 实体大块只剩 `datanext2-s3-2t-20261118`、`tiered-vgpu` 两项活动负载，
以及 `media-gateway`、`jcache*` 等活动服务/缓存目录。

本轮之后的 no-atime 复测：顶层 335 项、文件 3,071、目录 1,701、符号链接 209，
分配 2,046,293,331,968 B；除上述活动项与两个 jcache 外，其余实体项均 ≤ 1 MB。
六块 NVMe 已全部挂载使用（没有空闲磁盘），隔离基准应使用 disk4/disk2 的独立目录。

## 拒绝触碰

`datanext2-s3-2t-20261118`、`tiered-vgpu`、`media-gateway`、`jcache`、`jcache-maxread`
均有运行进程或近期写入，未纳入任何迁移或删除；disk1/disk2/disk4 的既有归档与
symlink 全部保持原样。

