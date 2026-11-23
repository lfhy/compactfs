# `/data1` B 级 Multi-Writer smoke evidence 已清理（2026-11-23）

## 结果

三个已审计的旧 Multi-Writer smoke evidence 根已整根复制、校验并发布到
disk4 唯一归档，随后解除 Git worktree 登记，并用源 manifest 逐文件
`unlink`、逐目录 `rmdir` 精确删除。三个 `/data1` 原路径现在均 `ABSENT`，
且没有留下 symlink。

| 原根 | HEAD | entries | 普通文件 | 分配块 |
| --- | --- | ---: | ---: | ---: |
| `/data1/cpfs-mw-evidence-329bfab-kSU5Cw` | `329bfabcbc238559490d92b1b1fde0eb7fef54f6` | 1,895 | 1,787 | 82,821,120 B |
| `/data1/cpfs-mw-evidence-91cbf24-yLlwDY` | `91cbf24c84ca6591fde7d6995872506652c11198` | 1,921 | 1,811 | 83,472,384 B |
| `/data1/cpfs-mw-evidence-a29db58-BKI20a` | `a29db5870ba6c870e47e212009a538a99b25bc9d` | 1,892 | 1,784 | 82,690,048 B |

合计 **5,708 entries、5,382 个普通文件、326 个目录、
248,983,552 B 当前分配块、236,282,887 logical bytes**。三个 worktree
在删除前均为 clean detached，只存在已被整根归档的 ignored `src/bin/`。
独立审计文件位于：

- 归档：`/srv/compactfs-xfs/disk4/data1-b-evidence-20261123.mtw7Fi`
- 删除/恢复检查日志：`/srv/compactfs-xfs/disk4/data1-b-cleanup-20261123.mtw7Fi`
- 归档恢复说明：`<ARCHIVE>/RECOVERY.md`
- 归档 `SHA256SUMS`：`6bf848a22d44c076a140669e54ac58cab0f387bb3bb77d87d2b6c5745cffda7a`
- 恢复对比结果：`f655de865454aaede8b916ef0c6ca75aaa913005ab6c326b5d0b818ca82623b4`

## 归档内容与验证

归档完整保存了 wrapper、源码、报告/日志、ignored 二进制、空目录、三个原始
`.git` 指针，以及 `.git/worktrees/{src,src1,src3}` 的原始 admin/index/log/refs：

- source↔archive data1：5,708/5,708 entries，5,382/5,382 SHA-256，
  type/mode/UID/GID/mtime/nlink/size/xattr/hardlink 比较零差异；
- source↔archive Git admin：27/27 entries、18/18 SHA-256 零差异；
- 三个 HEAD bundle 均从归档自行 clone，HEAD/tree 逐项相符；
- 发布归档 `SHA256SUMS` 5500/5500 校验通过；
- 从归档实际恢复整套 data1 到临时隔离目录，再用 source manifest 比较
  5,708/5,708 entries 零差异；随后用同一 manifest 精确删除恢复副本，
  临时根已 `ABSENT`；
- `git worktree remove` 均不使用 `--force`，三个原登记与三个 admin 目录现均
  `ABSENT`；归档内副本仍是当前数据所有者。

## 空间观测

本会话清理前整树 `du -sB1 /data1` 为 `2,216,044,777,472 B`，B 批删除后为
`2,215,795,769,344 B`，观测减少 **249,008,128 B**。审计 manifest 的当前
分配块合计为 248,983,552 B；两项相差 24,576 B 来自目录/inode 分配与同期
活动数据写入的独立测量差异，不把 df 的瞬时差值冒充本批精确回收量。

清理后 `df -B1 /data1` 为 used `2,284,899,913,728 B`、avail
`1,553,980,481,536 B`、inode used `332,480`。`/data1` 仍有活动
`datanext2`、jcache、AI/模型/checkpoint、FPGA/xfstests 等受保护数据；
本批不是物理擦除，也不能把约 2.285 TB 的 df used 与本批 249 MB 混为同一
scope。`du` 整树为 `2,215,795,769,344 B`，两者同样不能互比为物理擦除。

## 执行边界

- 正式 old-singlewriter benchmark 在另一块 `/dev/nvme4n1` 上继续运行；
  清理只访问 `/data1` 与 disk4，未停止或改写 benchmark。
- 删除只使用原始 inventory manifest 限定的三个根；工具拒绝新增路径、
  symlink、特殊文件、类型/大小/SHA 变化。
- 归档与 cleanup 日志是当前可恢复数据所有者，不得作为垃圾再次删除。

