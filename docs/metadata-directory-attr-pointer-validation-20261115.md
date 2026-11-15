# 目录属性指针缓存验证（2026-11-15）

`ReadDirPageSnapshot` 已经通过有序 AVL 节点拿到 inode，但此前每个目录项仍要再次从 `snapshot.Entries` 查找完整属性。这个候选在 Namespace 内增加一份按 inode 索引的有界属性视图：`Chunks` 和 `Xattrs` 被清空，硬链接目录项共享同一个 `*Entry`；AVL 节点直接保存该指针。所有生产发布和删除路径通过 `publishEntryLocked`/`removeEntryLocked` 同步完整快照与属性视图，仍在同一 `Namespace.mu` 下发布。直接构造测试 Namespace 没有该缓存时保留 snapshot 回退路径。

这会为每个 inode 增加一个属性副本和 map 项，并为每个 AVL dentry 增加一个指针。它保留名字、类型、权限、属主、时间、大小、Nlink 等目录回复所需字段，不保留数据块或 xattr 内容；硬链接不会重复分配 inode 属性副本。该内存代价是刻意用来缩短目录属性页热路径，后续若 RSS 成为限制可再把副本压成专用小结构。

## RAM 验证

100,000 项、页大小 256 的 `ReadDirPageSnapshot` 基准保持每次 49,152 B、1 次分配；基线约 19.8–21.3 µs，候选约 13.1–14.3 µs，三种游标位置均明显下降。`fs/meta` 普通和 race 测试、目录取消/EOF/索引分歧回归均通过。

## 真实 FUSE/XFS A/B

报告：[原始 JSON](/data1/cpfs-dirattr-ab-r6-20261115/report.json)。同一 100,000 个空文件卷，6 轮 fresh 挂载，base/candidate 交错，XFS 同轮对照；所有 compactfs 样本 `errors=0`，队列、raw 和 queue error 在前后均为 0。

| 操作 | base 配对中位数 | candidate 配对中位数 | 配对中位数变化 | XFS 中位数（约） |
| --- | ---: | ---: | ---: | ---: |
| `readdir` | 469,238/s | 519,253/s | **+10.29%** | 4,840,000/s |
| `readdir-stat` | 306,334/s | 317,458/s | **+5.01%** | 686,000/s |

候选二进制 SHA-256 为 `b38bed8e629dcad8e06c45f0a83d2c6a7dedd112ce2236c97305bf8456d529c9`，基线为 `845f0d5f231ba479b4ab23d612fca98d8268da7868b8f7737596f644ce1e8c1f`。这证明了候选的端到端收益，但 compactfs 仍约为本轮 XFS 的 10.7%（`readdir`）和 46.3%（`readdir-stat`）；不能据此宣称达到 XFS。

合入提交 `16246b5` 后又用主线二进制（SHA-256 `2f1c9b3cadb384d0aa6df5fb383d8573102482a739b3d94a3c87fa95e2e896ef`）完成同条件 6 轮 fresh 交错复测，报告为[`主线复测 JSON`](/data1/cpfs-dirattr-main-ab-r6-20261115/report.json)：`readdir` 配对中位数 **+10.58%**、`readdir-stat` **+5.15%**，两项均 6/6 胜，compactfs 样本错误和队列/raw 状态仍为零。复测未改变 XFS 差距结论。
