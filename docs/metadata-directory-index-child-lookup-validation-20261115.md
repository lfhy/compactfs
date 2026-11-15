# 目录属性页跳过重复 child map 查询验证（2026-11-15）

## 目的

`Namespace.ReadDirPageSnapshot` 已经从每目录 AVL 节点得到 dentry inode。原属性页路径随后再次以 parent/name 查询 `children`，只用于检查两个 RAM 索引没有分歧。`directoryIndex`、`children` 和 `snapshot` 在同一个 `Namespace.mu` 读临界区内发布；拓扑修改在同一把锁下同时更新它们，因此属性页可以直接使用 AVL 节点的 inode，避免每个目录项一次哈希查询。

该变化只缩短 RAM 属性页读路径，不改变目录排序、游标、取消、属性快照、错误处理或持久化边界。`snapshot.Entries` 缺失 inode 仍返回原有分歧错误。索引重建、Link/Unlink/Rename/Exchange 仍在同一发布临界区维护两份索引。

## 验证

候选源码以 `fs/meta/directory.go` 的单处热循环改动构建为 `/data1/cpfs-dirindex-no-child-check.bin`，与 966740d 基线 `/data1/cpfs-next-profile.bin` 做 6 轮交错 fresh 挂载；每轮为独立 bbolt 卷、100,000 个文件、单线程 100,000 次 `readdir` 或 `readdir-stat`，挂载参数为 raw、metadata-backup=false、worker-mode=local。每次操作前后执行 `cpfs sync --json`，所有样本 errors=0，队列、raw pending 和 queue errors 均为 0。

报告：`/data1/cpfs-dirindex-no-child-check-ab-r6-20261115/report.json`。

| 操作 | 基线中位 | 候选中位 | 配对中位 | 配对均值 | 候选胜出 |
| --- | ---: | ---: | ---: | ---: | ---: |
| readdir | 464,922 ops/s | 477,420 ops/s | +3.01% | +3.10% | 6/6 |
| readdir-stat | 303,412 ops/s | 310,193 ops/s | +2.49% | +3.78% | 6/6 |

XFS 同轮约为 4.61–5.05M `readdir` 和 0.67–0.68M `readdir-stat`；本候选没有宣称达到 XFS，只确认了 compactfs 自身属性页路径的稳定小幅收益。

## 正确性

`CGO_ENABLED=0 GOWORK=off go test ./fs/meta` 通过；完整元数据目录索引、取消、EOF、分页和重开测试保持通过。生产 `/usr/bin/cpfs` 进程未触碰。
