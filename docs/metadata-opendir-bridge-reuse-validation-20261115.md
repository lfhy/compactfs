# OpenDir bridge inode 复用验证（2026-11-15）

`rawFileSystem.OpenDir` 原先在 go-fuse bridge 已调用 `Node.OpendirHandle` 并完成
`Access.GetAttr` 后，又通过 raw bridge 再发一次 `GETATTR`，只为取得目录 inode。当前
实现优先从 bridge 的 `ParentInode` 和 `StableAttr` 取得同一 inode；没有该可选解析器的
自定义 raw bridge 仍保留原来的 GETATTR 校验回退。目录类型校验、真实 Access 查询、
`InodeReference` 生命周期和释放顺序不变。

单测 `TestRawOpenDirDoesNotRepeatAccessAttr` 通过 counting Access 验证标准 bridge 只
查询一次属性。普通 FUSE、race 及目录挂载 focused 回归通过；自定义 raw bridge 的
fallback 仍覆盖属性错误和非目录拒绝。

真实回归使用同一 `/data1/cpfs-known-parent-bench-20261115/baseline-volume`，每次
fresh daemon、raw、4 MiB、本地 worker、metadata backup 关闭、30,000 次同目录
`open(O_DIRECTORY|O_CLOEXEC)+close`，6 对 base/candidate 交错，所有错误为零。默认
kernel metadata cache 开启时，base 中位 **60,595**、candidate **60,851 ops/s**，变化
**+0.42%**，属于端到端噪声；显式关闭 kernel metadata cache 时，base **59,987**、
candidate **62,922 ops/s**，变化 **+4.89%**。该操作只隔离 OpenDir 路径，不能外推为
目录遍历、命名修改或整体 XFS parity；完整条件和原始 JSON 由本报告关联的
`/data1/cpfs-opendir-ab.json`、`/data1/cpfs-opendir-cache-on-ab.json` 保存。
