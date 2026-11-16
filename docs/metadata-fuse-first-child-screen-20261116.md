# READDIRPLUS 首页空 child 探测筛选（2026-11-16）

候选在每个目录句柄的首个 READDIRPLUS 请求检查 bridge parent 的 child 数量；若为空则跳过 `RegisterLookupExistingByName` 和批量已有 child 探测，直接走正常的新 child 登记。后续回复和非空目录继续完整探测，lookup 引用、FORGET、稳定 inode 和失败回退均保留。

focused、race 以及 vendored go-fuse `fs` 测试通过。真实 A/B 使用同一 `/data1`、100,000 空文件、raw/local/bbolt、关闭 kernel metadata cache、6 轮 fresh 挂载；原始报告为 [`/data1/cpfs-childfast-ab-r6-20261116/report.json`](/data1/cpfs-childfast-ab-r6-20261116/report.json)。`readdir` 配对中位 **−0.20%**（3/6），`readdir-stat` **+0.04%**（4/6），无稳定收益，候选已撤回，未改变 bridge 或 adapter。
