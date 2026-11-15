# 目录页 context 检查间隔筛选（2026-11-15）

`Namespace.directoryEntriesAfterLocked` 原来对每个属性项调用一次 `ctx.Err()`。隔离候选改为每 32 项检查一次，页仍最多 4096 项，入口/返回前检查和错误边界保持不变；普通、race 的 `fs/meta` 测试通过。

同一 `/data1`、100,000 个文件、bbolt/raw/local worker、metadata-backup=false、fresh 独立卷、base/candidate 交错的 3 对真实 FUSE 对照在 `/data1/cpfs-dirctx-ab-r3-20261115/report.json`：

| 操作 | 基线中位 | 候选中位 | 配对胜场 | 中位变化 |
| --- | ---: | ---: | ---: | ---: |
| `readdir` | 261,527/s | 264,952/s | 3/3 | **+1.31%** |
| `readdir-stat` | 202,415/s | 201,308/s | 1/3 | **−0.55%** |

所有样本完整返回 100,000 项、`errors=0`、READDIRPLUS 约 4,169–4,171 次，队列和 raw pending 均清零。RAM 微基准的收益没有传递到带属性的 FUSE 路径；候选未进入主线，目录页保持逐项取消检查以保留最及时的中断响应。
