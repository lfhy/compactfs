# READDIRPLUS 批量登记 miss 回退筛选

这一步只调整已经成功调用 `RegisterLookupExistingBatch` 后的单项回退：批量接口返回 `OK` 时，未登记的记录直接进入现有 `newChildState` 和普通 `RegisterLookup` 路径，不再重复调用一次按名称探测。批量接口失败或使用自定义 bridge 时仍保留按名称回退；父子锁、identity 引用、FORGET 和竞态检查没有改变。

验证使用 `/data1/compactfs-batch-nobyname-ab-r6b-20261116/report.json`，同一 `/data1` XFS 主机、raw/4 MiB/local worker、bbolt、`--metadata-backup=false`、100,000 个空文件、page size 256，fresh FUSE 挂载交错 6 轮。每个样本返回完整 100,000 项，错误、队列和 raw pending 均为零；候选二进制 SHA-256 为 `f7aa0e93d7f4c455996e11a99c78a88288541eebb61cf691f508e28b00247907`。

配对吞吐变化如下：

| 工作负载 | 配对中位变化 | 胜出窗口 |
| --- | ---: | ---: |
| `readdir` | **+4.31%** | 4/6 |
| `readdir-stat` | **+2.27%** | 5/6 |

这是冷目录登记路径的局部收益；内核已缓存的独占热 `readdir-stat` 不会经过 daemon，整体 FUSE 与 XFS 的系统调用差距仍然存在。
