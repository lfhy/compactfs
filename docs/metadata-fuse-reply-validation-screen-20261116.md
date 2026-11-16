# READDIRPLUS 回复级属性租约校验筛选（2026-11-16）

候选把 READDIRPLUS 回复中的逐项 `exclusiveMetadataCache.validReply` 合并为回复结束时的按 stamp 校验。每项的 `EntryOut` 指针只保留到当前固定 FUSE 输出缓冲结束；如果某个页面的 stamp 在回复期间失效，则把这条回复中对应的属性租约统一置零。这样只减少 mutex 检查，不延长任何可能与拓扑修改重叠的属性租约；普通共享挂载的 `metadataCache == nil` 路径不记录额外状态。

`export/fuse` focused 测试和 `CGO_ENABLED=1 GOWORK=off go test -race ./export/fuse -count=1` 通过。新增测试覆盖重叠修改清除整条回复租约，以及静止 stamp 保留一小时租约。候选源码随后撤回，没有改变生产实现。

正式回归使用 `/data1/cpfs-known-parent-bench-20261115/baseline-volume`、100,000 个空文件、bbolt/raw/local、关闭 writeback/history/backup、`--kernel-metadata-cache=true`、默认 PLUS、256 项目录页；每个样本先完整预热，再等待 1.25 秒，测量两遍并校验完整目录、错误、队列和 FUSE 计数。第一组分批运行的 6 对样本原始报告为 [`/data1/cpfs-reply-coalesce-ab-base/report.json`](/data1/cpfs-reply-coalesce-ab-base/report.json) 和 [`/data1/cpfs-reply-coalesce-ab-cand/report.json`](/data1/cpfs-reply-coalesce-ab-cand/report.json)，其中 `readdir-stat` 配对中位为 +3.74%，但不是交错测量，不能单独作为采用证据。

随后使用相同卷和相同条件交错运行基线/候选各 6 轮，原始报告为 [`/data1/cpfs-reply-coalesce-ab-interleave-20261116/report.json`](/data1/cpfs-reply-coalesce-ab-interleave-20261116/report.json)：

| 操作 | 候选中位变化 | 胜出轮数 | 结论 |
| --- | ---: | ---: | --- |
| `readdir` | +1.09% | 4/6 | 不稳定 |
| `readdir-stat` | +0.20% | 5/6 | 低于采用门槛 |

全部样本返回 100,000 项、`errors=0`，热测的 `READDIRPLUS`/`LOOKUP`/`GETATTR` 增量仍为零。交错结果说明收益主要是首次用户态填充窗口的机器状态波动，不能证明它改善内核缓存热路径；候选已撤回，主线继续逐项校验以保持现有 late-reply 一致性边界。
