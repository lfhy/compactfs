# Create 合并 RAM 发布筛选（2026-11-16）

候选把 `Create` 成功后的 inode、父目录、dentry、链接数和目录索引合并到一次 RAM 发布，避免先发布 `Nlink=0` 的 inode 再由 `addDentryLocked` 第二次发布最终属性。持久化事务、队列准入、时间顺序和 FUSE child/lookup/FORGET 协议均保持不变。Namespace create/remove RAM 微基准约改善 6.6%，但真实 FUSE 没有端到端收益，候选拒绝。

测试使用同一 `/data1` XFS、raw/local/bbolt、`writeback=false`、`metadata-backup=false`、20,000 个 create 操作、P1/P16、三轮 fresh 交错。每个样本 queue/raw pending 和错误均为零，创建结果与清理均完成；writeback 关闭时未调用 `compactfs sync`，因为该边界按设计返回 503。

| 并发 | 基线中位（次/s） | 候选中位（次/s） | 配对变化 | 结论 |
| --- | ---: | ---: | ---: | --- |
| P1 | 16,951 | 16,910 | −0.61%（−0.61% / −0.99% / +1.49%） | 拒绝 |
| P16 | 21,611 | 21,690 | 0.00%（+0.72% / +1.13% / 0.00%） | 拒绝 |

原始收据为 [`/data1/cpfs-create-publish-ab-20261116/report.json`](/data1/cpfs-create-publish-ab-20261116/report.json)，SHA-256 为 `f80d480044d43463931ec3292813785e21cf2bb8d5bba7e1bec4240adbeec2a7`。RAM 层减少一次发布不能抵消 FUSE 请求、回复和调度成本，主线继续使用现有发布路径。
