# bbolt 已有 bucket Put 快路径筛选（2026-11-16）

候选只在 `boltTx.Put` 中先调用 `tx.Bucket(bucket)`，bucket 不存在时才调用 `CreateBucketIfNotExists`。已有 bucket 的 metadata 写入因此少一次创建检查；事务、键值复制、状态 allocator、队列和同步边界不变。meta 相关测试通过，但真实挂载结果拒绝该候选。

测试使用同一 `/data1` XFS、raw/local/bbolt、`writeback=false`、`metadata-backup=false`、100,000 个空文件、每格 200,000 次 chmod、三轮 AB/BA/AB。由于 writeback 关闭时 `compactfs sync` 不适用于此测试，计时前后使用 stats 核对 queue/raw pending 和错误均为零；每个挂载正常卸载，未修改生产 `/cpfs`。

| 并发 | 基线中位（次/s） | 候选中位（次/s） | 配对变化 | 结论 |
| --- | ---: | ---: | ---: | --- |
| P1 | 65,984 | 56,312 | −14.66%（−14.66% / −21.13% / +5.75%） | 拒绝 |
| P16 | 243,275 | 224,411 | −7.75% | 拒绝 |

原始收据为 [`/data1/cpfs-bbolt-put-chmod-ab-100k-20261116/report.json`](/data1/cpfs-bbolt-put-chmod-ab-100k-20261116/report.json)，SHA-256 为 `185450ca8f41b40fabfce87f99e02307727f270a833aca58fe8cefb35d8fe54d`。该结果说明减少 bbolt bucket 创建检查的局部分配不能代表端到端收益，主线保留原实现。
