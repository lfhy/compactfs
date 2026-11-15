# 命名空间修改路径与 XFS 对照

2026-11-15 在同一 `/data1` XFS 文件系统上，对当前 `637611d` 产品路径做了 fresh FUSE 与原生 XFS 对照。测试卷使用 raw、4 MiB chunk、local worker、bbolt 默认引擎、关闭 metadata backup；每组先准备独立空文件集，计时不包含准备、目录 fsync 或最终 `compactfs sync`。没有执行全局 drop-caches，也没有触碰生产 `/cpfs`。

工具对 20,000 个空文件执行 create、unlink、rename 和 O_PATH lookup，分别使用 1 与 16 个 worker；每次修改完成后校验完整目录、文件类型、权限、大小、身份和旧名字消失。FUSE 与 XFS 使用相同目录深度和 `/data1` 设备。结果如下，单位为操作/秒：

| 操作 | XFS P1 | FUSE P1 | XFS P16 | FUSE P16 |
| --- | ---: | ---: | ---: | ---: |
| create | 70,713 | 17,537 | 75,331 | 21,467 |
| unlink | 102,956 | 32,105 | 65,411 | 31,601 |
| rename | 88,809 | 15,389 | 63,041 | 20,305 |
| lookup | 522,573 | 227,278 | 1,850,118 | 930,761 |

当前 FUSE 与 XFS 的差距仍主要在请求协议和持久化写者：create profile 中 `BoltEngine.commitUpdates`/`bbolt.Tx.Commit` 累计约 16.4%/10.0%，unlink 约 26.9%/18.1%，rename 约 16.3%/9.7%；unlink 还出现 bbolt bucket spill 约 10.5%。这些是 12 秒采样中的累计栈，包含后台工作与 GC，不能相加当作单个操作的墙钟占比。安全结论是 bbolt 串行事务/page spill 与 FUSE 请求/回复开销仍是主要方向。

已筛选的 bbolt root bucket 查找缓存、FillPercent 调整和 batch window 扩大没有形成稳定收益，未改变默认事务或确认边界；当前仍保持每次 mutation 的 RAM 发布、异步队列和 `Sync` 持久化语义。后续优化应以减少 FUSE bridge identity/lookup 登记成本，或在不削弱原子提交的前提下降低持久化 page spill 为目标。此报告不宣称达到 XFS，完整数据和 profile 保存在 `/data1/cpfs-namespace-mutation-637611d-v2`。
