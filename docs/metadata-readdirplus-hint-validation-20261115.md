# READDIRPLUS 属性页提示筛选（2026-11-15）

本轮针对 pprof 中逐项 `core.Lookup` 的开销做了隔离候选：PLUS 目录句柄读取一页有限属性，再以父 inode、名字和 mutation epoch 向对应的 bridge `Lookup` 提示复用。提示失效时回到权威 `Access.Lookup`；go-fuse 的 child 注册、lookup 引用、NodeID 和 FORGET 路径保持不变。

候选曾因挂载对象存在而误启用 `FOPEN_CACHE_DIR|FOPEN_KEEP_CACHE`，产生了 100k 目录 1.17 秒、4,169 次 PLUS 请求的假提升。这个条件已修正为只有 `ExclusiveMetadataCache` 才能开启目录页缓存，该样本明确作废，不作为性能结论。

在正确关闭目录页缓存后，候选和基线都回到约 25,000 次 PLUS 请求。真实挂载对照固定同一台机器、同一 100,000 文件目录、同一六轮遍历、native/bbolt/Pebble 三种引擎和相同 FUSE 参数：

| 对照 | 全部三引擎测试耗时 | default PLUS | AUTO | 结果 |
| --- | ---: | ---: | ---: | --- |
| 基线 | 约 11.49 s | 约 8.39 s | 约 3.10 s | 全部条目完整 |
| 属性页提示 | 约 11.46 s | 约 8.48 s | 约 2.99 s | 全部条目完整 |

候选的 default PLUS 明细为 bbolt 2.63 s、Pebble 3.08 s、native 2.77 s；同轮基线约为 2.62 s、3.11 s、2.67 s。差异处于环境噪声范围，map 提示和页 stamp 的锁开销抵消了省掉的逐项 `Lookup`。私有正确条件日志 SHA-256 为 `46c67cc58667af569c54500ab0601d669ef284423a935e2359d27b0aefa25623`，保存于 `/data1/cpfs-hint-proper-100k.txt`。

结论是候选不合入，运行时恢复到原有名称页和逐项权威 Lookup；这轮没有改变 FUSE 行为、TTL 或目录缓存策略。它也没有提供新的 XFS 对照或完整 xfstests 结论。后续应优先处理 pprof 指向的 go-fuse `lockNodes` 分配：官方提交 [`867294105909fad47329432d0cf6414a17c7532e`](https://github.com/hanwen/go-fuse/commit/867294105909fad47329432d0cf6414a17c7532e) 已在上游实现同一 nil-safe 两节点锁，私有 bridge 微基准从约 417ns/168B/7 alloc 降到约 170ns/24B/1 alloc，真实 100k 对照约有 8–10% default PLUS 收益。但该提交的 pseudo-version 同时包含 `RawFileSystem`/`Init`/连接回调的 API 大改，与当前 compactfs 不兼容；主线继续固定 v2.12.1，等待兼容的正式版本，不维护私有 fork。
