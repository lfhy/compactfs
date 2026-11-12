# FUSE 修改区间的闭包分配

本步骤将私有 `exclusiveMetadataCache.begin` 改为返回状态，成功后 defer 显式 `end()`，通知失败则在 begin 内结束区间。13 个修改入口保持原有 epoch/active、通知顺序、错误边界和回复 TTL；不增加存储选项，不改变 CLI、卷格式或同步确认。测试的三处直接调用同步调整。

目的是消除每次启用缓存的修改所创建的捕获闭包。[配对 JSON](metadata-interval-validation-20261113.json)记录源码、候选差异、微基准、分配 profile 和回归。它独立于[真实 chmod 长窗口](metadata-setattr-validation-20261113.md)，不能用纳秒结果推算 FUSE 整体提速。

## 三轮配对 RAM 测量

两者来自同一干净 `c4e7e5f` 快照，候选只替换区间实现及匹配的调用。Go 1.26/linux-amd64、CGO0、GOWORK off、CPU16、`GOMAXPROCS=1`，三轮 B/C、C/B、B/C 交错，每项 500ms。通知为返回 OK 的模拟函数，raw SetAttr 委托默认 ENOSYS 实现；没有内核、core 修改或数据库 I/O。

| 包装路径 | 旧中位 ns/op | 新中位 ns/op | 旧 B/allocs | 新 B/allocs |
|---|---:|---:|---:|---:|
| 缓存禁用 | 4.694 | 7.412 | 0/0 | 0/0 |
| 只记录修改区间 | 64.010 | 37.720 | 16/1 | 0/0 |
| 单次通知 | 66.300 | 39.620 | 16/1 | 0/0 |
| 两次去重通知 | 69.570 | 42.250 | 16/1 | 0/0 |
| raw SetAttr 模拟委托 | 64.130 | 36.910 | 16/1 | 0/0 |

四个启用路径每一轮均从 16B/1 次分配降为零；禁用路径仍无分配，但在这个工具链上慢约 2.718ns，原始回退保留。这是包装层的常数成本，不代表 FUSE 提高约 42%，也没有填平与 XFS 的差距。

独立 `memprofilerate=1` 分配采样中，旧 begin 返回闭包累计 400,004 个对象、6,400,064 字节，精确为每对象 16 字节；额外四次来自校准。新 begin 没有分配样本，和三轮 benchmem 一致。profile 的耗时不进入上表；没有匹配函数时 pprof listing 的非零状态作为预期分析结果保留，没有重跑或替换测量。

## 实现与回归

产品的两个 Go 文件及机械调整测试与已测候选逐字一致；仓库新增 `metadata_coherence_bench_test.go` 保留相同函数体并补范围注释。实现基于文档提交 `5c9d002`，相关 Go 源码和测量基线 `c4e7e5f` 一致，具体实现/测试摘要在 JSON 中绑定。

FUSE 整包测试、相关新旧 exclusive 晚回复、目录、mmap 和具体 core SetAttr 的真实内核 race 均通过，没有残留自有挂载。根目录纯 Go 全量 test/vet/build 和相关 race 同时通过，检查期间源码未改变。没有把本步描述为重新执行完整 xfstests 或新的 FUSE 吞吐矩阵。

外部微基准与原始 profile 位于 `/data1/compactfs-cache-interval-measure-ttuc_ycf`，实现和内核回归位于 `/data1/compactfs-cache-interval-implementation-y9mxihhc`。后续端到端性能需要单独测量；生产 `/cpfs` 未更新。
