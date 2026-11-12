# 拓扑修改等待期间的元数据读进展

2026-11-12，基线 `81f5a149813aa2484f415bc7ef3cf73466223a0b`。源码、二进制、每轮计数与原始日志摘要见[JSON](metadata-topology-progress-20261112.json)。本步消除 Namespace 拓扑等修改等待引擎时持有 RAM 索引锁的问题；没有测量磁盘或业务吞吐。

## 问题与修改

此前 Link、Unlink、Rename、Exchange、ReapOrphan、RestoreEntry、Update 与 ClearChunks 已持有 `mutationMu` 排除其他修改，却还在引擎队列准入或同步事务期间持有 `mu`。一个存储等待因此会挡住无关 inode 的 LookupAttr/GetChunk。RestoreEntry 更早的 RestoreOrigin Barrier/View 也处于这个范围。

新私有 helper `acceptPreparedLocked` 仅释放 `mu`，保留独占 `mutationMu`，返回前重获 `mu`。准备好的 inode/dentry、父目录时间和退休信息在等待时不写入已发布 RAM；成功后仍在同一个 `mu` 临界区发布名字、父链、Nlink、orphan、分配器与时间顺序。接受前取消、拒绝或原生事务回滚都保留完整旧态。helper 在 panic 展开时也先重获 `mu`，保持外层锁所有权。

未改变事务内容、卷格式、复制门禁或确认边界：原异步入口仍以队列接受作为 RAM 发布条件；ClearChunks 仍等待同步 Engine.Update 完成才返回 retired refs。chunk slice 只在 `mu` 独占下修改，没有增加 manifest 复制。ReadDirPage 保留修改门禁和 Barrier，并不属于这里的 RAM 查询进展保证。core/远端还存在其他锁和一致性门禁，本报告不把 Namespace 读进展扩展为所有请求均可并发。

产品代码：[store](../fs/meta/store.go)、[links](../fs/meta/links.go)、[rename flags](../fs/meta/rename_flags.go)、[orphan](../fs/meta/orphan.go)、[history](../fs/meta/history.go)、[punch](../fs/meta/punch.go)。

## 确定性证据

相同外部 Go SDK probe，MemoryEngine、三个空文件、没有 backend 数据、codec 或磁盘 I/O。暂停一次 Engine.Update 50 ms，对 Link、保留 inode 的 Unlink、Rename、Exchange、Reap、Restore 各跑三轮，同时查询无关 inode 的 LookupAttr/GetChunk(-1)。旧源码 18/18 查询均不能在 gate 释放前完成，修复后 18/18 均完成；属性和最终 Snapshot.Validate 全部通过。50 ms 是定位注入条件，不是生产延迟或吞吐测量。

新[进展回归](../fs/meta/topology_progress_test.go)共 99 个叶用例：

- 两种生产事务引擎 × 11 类修改 × 提交/原生回滚/取消，共 66 例。
- 真正塞满 Bolt 容量 512 的准入队列，11 类修改 × 成功/取消，共 22 例；Restore 还覆盖先等待来源 Barrier，ClearChunks 覆盖同步 Update。
- 11 类修改各验证独占 mutationMu 没有被释放，并发 Create 仍需排队。

等待时读取完整 Snapshot、每个旧 inode 属性、实际 dentry 与目录父链、负查询、新 inode 缺席和时间顺序；接受后验证完整新态，失败核对完整旧态，生产引擎重开后再次比较。旧源码的满队列 Restore/取消用例稳定因 RAM 查询被挡住而失败，最终新增 99 例全部通过；该命令还运行既有两例拓扑时间戳回归，合计 101 个叶用例，用时 0.296 s。500 ms 仅为测试失败上限，不作性能数据。

## 短 RAM 争用基准与取舍

[BenchmarkNamespaceTopologyReadContention](../fs/meta/topology_bench_test.go)使用 MemoryEngine、已驻留 Namespace 索引和三个空文件，`GOMAXPROCS=4`、4 个并行 LookupAttr worker、1 个持续修改的 goroutine。写者每轮执行一对 Link/Unlink、往返 Rename 或两次 Exchange；无固定读写操作比例，各轮实际完成数保存在 JSON。计时开始 gate 排除预热外写者计数，计时结束采样已完成操作对；关闭与最终 Validate 在计时外。Go 1.26.0，Xeon Gold 6336Y，同一共享主机、未绑核，200 ms 短基准，顺序 A/B、B/A、A/B。

三轮中位数如下。ns/op 是并行基准的墙钟时间除以查询完成数，不是单请求延迟分位数。

| 修改负载 | 旧 Lookup ns/op | 新 Lookup ns/op | 旧修改次数/s | 新修改次数/s | 写者完成率变化 |
|---|---:|---:|---:|---:|---:|
| Link/Unlink | 973.5 | 369.2 | 214,877 | 154,755 | -28.0% |
| 往返 Rename | 1,339.0 | 432.7 | 171,714 | 133,079 | -22.5% |
| 两次 Exchange | 1,428.0 | 389.5 | 162,012 | 120,005 | -25.9% |

释放/重获 RAM 锁增加了锁切换，推进的读者也消耗调度与锁资源：在这个无 I/O 的混合负载里查询完成更快，写者完成率下降。分配统计包含并发写者，不代表 LookupAttr 本身的分配。没有测量 mutex 持锁时长；真正队列等待下的查询进展由前述门控测试单独证明。不能将这组 RAM 数值换算成 FUSE、磁盘吞吐或业务收益。

## 验证与复现

本步全量 `go test ./...`、`go vet ./...`、纯 Go trimpath 构建，以及 meta/core/三导出/files 的 race 均通过。真实 FUSE 在 bbolt/Pebble 上运行目录点项、硬链接 direct/staging、打开后删除/目录覆盖、renameat2、时间戳，12 个叶用例 race 全通过、无跳过，用时 1.549 s。本步没有重跑完整 xfstests，不能把这些回归称为全量 POSIX 兼容。

```bash
CGO_ENABLED=0 GOWORK=off go test ./fs/meta -run '^TestTopology' -timeout=45s -v
CGO_ENABLED=1 GOWORK=off go test -race ./fs/meta ./fs/core ./export/... ./fs/cluster/files
COMPACTFS_TEST_FUSE=1 CGO_ENABLED=1 GOWORK=off go test -race ./export/fuse \
  -run '^TestMounted(Hardlinks|OpenUnlinkAndDirectoryReplacement|Renameat2NoReplaceAndExchange|Timestamps|DirectoryDotsAndRename)$' \
  -count=1 -timeout=90s -v
GOMAXPROCS=4 CGO_ENABLED=0 GOWORK=off go test ./fs/meta -run '^$' \
  -bench '^BenchmarkNamespaceTopologyReadContention$' -benchtime=200ms -count=3
```

原始环境与命令记录在 `/data1/compactfs-topology-ag67snw2`；报告保留基线反例、最终源码/工具摘要与所有测量轮次。先导固定顺序 150 ms 基准仅保留为外部原始日志，不混入上表。没有安装部署、迁移既有卷、访问 `/cpfs`，也没有进行磁盘重压；真实挂载均由测试创建并清理。
