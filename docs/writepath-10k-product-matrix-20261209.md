# 10k 产品写路径矩阵：K=8 批处理与 c=1/c=8 独立 writer（2026-12-09）

本轮把写路径性能矩阵从 1k 扩到 10,000 个 4 KiB 新文件，产品源码
`524a6f18`，同宿主 loopback、真实产品 ELF、三 Meta Raft voter + 三 RF3 Data
进程。两组矩阵都在 disk4 隔离根内各自新建 fresh cluster，未使用 `/data1`。
每条 measured stage 均为 10,000 个文件、0 失败、`full_readback=true`，并执行
harness 的 RF3 对象/字节关联检查。它是同宿主诊断，不是正式性能资格、100k/1M、
跨机或掉电证据。

## 1. K=8 批处理 vs 标量（1 个 writer 进程）

工具：`scripts/benchmark-multiwriter.py --profile batchcmp --batchcmp-files 10000`。
两条 branch 都使用同一产品 ELF、同一 fresh cluster；K=8 branch 每请求
`CreateDataWriteCloseBatch` 写 8 个文件（1,250 请求），标量 branch 每请求
`CreateDataWriteClose` 写 1 个文件（10,000 请求）。三轮交替 order：

| round | order | scalar files/s | K=8 files/s | scalar p50 | K=8 p50（每请求） |
| --- | --- | ---: | ---: | ---: | ---: |
| 1 | scalar-first | 73.50 | 121.87 | 9.404 ms | 31.470 ms |
| 2 | batch-first | 72.64 | 118.76 | 9.404 ms | 31.470 ms |
| 3 | scalar-first | 73.89 | 123.61 | 9.219 ms | 30.853 ms |
| median | | **73.50** | **121.87** | **9.404 ms** | **31.470 ms** |

K=8 中位吞吐为标量的 **1.658x**；K=8 的 p99 每请求 44.947/45.846/37.609 ms，
折合每文件约 5.62 ms，而标量 p99 每文件 12.909/13.431/12.656 ms。吞吐提升
明显小于 1k 轮次的约 2.5x，说明批处理收益随 namespace/持久历史增长而收窄；
不能把 1k 的比例外推到 10k。

报告（SHA-256）：

- round 1 `/srv/compactfs-xfs/disk4/cpfs-multiwriter-benchmark-q3d415d0/report.json` `e963b983…`
- round 2 `/srv/compactfs-xfs/disk4/cpfs-multiwriter-benchmark-_kgfh9ru/report.json` `c00fe94a…`
- round 3 `/srv/compactfs-xfs/disk4/cpfs-multiwriter-benchmark-2bmbnde5/report.json` `584b20af…`

## 2. c=1 与 c=8 独立 writer 进程

工具：`scripts/benchmark-multiwriter.py --profile writepath --writepath-files 10000 --writepath-writers 1,8`。
每个 cell 启动独立 SDK writer 进程（c=8 为 8 个进程），每个进程对同一 flat
namespace 的不相交切片调用标量 `CreateDataWriteClose`；每文件 4 KiB，全量读回。
三轮交替 cell 顺序：

| round | c=1 files/s | c=8 files/s | c=1 p50 | c=1 p99 | c=8 p50（每文件） | c=8 p99（每文件） |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 74.74 | 127.54 | 9.219 ms | 12.656 ms | 48.652 ms | 91.686 ms |
| 2 | 74.77 | 125.84 | 9.219 ms | 12.656 ms | 49.625 ms | 91.686 ms |
| 3 | 74.69 | 126.72 | 9.219 ms | 12.656 ms | 48.652 ms | 91.686 ms |
| median | **74.74** | **126.72** | **9.219 ms** | **12.656 ms** | **48.652 ms** | **91.686 ms** |

8 个独立 writer 只带来 **1.695x** 吞吐，p50 从 9.219 ms 升到 48.652 ms
（每文件、8 路并发）。这是有界诊断观察：scalar create-with-lease 仍串行化于
Authority 的三个 range/每命令持久边界，`writerlease` domain 冲突使 group commit
不能跨 caller 合并；不能据此声称多 writer 线性扩展。该结果也不证明 32 writer
或 100k namespace 的尾延迟。

报告（SHA-256）：

- round 1 `/srv/compactfs-xfs/disk4/cpfs-multiwriter-benchmark-kuu7s2lp/report.json` `e50d9e97…`
- round 2 `/srv/compactfs-xfs/disk4/cpfs-multiwriter-benchmark-5fsc9oo9/report.json` `a74ae0c2…`
- round 3 `/srv/compactfs-xfs/disk4/cpfs-multiwriter-benchmark-fn72v_du/report.json` `1bbc1cc4…`

## 3. 身份与边界

| 项 | 值 |
| --- | --- |
| 产品源码 | `524a6f18`（benchmark harness 提交；产品代码与其父 `3c429273` 相同） |
| 产品 ELF SHA-256 | `2a9e0402eb8847f510f46b7ddac366632d571e0b2cc0e02fcbff8455ab6ef9a2` |
| CPU / Go | Xeon Gold 6336Y，go1.26.0，GOMAXPROCS 默认，GOGC 默认 |
| 拓扑 | Gateway + Auth + 三 Meta Raft voter + 三 RF3 Data，全部 loopback TCP |
| 工作根 | `/srv/compactfs-xfs/disk4/cpfs-multiwriter-benchmark-*` |
| 确认边界 | `CreateDataWriteClose` 返回 `combined`/`durable_closed`；RF3 receipts、Meta mapping、Close 全部完成 |
| 失败 | 全部 6 个 measured stage 0 失败、全量读回通过、RF3 关联通过 |

仍然 OPEN：100k/1M、32 writer 尾延迟、跨物理机、物理掉电、24h retention、
正式性能资格；RAID/EC 布局不在本矩阵。`writepath` 与 `batchcmp` 的新增参数只
是基准 harness 的有界能力，不改变生产 Sync/RF3/Lease/CAS/卷格式。

