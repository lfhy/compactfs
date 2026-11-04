# 百万小文件与多级目录基准（2026-11-04）

本机用 mdtest 4.0.0 比较 CompactFS FUSE 与同一块 NVMe 上直接用 XFS。数据集为
**1,000,000 个文件**，目录树深度 4、分支 10，文件只放在 10,000 个叶目录中，共
11,111 个目录。分别测试零字节文件和每个 4 KiB 随机数据。

CompactFS 使用 `codec=raw`，目的是隔离文件树、chunk 写回和 backend 提交，不把
CPU/FPGA 压缩混入本轮。二进制来自提交 `5990964`，SHA-256
`6e5ec5611e174f2bb242fa663fbcc126b9500d28fe7e298a6fd3b69d2bd2c6c0`。

## 测试条件

| 项目 | 配置 |
| --- | --- |
| 主机 | Xeon Gold 6336Y，96 logical CPU，`MemTotal=472208482304` |
| 文件系统 | `/data1`，XFS，`/dev/nvme3n1` |
| CompactFS | raw codec，4 MiB chunk，64 GiB cache，32 GiB writeback，16 workers，队列 512 |
| 同步 | `sync-mode=local`；4 KiB 用例创建结束后 raw pending 为 0 |
| mdtest | 单进程，`-a POSIX -z 4 -b 10 -L` |

4 KiB 用例分成 `-C` 创建、`-T` stat、`-E` 读取、`-r` 删除四个阶段。零字节用例使用
一次完整 create/stat/read/remove 流程。每个目标只记录一次迭代，以下数字用于判断数量和
瓶颈，不作为置信区间。

## 零字节文件

单位：files/s 或 dirs/s。

| 操作 | CompactFS | 原生 XFS | CompactFS 相对速度 |
| --- | ---: | ---: | ---: |
| 文件创建 | 16,036 | 101,065 | 15.9% |
| 文件 stat | 54,048 | 600,972 | 9.0% |
| 文件 open/close | 17,322 | 379,455 | 4.6% |
| 文件删除 | 9,701 | 125,240 | 7.7% |
| 目录创建 | 24,381 | 104,835 | 23.3% |
| 目录 stat | 53,040 | 603,437 | 8.8% |

零字节文件完整生命周期后，元数据日志从空卷增加到 **477,345,910 字节**（约 456 MiB）。
日志表示全部历史，不代表当时仍有 100 万条活跃记录。停止后再挂载，因为需要重放完整日志，
启动耗时 **10.29 秒**。

## 4 KiB 文件

单位：files/s 或 dirs/s。

| 操作 | CompactFS | 原生 XFS | CompactFS 相对速度 |
| --- | ---: | ---: | ---: |
| 文件创建并写 4 KiB | 5,981 | 60,514 | 9.9% |
| 文件 stat | 50,846 | 578,214 | 8.8% |
| 文件读取 4 KiB | 7,102 | 180,965 | 3.9% |
| 文件删除 | 8,254 | 46,527 | 17.7% |
| 目录创建 | 24,431 | 98,304 | 24.9% |

4 KiB 创建阶段耗时 167.19 秒，有效 payload 吞吐约 **23.3 MiB/s**。1,000,000 个 raw
chunk 均已完成 backend 提交，所有队列和错误计数为 0。读取阶段耗时 140.81 秒，约
**27.8 MiB/s**；数据命中 raw 缓存，`backend_get_operations=0`。

删除 100 万文件后，活跃命名空间为空，但：

- 元数据日志为 **1,104,751,924 字节**；
- backend 仍保留 1,000,000 个对象、约 4.1 GiB；
- raw writeback cache 仍保留约 3.9 GiB 干净数据；
- 此时 `compactfs format` 重放耗时 **21.32 秒**，重新挂载耗时 **25.48 秒**。

当前删除文件不会立即回收 backend 对象，干净缓存也只在后续容量压力下淘汰；这与仓库已有的
全局 backend GC 边界一致，但百万小文件会放大空间回收问题。

## 瓶颈判断

单个 append-only 元数据文件本身不是当前在线操作变慢的主要原因。顺序写一个预分配增长的大
文件，通常比让 XFS 管理百万个元数据小文件更简单。本轮的 live-path 微基准在 tmpfs、
`SyncNever` 下测得 metadata `create+remove` 为 6175 ns/op，说明内存索引和日志追加本身可以
达到约 16 万对操作每秒。

实际有三个独立瓶颈：

1. **FUSE 路径操作和对象生命周期开销。** 4 KiB 读取 wall time 为 140.81 秒，但 FUSE 中
   真正计入 `read` 的累计时间只有 27.83 秒；主要成本还在路径解析、open/close、缓存模式
   切换和控制面操作。百万文件 stat 只有约 5.1 万 files/s，也说明这部分是 CPU/系统调用
   密集路径。
2. **每个小文件产生独立 chunk 和独立对象。** 4 KiB 文件不满足 4 MiB 大 chunk，仍然形成
   100 万个 raw cache 文件和 100 万个 backend 对象。写入阶段累计
   `writeback_directory_syncs=999998`，目录同步时间 58.48 秒；backend put 累计 132.88 秒。
   小文件 pack/blob 化会比单纯加快日志 append 更有效。
3. **日志只记录历史，没有生产路径的 checkpoint 或 compact。** 当前 `LogEngine.Compact`
   存在，但 CLI/后台没有调用入口。创建并删除 100 万文件后，日志 1.1 GiB，挂载仍需约
   25.5 秒；即使活跃文件为零也不会自动缩短。需要可安全执行的元数据 compact/checkpoint，
   并在启动时根据历史大小与活跃状态触发。

因此当前实现能够完成百万文件，但还不适合作为百万级小文件的主存储。优先顺序应是：

1. 为小文件增加 pack/blob 或 inline-small-file 表示，减少 cache/backend 对象数；
2. 增加元数据 compact/checkpoint 和启动触发策略，缩短日志重放；
3. 在 FUSE 路径上增加 profile 和批量/缓存优化，重点看 open/stat/close，而不是压缩器。

## 证据

原始 mdtest 输出、挂载命令、挂载日志和测试卷保留在：

```text
/data1/compactfs-smallfiles-20261104-1m
/data1/mdtest-native-smallfiles-20261104-1m
/data1/compactfs-smallfiles-4k-20261104-1m
/data1/mdtest-native-smallfiles-4k-20261104-1m
```

精简指标见 [benchmark-smallfiles-20261104.json](benchmark-smallfiles-20261104.json)。
