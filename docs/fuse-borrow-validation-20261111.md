# FUSE 单块借用回复：原生 SPDK 实机对照

> 历史测试快照：本文保留当时的数字、版本与命令。所用 SPDK 实现和旧工具见[历史归档](spdk-archive.md)，复现需使用本文记录的 revision；这些入口不再属于当前产品。

2026-11-11（上海时间），同一五盘 SPDK 服务上交错运行两种二进制各三轮。每轮 64 GiB 完整校验读的中位数由 **10,110.13 提升到 11,747.76 MiB/s（+16.2%）**，FUSE 进程每 GiB CPU 用量下降 **35.0%**，单次读 I/O 完成延迟 p99 下降 **16.4%**。

逐轮原值、验证结果及证据 SHA256 见[配对 JSON](fuse-borrow-validation-20261111.json)，完整工件在 `/data1/cpfs-fuse-borrow-g5b5ym6n`。上一次[单盘 Local 与五盘 SPDK 对照](native-spdk-performance-20261110.md)的 9,313.68 MiB/s 来自另一轮实验；本次优化只与新跑的同机基线比较。

## 改动与实验边界

基线将解码缓存中的字节复制到 FUSE 回复缓冲。候选通过可选的 [`File.ReadBorrowed`](../fs/core/access.go) 在单个已提交 chunk 覆盖完整回复时借用不可变切片，FUSE 发完回复或发送失败后调用 `Done`。本地 raw FD 仍优先；跨块、空洞、可变数据和借用预算不足时保留原路径。普通 `Read` / `ReadAt`、Afero 和 blk 的缓冲契约不变。借用按整块容量计费，即使多个回复持有同一块；本轮上限 512 MiB，等于解码缓存配置。具体生命周期见[读取路径](read.md)。

- 双路 Xeon Gold 6336Y、96 个逻辑 CPU，Linux `6.12.0-211.73.1.el10_2.x86_64`，fio 3.36，Go 1.26.0。基线从 `619c102467815ea4e50c040c1444cd132505078e` 的干净分离工作树构建；其二进制没有嵌入 VCS 戳。候选是同一提交上包含本步改动的工作树构建；配对 JSON 记录构建信息、源码 SHA256 及实测二进制 SHA256。
- 原生服务用相同的 SPDK v26.09 sidecar 重新打开已有五盘测试对象库，核对存储 UUID 和五个盘的序列号/BDF，没有重格式化。两种二进制共用同一个原生进程，1 GiB hugepage 内存来自 NUMA1。数据由五盘读取，`/data1` 承载本轮 FUSE 元数据和工件。
- 每轮新卷，32 个 2 GiB 文件，fio libaio、`direct=1`、1 MiB I/O、每 job iodepth=4；raw codec、4 MiB chunk、写 worker=32、queue=128。关闭 raw 缓存、编码缓存和写回，解码缓存=512 MiB、read-workers=32、read-ahead=0，SPDK 连接池=64。
- 每轮使用新随机 seed，断言新增 16,384 个 backend 对象和 64 GiB 原文。写入包含 fio `end_fsync=1`，等后端及元数据确认；写后卸载并重挂，读取时校验全部 1 MiB 区间的 CRC32C。吞吐按完整 fio 进程墙钟时间计算，包含启动、退出和写阶段末尾的 fsync。
- CPU/GiB 来自 fio 前后 FUSE 进程 user+system ticks 差值，不含 fio 和 C sidecar。峰值 RSS 为该阶段独立挂载进程的内核 `VmHWM`，在 fio 结束后读取，含挂载启动。p99 为 fio 单次数据 I/O 的完成延迟 `clat`，不含独立 fsync；主表是三轮 p99 的中位数，不是合并直方图。

## 六轮结果

| 指标（各三轮中位数） | 基线 | 借用回复 | 变化 |
| --- | ---: | ---: | ---: |
| 完整校验读，MiB/s | 10,110.13 | 11,747.76 | +16.2% |
| 读取 FUSE CPU 秒/GiB | 3.162 | 2.056 | −35.0% |
| 读完成 p99，ms | 18.74 | 15.66 | −16.4% |
| 读峰值 RSS，MiB | 1,780.33 | 1,724.98 | −3.1% |
| 持久写，MiB/s | 6,076.72 | 5,966.05 | −1.8% |

| 实际顺序 | 持久写 MiB/s | 校验读 MiB/s | 读 CPU 秒/GiB | 读 p99 ms | 读峰值 RSS MiB | 借用计费峰值 MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 基线 1 | 6,048.27 | 10,109.72 | 3.238 | 19.27 | 1,842.52 | — |
| 借用 1 | 5,965.93 | 12,076.45 | 1.892 | 14.75 | 1,724.98 | 204 |
| 借用 2 | 5,966.05 | 11,747.76 | 2.056 | 15.66 | 1,738.52 | 192 |
| 基线 2 | 6,076.72 | 10,350.71 | 2.852 | 17.69 | 1,778.53 | — |
| 基线 3 | 6,105.55 | 10,110.13 | 3.162 | 18.74 | 1,780.33 | — |
| 借用 3 | 6,077.13 | 10,867.62 | 2.547 | 17.43 | 1,715.22 | 192 |

六轮设备计数相同：每轮读 **64.25 GiB / 131,072 次 bdev 请求**，写 **64.5 GiB / 114,688 次 bdev 请求**，差额为日志和帧开销。两组均完成 CRC 校验，错误和待处理写队列计数为零。候选每轮借用 65,536 次、覆盖全部 64 GiB 回复；结束时在途借用计费归零。计费峰值低于 512 MiB 上限，它不是实际额外驻留内存，不能用来替代 RSS。

三轮读取均快于同批基线；候选三轮波动为 10,867.62–12,076.45 MiB/s。写入是未改路径的同期对照，观察到 −1.8% 的中位数变化，两组区间重叠，本轮无法确定差异来源。结果适用于这个大块顺序 raw 负载，不能推导随机读、压缩数据或持续稳态吞吐。

## 独立 CPU 剖析

主表运行时不采 profile。两种二进制分别新挂载各自第 3 轮数据，再进行一次完整 64 GiB CRC 读回，同时各采集 5 秒 Go FUSE 进程 CPU profile。两次读回均通过，profile 数据仅用于定位开销：

| 符号或样本 | 基线 | 借用回复 |
| --- | ---: | ---: |
| 总 CPU 样本时间 | 157.24 s | 114.14 s |
| `runtime.memmove` flat | 28.15 s / 17.90% | 0.01 s / 0.0088% |
| `Syscall6` flat | 83.54 s / 53.13% | 73.38 s / 64.29% |
| `memclrNoHeapPointers` flat | 22.89 s / 14.56% | 21.81 s / 19.11% |

基线 `memmove` 的调用栈中 `core.copyReadRange` 占 28.13 CPU 秒；候选的 `memmove` 样本里未出现这个调用栈。FUSE 回复及 SPDK socket 仍经过系统调用，解码块分配仍需清零。这一轮省掉的是用户态的回复复制，不是端到端零拷贝；CPU 样本占比也不能直接换算成吞吐增益。

## 回归、恢复与复现

- `CGO_ENABLED=0 GOWORK=off` 下全量 `go test ./...`、`go vet ./...`、`go build -trimpath -o bin/compactfs .` 通过；构建产物与实测候选 SHA256 一致。core、FUSE、Afero、blk 和 option 的 CGO race 测试通过。
- 借用结果覆盖缓存淘汰、预算回退、重复 `Done`、跨块/可变范围及 FUSE Open/Create、发送前保留结果等边界。独立 1 GiB Local FUSE 读回通过；原生服务上的 FUSE Node/Handle、Afero、blk 及备份恢复功能回归通过。主表六轮和独立 profile 读回走真实内核 FUSE 挂载。
- sidecar 正常退出，临时挂载已卸载；五个授权设备按 BDF 与序列号恢复内核 `nvme`，NUMA0/1 hugepage 恢复原值 0，`/data1` 和 `/mnt/model` 保留。测试对象仍在已有 append-only 测试库，没有设备格式化或 discard。

按[部署指导](spdk-archive.md)启动已有的独占原生服务后，使用本次[基准脚本](spdk-archive.md)分别指定基线和候选二进制。按表中顺序各跑三次，使用不同的新输出目录及默认新 seed：

```bash
python3 scripts/benchmark-native-fuse.py --binary /path/to/compactfs-variant \
  --gib 64 --jobs 32 --read-cache-mib 512 --read-workers 32 \
  --spdk-socket /run/compactfs-spdk.sock --spdk-rpc /run/compactfs-spdk.rpc \
  --output /data1/NEW-FUSE-BORROW-RUN
```

工具只连接已有原生服务，不启停或初始化设备。重跑前预留日志容量；旧对象不会自动回收。
