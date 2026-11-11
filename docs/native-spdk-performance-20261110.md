# 原生 SPDK 多盘后端与 FUSE 性能

> 历史测试快照：本文保留当时的数字、版本与命令。所用 SPDK 实现和旧工具见[历史归档](spdk-archive.md)，复现需使用本文记录的 revision；这些入口不再属于当前产品。

2026-11-10，在同机 64 GiB、32 并发负载下，五盘原生 SPDK 的 FUSE 持久写入中位数为 **6,077.77 MiB/s**，完整校验读为 **9,313.68 MiB/s**；同配置 `/data1` Local 单盘分别为 **1,537.23 / 6,373.44 MiB/s**，对应 3.95 / 1.46 倍。这是五盘聚合方案与单盘的端到端对照，不能据此把差值全部归于驱动。

实验从上海时间 11 月 10 日持续到 11 日，文件名保留启动日期；各轮以原始 UTC/fio 时间戳为准。

逐轮值、计数、版本与证据文件 SHA256 见[配对 JSON](native-spdk-performance-20261110.json)。完整工件保留在 `/data1/cpfs-nvme-multidisk-validation-vjtskqc2`。后端接入见[部署指导](spdk-archive.md)，协议、持久格式和限制见 [native/spdk](spdk-archive.md)，此前功能验证见[独立报告](native-spdk-validation-20261110.md)。本报告不改写旧 SPDK 文件 AIO 的历史结果。

## 环境与确认边界

- 双路 Intel Xeon Gold 6336Y、96 个逻辑 CPU，Linux `6.12.0-211.73.1.el10_2.x86_64`，Go 1.26.0；Go 产品保持 `CGO_ENABLED=0`。
- Local 为 `/data1` XFS，位于保留的 NVMe `0000:cb:00.0`。原生对象服务使用另一组已授权、清除旧 Ceph/LVM 的五块 Intel NVMe：`ca:00.0`、`cc:00.0`、`cd:00.0`、`4c:00.0`、`4b:00.0`，单盘案例取第一块。系统盘和 `/data1` 不在格式化范围内。
- SPDK v26.09，提交 `0bbb7fe4dccfb31e8d446da8822360704949d1e9`。UIO 直接访问指定 PCI 控制器，服务 reactor 为 CPU 24，128 个 socket worker 的 CPU 允许集合为 `0-23,25-95`；这不表示所有 worker 一直占用 CPU。
- 原生服务使用 1 GiB hugepage 内存，来自 NUMA1。NUMA0 的页申请未成功，未执行全局内存整理或 drop_caches。裸盘 kernel AIO 案例使用非 hugepage 内存，NUMA 条件不一致。
- 五块设备报告 VWC=0/write-through。对象确认仍经过数据完成、COMMIT、持久 anchor 和内存发布；本次没有测量 VWC 开启时真实 FLUSH 的耗时。该分支的 passthrough namespace/FLUSH 接线有源码核对，不能称作本次硬件验证。

驱动恢复后 `nvmeXn1` 枚举会变化，设备应始终按 **序列号 + 完整 BDF** 识别，不能沿用测试前的编号选择盘：

| PCI BDF | 序列号 | 本轮用途 |
| --- | --- | --- |
| `0000:ca:00.0` | `PHAO330601FE3P8UGN` | 原生单盘及五盘成员 |
| `0000:cc:00.0` | `PHAO3482048B3P8UGN` | 五盘成员 |
| `0000:cd:00.0` | `PHAO348203ZW3P8UGN` | 五盘成员 |
| `0000:4c:00.0` | `PHAO348204HS3P8UGN` | 五盘成员 |
| `0000:4b:00.0` | `PHAO348204FT3P8UGN` | 五盘成员 |
| `0000:cb:00.0` | `PHAO3305032X3P8UGN` | 保留的 `/data1`、Local 对照 |

原生写入以对象提交确认返回为边界；Local 包含对象文件和目录同步。FUSE 使用 `--writeback=false --sync-mode backend`，fio 对每个文件执行结束 fsync，待 backend 和元数据确认。本文 FUSE 主表采用完整 fio 进程墙钟时间，包含启动、退出与最终同步；JSON 另保留 fio 内部带宽，不混用两种时间口径。

## FUSE：三轮同配置比较

每轮新卷、32 个 2 GiB 文件，共 64 GiB；fio 3.36、libaio、direct=1、1 MiB I/O、每 job iodepth=4。codec=raw，chunk=4 MiB，写 worker=32、queue=128；raw 缓存与编码缓存关闭，解压缓存 512 MiB，read-ahead=0，read-workers=32，SPDK 客户端连接池为 64。

每个案例使用新随机 seed，实际断言新增 16,384 个 backend 对象、完整写入 64 GiB，未利用跨轮去重。写后卸载并重启挂载进程，Local 对对象逐一 FADV_DONTNEED，再执行全部 1 MiB 区间的 CRC32C 校验。Local 的 `os.File` 路径可直接按范围读取，绕过解压缓存；SPDK 是非文件流，使用上述缓存合并 chunk 读取。两者配置相同，实际读取路径有差别。

| 后端 | 完整写入中位数 MiB/s | 三轮范围 | 完整校验读中位数 MiB/s | 三轮范围 |
| --- | ---: | ---: | ---: | ---: |
| Local，`/data1` 单盘 | 1,537.23 | 1,468.15–1,739.42 | 6,373.44 | 6,312.46–6,436.09 |
| 原生 SPDK，五盘 | 6,077.77 | 5,858.95–6,133.05 | 9,313.68 | 9,248.81–9,877.08 |

主表六轮均完整校验 64 GiB，backend、编解码和队列错误为 0，结束时 pending=0。Local 三轮读取窗口的 `/proc/diskstats` 增量约为每轮 64 GiB；SPDK 每轮 bdev 实际读取 **64.25 GiB**，包含数据帧头。原生数据没有改走 `/data1`；它仍承载元数据和测试日志的少量 I/O。这些计数证明请求到达设备，未将宿主页缓存热读作为表中吞吐，但不等于对 NAND 内部缓存做了独立控制。

## 对象 API：三轮结果

直接调用 `Backend.PutImmutable/Get`，每轮 16,384 个 4 MiB 对象，共 64 GiB，32 并发。每个 worker 复用自己的确定性随机 payload，但使用全新的对象 key；未经过 core 去重、压缩或 FUSE。写入计时至最后一次持久发布确认；读取包含整对象 XXH3-128 校验和 Close，SPDK 另含 CSP1 CRC32C。Local 在读前对每个对象请求页面驱逐。

| 后端 | 持久写中位数 MiB/s | 三轮范围 | 校验读中位数 MiB/s | 三轮范围 |
| --- | ---: | ---: | ---: | ---: |
| Local 单盘 | 1,268.06 | 1,239.51–1,489.98 | 6,602.56 | 6,578.42–6,620.84 |
| 原生 SPDK 单盘 | 2,160.09 | 2,155.10–2,163.01 | 6,566.46 | 6,540.05–6,568.13 |
| 原生 SPDK 五盘 | 8,481.48 | 8,454.86–8,519.86 | 19,892.28 | 19,868.57–19,955.14 |

九轮全部对象通过大小与 XXH3-128 校验。五盘三轮 bdev 累计读取 192.75 GiB、写入 193.5 GiB，对应 192 GiB 原文和日志开销。Local 每轮设备实际读取约 64 GiB。五盘 native 对象层吞吐高于它的 FUSE 结果；对象 API 不含 FUSE 请求和文件元数据等工作，但各后端的调用、同步批次与执行窗口不同，不能统一归因所有差值。Local 对象持久写反而低于本轮 FUSE 写入，两个测量层不能互作替代。

## 瓶颈与本轮优化

初始 SPDK FUSE 读取由非文件流进入通用 raw 读取路径，分配临时缓冲并拷贝到调用方已经预分配的输出。新增 raw 快路径在没有编码缓存、raw/stored 长度相同且目标 `bytes.Buffer` 还有足够容量时，借用目标未使用空间；只有完整长度、终止错误和 EOF 校验通过才发布 buffer 长度。原生 CRC32C、上层完整性检查、对象 key、wire、设备读取量和持久确认顺序不变。

以下是**相同 read-workers=4**、512 MiB 解压缓存的单轮前后对照，其余负载同主表。它与上面的 read-workers=32 调参结果分开统计。

| 指标 | 修改前 | 修改后 |
| --- | ---: | ---: |
| FUSE 完整写入，MiB/s | 6,077.11 | 6,341.77 |
| FUSE 校验读，MiB/s | 2,347.81 | 3,344.21 |
| 读阶段累计 Go 分配，GiB | 223.50 | 66.61 |
| 读阶段 GC 次数 | 341 | 105 |

此单轮读速提高 42.4%，累计分配下降 70.2%。累计 `TotalAlloc` 不是保留堆、RSS 或内存容量上限。两轮的 native 设备读取量同为 64.25 GiB；没有通过少读数据取得提速。写入差异仅作为本轮观察，读取优化不构成写速提高的因果证据。

随后保持修改后的二进制，将 read-workers 从 4 调到 32，得到主表五盘三轮读中位数 9,313.68 MiB/s。它说明原先四个并发加载 worker 也限制了该负载；不能把 2,347.81→9,313.68 的全部变化算成上述代码修改的收益。五盘对象层约 19,892 MiB/s 与 FUSE 约 9,314 MiB/s 之间仍有明显开销；本轮没有进一步把差额精确归因给某一个锁、校验或协议步骤。

另有单 P、内存非文件源、预分配 4 MiB 输出的微基准：每操作分配从 9,994,160 B / 32 次降到 129 B / 4 次，三轮吞吐中位数从 2,294.27 到 14,558.39 **MB/s**。它只衡量内存分配与拷贝子路径，未访问 Unix socket、NVMe 或 FUSE，不能作为硬件成绩。原始命令和三轮数值见 JSON 的 `raw_memory_microbenchmark`。

## 更高并发的单轮探索

保持主表不变，另测五盘的 64 并发。对象层将客户端连接池增到 64，64 GiB 单轮持久写 **7,581.82 MiB/s**、完整校验读 **26,280.25 MiB/s**。读取比 32 并发更高，写入没有随并发提升。

FUSE 改为 64 个 job（每文件 1 GiB）、read-workers=64、解压缓存 1 GiB、连接池 64，写 worker 仍是 32、queue=128；单轮完整写 **6,077.06 MiB/s**、校验读 **9,366.57 MiB/s**。其读速接近主表 32 并发的区间，未显示相应的端到端扩展。本组同时改了并发与缓存，只有一轮，不用于替换主表中位数或承诺峰值。

## 裸盘上限，单独列示

bdevperf 顺序 1 MiB、每盘 QD32、每例 30 秒、单轮；读写为普通块 I/O 完成，包含的持久语义与对象提交不同。此前对已授权五盘完成 32 GiB/盘的 CRC 预写读回与 15 秒原生 unique verify。

| 路径 | 盘数 | 读 MiB/s | 写 MiB/s |
| --- | ---: | ---: | ---: |
| kernel AIO | 1 | 6,565.37 | 3,984.45 |
| 原生 SPDK | 1 | 6,889.93 | 4,255.59 |
| kernel AIO | 5 | 21,505.87 | 20,406.89 |
| 原生 SPDK | 5 | 34,443.36 | 21,302.83 |

kernel 与 native 的 hugepage/NUMA 内存放置不同，也没有三轮分布，不能作纯驱动因果对照；34,443 MiB/s 不是 compactfs FUSE 读速。该 SDK 的 bdevperf 表出现平均延迟大于最大延迟的问题，因此报告不引用有矛盾的延迟均值。

## 版本、失败记录与复现

- 初始 Go 二进制 SHA256：`bad22726eb16edb0e2622945613be6833c884a29d8cbb4a2d6d7e66b4bd75e60`；优化后：`0a823a1f7eee4efec3c9ff0cae27e83b001fd8bc81a586f8fe1dc0214fea2136`。后者为 `81858a5` 上的优化工作树构建，`vcs.modified=true`，JSON 保存具体源文件 SHA256，不能标成该提交的干净二进制。
- C sidecar SHA256 始终为 `4dfc46e8f9e30f6d82ad69819884fb096ccd90dbd86037642915ef69dbd0358f`，上述前后对照没有更换原生服务实现。
- 首次 Local FUSE runner 错把 `--cache none` 当成关闭缓存，实际创建了名为 `none` 的目录。原报告保留 `excluded_from_comparison`，所属目录清理记录也保留；随后改为空值重跑。该轮不进入任何比较表。
- 早期 decoded cache=0 的 Local 单轮、旧二进制/read-workers=4 的单盘 native FUSE 单轮仍保留，未混入最终同配置三轮中位数。raw 微基准最初的夹具编译错误亦保留日志，修正的是测试调用 API。

已有独占 sidecar 运行时，对象层可按以下命令复现；输出目录必须全新：

```bash
CGO_ENABLED=0 GOWORK=off go build -o bin/benchmark-native-backend scripts/benchmark-native-backend.go
bin/benchmark-native-backend --output /data1/NEW-LOCAL-OBJECT-RUN \
  --objects 16384 --object-mib 4 --concurrency 32 --runs 3
bin/benchmark-native-backend --output /data1/NEW-SPDK-OBJECT-RUN \
  --spdk-socket /run/compactfs-spdk.sock \
  --objects 16384 --object-mib 4 --concurrency 32 --runs 3
```

FUSE 以相同参数分别运行三次，每次使用新输出目录及默认新 seed：

```bash
python3 scripts/benchmark-native-fuse.py --binary "$PWD/bin/compactfs" \
  --gib 64 --jobs 32 --read-cache-mib 512 --read-workers 32 \
  --output /data1/NEW-LOCAL-FUSE-RUN
python3 scripts/benchmark-native-fuse.py --binary "$PWD/bin/compactfs" \
  --gib 64 --jobs 32 --read-cache-mib 512 --read-workers 32 \
  --spdk-socket /run/compactfs-spdk.sock --spdk-rpc /run/compactfs-spdk.rpc \
  --output /data1/NEW-SPDK-FUSE-RUN
```

这些 runner 不创建或格式化原生设备；设备准备、显式 format、稳定 UUID 与独占访问先按[原生指南](spdk-archive.md)完成。复跑需预留对象日志容量，旧对象不会自动回收。

## 验证与限制

性能轮次及受影响 chunk 包的 normal/race/vet 已通过。最终 `go test ./...`、`go vet ./...` 和纯 Go build 通过，重建二进制 SHA256 与上述实测优化后二进制完全一致。五盘持续上传时强杀 sidecar 后，129 个已记录 ACK 的对象全部读回校验；随后重挂原先的 64 GiB FUSE 卷，以原 seed 完成 CRC32C 全读，bdev 实际读取 64.25 GiB。真实原生服务上的三导出/备份回归也再次通过。它们是功能复验，不加入吞吐中位数。

在上述重读期间另采集 5 秒 Go 进程 CPU profile：flat 采样中的 `Syscall6` 为 51.72%、`memmove` 18.41%、清零 14.46%、CRC32C 8.75%。这为下一步分析 syscall、拷贝和校验成本提供线索；不包含 C sidecar 的 CPU，也不能据此完整归因设备瓶颈。profile 窗口不作为性能轮次。

最终 sidecar 干净退出，所有本轮挂载和原生进程已退出。五个授权 BDF 均恢复内核 `nvme` 驱动，NUMA0/1 的 hugepage 数恢复原值 0；六盘 SMART `media_errors` 均为 0。`/data1` XFS 和用户原有 `/mnt/model` 挂载保留。原生对象格式与数据仍在授权裸盘，未在其上创建文件系统。恢复记录见 JSON 的 `validation.host_restoration`。

v1 仍是固定成员、append-only 的实验格式：删除、替换不回收物理空间，没有镜像或纠删码，成员故障会影响分配到该成员的对象。SIGKILL 与重启验证不等于断电实验。这里未测长期持续容量、4 KiB 随机写稳态、受控 NUMA 对照或物理断电，不能用短期大块吞吐推导这些能力。
