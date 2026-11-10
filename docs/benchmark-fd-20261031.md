# 缓冲覆盖、目录同步与 worker FD：10 GiB 实测

2026-10-31 在 `/data1` 测试。基线为 `47ccf1a`，缓存优化为 `b941521`，FD 阶段为 `169ae5b`，最终输出缓冲复用为 `167cbd1`；各二进制均从干净提交以 `CGO_ENABLED=0` 构建。SDK 保持 `github.com/lfhy/fpga-gzip v0.0.2`，没有刷新 bitstream。完整数值与原始记录索引见 [JSON 数据](benchmark-fd-20261031.json)。

## 改动及持久化语义

原始写入缓冲记录初始化范围和写入覆盖范围：完整覆盖不预先清零，稀疏空洞和尾部在读取或封块前补零。每次挂载复用 256 个缓存分片目录 FD，rename 后按票据同步目录；并发发布可以共享覆盖其票据的同步。本轮每组仍有 2560 次目录同步、合并数为 0，因此没有测到批量 fsync 的收益，减少的是逐块打开、关闭目录。

Linux 原始写回经公开 `codec.FileEncoder` 接口把只读 FD 传给独立 worker；worker 映射同一份页缓存，省去完整输入 chunk 的 IPC 复制。预测跳过或压缩膨胀时只返回 raw 标记，chunk store 复用原文件，本地同盘 backend 可以硬链接导入。压缩输出和解码仍走有界 HTTP body；这不是整条链路零拷贝。详见[worker 文档](worker.md)。

本地文件 fsync、rename 后目录同步、元数据同步、脏缓存 pin、后台内容哈希复核均保留。fsync 默认只等待本地持久化，`compactfs sync` 等待 backend 完成；脏数据仅在后台提交并持久化引用后解除保护。断线/503/短响应可在超时内重试，完整接收和验证结果后才写入调用方；worker 正常关闭排空 FD 请求，超时则取消，最后才释放硬件锁。

## 测量条件

- 双路 Xeon Gold 6336Y、96 逻辑 CPU、Go 1.26.0、Linux `6.12.0-211.69.1.el10_2.x86_64`。
- `/data1` 为 `/dev/nvme3n1` 上的 XFS；backend、metadata、32 GiB cache 同盘。4 MiB chunk、本地及后台各 8 worker、write queue 128；算法进程 GOMAXPROCS=4、并发 4，FUSE 保持自己的调度设置。
- fio 3.36，libaio、direct=1、单 job、1 MiB / depth 32；每组完整 10 GiB、end_fsync=1，随后全量 CRC32C 读回。refill/scramble 开启，0% / 50% 输入均检查 2560 次独立 backend 提交。
- 完整矩阵另测 4 KiB / depth 64 随机读 10 秒；mdtest 4.0.0，单进程 `-n 1000 -i 3 -P -u`。全部基准串行运行。

MiB/s = 1024² 字节。内部 cache/backend 使用缓冲 I/O，未清空 OS page cache；FUSE 顺序读和随机读主要命中原始缓存，裸文件使用 direct I/O，两者读路径不同。热读不能代表冷盘或解压性能。CPU 秒为全部线程的进程 CPU 用时，包含后台排空；profile 占比不是墙钟时间占比。

## 缓存与 FD 的三轮写入对照

每次使用新建目录写完整 10 GiB，并全量 CRC32C 读回。执行顺序为基线首轮、缓存中间版首轮、FD 阶段完整矩阵、基线第 2 轮、FD 版第 2 轮、基线第 3 轮、FD 版第 3 轮。对照列报告三轮中位数；首轮 FD 版包含随机读和 mdtest，另两轮仅顺序写入及校验读取。

| 模式 / fio 输入 | 旧写入 MiB/s | 新写入 MiB/s | 变化 | 旧合计 CPU 秒 | 新合计 CPU 秒 | CPU 变化 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| none / 0% | 1,367.70 | 1,490.97 | +9.01% | 7.19 | 6.93 | -3.62% |
| none / 50% | 1,570.79 | 1,683.66 | +7.19% | 7.18 | 7.16 | -0.28% |
| CPU gzip / 0% | 1,270.94 | 1,612.60 | +26.88% | 27.60 | 8.38 | -69.64% |
| CPU gzip / 50% | 1,209.12 | 1,421.63 | +17.58% | 50.96 | 43.24 | -15.15% |

| 模式 / 输入 | 旧三轮 MiB/s | 新三轮 MiB/s |
| --- | ---: | ---: |
| none / 0% | 1,448.99 / 1,367.70 / 1,360.98 | 1,585.63 / 1,490.97 / 1,453.72 |
| none / 50% | 1,560.02 / 1,570.79 / 1,622.56 | 1,683.66 / 1,758.54 / 1,508.54 |
| CPU gzip / 0% | 1,276.65 / 1,270.94 / 1,255.21 | 1,614.38 / 1,503.23 / 1,612.60 |
| CPU gzip / 50% | 1,258.91 / 1,188.21 / 1,209.12 | 1,338.39 / 1,421.63 / 1,433.97 |

CPU gzip / 0% 的全部 chunk 经预测跳过，主要衡量预检与进程间传输开销；它不衡量整块 gzip 编码速度。可压缩输入仍需编码和传回输出，收益较小。单次测量和先前不同时间段的 XXH3 基准均存在波动，不应跨轮拼取最高值。

缓存中间版的单轮 none 写入为 1,555.05 / 1,612.60 MiB/s，CPU gzip 为 1,403.89 / 1,469.15 MiB/s；该中间版仅测一轮，不据此估算两项改动各自的独立增幅。FD 阶段所有顺序满块写入的 `write_buffer_zero_bytes` 均为 0，计数只表示显式补零字节，不表示运行时没有分配或清零内存。

## 编码输出缓冲复用的独立对照

定位到压缩输出逐块分配的开销后，以 `169ae5b` 为对照、`167cbd1` 为新版，交替测三轮 CPU gzip / 50% / 10 GiB，并逐轮完整 CRC32C 读回。空闲输出池最多 16 个缓冲、合计 64 MiB，在 cache/backend 消费完成后才归还；原始缓存的持久化语义不变。

| 指标 | FD 阶段 | 增加输出复用 | 变化 |
| --- | ---: | ---: | ---: |
| 写入中位数 MiB/s | 1,482.12 | 1,660.99 | +12.07% |
| 合计 CPU 秒中位数 | 42.38 | 33.03 | -22.06% |
| FUSE CPU 秒中位数 | 19.59 | 10.19 | -47.98% |

| 版本 | 三轮写入 MiB/s |
| --- | ---: |
| fd | 1,493.36 / 1,475.72 / 1,482.12 |
| pool | 1,660.99 / 1,604.51 / 1,729.15 |

每轮 2560 块仅新建 8 个输出缓冲，复用 2552 次；空闲保留约 16.06 MiB。该项复用进一步减少 FUSE 分配和 GC 成本，没有去掉 CPU 编码、输出复制或 backend 提交。上节的 0% / 50% 与本节为独立对照，不将两次百分比直接相加。

## FD 阶段完整 fio 矩阵

以下完整矩阵使用 `169ae5b`；最终输出复用版 `167cbd1` 的 CPU gzip 50% 指标见上一节，其 FPGA 数据完整性由后文最终版强杀恢复测试验证。

| 路径 | 输入 | 写入 MiB/s | 顺序读 MiB/s | 热 4 KiB 随机读 IOPS |
| --- | ---: | ---: | ---: | ---: |
| /data1 裸文件 | 0% | 2,537.79 | 5,902.02 | 342,554.74 |
| /data1 裸文件 | 50% | 3,181.11 | 5,885.06 | 337,001.20 |
| compactfs none | 0% | 1,585.63 | 6,580.98 | 111,704.56 |
| compactfs none | 50% | 1,683.66 | 6,705.96 | 111,365.56 |
| CPU gzip level 1 | 0% | 1,614.38 | 6,701.57 | 111,754.05 |
| CPU gzip level 1 | 50% | 1,338.39 | 6,593.69 | 114,488.90 |
| FPGA gzip | 0% | 1,666.94 | 6,139.09 | 112,325.43 |
| FPGA gzip | 50% | 1,519.51 | 6,002.34 | 112,561.74 |

CPU/FPGA 的 0% 输入全部预测为 raw；50% 输入全部编码，存储字节比分别约 50.05% / 53.64%。每组写入均有 2560 个新 chunk，队列、编码、解码、backend 错误和 FPGA CPU 回退均为 0。none 不启动算法进程。

## 本地 fsync 与后台提交

| 路径 / 输入 | 最后 fsync ms | 后台 pending | dirty GiB | 额外排空秒 | 写入加排空 MiB/s |
| --- | ---: | ---: | ---: | ---: | ---: |
| none / 0% | 1.63 | 0 | 0.004 | 0.0032 | 1,499.99 |
| none / 50% | 1.86 | 0 | 0.004 | 0.0035 | 1,581.45 |
| cpu / 0% | 1.68 | 0 | 0.004 | 0.0032 | 1,522.66 |
| cpu / 50% | 2.00 | 0 | 0.020 | 0.0054 | 1,274.83 |
| fpga / 0% | 1.68 | 0 | 0.000 | 0.0036 | 1,569.20 |
| fpga / 50% | 1.87 | 2064 | 8.086 | 26.4524 | 304.98 |

FPGA 50% 输入的前台写入 1,519.51 MiB/s，写入加排空 304.98 MiB/s。两者代表不同阶段：NVMe 缓存可以吸收突发写入，持续写入最终仍受压缩和 backend 提交吞吐限制；缓存满后会反压。当前数据不能解释为 FPGA 核心的独立编码上限。

每个 CPU/FPGA 输入组均通过 FD 编码 2560 次、共享 10 GiB 输入，`file_fallbacks=0`。这些输入字节没有经 socket body 传输；压缩输出仍然传回。计数来自每组前后差值，worker 在同一挂载内累计两组共 5120 次 / 20 GiB。

## mdtest

单位 ops/s，三次迭代均值。空文件测试不衡量压缩；File read 为 open/close，stat 可能命中属性缓存。此次优化没有改变元数据路径，不从这些数值推断元数据引擎加速。

| 操作 | /data1 裸文件 | none | CPU gzip | FPGA gzip |
| --- | ---: | ---: | ---: | ---: |
| Directory creation | 96,967.36 | 22,054.24 | 22,854.62 | 22,243.22 |
| Directory stat | 897,446.66 | 903,925.72 | 902,151.43 | 889,509.01 |
| Directory rename | 142,304.12 | 23,692.81 | 24,066.43 | 24,024.28 |
| Directory removal | 125,658.62 | 8,969.71 | 9,200.86 | 9,226.21 |
| File creation | 94,110.76 | 15,930.01 | 16,320.15 | 16,684.35 |
| File stat | 845,677.01 | 889,407.57 | 852,662.86 | 887,689.65 |
| File read | 492,469.63 | 32,989.31 | 34,101.75 | 33,716.39 |
| File removal | 126,193.29 | 5,391.52 | 5,613.02 | 5,467.40 |
| Tree creation | 101,099.24 | 10,514.32 | 12,157.22 | 11,152.85 |
| Tree removal | 2,749.10 | 1,743.86 | 1,637.62 | 1,900.94 |

## CPU profile 与独立 backend 校验

10 GiB / 50% / none 独立采样 8 秒，写入 1,765.21 MiB/s。FUSE 采到 6.37 CPU 秒，其中系统调用 3.79 秒 / 59.50%、XXH3 1.32 秒 / 20.72%、memmove 0.74 秒 / 11.62%；memclr 未进入前 20 项。补零已不是明显热点，系统调用仍占主要采样 CPU。

本轮设备写入 10.142 GiB，为输入的 1.014 倍。2560 个缓存文件与 backend 对象全部共享 inode。sync 后卸载并删除本轮所有干净缓存链接，再禁用 raw writeback 重挂载，从 backend 全量读取 10 GiB，CRC32C 通过，速度 609.67 MiB/s；未清空 OS page cache。

另采 CPU gzip / 50% 的 FUSE profile，各写完整 10 GiB 并全量 CRC32C 校验。FD 阶段采到 18.34 CPU 秒：系统调用 6.47 秒 / 35.28%、memclr 2.98 秒 / 16.25%、memmove 2.26 秒 / 12.32%。这说明即使原始输入不再补零，编码输出仍有分配成本。

输出复用后采到 10.80 CPU 秒：系统调用 6.46 秒 / 59.81%、memmove 1.80 秒 / 16.67%、XXH3 1.68 秒 / 15.56%，memclr 和 GC 不再进入前 25 个 flat 热点。两次 profile 均覆盖完整 10 GiB 写入。系统调用的绝对采样时间基本相同，占比上升是其他成本减少的结果。

输出复用后的 profile 保存在 `/data1/compactfs-next-20261031-145029-5fl5mo1g/compactfs-pool-profile-32znu1c1`，对照 profile 位于 `/data1/compactfs-next-20261031-145029-5fl5mo1g/compactfs-cpu-profile-all2v_5w`。后续应继续区分 FUSE 收发、目录/文件同步和编码输出传输的系统调用开销；append-only raw segment 可以作为下一阶段实验，但本轮尚未实现。

## 最终版 10 GiB FPGA 强杀恢复

使用最终代码 `167cbd1` 验证。此前 FD 阶段也完成相同的 10 GiB 恢复测试，两份记录均保留。

1. SIGSTOP 算法 worker 后写入 1,827.92 MiB/s；本地 fsync 后 raw pending=0、backend 提交=0，2560 块 / 10 GiB 全部仍为 dirty。
2. SIGKILL FUSE 和 worker 后重新挂载，恢复全部磁盘任务，显式 sync 后 dirty、pending、错误均为 0。
3. 原始缓存完整 CRC32C 读取 5,638.77 MiB/s；禁用 raw writeback 后，从 FPGA gzip backend 完整校验 10 GiB，读取 112.81 MiB/s，解码错误和 CPU 回退均为 0。

## 验证与复现

纯 Go 全量测试、vet，以及 codec/worker/codec/chunk/fs/writeback/cmd 竞态检测通过。产品二进制为静态 nocgo，race 检查工具使用 cgo。FD 单测包括 gzip/zstd/raw、unlink 后的输入、offset 保留、预测跳过后的原 inode 导入、能力关闭时走字节 body、断线重试、取消、FD 校验及泄漏拒绝；稀疏、覆盖、尾部补零和目录同步失败也有测试。

```bash
CGO_ENABLED=0 GOWORK=off go test ./...
CGO_ENABLED=0 GOWORK=off go vet ./...
GOWORK=off go test -race ./codec/worker ./codec ./fs/chunk ./fs/core ./fs/cache/writer ./cmd/...
CGO_ENABLED=0 GOWORK=off go build -o bin/compactfs .
python3 scripts/benchmark-sdk.py --targets raw,none,cpu,fpga --parent /data1 \
  --size-mib 10240 --random-read-seconds 10 --mdtest /tmp/ior-4.0.0/src/mdtest
# 交替对照：分别传入保留的基线及新版二进制，各用新目录。
python3 scripts/benchmark-sdk.py --binary /path/to/compactfs --targets none,cpu \
  --parent /data1 --size-mib 10240 --random-read-seconds 0
python3 scripts/profile-cache.py --parent /data1 --size-mib 10240
python3 scripts/verify-writeback-recovery.py --parent /data1 --size-mib 10240 --codec fpga
```

原始二进制、构建信息、SHA256、fio 参数/输出/stats、mdtest、iostat、三组 profile、强杀恢复和汇总脚本保存在 `/data1/compactfs-next-20261031-145029-5fl5mo1g`。具体路径与结果见 [JSON 数据](benchmark-fd-20261031.json)；上轮结果见 [XXH3 基准](benchmark-xxh3-20261031.md)。

