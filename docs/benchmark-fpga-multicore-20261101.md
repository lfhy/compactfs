# FPGA 四核压缩优化与实测

2026-11-01，`/data1` NVMe。已有固件包含四个独立 gzip 核，原先 compactfs 只用 core 0。本轮增加独立核调度，按实际状态等待复位，实测独立 worker；驱动、bitstream 和压缩格式沿用现有版本。

原始证据：`/data1/fpga-compression-optimize-20261031-235541`。日期跨越本地午夜，采用结束日期。[机器可读报告](benchmark-fpga-multicore-20261101.json)包含逐轮数据、资源用量、二进制构建信息和原始文件 SHA256。

## 实现与启用

core 0–3 分别使用 H2C/C2H 通道后缀 `_0`–`_3`、user BAR 基址 `0x0000/0x1000/0x2000/0x3000`。必须确认 shell 支持这个布局，设备节点数量不足以证明存在独立压缩核。

- SDK 增加寄存器分区、独立通道池和 daemon `--cores`。租借持续到输出和最终状态核对完成。
- `codec.FPGAGroup` 向空闲核分配完整 chunk。每核保留事务锁与 circuit breaker，故障核退出调度，其余核继续；全部失效时使用 CPU gzip 回退。恢复故障核需要重启 worker。
- 写入复位后立即读状态，等待 RESET_BUSY/BUSY/DONE/ERROR 全清零，替代每块固定 1 ms 等待；保留超时与取消。RTL 复位脉冲不变。
- 四核 worker 使用 8 个 Go P、4 个并发请求；FUSE 调度设置独立。H2C 为 4 × 1 MiB，C2H 为 32 KiB。

核心数量默认 1，显式选择 `--fpga-cores 4`。同一用户的 worker 对整张卡持有所有权锁，同卡多个挂载应共用一个 worker。不要另起 DMA 程序争用硬件；所有权锁只能约束遵循约定的程序。

正式 `go.mod`/`go.sum` 仍依赖已发布的 `fpga-gzip v0.0.2`，该版本缺少寄存器分区接口。默认单核构建继续可用；旧 SDK 请求多核会在启动时报错。当前源码可生成独立四核 worker：

```bash
cd /root/compactfs
mkdir -p bin /mnt/compactfs
CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/compactfs .
scripts/build-fpga-worker.sh /root/fpga-gzip /root/compactfs/bin/compactfs-fpga-worker
bin/compactfs mount --codec fpga --fpga-cores 4 \
  --worker-binary /root/compactfs/bin/compactfs-fpga-worker \
  --worker-max-procs 8 --worker-concurrency 4 \
  --backend /data1/compactfs/backend --metadata /data1/compactfs/metadata.log \
  --cache /data1/compactfs/cache /mnt/compactfs
```

脚本只在临时 modfile 中替换本地 SDK，退出后删除临时构建文件。正式依赖、GOPROXY 保持原值，未创建 `/root/go.work`。当前多核 SDK 源码尚未发版，发布后再升级正式依赖。也可写入配置：

```toml
[fpga]
cores = 4

[worker]
binary = "/root/compactfs/bin/compactfs-fpga-worker"
max_procs = 8
concurrency = 4
```

## 10 GiB 完整链路

同一二进制和旧复位流程，仅改变核数及 worker P 数，按单核/四核交替执行三轮。以下为中位数，括号为范围；吞吐单位为 MiB/s：

| 指标 | 单核 / 4 P | 四核 / 8 P |
| --- | ---: | ---: |
| 前台 fio 写入，local fsync | 1839（1696–1853） | 1620（1538–1667） |
| 写入开始至 backend 排空 | 426（424–431） | 1364（1336–1364） |
| raw 热缓存顺序读 | 6658 | 6667 |
| 新空缓存，从 backend 解压读 | 650 | 648 |
| FUSE CPU 秒 / 10 GiB | 7.12 | 7.95 |
| worker CPU 秒 / 10 GiB | 22.28 | 22.83 |
| worker 峰值 RSS MiB | 87.0 | 140.8 |
| 存储字节 / 原始字节 | 53.64% | 53.64% |

含后台压缩提交吞吐提高 **3.20 倍**，前台写入没有提高。四核访问缓存盘与 backend 的资源竞争可能影响前台，这是推断，本轮未单独归因到某个 I/O 阶段。更多核缩短处理时间，总 CPU 用量没有相应降低。

随后启用按实际状态复位，四核最终组合另跑三轮：

| 指标 MiB/s | 第 1 轮 | 第 2 轮 | 第 3 轮 | 中位数 |
| --- | ---: | ---: | ---: | ---: |
| 前台 fio 写入 | 1642 | 1605 | 1567 | 1605 |
| 写入开始至 backend 排空 | 1476 | 1456 | 1478 | **1476** |
| backend 解压读 | 645 | 649 | 650 | 649 |

1476 MiB/s 约 1.44 GiB/s，是这份 10 GiB workload 的最终结果。复位前后分属不同时间段，不把差值视为严格交替 A/B 的固定增益。最终 worker CPU 中位数 22.99 秒、峰值 RSS 中位数 139.5 MiB；压缩率相同，CPU 回退均为 0。解压仍在 CPU 上完成，这次压缩核并行没有提高 backend 读取速度；raw 热读也不能代表 NVMe 或解压性能。

### 条件与复现

双路 Xeon Gold 6336Y，96 逻辑 CPU，Go 1.26.0，fio 3.36，Linux 6.12，XDMA 中断模式。FPGA 位于 NUMA node 0；`/data1` 为 `/dev/nvme3n1` 的 XFS。未强制绑核，Linux page cache 保留。

每轮全新 backend、元数据和 32 GiB raw cache；4 MiB chunk、8 个后台任务 worker、队列 128。算法 worker 4 并发，Deflate 128 KiB 预检、阈值 0.94。fio `libaio/direct=1/numjobs=1/bs=1m/iodepth=32`，输入 `buffer_compress_percentage=50`、4 KiB 模式块，refill/scramble 开启，seed=20261031。

每轮写入 10 GiB，local fsync 后另计 `compactfs sync` 排空。含排空吞吐使用 fio 进程 wall time 加 sync wall time；前台行使用 fio runtime。encode 和新 backend put 均为 **2560**，没有靠去重或预测跳过减少编码量，错误和 CPU 回退均为 0。

先完整 raw 热读校验 CRC32C，再复制已关闭元数据，通过全新空缓存、禁用 raw writeback 的挂载从 backend 完整读取校验。backend get 与 decode 均为 2560，cache hit 为 0。成功卸载后仅清理本轮创建的 cache/backend 大文件，保留 JSON、fio 命令、日志和元数据；强杀恢复样本保留。

以下脚本创建隔离目录，验证后清理自己的 cache/backend；`--keep-data` 可保留：

```bash
python3 scripts/benchmark-fpga.py \
  --binary /root/compactfs/bin/compactfs \
  --worker-binary /root/compactfs/bin/compactfs-fpga-worker \
  --parent /data1 --size-mib 10240 --repeats 3 --cores 1,4
```

## 内存压缩能力

真实 backend gzip chunk 预先解压到 RAM，大小 4 MiB。各核心/轮次输入标签不同，避免相同输入掩盖串线；每核连续压缩 16 块，三轮。输出缓冲预先分配，计时包含开关设备和整组压缩，完整标准 gzip 解压及逐字节比较在计时外。

| 中位数 MiB/s | 单核 / 4 P | 双核 / 8 P | 四核 / 8 P | 四核 / 16 P |
| --- | ---: | ---: | ---: | ---: |
| 原固定复位等待 | 428 | 908 | 2482 | 2524 |
| 按实际状态复位 | 435 | 1122 | **3059** | 2839 |

最终四核 8 P 范围 2979–3157 MiB/s。这是约 50% 可压缩的 4 MiB chunk 短时测试，不能外推到随机数据、单个长流或持续落盘。四核使用更多独立硬件资源，不代表单核 HLS 算法提高七倍；16 P 没有稳定优于 8 P。

```bash
cd /root/fpga-gzip
CGO_ENABLED=0 GOWORK=off go run ./examples/benchmark-cores \
  -source /data1/fixture/object.gz -iterations 16 -rounds 3 -output /data1/cores.json
```

SDK 的[四核接口说明](https://github.com/lfhy/fpga-gzip/blob/main/docs/multicore-20261101.md)解释通道租借及寄存器布局。

## 正确性与交付

- 四核 zero/text/random、不同核心标签、1 字节至约 1 MiB 的多种边界，共 **456** 例；标准 gzip 完整解压后逐字节相等。
- SDK 四核 Unix HTTP daemon 完成 32 个不同的 4 MiB 请求，共 128 MiB；全部解压比较通过，success=32、failure/busy=0。这是短时功能验证。
- SIGSTOP worker，完成 10 GiB raw local fsync，再 SIGKILL 挂载和 worker；重挂后四核排空，dirty/pending=0、CPU 回退=0，raw 和 backend-only CRC 均通过。该用例没有模拟 DMA 中途强杀。
- 正式 v0.0.2 和本地新版 SDK 两套 compactfs 构建的 nocgo 全量测试、vet、codec/cmd/codec/worker race 通过；SDK nocgo 全量测试、vet、device/pipeline/server/client race 通过。race 构建使用 cgo，产品是静态 `CGO_ENABLED=0`。
- 实际 `bin/compactfs` 配独立 `bin/compactfs-fpga-worker` 挂载，256 MiB 冒烟验证通过：64 个新编码块、CPU 回退 0，raw 与空缓存 backend CRC 通过；四个寄存器区的最终 DONE/input/output 快照已保存。

交替比较使用 compactfs `5a0a45a` / SDK `59bc080`；最终三轮与强杀使用 compactfs `5e52b6c` / SDK `e7a958e`。后续 SDK `603404e` 增加部分重叠寄存器区拒绝检查，通过 device race 和独立 worker 冒烟验证，正常四核布局不变。二进制 SHA256 和构建信息见 JSON。

后续单核 HLS 优化需要单独验证压缩率、CRC、极端输入和布局布线。当前下一步可按新基准剖析 worker 预检、IPC、NVMe 与 CPU 解压成本。
