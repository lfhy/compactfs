# FPGA 持续压缩与 compactfs 完整链路（2026-11-01）

本轮先提高主机与 FPGA 的压缩吞吐，再在 `/data1` NVMe 上重新挂载 compactfs。
四核 RAM 压缩已持续超过 6 GB/s，文件系统吞吐单独报告。
[机器可读报告](benchmark-fpga-capacity-20261101.json)保留逐轮统计、构建信息、
驱动及固件 SHA256；本机原始目录为 `/data1/fpga-sixgb-20261101-133035`。

## 压缩能力

四核、64 MiB chunk、8 个压缩 Go P，H2C 4 × 1 MiB、EOP C2H 1 MiB，
`poll_mode=0`、正常 Go 抢占、BAR mmap 关闭。每轮压缩 96 GiB，共 1,536 个 member；
输出全部留在 RAM，计时后完整标准 gzip 解压并逐字节比较，通过后才发布结果。
计时包含设备打开关闭、CRC、全部 DMA、寄存器访问与最终状态检查；生成数据、
预分配和解压校验在计时外。没有预测跳过、raw 替代、去重或 CPU 回退。

| 输入 | 轮数 | 每轮输入 | 十进制 GB/s |
| --- | ---: | ---: | ---: |
| fio 约 50% 可压缩 | 3 | 96 GiB | 7.289、7.288、7.291 |
| 确定性随机 | 1 | 96 GiB | 6.985 |
| 重复文本 | 1 | 96 GiB | 7.394 |

另测每核一个 10 GiB member，四核合计 40 GiB，达到 7.423 GB/s，全部解压比较通过。
随机输入的 gzip 输出约为原文的 105.53%，仍逐字节经过 FPGA；50% 数据的存储比例
为 53.64%，文本为 2.778%。大小、数据模式会影响吞吐，4 MiB chunk 的 RAM 短测
分别为 50% 5.831、随机 5.284、文本 6.003 GB/s。

SDK 的 `docs/capacity-20261101.md`、`docs/capacity-20261101.json` 保存完整压缩数据、
原协议及驱动对照。压缩测试的 CPU 固定 `8-23,56-71`（FPGA 所在 NUMA 0）；
下面的文件系统测试不绑核。

## 本轮改动

- SDK 借用内存输入分片，复用有界 DMA 缓冲；compactfs 复用 SDK 已计算的输入 CRC，
  保留 gzip trailer 核对，旧 SDK 继续重新计算 CRC。
- RTL shell 的 packetizer 识别 gzip 最终 TLAST，可提前提交 1 MiB C2H 请求。
  SDK 通过每核 `+0x40 = 0x475a0001` 协商，旧协议仍可使用。
- XDMA 修复只读 mmap 的 H2C 页权限、合并 EOP 连续页，并将 DMA 段上限至少提高到
  1 MiB，减少描述符和完成中断。描述符环回绕时的链尾 EOP 漏判也已修复，避免
  多提交一条无数据链后空等 10 秒。Go DMA 等待补丁继续保留。

五补丁驱动 `srcversion` 为 `EE98305A8E92F08D1564207`。
新 bitstream SHA256 为 `5fa1a1997ca935d9e4730bd5e427617af52fdecc7b3622cdccf6d9bc3c20758e`，
实际 WNS +0.005727 ns、WHS +0.004895 ns，DRC 无 error。
本机固件及报告归档在 `/root/FPGA-4IP/qz01_compress_4ip/validated/20261101-eop`；
本次为易失 JTAG 装载，掉电后需要重新装载。
安装步骤见 SDK 的 [XDMA 指导](https://github.com/lfhy/fpga-gzip/blob/main/docs/driver-install.md)。

## 10 GiB 文件系统三轮

每轮全新 backend、metadata 和 32 GiB cache，三者均在 `/data1` 同一个 NVMe。
4 MiB chunk，8 个后台任务，队列 128；独立 FPGA worker 四核、8 P、4 并发，
Deflate 128 KiB 预测、阈值 0.94。fio 为 `libaio/direct=1/numjobs=1/bs=1m/iodepth=32`，
50% 可压缩、4 KiB pattern、refill/scramble 开启，seed=20261031。

单位为 MiB/s：

| 指标 | 第 1 轮 | 第 2 轮 | 第 3 轮 | 中位数 |
| --- | ---: | ---: | ---: | ---: |
| 前台 fio 写入，local fsync | 1652 | 1641 | 1656 | **1652** |
| 写入进程开始至 backend 排空 | 1557 | 1499 | 1557 | **1557** |
| raw 热缓存顺序读 | 6619 | 6632 | 6539 | 6619 |
| 空 compactfs cache，从 backend 解压读 | 645 | 651 | 647 | 647 |

含后台排空约 **1.633 GB/s**。它包括原始缓存、元数据与编码对象持久化，
与上面的 7.29 GB/s RAM 压缩口径不同。写入进程 wall time 约 6.57–6.62 秒，
随后排空分别为 0.0036、0.2078、0.0034 秒。

每轮 encode 与新 backend put 都为 **2560**，预测跳过、CPU 回退、重试错误均为 0，
最终 dirty/pending 为 0。完整 raw 热读通过 fio CRC32C；卸载后复制元数据，
使用全新空 compactfs cache 并禁用 raw writeback，从 backend 再读完整 10 GiB 校验。
backend get 与 decode 各为 2560，cache hit 为 0。Linux page cache 保留，因此该读取
结果不代表物理盘冷读。解压由 CPU 执行，FPGA 本轮只加速压缩。

FUSE CPU 中位数为 7.59 秒/10 GiB，worker 为 13.36 秒；worker 峰值 RSS 中位数
141.0 MiB。压缩存储比例三轮均为约 53.64%。

此前在同一目录、相同 Go 源码、旧协议配合只读页修复驱动的单轮结果为：前台 1732、
含排空 1631 MiB/s、worker CPU 18.18 秒。两阶段未交替，不把差值归为固定收益。
本轮观察到 worker CPU 用量下降，完整文件系统吞吐没有提高；不能用 RAM 压缩
指标宣称文件系统达到 6 GB/s。raw cache、元数据、worker IPC 与 backend 提交
仍有成本，本轮未将剩余耗时单独归因到某一阶段。

## 构建与复现

正式 `go.mod` 仍使用已发布的 `fpga-gzip v0.0.2`。新版协议与多核 SDK 尚未发版，
通过临时 modfile 构建独立 worker，正式 FUSE 二进制使用原有依赖：

```bash
cd /root/compactfs
CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/compactfs .
scripts/build-fpga-worker.sh /root/fpga-gzip /root/compactfs/bin/compactfs-fpga-worker

python3 scripts/benchmark-fpga.py \
  --binary /root/compactfs/bin/compactfs \
  --worker-binary /root/compactfs/bin/compactfs-fpga-worker \
  --parent /data1 --size-mib 10240 --repeats 3 --cores 4
```

脚本在隔离目录运行，成功后只清理自己创建的 cache/backend 大文件，保留日志、JSON
和元数据；`--keep-data` 可保留数据。更小的功能冒烟可用 `--size-mib 256 --repeats 1`。
构建不修改 GOPROXY，不创建 `/root/go.work`。常规挂载命令及 worker 配置见
[四核接入指导](benchmark-fpga-multicore-20261101.md)。

受测 compactfs 为 `e94b312`，独立 worker 的 SDK 生产代码为 `1aa2ad5`；
随后 SDK 改动为基准校验器、驱动补丁与文档。机器可读报告保存实际受测二进制的
SHA256 和构建信息。四核 456 个真实边界、781 个 RTL 仿真、单个 10 GiB member、
32 请求的 Unix HTTP daemon 均通过完整输出验证，旧协议兼容测试通过。
