# 块存储：10 GiB fio / mdtest 性能（2026-11-02）

`compactfs blk` 通过 Unix socket、四条 NBD 连接自动发布设备，所有 backend、metadata、SSD cache 均位于 `/data1`。分别测试默认 64 KiB chunk，以及适合大文件顺序负载的 4 MiB chunk；算法为 none、CPU gzip、四核 FPGA gzip。

以下为单轮实测，每个顺序写入和校验读取都**实际完成 10,737,418,240 字节**。写入、热缓存读取，以及重启进程并禁用 SSD cache 后的 backend 读取分开执行，所有 CRC32C 校验通过。它们不是此前 256 MiB 的短时功能校验。

## 条件与口径

- 双路 Xeon Gold 6336Y，96 个逻辑 CPU，Go 1.26.0，Linux `6.12.0-211.69.1.el10_2.x86_64`，fio 3.36。
- `/data1` 为 `/dev/nvme3n1` 上的 XFS。对照组是该文件系统上的新建 direct I/O 文件，没有覆盖 NVMe 裸设备。
- 新建独立 32 GiB 稀疏卷，32 GiB cache 上限，raw writeback 占约 25.6 GiB；本地及后台各 8 个工作线程、队列 128，`sync-mode=local`。
- 宿主 daemon 没有限制 `GOMAXPROCS`。CPU 独立 worker 为 4 P、4 并发；FPGA 独立 worker 为 8 P、4 并发，使用四个独立压缩核。产品和 worker 均无 cgo。
- 顺序请求：`libaio/direct=1/numjobs=1/bs=1m/iodepth=32`，写入末尾 fsync；随机读为 `4k/iodepth=64/10s`。
- 输入为 fio 50% 可压缩填充，refill/scramble 开启，seed=20261102；关闭预测，压缩组不靠预测跳过输入。
- **每 4 KiB 写入独立偏移及 CRC32C 信息**，防止可压缩填充生成相同的 64 KiB chunk。原始块测试检查新 backend 对象数严格等于 163,840 或 2,560；压缩组编码原文均恰为完整 10 GiB，CPU 编码回退为 0。

“前台写入”采用 fio 的带宽；“写入至 backend 完成”采用 fio 启动至随后 `compactfs sync` 排空的墙钟时间，包含启动、统计和同步开销。后者验证 dirty/pending 归零，适合判断完整提交速度。两列的时间边界不同。

“热读”保留 raw cache；“backend 读”先停止并重启服务，以 `--cache '' --read-only` 开始，没有旧进程的解压缓存。**Linux page cache 没有全局清空，因此 backend 读也不能解释为物理 NVMe 冷读。** gzip 和 FPGA gzip 数据的解压均由 CPU 完成。

## fio：NBD 原始块设备

顺序吞吐单位 MiB/s，4 KiB 随机读为 IOPS。写入范围从设备偏移 64 MiB 开始。

| 模式 | chunk | 前台写入 | 写入至 backend 完成 | 热顺序读 | backend 读 | 4 KiB 热随机读 |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| `/data1` XFS direct 文件 | — | 3144.96 | — | 5919.08 | — | 358,904 |
| NBD none | 64 KiB | 904.51 | 874.67 | 4229.66 | 3234.37 | 98,867 |
| NBD CPU gzip | 64 KiB | 739.24 | 533.57 | 4137.37 | 1167.35 | 96,282 |
| NBD FPGA gzip ×4 | 64 KiB | 758.46 | 403.68 | 4351.89 | 1222.54 | 97,371 |
| NBD none | 4 MiB | 1680.34 | 1580.41 | 4419.51 | 4452.17 | 127,370 |
| NBD CPU gzip | 4 MiB | 1486.86 | 1409.24 | 4243.68 | 2886.95 | 126,440 |
| NBD FPGA gzip ×4 | 4 MiB | 1507.43 | 1424.04 | 4391.08 | 837.83 | 125,891 |

## fio：NBD 上的 ext4 文件

原始块数据完成两条路径的读取校验后，才对本次新建的导出执行 mkfs.ext4。关闭 inode table / journal 的 lazy init，等待后台排空再开始文件测试。文件同样为完整 10 GiB。

| 模式 | chunk | 前台写入 | 写入至 backend 完成 | 热顺序读 | backend 读 | 4 KiB 热随机读 |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| none | 64 KiB | 909.49 | 877.31 | 4226.17 | 3087.13 | 100,465 |
| CPU gzip | 64 KiB | 779.24 | 565.97 | 4288.11 | 1182.86 | 95,844 |
| FPGA gzip ×4 | 64 KiB | 813.41 | 429.66 | 4169.38 | 1182.18 | 96,876 |
| none | 4 MiB | 1697.33 | 1597.93 | 4275.57 | 4324.32 | 125,899 |
| CPU gzip | 4 MiB | 1450.22 | 1376.08 | 4346.35 | 2828.73 | 123,402 |
| FPGA gzip ×4 | 4 MiB | 1472.53 | 1396.05 | 4243.68 | 837.42 | 132,669 |

4 MiB 的完整写入吞吐中，CPU 与 FPGA 只差约 1.5%，单轮结果不足以判断这点差异是稳定收益。FPGA 在本轮更明显的收益是编码进程 CPU 用量下降。

## CPU、空间与积压

以下为 ext4 的 10 GiB 写入至 backend 排空阶段，CPU 为进程 user+system 的累计秒数，不是整个系统的 CPU 百分比。存储比例为阶段内 backend 新提交字节 / 原文提交字节，包含 ext4 引起的少量额外块更新。

| 模式 | chunk | daemon CPU 秒 | 算法 worker CPU 秒 | 存储比例 | fio 结束时 dirty MiB | 额外排空秒 |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| none | 64 KiB | 69.37 | — | 100.00% | 0.1 | 0.02 |
| CPU gzip | 64 KiB | 105.99 | 48.74 | 50.26% | 3111.0 | 4.56 |
| FPGA gzip ×4 | 64 KiB | 106.33 | 65.91 | 51.24% | 4678.1 | 10.85 |
| none | 4 MiB | 7.90 | — | 100.00% | 4.0 | <0.01 |
| CPU gzip | 4 MiB | 9.64 | 22.90 | 50.00% | 32.0 | <0.01 |
| FPGA gzip ×4 | 4 MiB | 9.71 | 13.27 | 53.52% | 24.0 | <0.01 |

4 MiB FPGA worker 累计 CPU 秒较 CPU gzip 低 **42.1%**；daemon 与 worker 合计降低约 **29.4%**。FPGA 压缩后的存储字节更多，读取这些 gzip 数据时，CPU 解码开销也更高：两组 backend 读取的解码 worker CPU 分别为 **44.43 秒（FPGA 数据）**和 **9.29 秒（CPU 数据）**。本轮据此定位到读取阶段的 CPU 解码成本差异，未进一步剖析 DEFLATE token 或 RTL 算法原因。

64 KiB 下，10 GiB 产生 163,840 个对象；4 MiB 为 2,560 个，差 64 倍。none 组 daemon CPU 从约 69 秒降到 8 秒，与吞吐提高一同出现，说明当前小块对象、元数据及调度路径有显著开销。单靠提高 FPGA 编码核速度不能消除这些开销。

这次没有测量 4 KiB 随机写和长期写放大；4 MiB 的结果适用于本轮顺序大文件负载，不能据此直接替代面向小随机写的默认分块设置。

## mdtest

mdtest 4.0.0，单进程 `-a POSIX -n 1000 -i 3 -P -u`，报告三次均值，单位操作/秒。空文件没有 payload，stat 和创建都受 Linux/ext4 缓存影响，操作返回不代表每个文件都完成 backend 持久化。

| 路径 | chunk | 目录创建 | 文件创建 | 文件 stat |
| --- | --- | ---: | ---: | ---: |
| `/data1` XFS | — | 90,590 | 100,855 | 967,741 |
| ext4 / none | 64 KiB | 39,193 | 75,706 | 925,626 |
| ext4 / CPU gzip | 64 KiB | 38,987 | 77,367 | 974,388 |
| ext4 / FPGA gzip ×4 | 64 KiB | 36,972 | 77,171 | 906,359 |
| ext4 / none | 4 MiB | 39,188 | 77,737 | 961,849 |
| ext4 / CPU gzip | 4 MiB | 37,090 | 77,294 | 1,000,605 |
| ext4 / FPGA gzip ×4 | 4 MiB | 37,128 | 77,556 | 947,949 |

## 构建、复现与原始记录

受测 daemon 为 `160ea24`，官方 SDK 依赖保持 `fpga-gzip v0.0.2`。FPGA 使用已有独立 worker，其 SDK 为本地新版、支持四核；这组数据不是发布版 v0.0.2 单核的性能。实际受测二进制、Go build info 和 SHA-256 均已归档。XDMA 为中断模式，`srcversion=2B62117683A9D7702D0CF20`；本轮没有更换驱动或刷固件。

```bash
CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/compactfs .
# 四核 worker 使用具有相应 API 的新版 SDK 构建。
scripts/build-fpga-worker.sh /root/fpga-gzip /root/compactfs/bin/compactfs-fpga-worker

sudo python3 scripts/benchmark-block.py \
  --binary /root/compactfs/bin/compactfs \
  --worker-binary /root/compactfs/bin/compactfs-fpga-worker \
  --size-mib 10240 --chunks 64KiB,4MiB --codecs none,gzip,fpga \
  --random-seconds 10 --mdtest /tmp/ior-4.0.0/src/mdtest

# 只测 CPU/不压缩不需要四核 SDK 或 FPGA worker。
sudo python3 scripts/benchmark-block.py --codecs none,gzip --chunks 64KiB,4MiB
```

脚本使用 `--device /dev/cpblk-bench-<pid>` 自动选择空闲 NBD，仅格式化自己新建的卷；完成后卸载、停止导出并移除别名。默认清理本次验证成功的 backend/cache 大文件，保留元数据、日志与 JSON，`--keep-data` 可保留数据。测试结束已确认设备断开，没有遗留挂载。

所有组的 raw/encode/backend/queue 错误和 CPU 编码回退均为 0，完成时 dirty/pending 归零。先导样本发现的重复块已通过 4 KiB 独立校验信息排除；机器报告只包含重跑后的正式结果。

[精简机器报告](benchmark-block-performance-20261102.json)保留所有组的字节数、CPU、内存、错误和分阶段统计。原始 fio 命令、JSON、stat、iostat、mdtest、实际二进制及运行脚本位于：

```text
/data1/compactfs-blk-perf-20261102-093917-y47nsp64/
```
