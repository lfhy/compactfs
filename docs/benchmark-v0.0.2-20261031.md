# fpga-gzip v0.0.2 升级与压缩预测基准

本页记录原始 NVMe 写回缓存加入前的路径，`fsync` 等待 backend，cache 保存编码对象。当前实现的结果见[原始写回基准](benchmark-writeback-20261031.md)。使用新二进制复测本页路径时应加 `--writeback-mode disabled`。

本轮在 2026-10-31 执行，SDK 固定为 `github.com/lfhy/fpga-gzip v0.0.2`。升级提交为 `549ac91`，压缩预测提交为 `8c2c15b`；两轮使用相同 fio 参数和同一块 `/data1` NVMe。以下均为本机单轮测量，MiB/s 按 1024² 字节计算。

## 测试条件

- 双路 Intel Xeon Gold 6336Y，96 个逻辑 CPU，Go 1.26.0，`CGO_ENABLED=0` 产品二进制。
- Linux 6.12.0-211.69.1.el10_2；`/data1` 是 `/dev/nvme3n1` 上的 XFS。backend、append-only metadata、SSD cache 和测试文件均在该盘。
- compactfs 使用 4 MiB chunk、8 个写回 worker、128 队列；独立算法进程 `GOMAXPROCS=4`、并发 4。FUSE 调度器没有被强制设为单 P。
- FPGA 使用 core 0 / H2C0 / C2H0，单事务串行执行，32 KiB C2H；XDMA 中断模式，已安装 SIGURG 等待补丁，模块 srcversion 为 `4053DCC3523124C6CC000FA`。
- 每个数据组实际写入完整 10 GiB；1 MiB 顺序块、`libaio`、单 job、`direct=1`、iodepth 32，结束调用 `fsync` 并确认写回 pending 为 0。
- 写入使用 `refill_buffers=1`，比较 `buffer_compress_percentage=0` 和 `50`，生成数据的成本计入 fio。每 1 MiB 写入 CRC32C 校验头，随后完整读回并校验。
- 4 KiB 随机读运行 10 秒、iodepth 64，单独统计 IOPS。mdtest 使用 IOR 4.0.0，`-n 1000 -i 3 -P -u`。

SSD cache 保存已编码对象；读测试紧随写入，cache 对象可能命中 OS page cache，属于热读。裸文件使用 direct I/O；backend/cache 内部使用缓冲 I/O。压缩/后端阶段的诊断耗时是并发累计时间，fio 表格使用逻辑字节和应用端耗时。原始 JSON 另外保留含 fio 进程启动的墙钟时间、最终 fsync 时间和进程 CPU 时间。

## SDK 升级后的基线：尚未加入预测

| 路径 | fio 输入 | 顺序写 MiB/s | 顺序读 MiB/s | 4 KiB 随机读 IOPS | 输出/输入 |
| --- | --- | ---: | ---: | ---: | ---: |
| /data1 裸文件 | 近似不可压缩（0%） | 2546.63 | 5991.81 | 358353.56 | 100% |
| /data1 裸文件 | 50% 可压缩 | 3151.74 | 5946.57 | 363533.95 | 100% |
| CPU gzip level 1 | 近似不可压缩（0%） | 1060.48 | 795.15 | 396.62 | 99.96% |
| CPU gzip level 1 | 50% 可压缩 | 1069.34 | 346.58 | 103.29 | 50.05% |
| FPGA gzip 路径 | 近似不可压缩（0%） | 262.52 | 1044.68 | 623.64 | 100.00% |
| FPGA gzip 路径 | 50% 可压缩 | 297.00 | 121.12 | 31.52 | 53.64% |

SDK v0.0.2 的 FPGA 路径通过两份完整 10 GiB CRC32C 读回校验，没有 C2H 长度错误、驱动超时或 CPU 回退。近似不可压缩输入仍先走 FPGA 编码，再因输出扩大而保存 raw，写入因此只有 262.52 MiB/s。

fio 的 0% 参数仍含校验头，不能等同于理想均匀随机流；CPU 基线实际输出约 99.96%，节省很小。

## 加入分散取样预测

默认 32 段、最多 128 KiB，纯 Go Deflate level 1；样本输出/输入达到 0.94 时提前返回 raw。每个 chunk 独立检查，完整数据仍保存在 backend。配置说明见[压缩预测指导](compressibility.md)。

| 路径 | fio 输入 | 顺序写 MiB/s | 顺序读 MiB/s | 4 KiB 随机读 IOPS | 输出/输入 | 预测跳过 |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| CPU gzip level 1 | 近似不可压缩（0%） | 992.34 | 1027.80 | 522.25 | 100.00% | 2560/2560 |
| CPU gzip level 1 | 50% 可压缩 | 1180.27 | 353.58 | 112.52 | 50.05% | 0/2560 |
| FPGA gzip 路径 | 近似不可压缩（0%） | 1015.67 | 1019.51 | 513.85 | 100.00% | 2560/2560 |
| FPGA gzip 路径 | 50% 可压缩 | 293.45 | 117.44 | 31.13 | 53.64% | 0/2560 |

近似不可压缩输入的 FPGA 路径写入提升约 3.87 倍，2560 个 chunk / 10 GiB 全部跳过整块压缩，只试压了 320 MiB 样本。这是省去 FPGA 工作后的文件系统吞吐；该组没有执行 FPGA 编码。CPU 组吞吐没有明显提升，算法 worker 的 CPU 时间从 35.36 s 降到 7.18 s，约减少 80%；FPGA 组相应从 43.71 s 降到 7.47 s。

50% 可压缩输入的 2560 个 chunk 均继续编码，FPGA CPU 回退为 0；预测没有把这组数据误判为 raw。FPGA 写入约 293 MiB/s，和基线约 297 MiB/s 接近。默认的 6% 收益阈值会主动放弃低收益压缩；可用 `--worker-check none` 关闭，或调整 `--worker-deflate-ratio`。

## 当前剩余开销

FPGA 可压缩组仍受整块编码路径限制：每个 4 MiB chunk 都单独打开设备、复位并启动事务；SDK 每次还创建默认 8 × 4 MiB 的 H2C 缓冲。Unix socket、哈希、缓存及 backend 提交也在这条路径上。本轮只测一个硬件核和一个通道。

gzip 解压由 CPU 执行。FPGA 可压缩组读 10 GiB 的墙钟时间为 87.53 s，其中解码 RPC 累计约 78.41 s；相同输入的 CPU gzip 输出读取约 353.58 MiB/s。当前 FPGA 输出的 CPU 解码成本仍明显更高。

4 KiB 随机读也存在整块读取：每个随机请求会读取对应的 4 MiB chunk，有压缩时还要整块解码。近似不可压缩组实测缓存字节放大约 1024 倍；现有单 chunk 读缓存对大范围随机访问收益有限。这是后续读路径优化的明确目标。

## mdtest

平均操作/秒，文件测试没有 payload，不进入压缩路径；stat 结果包含客户端缓存影响，不能解释为持久化元数据引擎的独立吞吐。

| 路径 | 目录创建 | 目录 stat | 文件创建 | 文件 stat |
| --- | ---: | ---: | ---: | ---: |
| 裸文件 | 99,123 | 906,883 | 97,261 | 899,053 |
| CPU gzip + 预测 | 32,320 | 905,378 | 23,076 | 891,660 |
| FPGA gzip + 预测 | 25,620 | 915,571 | 20,800 | 904,306 |

两轮完整原始 mdtest 输出均保留在结果目录，精简 JSON 中也包含两轮全部均值。

## 完整性及升级兼容性

- 两轮 fio 共完整校验 100 GiB 内容，所有 job error 为 0；每份文件结束后 pending、队列错误、CPU 回退、预检错误均为 0。
- 新挂载配旧 worker、旧挂载配新 worker 均通过实际挂载验证；预测设置通过私有 TOML 传递，旧 worker 可继续运行。
- 5 个历史文件共 168 MiB，包含 gzip、zstd、FPGA gzip、raw，两种 worker 均完整 SHA256 校验通过。
- 旧挂载配新 worker 写入的 8 MiB 混合 raw/gzip 文件，经新挂载配旧 worker 重挂载后 SHA256 一致。
- 全量单测、`go vet`，以及对应当前包 `codec`、`codec/worker`、`cmd` 和 `fs/core` 的 race 检查通过；产品二进制以 `CGO_ENABLED=0` 构建。

## 复测

[基准脚本](../scripts/benchmark-sdk.py) 要求 fio、FUSE；mdtest 是可选的外部工具。脚本为每次运行创建独立目录，正常结束卸载挂载并关闭 worker，保留测试数据和原始指标。

```bash
CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/compactfs .

# 关闭预测的对照：包含裸文件、CPU gzip、FPGA gzip
python3 scripts/benchmark-sdk.py --check none --writeback-mode disabled \
  --mdtest /tmp/ior-4.0.0/src/mdtest

# 开启预测，用相同参数复测 CPU / FPGA
python3 scripts/benchmark-sdk.py --targets cpu,fpga --check deflate --writeback-mode disabled \
  --mdtest /tmp/ior-4.0.0/src/mdtest
```

精简数据：[benchmark-v0.0.2-20261031.json](benchmark-v0.0.2-20261031.json)。本机原始证据：

```text
/data1/compactfs-sdk-v0.0.2-20261031-091615-id0zeu65/
/data1/compactfs-sdk-v0.0.2-20261031-092937-1s0lq1ut/
/data1/compactfs-prediction-compat-20261031-jm1lh2ef/
```

每个数据组包含 fio JSON、实际命令、前后 `stat` 快照和进程 CPU/RSS；运行目录包含 `iostat.txt`、mdtest、quota 和错误日志。大文件与完整原始日志留在 `/data1`，不加入 Git。
