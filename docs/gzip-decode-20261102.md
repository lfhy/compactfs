# FPGA gzip 数据的纯 Go 解码优化（2026-11-02）

同一份 10 GiB FPGA gzip 数据，关闭 raw SSD 缓存、每轮重启 daemon 和 CPU worker，
旧版与新版交替读取三轮，ext4 后端读取中位数从 **833.94 提高到 1164.17 MiB/s**，
提升 **39.60%**。解码 worker 的 CPU 时间从 **44.48 降到 30.62 秒**，减少 **31.16%**。
全部读取均完成 10 GiB、每 4 KiB CRC32C 校验，fio error=0。

这里的解压在 CPU 执行：FPGA 生成标准 gzip，新增的纯 Go 解码路径加速其读回。
主程序及算法 worker 均为 `CGO_ENABLED=0`。编码仍由已验证的四核 gzip 固件完成。

## 固定 Huffman 的压缩率取舍

固定 Huffman 的码长不随实际符号频率变化，省去了码表构建与传输，便于提高硬件
吞吐；动态 Huffman 可以根据频率分配码长，但也有构建成本及块头开销。
小块不一定适合动态编码；难压缩子块适合 stored。三种块可以共存于一个标准
gzip member，见 [RFC 1951](https://www.rfc-editor.org/rfc/rfc1951.html)。

之前同一份 4 MiB、约 50% 可压缩原文，CPU gzip level 1 输出 2,080,953 字节，
FPGA 输出 2,249,935 字节，后者大约多 8.12%。差异同时涉及 LZ77 匹配策略，
不能全部归因于 Huffman。CPU 码流包含 1,638,375 字节 stored 内容；FPGA
码流没有非空 stored 块，需要解析约 4.57 倍的 Huffman 字面量。

本次先改善已有数据的解码，不需要重新压缩存量对象。后续固件的优先方向仍是
按子块选择 stored / fixed / dynamic，以兼顾编码吞吐、存储体积及读取开销。

## 实现

gzip 解码实现位于公开包 [`decoder`](../codec/decoder/README.md)，通过
`decoder.Gzip.Decode` / `DecodeBytes` 提供接口，由 `codec.Gzip.Decode` 接入，
CPU gzip、FPGA gzip、四核路径和独立 worker 自动使用：

- 64 位位缓冲与 32 位批量取数，减少按字节读取、位缓冲填充及函数调用。
- 2 KiB 固定码表和三字面量批处理，减少循环分派。试验中的大型双符号码表
  出现缓存开销、实测回退，最终采用小表方案。
- 在连续输出缓冲中恢复 LZ77 历史，普通匹配批量复制；短距离重叠匹配按倍增
  扩展，覆盖合法的最大 32 KiB 距离及 258 字节长度。
- `bytes.Reader` / `bytes.Buffer` 通过 `WriteTo` 暴露完整输入切片，避免额外的
  整块输入复制。快速路径先核对完整成员边界、ISIZE、CRC，然后分批写入目标。
- 每次快速解码输出最多 16 MiB，四个空闲缓冲槽最多保留 64 MiB。更大数据、
  动态或混合 DEFLATE、串接 member 自动走通用纯 Go 解码器。
- 可选头字段、取消、目标错误、短写继续处理。普通文件/网络 reader 直接使用
  流式解码器，不会为了探测快速路径而读完整个输入。

快路径需要额外的完整输出缓冲；它保存历史并支持发布前校验。通用流式路径仍由
`klauspost/compress/gzip` 提供。没有引入 C、汇编、unsafe 或新的外部依赖。

## 内存解码对照

使用同一份真实 FPGA gzip 和对应 CPU gzip、原文 4 MiB，输入留在 RAM，每次
校验完整 gzip CRC。每组运行三轮，取中位数。旧实现包含原有的 context 包装，
新版通过公开 `codec.Gzip.Decode` 调用；吞吐按解压后的字节数计算。

| 输入与并发 | 旧实现 MiB/s | 新实现 MiB/s | 提升 |
| --- | ---: | ---: | ---: |
| FPGA gzip，单路 / 1 P | 260.46 | 405.81 | 55.81% |
| FPGA gzip，四路 / 4 P | 1036.75 | 1616.57 | 55.93% |
| CPU gzip，单路 / 1 P | 1068.57 | 1068.79 | 相当 |

FPGA 样本每次分配由 **41,112 字节 / 13 次**降至 **80 字节 / 2 次**，这是缓冲
已经预热后的摊销值；首次分配完整输出缓冲另计。CPU 动态码流仍走通用解码器，
多两次小对象分配，但本次吞吐相当。

benchmark 原始单位为十进制 MB/s；上表由 ns/op 换算成 MiB/s，避免单位混用。
benchmark 开始前逐字节比较完整输出，计时循环写到 `io.Discard`；生产路径测试
和下面的 fio 则实际写入完整结果。

## 同一份 10 GiB 数据的交替读回

基线提交 `7bf36e0`，优化提交 `42f6a2e`；二进制 build info 均记录 clean commit。
同一个新建的 32 GiB NBD 卷上创建 ext4，文件大小 10 GiB、chunk 4 MiB，先由四核
FPGA worker 编码落入 `/data1` 后端。预测关闭、CPU 编码回退=0。

随后每次启动新的只读导出和 CPU worker，关闭 raw SSD cache，使用相同的 ext4
文件和后端对象，按旧→新、新→旧、旧→新的顺序读取。worker 为 4 P、4 并发，
解压内存缓存 128 MiB；文件远大于缓存且每轮重启。**主机页缓存保留**，这里测量
后端读取与解码，不宣称物理冷盘性能。

fio 参数：`libaio`、`direct=1`、`bs=1MiB`、`iodepth=32`、一个 job；
`verify=crc32c`、`verify_interval=4KiB`，每次核对完整 10 GiB。

| 轮次 | 旧版 MiB/s | 新版 MiB/s | 旧 worker CPU 秒 | 新 worker CPU 秒 |
| --- | ---: | ---: | ---: | ---: |
| 1 | 833.94 | 1164.17 | 44.48 | 30.62 |
| 2 | 837.76 | 1163.64 | 44.27 | 30.62 |
| 3 | 831.91 | 1172.56 | 44.49 | 30.50 |
| 中位数 | **833.94** | **1164.17** | **44.48** | **30.62** |

daemon CPU 中位数为 10.72 / 10.81 秒；本轮主要减少了解码 worker 的 CPU 工作。
旧版与新版总计六次读回均完整通过校验、decode/backend 错误=0。

同一轮完整新卷测试也通过 raw NBD 的 10 GiB 写入、缓存读取、后端读取，以及
ext4 的 10 GiB 写入和两种读取；后端读回为 raw NBD **1136.64 MiB/s**、ext4
**1149.79 MiB/s**。这些单轮值只作功能与量级检查，优化结论采用上述交替对照。
该轮随机读观察窗口为 3 秒，不能与原报告的 10 秒随机读直接比较。

测试机：Xeon Gold 6336Y，96 逻辑 CPU，Go 1.26.0，Linux
6.12.0-211.69.1.el10_2；`/data1` 位于 NVMe/XFS。全部导出结束后已卸载并释放
NBD 设备和本轮创建的 `/dev/cpblk-bench-*` 别名。

## 正确性和复现

已通过 `CGO_ENABLED=0 go test ./...`、`go vet ./...`，以及解码实现、
`codec`、`codec/worker`、`fs/chunk` 的 race 检查。race 测试工具使用 cgo，产品构建
保持 nocgo。新测试覆盖全部长度/距离代码、跨块历史、可选头、动态块回退、
多 member、损坏 CRC/ISIZE、所有截断位置、取消、短写及并发缓冲复用。

标准库 gzip 作为独立 oracle 的模糊测试运行 60 秒、约 **218 万次**，通过；
单个模糊输入限 64 KiB，oracle 输出限 1 MiB，以控制测试资源。

```bash
cd /root/compactfs
CGO_ENABLED=0 GOWORK=off go test ./...
CGO_ENABLED=0 GOWORK=off go test ./codec/decoder -fuzz=FuzzGzipDecode -fuzztime=60s -parallel=4

# FIXTURE 指向需要比较的完整 FPGA gzip 对象。
COMPACTFS_GZIP_BENCH_FIXTURE="$FIXTURE" CGO_ENABLED=0 GOWORK=off \
  go test ./codec -run '^$' -bench '^BenchmarkGzipProductionDecoder$' \
  -benchtime=1s -count=3 -cpu=1,4

CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/compactfs .
scripts/build-fpga-worker.sh /root/fpga-gzip /root/compactfs/bin/compactfs-fpga-worker
sudo python3 scripts/benchmark-block.py --size-mib 10240 --chunks 4MiB \
  --codecs fpga --random-seconds 3 --keep-data
```

脚本仅格式化本轮新建的 NBD 卷。交替对照使用同一卷上的只读挂载；原始控制程序、
旧/新实际二进制、SHA256、build info、微基准、fio 命令/JSON 和 stats 保存在：

```text
/data1/compactfs-gzip-opt-20261102-114609-bv1ue094/
/data1/compactfs-blk-perf-20261102-114811-zgrko7es/
```

本轮裸盘临时文件和写缓存已清理；保留 backend、元数据和 `paired-read.py`，可对
同一份数据继续复测，只读对照无需重新压缩。

[机器报告](gzip-decode-20261102.json)保留中位数、逐轮结果、CPU、内存和完整新卷
阶段数据；源码与当前公开 API 见 [`decoder`](../codec/decoder/README.md)。编码实现统一
位于 [`encoder`](../codec/encoder/README.md)，组合层见 [`codec`](../codec/README.md)。
原测量提交 `42f6a2e` 使用当时的包名；后续目录调整保留同一解码算法，机器报告
中的原始命令按当时实际运行记录保留。

目录调整后再次通过全量测试、vet 和 encoder/decoder/codec/worker/chunk 的 race
检查；新路径的 10 秒模糊测试完成 703,337 次。相同公开接口的微基准复测为单路
约 406 MiB/s、四路约 1620 MiB/s，每次仍为 80 字节 / 2 次分配（单路）；
复测原始日志位于 `/data1/compactfs-codec-layout-20261102-120802-e02ci79w/`。
