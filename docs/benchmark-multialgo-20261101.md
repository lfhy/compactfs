# 多算法固件切换实测（2026-11-01）

本机四种 FPGA 镜像已通过直连、服务和 compactfs 混合存储验证。
[使用指导](multialgo-firmware.md)说明 `fpga-auto`、固定算法和独立 worker 的构建方式；
[原始摘要](multialgo-20261101.json)记录镜像身份、用例数量和文件 SHA256。

## 重启恢复

服务器在本次验证中重启。恢复后不使用 compactfs SSD cache 或解码缓存，
从原 backend 读回 6 个文件、384 MiB，所有 SHA256 一致。随后使用独立的新
backend 重跑同挂载切换，确保 FPGA 编码没有被旧对象去重绕过。

## 同一挂载切换

普通 nocgo FUSE 主程序继续使用正式 `fpga-gzip v0.0.2`；多算法 worker 通过临时
modfile 引用本地新 SDK，并使用 `fpga_multialgo` 标签构建。正式依赖、GOPROXY
和父目录 workspace 均未修改。

挂载 PID `162887` 与 worker PID `162873` 在写入和切换阶段保持不变。
外部 worker 配置最大 4 核、P=8、并发 4、预测 `none`；Zstd 镜像只有 2 核时自动
缩小 DMA 并行度。backend、追加元数据日志和可选 SSD cache 都位于 `/data1` 私有目录。

| 当前镜像 | 写入并排空 | 结果 | CPU 回退增量 |
| --- | --- | --- | --- |
| gzip | 64 MiB | FPGA gzip，SHA256 一致 | 0 |
| LZ4 | 64 MiB | FPGA LZ4，SHA256 一致 | 0 |
| Zstd | 64 MiB | FPGA Zstd，SHA256 一致 | 0 |
| raw | 64 MiB | 原始表示，SHA256 一致 | 0 |

raw 通路完成编码后大小不变，worker 按统一大小规则返回 `raw`，backend 保存原始字节。
切换门关闭时另写入 64 MiB，16 个 chunk 自动回退 CPU LZ4；旧无 ABI gzip 镜像也
通过 64 MiB 文件回归。所有阶段队列、raw 和编码错误为 0。

跨镜像复写 64 MiB 先前 LZ4 文件时，backend 对象数保持不变。去重命中复用旧编码，
不会因当前镜像变成 gzip 就重新编码对象。

## 关闭 compactfs 缓存读取

排空并卸载验证挂载后，使用相同 backend、元数据和原 worker 重新挂载：
`--cache "" --writeback=false --read-cache-bytes 0 --read-ahead 0 --read-raw-refill=false`。
重新挂载清除旧 FUSE 页缓存；Linux/NVMe 页缓存仍保留。

在最终 gzip 固件下完整读取 7 个文件、448 MiB，
全部 SHA256 一致；backend 中同时存在 gzip、LZ4、Zstd、raw 对象。
状态确认 backend 实际读取、cache hit 为 0，且解码和 backend 读取错误为 0。
这覆盖 FPGA、CPU 回退、legacy gzip、跨镜像去重产生的混合引用。

## 本机命令与性能口径

```sh
images=/root/FPGA-4IP/qz01_compress_4ip/validated/20261101-multialgo
"$images/switch.sh" lz4
"$images/switch.sh" zstd
"$images/switch.sh" raw
"$images/switch.sh" gzip
```

归档包含四种实际 `.bit`、硬件验收 manifest、RTL、HLS IP、时序和原始结果。
当前最终保留新 gzip 镜像。源码位于 `/root/fpga-gzip/firmware/multialgo`。

重启后新 gzip 镜像的 24 GiB 内存编码回归为约 7.23 GB/s（fixture）、
7.32 GB/s（文本）、6.96 GB/s（随机），所有输出完整解压比较。LZ4/Zstd 当前以功能为先，不共用该吞吐。
FUSE 的 10 GiB 性能口径沿用[持续压缩与挂载基准](benchmark-fpga-capacity-20261101.md)；
本文的文件写入用于切换正确性验证，未把测试数据生成时间计为文件系统基准。
