# 可切换的 FPGA 算法 worker

gzip、LZ4、Zstd、MinLZ、raw 共用一套 XDMA shell 和主机协议，每个固件镜像实现一种算法。
`fpga-auto` 查询当前镜像，为新 chunk 选择编码器；固定算法模式在镜像不匹配时
回退到同格式的 CPU 编码器。存储层把实际编码名记录到每个 `Ref.Codec`，
读取和去重不依赖当前固件。
本机四种镜像、同挂载切换和混合历史数据的验证见[实测记录](benchmark-multialgo-20261101.md)。
各 FPGA 算法与纯 Go CPU 的吞吐和压缩比见[性能对照](benchmark-algorithms-20261101.md)。
优化版 LZ4/Zstd 的性能、固件归档和关闭缓存后的混合读取验证见
[固件优化实测](algorithm-optimization-20261101.md)。

| `--codec` | 新数据编码 |
| --- | --- |
| `gzip` / `lz4` / `zstd` / `minlz` | 纯 Go CPU 编码 |
| `none` / `raw` | 直接保存原始数据，绕过算法 worker |
| `fpga` / `fpga-gzip` | FPGA gzip；不可用时 CPU gzip |
| `fpga-lz4` / `fpga-zstd` / `fpga-minlz` | 对应 FPGA 镜像；不可用时同格式 CPU 编码 |
| `fpga-auto` | 跟随当前镜像；切换期间用最近观测到的格式回退 CPU |
| `fpga-raw` | 经 FPGA raw 通路验证 DMA；通常使用 `none` 即可 |

压缩结果不小于输入时仍保存 raw。预测可能提前跳过编码；需要验证实际 FPGA
工作时，给 worker 设置 `--check none`，然后检查 `stat` 中的实际 codec 和
CPU 回退计数。LZ4 使用标准独立块帧，纯 Go 解码器也支持 FPGA 的原始块回退。

## 构建与运行

正式 `go.mod` 继续固定 `fpga-gzip v0.0.2`。普通构建支持全部 CPU 算法和原有
gzip FPGA 接口。多算法 FPGA 需要尚未发版的新 SDK，构建独立 worker：

```sh
CGO_ENABLED=0 GOWORK=off go build -o bin/compactfs .
./scripts/build-fpga-worker.sh /root/fpga-gzip "$PWD/bin/compactfs-fpga-worker"

bin/compactfs mount --codec fpga-auto \
  --worker-binary "$PWD/bin/compactfs-fpga-worker" \
  --fpga-cores 4 --worker-max-procs 8 --worker-concurrency 4 \
  --backend /data1/compactfs/backend --metadata /data1/compactfs/metadata.log \
  --cache /data1/compactfs/cache --cache-bytes 100GiB /mnt/compactfs
```

脚本在临时 modfile 中引用指定 SDK，启用 `fpga_multialgo` 构建标签，保持 nocgo。
不修改正式依赖、GOPROXY 或父目录 workspace。普通构建的 worker 不广告新 FPGA
模式；连接能力不足的 worker 会在挂载启动时给出明确错误。

外部 worker 也支持全部模式：

```sh
bin/compactfs-fpga-worker worker --socket /run/compactfs-codec.sock \
  --fpga-cores 4 --max-procs 8 --concurrency 4
bin/compactfs mount --codec fpga-auto --worker-mode external \
  --worker-socket /run/compactfs-codec.sock /mnt/compactfs
```

同一卡的所有算法别名共用核心租借和健康状态，避免 `fpga-auto` 与固定算法请求
同时使用同一个 DMA 核。`--fpga-cores` 是使用上限；worker 按镜像的实际核数
缩小并行度。当前 gzip、LZ4、MinLZ、raw profile 为 4 核，Zstd profile 为 2 核。
所有编码与解码仍由独立 worker 执行，FUSE 不修改自己的 GOMAXPROCS。

## 切换

使用 SDK 的 `fpga-fw` 工具；详细协议、构建与恢复说明见
[fpga-gzip 固件指导](https://github.com/lfhy/fpga-gzip/blob/main/firmware/README.md)。
下面的 PCI 地址、JTAG 序列号需按实际主机填写。

```sh
/root/fpga-gzip/bin/fpga-fw switch --manifest /path/to/lz4/manifest.json \
  --pci 0000:39:00.0 \
  --target localhost:3121/xilinx_tcf/Digilent/210251A08870 \
  --vivado /opt/Xilinx/2025.2/Vivado/bin/vivado
compactfs stat --json /mnt/compactfs
```

切换工具先阻止新 DMA、等待已有任务释放，再完成易失装载、PCI 扫描和逐核身份
校验。切换期间 worker 自动回退 CPU；新固件的构建 ID 变化后恢复此前禁用的核心。
算法不匹配在 RESET、START、DMA 之前拒绝。gzip-only 旧 SDK 路径也检查新镜像的
算法 ID，避免把其他格式误当作 gzip。

`fpga-auto` 首次尚未成功查询设备时使用 CPU gzip；已查询后使用最近观测到的
格式。固定算法则始终保持指定格式。每次硬件失败后先丢弃私有输出，再编码
CPU 结果，失败的硬件字节不会进入成功对象。

历史 gzip、FPGA gzip、LZ4、FPGA LZ4、Zstd、FPGA Zstd、MinLZ、FPGA MinLZ、raw 都可混合读取；
去重命中旧对象时按标准帧头识别其表示，不重新压缩、不复制 backend 对象。
新 SDK 对 LZ4/Zstd/MinLZ 的 FPGA 输出做完整纯 Go 解码验证，确认长度与输入 CRC32
后才发布；这部分 CPU 成本计入压缩时间。当前 LZ4/Zstd profile 的性能与已经
优化过的 gzip profile 不同，不能套用 gzip 的 6 GB/s 以上数据。
