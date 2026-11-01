# MinLZ 与 FPGA worker

`minlz` 使用纯 Go 官方实现，支持流 CRC32C 与 EOF 校验。默认 CPU 编码为
Fastest、1 MiB 内部块；公开包 `codec.NewMinLZ` 可选 -1/0/1/2/3 等级，0 表示
Fastest。MinLZ 依赖要求 Go 1.25 或更新版本，不使用 cgo。
编码器在同一 codec 内复用输入/输出缓冲，最多保留四个空闲状态；写入失败后重置，
不同并发请求使用独立状态。公开 `Level` 可以在请求之间修改，不能与编码并发修改。

`fpga-minlz` 通过新版 SDK 使用算法 ID 5 的 MinLZ 镜像；`fpga-auto` 可跟随已装载
的 MinLZ 镜像。固件使用 16 KiB 独立块和 8 字节对齐匹配，不等同于 CPU 的
Fastest 或 Balanced 策略；文件格式相同，解码器可互通。

## 构建

正式 SDK 依赖仍固定为已发布的 `github.com/lfhy/fpga-gzip v0.0.2`。
在支持 MinLZ 的 SDK 发布前，用临时 modfile 构建本地 worker：

```sh
CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/compactfs .
scripts/build-fpga-worker.sh /root/fpga-gzip /root/compactfs/bin/compactfs-fpga-worker
```

脚本使用 `fpga_multialgo` 构建标签和指定 SDK，不创建 `/root/go.work`，
不改变 GOPROXY 或正式 SDK 版本。MinLZ 的 FPGA 构建、装载及 SDK 调用见
[SDK 指导](https://github.com/lfhy/fpga-gzip/blob/main/docs/minlz-fpga.md)，
worker 的挂载接入见[多算法指导](multialgo-firmware.md)。
普通构建可直接选择 `--codec minlz`；使用本地新版 worker 时可选择
`--codec fpga-minlz` 或 `--codec fpga-auto`。

## 回退与历史数据

硬件失败时只丢弃该次尝试的输出，回退 CPU MinLZ；对象记录实际使用的 codec 名称。
压缩后不节省空间时，chunk 层继续保留 raw，原始 NVMe 写回缓存独立于压缩任务。
读取由每个对象的 codec 决定，不依赖当前镜像。内置 CPU 解码器能读 `minlz` 和
`fpga-minlz`，去重命中也会检查完整 MinLZ 标识，防止重用对象时误记成另一算法。

首次启用新格式应使用包含 MinLZ 对象识别的新版 daemon；之后可沿现有机制单独更新
worker 的算法实现。完整 CPU 候选数据见[算法比较](algorithm-candidates-20261101.md)，
250 MHz 镜像的吞吐、压缩率及实际挂载验证见[FPGA 实测](benchmark-minlz-fpga-20261101.md)。
