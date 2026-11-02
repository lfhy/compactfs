# codec

`codec` 组合编码器和解码器，为 chunk store、FUSE、NBD 和独立 worker 提供统一
入口；同时负责 FPGA 适配、四核调度、健康状态、压缩预测和 CPU 回退。

```text
codec/
  encoder/            编码接口、Stats 和算法实现
    gzip.go
    lz4.go
    zstd.go
    minlz.go
    raw.go
  decoder/            解码接口和算法实现
    gzip.go
    gzip_fixed.go     gzip 固定 Huffman 快速路径
    lz4.go
    zstd.go
    minlz.go
    raw.go
  worker/             独立算法进程、通信与进程监督
    client.go
    server.go
    process.go
  codec.go            组合接口、文件操作能力和 worker 诊断
  cpu.go              CPU 编码器与对应解码器的组合
  fpga*.go            FPGA 适配与调度
  multifpga*.go       多算法 FPGA 适配
  prediction.go       压缩预测策略
```

`Codec` 嵌入 `encoder.Encoder` 与 `decoder.Decoder`；`codec.Stats` 引用
`encoder.Stats`。算法实现只依赖标准库和各自的压缩库，编码与解码之间不互相依赖。
`codec` 导入 `encoder` 和 `decoder`，这两个子包不反向导入父包。
`codec/worker` 依赖 `codec` 来调用算法；`codec` 不导入 `codec/worker`。
这样可以独立使用算法与 worker，并避免循环依赖。

```go
value, err := codec.NewGzip(1)
if err != nil {
    return err
}
stats, err := value.Encode(ctx, raw, encoded)
// 读回时按数据保存的格式选择 codec。
err = value.Decode(ctx, src, dst)
```

仅编码或仅解码的调用方可直接使用 [`encoder`](encoder/README.md) 或
[`decoder`](decoder/README.md)。CPU gzip 与 FPGA gzip 共用 `decoder.Gzip`；
解码器的选择由已存储的格式决定，与板卡当前固件分离。
