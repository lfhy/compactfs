# encoder

编码实现统一放在本包，独立于存储、解码器和 worker 协议。全部使用纯 Go。

| 实现 | 创建方式 | 输出 |
| --- | --- | --- |
| Gzip | `encoder.NewGzip(level)` | 标准 gzip |
| LZ4 | `encoder.LZ4{}` | 带校验的独立块帧 |
| Zstd | `encoder.NewZstd(level)` | 标准 Zstandard 帧 |
| MinLZ | `encoder.NewMinLZ(level)` | 带校验的独立流 |
| Raw | `encoder.Raw{}` | 原始字节 |

```go
enc, err := encoder.NewGzip(1)
if err != nil {
    return err
}
stats, err := enc.Encode(ctx, raw, dst)
```

导入路径为 `github.com/lfhy/compactfs/codec/encoder`。统一的 `encoder.Encoder`
接口包含 `Name`、`Encode`；`encoder.Stats` 返回格式名、原始长度和存储长度。

gzip 和 MinLZ 的编码器保留有界的空闲状态池。实例可用于独立流的并发编码，
公开的 `Level` 仅允许在调用之间修改，不要复制已使用的 MinLZ 实例。

只需要解压时使用 [`decoder`](../decoder/README.md)。存储层、worker 和 FPGA
调度使用 [`codec`](../README.md) 组合编码器与解码器。
