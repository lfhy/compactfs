# decoder

解码实现统一放在本包，独立于存储、编码器和 worker 协议。全部使用纯 Go。
按已存储的数据格式选择解码器，CPU 与 FPGA 生成的同格式数据共用对应实现。

| 实现 | 创建方式 | 输入 |
| --- | --- | --- |
| Gzip | `decoder.Gzip{}` | 标准 gzip，含固定/动态 Huffman、stored 和多 member |
| LZ4 | `decoder.LZ4{}` | 标准帧，含 FPGA 的未压缩块回退 |
| Zstd | `decoder.Zstd{}` | 标准 Zstandard 帧 |
| MinLZ | `decoder.MinLZ{}` | CPU/FPGA 的带校验独立流 |
| Raw | `decoder.Raw{}` | 原始字节 |

```go
dec := decoder.Gzip{}
err := dec.Decode(ctx, src, dst)

// 已有完整 gzip 字节切片时，可直接提交，无需创建 reader。
err = dec.DecodeBytes(ctx, encoded, dst)
```

导入路径为 `github.com/lfhy/compactfs/codec/decoder`。统一的 `decoder.Decoder`
接口包含 `Name`、`Decode`。只需要压缩时使用 [`encoder`](../encoder/README.md)。

gzip 快速路径使用 64 位位缓冲、32 位批量取数、小型固定码表、三字面量批处理，
以及支持重叠的 LZ77 批量复制。完整核对成员边界、ISIZE 和 CRC 后才写入目标；
保留取消、目标写入错误和短写检查。

`bytes.Reader` / `bytes.Buffer` 可直接暴露完整输入切片，无需复制输入。
普通文件、网络等 reader 使用通用流式解码器。每次 gzip 快速解码输出最多
`decoder.MaxGzipFastSize`（16 MiB），四个空闲槽位最多保留 64 MiB；更大的
合法数据通过通用流式解码读取。输入切片不会保存在池中。

遇到动态 Huffman 或混合码流时，快速路径在写入目标前回退通用解码器，
不会重复输出前面的固定块。[测试条件和性能](../../docs/gzip-decode-20261102.md)。

[`codec`](../README.md) 将本包与编码器组合，供 chunk store、FUSE、NBD
和独立 worker 使用；无需为 gzip 快速路径新增配置。
