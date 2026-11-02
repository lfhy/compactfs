# gzipdecode

纯 Go 的标准 gzip 解码包。固定 Huffman / stored 子块使用批量解码路径，其他
码流自动交给 `klauspost/compress/gzip`，可用于 `CGO_ENABLED=0` 的程序。

```go
import "github.com/lfhy/compactfs/gzipdecode"

// encoded 是完整 gzip 数据；调用期间不能修改它。
err := gzipdecode.Decode(ctx, encoded, dst)

// bytes.Reader / bytes.Buffer 可直接使用快速路径，不复制输入切片。
// 文件、网络和其他 reader 使用通用流式解码器。
err = gzipdecode.Copy(ctx, src, dst)
```

快速路径使用 64 位位缓冲、32 位批量取数、小型固定码表、三字面量批处理，以及
支持重叠的 LZ77 批量复制。完整核对成员边界、ISIZE 和 CRC 后才向目标写入；
保留取消、目标写入错误和短写检查。

每次快速解码最多申请 16 MiB 输出缓冲，四个空闲槽位最多保留 64 MiB。
更大的合法数据通过流式解码读取。额外缓冲用于保存解码历史及完整校验；
输入切片不会保存在池中。

支持可选头字段和串接的 gzip member。遇到动态 Huffman 或混合码流时，在写入
目标之前回退通用解码器，不会重复输出前面的固定块。普通 reader 不会为了
尝试快速路径而先读完整个输入。

compactfs 的 CPU gzip、FPGA gzip 和独立 worker 均通过 `codec.Gzip.Decode`
接入本包，无需新增配置。[测试条件和性能](../docs/gzip-decode-20261102.md)。
