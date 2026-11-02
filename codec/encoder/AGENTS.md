# encoder：纯 Go 编码

继承[根约定](../../AGENTS.md)与 [codec 指南](../AGENTS.md)。

## 架构与开发思路

- `encoder.go` 定义 `Encoder` 与 `Stats`；各算法文件实现 gzip、LZ4、Zstd、MinLZ 和 raw 编码。
- 只依赖标准库和算法库，不依赖解码器、worker 或存储包。
- 输出保持对应格式，准确统计输入/输出长度，传播取消、写入错误和短写。
- 状态池必须有界，归还前解除对请求输出的引用；公开 Level 仅允许在调用之间修改。
- 格式改变必须同步 decoder、格式识别、文档与地图，不因压缩结果膨胀在此处悄悄更改算法标识；存储层负责最终 raw 选择。

验证：`CGO_ENABLED=0 GOWORK=off go test ./codec/encoder ./codec`；关注并发独立流、级别切换及往返校验。接口示例见 [README](README.md)。
