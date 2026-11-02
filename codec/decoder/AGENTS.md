# decoder：纯 Go 解码

继承[根约定](../../AGENTS.md)与 [codec 指南](../AGENTS.md)。

## 架构与开发思路

- `decoder.go` 定义接口；各格式独立实现，`gzip_fixed.go` 提供 gzip 固定 Huffman 快速路径。
- 选择依据是已保存的格式，与当前 FPGA 镜像和编码器选择无关；不依赖存储或 encoder 包。
- gzip 快速路径完成成员边界、输出长度和 CRC 校验后才向目标发布；遇到不支持的合法块类型在发布前回退通用解码器。
- 保留动态 Huffman、多 member、可选头、取消、目标错误及短写语义，不为了吞吐放宽校验。
- 输入长度和输出池受边界限制，不根据不可信 ISIZE 无限分配，不在池中保留调用方输入切片。

验证：`CGO_ENABLED=0 GOWORK=off go test ./codec/decoder ./codec`；位流解析变化利用现有差分与 fuzz 测试，性能结论附正确性校验。边界和快速路径说明见 [README](README.md)。
