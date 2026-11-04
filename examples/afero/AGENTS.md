# Afero 持久化接入示例

继承[根约定](../../AGENTS.md)与[示例指南](../AGENTS.md)。

- `main.go` 是可直接运行的最小应用：本地 backend、core 自有元数据、gzip、自动备份与 afero helpers。
- 只接受显式数据目录；默认新库为 bbolt，已有生产 Pebble 目录由 auto 识别。
- 示例不启用 raw 写回缓存，因此文件关闭等待 backend。异步配置见 [Afero 指导](../../export/afero/README.md)。
- 检查创建、I/O 和关闭错误。按 view → core 顺序关闭；core 负责 WithMetadata 创建的数据库。
- 本目录示例是 README 的可运行来源；配置含义、导入路径和生命周期变更须同步使用文档。

验证：`CGO_ENABLED=0 GOWORK=off go run ./examples/afero /path/to/isolated/demo`，检查完整读回、退出和持久化重开。不要把示例数据或二进制提交。
