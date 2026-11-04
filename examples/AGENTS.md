# examples：可运行的应用接入示例

继承[根开发约定](../AGENTS.md)。本目录保存使用公开 API 的小型程序，不提供另一套存储封装。

- 每个示例说明运行命令、生成数据的位置、配置入口和资源所有权。
- 示例直接复用 `fs/core`、`fs/option` 与对应导出包；不依赖 CLI 的私有组装或读取用户默认配置。
- 使用调用方显式提供的独立数据目录，不删除已有卷，不创建上级 go.work，不修改全局 Go 配置。
- 改公共 API 时同步更新示例、README 和 codemap；按纯 Go 构建并实际运行受影响示例。

当前入口：[Afero](afero/main.go)，维护说明见[该目录 AGENTS](afero/AGENTS.md)。
