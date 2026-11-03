# fs/cache

`github.com/lfhy/compactfs/fs/cache` 提供按对象键管理的编码对象 SSD 读缓存。
`github.com/lfhy/compactfs/fs/cache/writer` 提供原始 chunk 的持久缓存，包名为
`writer`，负责容量预留、脏数据 pin、重启恢复和 clean 数据淘汰。
`github.com/lfhy/compactfs/fs/cache/reader` 提供解码块内存缓存、并发加载合并与
有界预取，公开 `Config`、`Stats`、`Cache` 和 `New`。

三者由 `fs/core` 和命令组装层协调。父包不导入 reader/writer 子包；子包通过 `fs/chunk`
使用内容标识，避免形成 `cache → reader/writer → chunk → cache` 的循环依赖。

`backend.NewAfero` 还可通过 `AferoOptions.Cache` 复用父包，或用 `CacheRoot`/`CacheBytes`
创建独立的有界本地对象读缓存，见[后端选项](../backend/README.md)。backend 为缓存键隔离实例身份，
不将读缓存当成 raw 写回层；调用方可按需选择 core 的编码缓存或此对象缓存。

磁盘中的原始缓存继续位于 `<cache>/writeback`；backend 提交后保留的原始
数据仍可服务读取，仅在需要容量时淘汰。持久化边界和配置见
[NVMe 写回缓存指导](../../docs/writeback.md)，完整目录关系见
[项目结构说明](../../docs/layout.md)。
