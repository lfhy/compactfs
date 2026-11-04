# fuse：FUSE 适配

继承[根约定](../../AGENTS.md)与 [export 指南](../AGENTS.md)。

## 架构与开发思路

- `mount.go` 配置挂载，`node.go` 映射命名空间操作，`handle.go` 适配 `core.Handle`。
- `read_linux.go` 将核心读取结果转换为 FD splice 或向量回复；其他平台保留普通读取路径。
- FUSE 类型和属性 TTL 留在这里，文件语义、配额、缓存和后台上传留在 `fs/`。
- 通用存储选项统一在 fs/option/core.New 设置，Options 只保留 FUSE 挂载参数；CLI mount 与 blk 共用该选项入口。新增共享能力必须同时核对 Afero/blk 的可达性、默认值和示例，不在 Mount 中改已运行引擎。
- 不增加整块数据复制以简化适配；FD 与切片保持有效直到回复 `Done`，所有错误路径也要释放资源。
- 变更异步 direct I/O、并发写入或协商大小时，验证跨 chunk、乱序写、截断和稀疏区间。

验证：`CGO_ENABLED=0 GOWORK=off go test ./export/fuse ./fs/option ./fs/core ./cmd`；fs/option 通过实际 Node/Handle 检查共同选项与同步，不宣称该测试经过内核挂载。挂载验证使用隔离目录，覆盖 fsync、重挂读回、元数据操作和卸载清理，不干扰已有挂载。

- 数据库支持的动态节点用 NewInode，Lookup 由 go-fuse bridge 登记；不使用永久 inode 抵消内核 FORGET。稳定编号与内存节点生命周期是两回事，覆盖 Lookup→Forget→Lookup。
