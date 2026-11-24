# quota：额度限制与用量分析

继承[根约定](../../AGENTS.md)与 [fs 指南](../AGENTS.md)。

## 架构与开发思路

- `state.go` 提供并发安全的逻辑容量状态，供 core 实时检查；`usage.go` 分析命名空间、对象和缓存用量。
- 不导入 core，避免配额实现与文件引擎互相依赖；错误由 core 映射为协议所需状态。
- 额度按逻辑文件大小计算，不能用压缩后字节替代；稀疏扩展、截断、删除和恢复都要调整一致。
- 压缩比、去重后用量、缓存逻辑字节和物理盘占用分别定义；硬链接共享数据不能简单叠加成物理使用量。
- 分析优先基于已保存的引用与真实对象，正确处理 staged/raw 表示，展示命令和配置留在 cmd。

- CDC 顶层需用 chunk.LeafRefs 展开后按叶子 hash 去重计量；不把窗口 hash 当作 backend 对象，不把同一叶子的多次引用重复计入 UniqueStoredBytes。

验证：`CGO_ENABLED=0 GOWORK=off go test ./fs/quota ./fs/core ./cmd/...`；统计口径变化同步 README、quota 输出说明和 `codemap/`。

- SetLimit原子改变逻辑额度，不重置用量；低于现有用量时允许读取、缩小与删除，禁止继续增长。
- `BeginCreate` 在 create 可见前预占完整初始 size 并记录 pending marker；`AbortCreate` 只释放该 reservation，`CommitCreate` 只移除 marker，已提交用量不重复增加。`Reconcile` 必须保留尚未提交的 pending reservation，且在 core 侧与 admission/publication 由 `quotaSync` 门禁串行，不能把已发布但尚未提交 marker 的 inode 二次计费。该 create 修复不关闭普通 `Grow` 与陈旧 `Reconcile` 之间既有并发窗口。
