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
- `BeginCreate` 在 create 可见前预占完整初始 size 并记录 pending marker；`AbortCreate` 只释放该 reservation，`CommitCreate` 只移除 marker，已提交用量不重复增加。`Reconcile` 必须保留尚未提交的 pending reservation，且在 core 侧与 admission/publication 由 `quotaSync` 门禁串行，不能把已发布但尚未提交 marker 的 inode 二次计费。

- 普通 `Grow` 在命名空间提交之前记账，所以 namespace snapshot 可能落后于已接受的 size。`State.epoch` 在每次记账变更（含 `CommitCreate`）时前进；core 的 `reconcileQuota` 先取 epoch 再取 snapshot，并用 `ReconcileIfUnchanged` 发布，只有在扫描期间没有任何记账变更时才接受。`reconcileLocked` 对同一 inode 取 `max(snapshot, current)`：落后 snapshot 不能把已接受的增长改小，宁可暂时多计；下一次提交后的 reconcile 会收敛。`Reconcile`（无条件）只给已排除并发变更的调用方/测试用。修改这里必须同时保留 pending create、删除/截断的下降路径和 `quotaSync` 门禁，并跑 `go test -race ./fs/quota ./fs/core`。
