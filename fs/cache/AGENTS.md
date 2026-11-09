# cache：三类缓存的职责边界

继承[根约定](../../AGENTS.md)与 [fs 指南](../AGENTS.md)。结构见 [README](README.md)。

## 架构与开发思路

- 父包 `cache.go` 缓存已编码对象，缺失可以从 backend 恢复；reader 子包缓存解码内存，writer 子包持久化 raw。
- 父包不导入 reader/writer，避免子包经 chunk 回到父包形成循环。
- Afero backend 可直接复用父包的有界对象读缓存；保持父包不依赖 backend，实例身份与源对象修改时的失效顺序由 backend 负责。
- 不把三类容量和生命周期混为一套：编码读缓存可淘汰，raw 脏数据在 backend 与元数据确认前不可淘汰。
- 保持重启容量重新计量和缓存键的一致性；错误不能把部分写入登记成可用对象。
- 编码 cache 的自动清理必须避开 `<cache>/writeback` 与其绑定信息，预算分配由 cmd 负责。

验证：`CGO_ENABLED=0 GOWORK=off go test ./fs/cache/... ./fs/chunk ./fs/core`；调整容量策略同步更新[写回说明](../../docs/writeback.md)与 `codemap/`。

- Resize仅淘汰可从backend恢复的编码对象，已经返回的FD保持调用方所有权；raw pin不能在此层处理。
