# utils：可复用基础工具

继承[根开发约定](../AGENTS.md)。接口与例子见 [README](README.md)。

## 架构与开发思路

- `pool.go` 提供有界进程内任务池、入队取消、错误传播与排空。
- `durable.go` 提供逐层持久创建目录和目录项同步，被 backend、元数据和 raw 缓存复用。
- `file_bytes*.go` 提供 FileBytes：不可变文件只读视图，Linux mmap、失败或其他系统复制。core 历史校验与 chunk 编解码复用；调用方先验证大小，成功借用必须 release 一次，inode 在期间不能修改/截断；允许关闭 FD/移除名字。
- 父包 `utils` 只依赖标准库，不引用 fs、codec、CLI、协议或外部库；业务状态仍放在负责它的层。
- 独立子包 [raft](raft/AGENTS.md) 拥有通用固定成员加权共识、WAL 和离线初始化，可依赖 bbolt/xxh3 和父包持久化工具；不得导入 fs、codec 或 cmd，父包不导入该子包。
- 任务首次失败会取消上下文，但已入队任务仍需执行并清理所有权，不能直接丢弃队列造成泄漏。
- 持久化工具优化不能把 SyncDir 简化为仅 Mkdir/rename；错误要向上返回。
- 新工具只有存在真实跨层复用时才加入，不为单一调用点创建抽象。

验证：`CGO_ENABLED=0 GOWORK=off go test ./utils/... ./fs/... ./cmd`；任务池变化检查并发和取消，目录工具变化覆盖使用方的恢复/导入测试。
