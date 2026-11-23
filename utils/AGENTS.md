# utils：可复用基础工具

继承[根开发约定](../AGENTS.md)。接口与例子见 [README](README.md)。

## 架构与开发思路

- `pool.go` 提供有界进程内任务池、入队取消、错误传播与排空。
- `durable.go` 提供逐层持久创建目录和目录项同步，被 backend、元数据和 raw 缓存复用。
- `state_lock_*.go` 提供跨进程非阻塞状态所有权锁；Unix 使用标准库 syscall.flock，
  其他平台显式拒绝。成功后调用方拥有锁 FD，须调用可重复的 release；释放不删除锁 inode，
  防止旧等待者与新持有者分别锁不同文件。锁不代替业务路径校验或事务。
- `file_bytes*.go` 提供 FileBytes：不可变文件只读视图，Linux mmap、失败或其他系统复制。core 历史校验与 chunk 编解码复用；调用方先验证大小，成功借用必须 release 一次，inode 在期间不能修改/截断；允许关闭 FD/移除名字。
- 父包 `utils` 只依赖标准库，不引用 fs、codec、CLI、协议或外部库；业务状态仍放在负责它的层。
- 独立子包 [raft](raft/AGENTS.md) 拥有通用固定成员加权共识、WAL 和离线初始化，可依赖 bbolt/xxh3 和父包持久化工具；不得导入 fs、codec 或 cmd，父包不导入该子包。
- 独立子包 [raftstore](raftstore/AGENTS.md) 只提供 HashiCorp Raft 的纯 Go bbolt `LogStore`/`StableStore`；它是可验证持久化原语，不是已接入的生产引擎，不能替换或读取 weighted journal。父包不导入该子包。
- 独立子包 [hashicorpraft](hashicorpraft/AGENTS.md) 提供版本化 HashiCorp Raft 静态成员引擎适配器，复用 `raftstore`，带持久身份、snapshot envelope 和真实多进程故障测试；当前未接入 Authority/Meta，不能读取或迁移 weighted journal。`EnsureIdentity` 与 Authority 根目录双向 fail closed，任何一端已有 marker/database 时另一端都不能接管。父包不导入该子包。
- 任务首次失败会取消上下文，但已入队任务仍需执行并清理所有权，不能直接丢弃队列造成泄漏。
- 持久化工具优化不能把 SyncDir 简化为仅 Mkdir/rename；错误要向上返回。
- 新工具只有存在真实跨层复用时才加入，不为单一调用点创建抽象。

验证：`CGO_ENABLED=0 GOWORK=off go test ./utils/... ./fs/... ./cmd/...`；任务池变化检查并发和取消，目录工具变化覆盖使用方的恢复/导入测试。
锁变化须跑真实子进程互斥与 `CGO_ENABLED=1 GOWORK=off go test -race ./utils`。
