# meta：命名空间与事务引擎

继承[根约定](../../AGENTS.md)与 [fs 指南](../AGENTS.md)，包名统一为 `meta`。

## 架构与开发思路

- `engine.go` 定义 `Engine`、`ReadTx`、`Tx` 及可选同步/压缩接口；`memory.go` 提供内存实现。
- `log.go` 用校验过的二进制 batch 追加日志并维护内存索引；`store.go` 管理 inode、目录及分块引用。
- `format.go` 持久化并核对卷格式标记；已有 chunk 但缺少标记时拒绝猜 chunk 大小，空卷由 core 首次打开时初始化并同步。
- `punch.go` 实现打洞相关元数据修改，不能把大文件的每次局部写退化为整份 manifest 重写。
- 事务成功后才发布内存视图；重放、尾部损坏处理、compact 和目录持久化必须保持事务原子性。
- 后台提交使用预期引用比较后替换，避免旧任务覆盖新写入；增删 chunk 与 inode 状态同一事务提交。
- `RenameReplace` 在同一事务移动源并删除目标，返回被替换引用供 core 退休；普通 Rename 保留目标存在时报错，两个入口都禁止目录环。
- 引擎是扩展点；当前命令默认打开本地日志，不把尚未接入的远程元数据引擎描述为已实现能力。
- 不改成 JSON 快照存储；新引擎先满足事务契约，再由 cmd 选择，日志格式变化明确记录。

验证：`CGO_ENABLED=0 GOWORK=off go test ./fs/meta ./fs/core ./fs/quota ./export/blk`；关注不完整 batch、崩溃恢复、并发 Modify/ReplaceChunk、compact 与大文件局部更新。
