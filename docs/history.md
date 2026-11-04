# 文件历史版本

历史版本复用 compactfs 的不可变 chunk：记录文件的属性、原路径及完整 chunk 引用，数据对象继续按内容去重。设计参考了 ContextFS 的不可变对象、checkpoint 和回滚时隔离旧句柄的思路；不引入其 C++ 实现、分支进程或整棵目录树复制。

## 元数据与持久化

`fs/meta/history.go` 提供 `RecordHistory`、`HistoryVersion`、`ListHistory`、`PruneHistory`、`WalkHistory`。记录和 inode/路径索引使用现有 bbolt/Pebble 引擎，独立二进制格式带 SHA-256 校验；追加、索引和保留策略在同一事务完成，再显式同步。历史只接受 backend 引用，拒绝本地 staged 引用。元数据层调用方必须在修改前完成旧内容上传，记录失败时停止修改。

`HistoryVersion` 表示操作前的状态，包含 operation、label、原始绝对路径、时间和写入范围；一次失败的修改也可能留下其操作前版本。`Namespace.RestoreEntry` 将完整版本原子发布为新 inode，防止旧 inode 的句柄直接覆盖恢复对象。替换目标需要调用方事先停止相关导出并处理配额、缓存及目标历史；不能将此低层接口直接当成在线 FUSE 回滚。

默认保留每 inode 64 个版本、7 天、全卷 256 MiB 的序列化记录。记录容量不包括索引/数据库页开销，也不限制旧 chunk 实际占用。追加时清理涉及 inode 的超额版本，并执行全局时间/记录容量清理；显式 prune 执行全局时间/容量清理。容量无法保存本次操作的完整版本时拒绝操作，不静默跳过历史。清理记录不删除共享 backend 对象；引用计数式 backend GC 尚未实现。

历史记录不进入 Namespace 的全量 RAM 索引。列表支持 inode 或历史路径索引及游标分页，删除后仍能按原路径查询。元数据 export/import/migrate、backup/rebuild 保留历史 bucket；备份检查和恢复依赖检查包含仅被历史引用的对象，丢失这些对象会拒绝恢复。备份的保留周期和文件历史的保留周期彼此独立。

验证：`CGO_ENABLED=0 GOWORK=off go test ./fs/meta`，覆盖两种生产引擎、保留/容量事务回滚、删除后迁移备份恢复、损坏校验及新 inode 原子恢复。
