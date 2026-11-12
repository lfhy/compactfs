# format：卷格式契约

继承[根约定](../../AGENTS.md)与 [fs 指南](../AGENTS.md)。

## 架构与开发思路

- `format.go` 只描述持久卷的结构身份，不持有运行时配置、缓存或 codec 实例。
- `Volume` 固定格式版本、codec 注册表版本、raw chunk 边界和内容哈希；实际压缩格式由每个 chunk 引用记录。
- 已发布版本只做兼容扩展；未知版本、未知 feature bit、未知哈希或 codec ID 必须拒绝，不能回退到当前默认算法。
- 新字段先评估旧读者行为，再增加 feature bit 与解析测试；不要在未升版本时改变已有字节语义。
- 记录使用明确字节序和长度边界，不引入 JSON 或依赖反射的序列化。

- 当前卷/codec registry v2 固定 raw 窗口、chunking ID 与 CDC min/avg/max；metadata schema v7 包含内联 manifest 和持久目录索引。旧版当前不兼容，未知模式/范围显式拒绝。
- socket/FIFO 以 fs/meta.Kind 的新值保存路径属性，不改变本包卷/codec 字段布局；节点类型及零数据校验归 meta。同步维护 docs/format.md，不能将保留路径描述为恢复内核 IPC 状态。
- 硬链接复用 schema v7 的多对一 dentry 索引，Nlink 由完整名字表派生，不新增 inode 字段或卷标记；旧 schema 卷显式拒绝，不自动迁移。不能从 canonical Parent/Name 丢弃别名后重写快照。

验证：`CGO_ENABLED=0 GOWORK=off go test ./fs/format`，并检查格式文档、挂载校验和 codec 注册表同步。

- 当前 metadata schema v7 增加持久 parent/name 目录索引；卷格式/codec registry 仍为 v2。开发阶段旧 metadata schema 显式拒绝，不增加迁移或双读逻辑。

- metadata schema v7 独立保存 atime/mtime/ctime，使用 presence、有符号 Unix 秒和纳秒；卷/codec registry 仍为 v2。元数据编码变化提升 metadata schema，不能直接在旧卷写新记录。

- metadata schema v7 在三时间及name后追加内联symlink target，KindSymlink=5，history CPFSHV06、replication batch v5；volume/codec registry仍v2。target是原始字节，不得借JSON字符串中转破坏非法UTF8；旧schema4显式拒绝。

- metadata schema v7 在target后、chunk count前保存rdev uvarint（Linux编码uint32），kind6/7分别为字符/块设备；history CPFSHV06、replication batch5、files协议9/10。卷/codec版本不变，非device的rdev=0，旧schema5明确拒绝。

- schema7新增独立xattrs bucket；实时inode记录不内联属性，完整Entry/history二进制在chunk refs后编码按原始name排序的属性。history06/batch5/files9/10同步拒绝旧版本，volume/codec仍v2；不能据此自动读取或升级schema6卷。
