# format：卷格式契约

继承[根约定](../../AGENTS.md)与 [fs 指南](../AGENTS.md)。

## 架构与开发思路

- `format.go` 只描述持久卷的结构身份，不持有运行时配置、缓存或 codec 实例。
- `Volume` 固定 raw chunk 边界、chunking ID、CDC min/avg/max、内容哈希及 codec 注册表；实际编码逐 chunk 保存。
- 当前卷字节布局仍为 v2，codec registry 为 v3，metadata schema 为 v8；未知版本、未知 feature bit、未知哈希或 codec ID 显式拒绝，不按当前默认值猜测，不增加旧卷迁移或双读。
- 记录使用明确字节序和长度边界，不引入 JSON 或反射。新字段先评估旧读者行为，结构编码变化必须同步版本、解析测试与 docs/format.md。
- registry v3 将 CDC 引用固定为 compactfs-cdc-v2/CFSCDC02，叶子附带可选 DataVolumeID/EncodedHash。schema8 的普通引用和 history CPFSHV07、replication batch6 同步保存定位字段；父CDC、staged与空洞不得带定位。
- schema8 的 inode/dentry、多链接、独立 atime/mtime/ctime、内联symlink、rdev及独立xattrs bucket沿原语义；只有引用编码新增定位，不能因版本变化丢失别名、历史、orphan或非UTF8属性。
- socket/FIFO只保存路径属性，不恢复内核IPC状态；设备节点保存rdev，不访问宿主设备。节点类型与零数据校验归meta。
- 已发布字节格式不原地改义；不在旧metadata库写新引用，不把文件系统VolumeID与逻辑DataVolumeID混用。

验证：`CGO_ENABLED=0 GOWORK=off go test ./fs/format ./fs/chunk ./fs/meta`；核对golden字节、旧registry/schema/history/batch拒绝及三引擎定位引用重开，格式文档由同一步变更同步。
