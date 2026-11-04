# pebble：有界内存元数据原型

继承[根约定](../../../AGENTS.md)、[fs](../../AGENTS.md)和 [meta](../AGENTS.md)。

## 架构与开发思路

- 独立实验性 inode/dentry Store，不是当前 CLI 默认 Namespace，也不承载 chunk manifest 或备份恢复。
- Pebble 是唯一权威状态，不在启动时扫描全库，不维护全量 inode/dentry map，不添加无证据的 L1。
- I|inode 保存定长二进制 Attr，D|parent|name 保存 inode/type；目录 Parent 只用于环检查，普通文件不把名字存在 inode 中，因此硬链接共享 inode。
- WriteBatch 只有原子提交，没有事务隔离；修改必须串行完成检查及 indexed batch 提交，多键读取使用 Snapshot。
- 默认每个修改 Sync WAL；NoSync 必须显式选择，并通过 Sync 建立恢复承诺。不能拿同步创建与现有异步队列返回混为同一基准。
- Get/迭代的值在 closer/iterator/snapshot 关闭前解码，返回名称必须拥有独立内存；目录页是短快照，不长期 pin SST。
- Close 排除所有进行中操作；只缓存 block，不把 CacheBytes 描述为进程 RSS 上限，MemTable、文件索引及运行时另计。
- 实验接入三种导出前必须补齐 chunk CAS、quota、volume format、backup/rebuild 和 fsync 语义；不能仅替换 cmd 引擎而保留 Load 全量 map 后声称已完成低内存迁移。

验证：`CGO_ENABLED=0 GOWORK=off go test ./fs/meta/pebble`，并跑 race、独立子进程 SIGKILL/WAL 恢复与百万文件 NVMe 基准。记录热/冷 block cache、宿主页缓存和内存统计，结果同步 docs 与 codemap。
