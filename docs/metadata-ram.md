# 挂载进程内的 RAM 目录索引

本地 FUSE 与 core 位于同一进程，Namespace 已持有 inode 属性和名字哈希表。目录枚举现在也直接读取该进程的有序 RAM 索引，持久引擎负责事务记录、同步与启动恢复；分页不再等待引擎队列、Barrier 或数据库 Range。

每个目录有一棵以原始名字字节排序的 AVL，节点保存名字、inode 和不可变 Kind。增删为 O(log N)，按独占名字游标取页为 O(log N + 页大小)。完整属性分页在一个短 RAM 读锁内取得名字、当前 inode 属性和 ChangeCursor，不复制 chunk manifest 或 xattr。只需名字时，`ReadDirNames` 返回紧凑 DirectoryItem，避免逐项查询/复制完整属性。每次非空页只分配有界的结果切片，空页不分配整页空间；不会把全部目录复制到每个打开句柄。

所有拓扑成功发布都经过相同的 add/remove dentry hook，同时更新名字哈希、链接关系和有序树。引擎拒绝、取消或修改尚未接受时，读者继续看完整旧状态；接受后与 Lookup 同时看到新状态。Open/Load 从经校验的持久快照重建索引；失败或取消不替换现有 RAM。目录修改和持久 dentry 仍在原事务中完成，schema 未变化。

这是一份随 Namespace 生命周期存在的索引，不是每目录句柄的快照。各页独立一致，分页之间允许并发修改；在游标之前插入的名字需要 rewind 才能看到。名字字符串借用 Namespace 已拥有的不可变 dentry 字符串，节点和子树仅在 Namespace 的 mu 保护下访问；删除后不再引用的节点由 Go 回收。

RAM 可见性与持久确认不同：普通异步修改仍按原规则接受，文件 fsync、SyncMetadata、备份和关闭继续排空并同步引擎。读取不再顺带排空队列，不会因此提升已接受数据的持久性。集群权威 Gate/复制提交仍由接入层负责，RAM 分页本身不构成 quorum 读取。

代价是每个活跃 dentry 额外保留一个有序节点；Namespace 当前仍全量加载元数据，没有字节级淘汰。引擎自己的 KV 索引与该 RAM 索引职责不同，不能把取消目录数据库查询描述为整个进程内存下降。

core 的可选 `DirectoryNamesProvider` 将紧凑页提供给本地 FUSE；未实现该接口的远端 Access 继续用 ReadDirectory。FUSE 默认保持目录携带属性；显式 `--readdirplus-auto` / `fuse.readdirplus_auto = true`（SDK `Options.ReadDirPlusAuto`）才启用 READDIRPLUS_AUTO，让内核按需求选择 PLUS。纯名字扫描可减少属性和适配器开销，但随后逐项取属性可能增加往返；应按实际负载选择。显式禁用 PLUS 时保留调用者设置。普通 READDIR 使用紧凑名字页；READDIRPLUS 使用同一游标的完整 `ReadDirectory` 属性页，桥接层直接填充属性并创建或复用 child，避免为每个条目再做 Lookup。属性页带有读取时的元数据版本戳；若页面与拓扑修改重叠，只撤销属性租约，不跳过 lookup 引用登记。远端无可选接口时继续使用属性页；切换格式以最后已消费名字续读，失败不推进游标，Seekdir/Releasedir 同时处理两种表示。每个目录句柄只持一页，释放时清除。

Lookup 每次仍取得当前属性。已有子适配器的稳定 inode/type 相同则复用，新的名字替换或类型不同重新构造；lookup 引用登记与 FORGET 仍由 go-fuse 管理，不将适配器变成永久缓存。

实现入口是 [directory_index.go](../fs/meta/directory_index.go)、[directory.go](../fs/meta/directory.go)、[core 可选接口](../fs/core/directory.go)和 [FUSE 句柄](../export/fuse/directory.go)。测试覆盖原始字节名、全部Kind、删除游标与前后插入、别名/跨类型交换/替换、Load 重建与失败、完整旧/新状态、实际队列反压读进展，以及格式切换/失败重试/Lookup复用与FORGET；`BenchmarkDirectoryRAMPage` 的 Names/Full 配对仅测 RAM API，不能当成 FUSE 吞吐。

连续 READDIRPLUS 页可通过 `DirectoryPageReuseProvider` 复用当前 FUSE 目录句柄的有界 `[]meta.Entry` backing；下一页前当前元数据和 wire 名字已经复制，复用只降低分配，不改变页可见性、游标或 lookup/FORGET 生命周期。Afero、远端 Access 和普通 `ReadDirectory` 不借用该 buffer；见[目录属性页复用验证](metadata-directory-page-reuse-validation-20261115.md)。

2026-11-12 的挂载进程元数据缓存、RAM目录、默认PLUS与显式AUTO对照及验证范围见[集成实测](metadata-cache-validation-20261112.md)和[摘要JSON](metadata-cache-validation-20261112.json)。旧报告保留原版本与结果。
