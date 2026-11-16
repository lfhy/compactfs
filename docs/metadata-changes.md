# Namespace 变更游标

`fs/meta.Namespace` 提供可选的内存 invalidation journal，保存有界记录并提供非阻塞读取与属性快照。files 的认证长轮询和显式客户端缓存已使用此接口，见[网络消费者](metadata-client-cache.md)；内核失效通知尚未实现。

Namespace 默认关闭；Meta 服务组装为每空间开启1024笔。journal 本身没有后台 goroutine、网络发送或订阅者 ACK，写入只在成功发布完整 RAM 状态后向固定容量 ring 追加一笔。普通异步引擎仍确认队列接受，`Sync` 才建立持久边界；复制组仍先经过现有 authority/Raft 确认。journal 不改变这些边界，也不参与持久卷格式、备份或复制日志。

## 接口与边界

```go
cursor, err := ns.EnableChangeJournal(1024)
entry, cursor, err := ns.LookupAttrSnapshot(parent, "name")
page, err := ns.ReadChanges(cursor, 256)
```

`EnableChangeJournal` 接受 1..65536 条容量。同容量重复调用保持历史，改变容量创建新 incarnation。`DisableChangeJournal` 释放 ring，重新开启也创建新 incarnation；启停由组装方统一管理，不按读者计数隐式开启。

`ChangeCursor` 包含随机 incarnation、reset generation 和 publication sequence。不同 Namespace 实例、重启或重新启用的 cursor 不能通用；成功 `Load` 清历史并推进 generation。失败的 Load 不改变 cursor。序号耗尽时也清历史推进 generation。

`GetAttrSnapshot`、`LookupAttrSnapshot` 在同一次 RAM 读锁下返回独立属性值与 cursor，不复制或暴露 chunk manifest；负查询也返回观察到的 cursor。名字查询保留实际 parent/name。`ReadDirPageSnapshot` 从[有序 RAM 索引](metadata-ram.md)在同一短读锁下取得页面与 cursor，不等待 mutation 锁、Barrier 或持久读取；页面之间仍允许目录变化，不能当作跨页固定快照。

这些快照只覆盖 Namespace **已接受并发布**的属性。core 的打开句柄和 staged 状态可以在 Namespace 发布前已经提供新的 size/mtime/ctime；该状态不在本 cursor 内。若要完整事件覆盖，网络消费者还需纳入这些前台 pending 状态的完成、撤销与重连；当前显式客户端缓存用TTL限制这部分陈旧。直接调用 EngineStore 或裸引擎的维护操作也不属于在线 Namespace publication；恢复/替换仍须停止导出和后台任务，再执行 Load。

## 有界记录与 RESET

一笔成功的 create、属性/数据引用修改、link、unlink、rename、exchange、restore 或最终 orphan 回收只产生一个完整 batch。后台 `ReplaceChunk` 的成功 CAS 和 truncate、打洞同样发出 content invalidation。错误、拒绝接受、CAS 不匹配，以及直接返回的空属性修改、空打洞和拓扑 no-op 不产生 batch。成功的数据/属性发布可以保守失效未改变的内容，不为精确比较遍历 manifest。

每个 batch 最多带 4 个去重 inode 和 2 个实际 parent/name。inode invalidation 覆盖全部硬链接别名的属性；两个 dentry invalidation 覆盖 rename/exchange 的源与目标，包括原先不存在的名字。`Removed` 仅表示实际退休；保留的打开 orphan 仍可访问，最后 `ReapOrphan` 后才标记移除。事件不携带文件数据、完整 Entry 或 manifest。

目录 inode 的 `Content` 包含目录页面、派生的子名字/负名字缓存以及虚拟 `.`/`..` 映射。移动目录时，消费者必须同时失效该目录自己的父映射和从它派生的路径；外层源/目标的两个实际 dentry 并不代替这些依赖处理。files 客户端按父目录及结果 inode 记录依赖，不缓存负名字。

每个名字最多保留 255 字节，短名字复制到独立字符串，避免引用一个巨大 backing string。现有 SDK 名称契约保持不变：超过这个事件上限的成功命名操作清 ring 并推进 generation，让读者重新取快照，不在 ring 保留超长名字。记录数量和名字长度均有上限。

`ReadChanges` 的 limit 为 1..4096，立即返回独立副本，按完整 batch 分页。`Head` 为本次读取观察到的边界，`Next` 为已经返回的最后一笔；`Next != Head` 表示尚有可读记录。旧历史被覆盖、incarnation/generation 不同或 cursor 在未来时返回 `Reset=true`，不返回部分历史。关闭时同时返回 `ErrChangeJournalDisabled`。RESET 后需丢弃依赖缓存并重新获取属性/名字快照；返回的 Head 本身不表示缓存已更新。慢读者不会限制写者确认，写者不会等待任何 ACK。

## 一致性与消费者

异步 invalidation 可以延迟或丢失，单凭它不能保证另一个客户端完成写入后的读看到最新值。默认仍使用每次权威 Gate/RPC；显式非零客户端缓存TTL启用有界陈旧模式，无客户端ACK。严格远端 FUSE 内核 TTL 仍为零；显式缓存可发放正属性/目录项租约，DIRECT_IO 及修改/fsync边界保持原状，已发出租约不会被主动收回。

files 层现已处理连接代数、实例和authority epoch、连续cursor、迟到RPC填充及断连RESET；失效在Namespace成功发布处记录，覆盖后台发布，不仅来自files handler。完整core pending事件、服务端活跃集合过滤和FUSE内核通知仍未实现。当前客户端缓存用TTL限制pending未发布状态的陈旧时间，不能将它视为强一致副本。

验证使用 `CGO_ENABLED=0 GOWORK=off go test ./fs/meta` 和相应 race 检查；新测试覆盖两种原生引擎、完整 publication 集合、满 512 队列准入、同步事务失败/取消、RESET/重开、原子 exchange 与快照 cursor、返回副本所有权，以及默认关闭路径零分配。零分配测试是 RAM 接口边界检查，不是端到端性能测量。

最初 journal 实现的验证记录如下，与后续网络消费者验证分开：111 个 journal 叶子 case、定向 race 三次、常规全量 test/vet/build 和七包 race 通过，原始日志及源码摘要见 [验证记录](metadata-changes-validation-20261112.json)。隔离 feature 基线仍含旧版同进程 mmap 测试夹具，额外 opt-in mounted race 被它阻塞后失败，原 FAIL 日志保留；该轮不计通过。主树已有独立夹具修复，集成时须使用新夹具复验。

主树集成使用已修正的独立 mmap 应用进程夹具：全量纯 Go test/vet/build，以及包含完整 opt-in FUSE 的七包 race 均通过。原隔离基线的失败仍保留，主树验证命令和日志摘要另列于 JSON 的 `main_integration`。
