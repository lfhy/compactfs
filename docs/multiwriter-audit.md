# CompactFS Multi-Writer 源码审查

审查基线 `51f9b7ef53760b3cb5331f4181d4174a4cdd8df9`。已有分布式存储路径，应补足确认与并发边界，而不是另建一套 inode、后端或导出 API。

| 层 | 当前实现及限制 |
| --- | --- |
| Inode / 目录 / 映射 | [meta.Namespace](../fs/meta/store.go) 提供 inode、dentry、分离 chunk 条目和有界分页；本地引擎 bbolt、Pebble、native（另有 log/memory）。Create、Rename、Unlink、属性、size/mapping 由同一权威命名空间事务排序；现存打开引用和 orphan 见 [core/orphan.go](../fs/core/orphan.go)。独立本地进程不应共享同一个活动数据库。 |
| 共识与恢复 | [Meta 组装](../cmd/server/meta_raft.go) 将 namespace 和 placement 批次注册在同一 [authority](../fs/cluster/authority/weighted_authority.go)，[replica](../fs/replica/engine.go) 实施读屏障和确定性应用。现有 [加权 Raft](weighted-raft.md) 持久化 term、vote、索引和 WAL，确认需加权多数及本地 Apply。全量 WAL 支持空盘重建；审查基线固定成员、无在线成员变更，也无 Raft snapshot/log compaction。后续已加入 snapshot/InstallSnapshot 与默认关闭的 admin-only [safe WAL prefix compaction](distributed-operations.md#显式-raft-wal-前缀回收)，但没有自动压缩或在线成员变更。独立的 [eventual](distributed-consistency.md) 有单 Home/outbox 及同代快照，不能当作严格组自动接管。 |
| 写入/并行 | [files/direct.go](../fs/cluster/files/direct.go) 在 Meta 发目标 inode、handle/session、时间和版本绑定的计划；[客户端](../fs/cluster/files/direct_client.go) 独立读取旧窗口、编码、上传，成功窗口以 [CommitExternal](../fs/core/external.go) 的 inode CAS 执行。不同文件的数据传输可并行；同 inode 只允许一个全文件计划，且请求控制面的服务器锁覆盖部分存储 I/O。重叠位置按计划获准和提交顺序决定；禁止把多窗口普通 WriteAt 当成一个原子事务。Afero 的共享句柄锁不能保护其他进程，远端 O_APPEND 的 Stat 与 WriteAt 仍是两步。 |
| fencing 和重试 | session/handle 不匹配、到期的上传计划在接收时失败；新 Meta 不继承旧内存计划。Raft term/多数派在提交处约束旧 Leader，旧 Writer 已传的不变数据不等于取得文件引用。没有持久的逐 Writer Epoch、Renew/Revoke API 或跨失联的通用幂等请求键。 |
| Chunk/去重 | [chunk.Store](../fs/chunk/store.go) 内容寻址、不变发布、raw/压缩选择和逐引用解码；[placement](../fs/cluster/placement/transaction.go) 在 namespace 内按 raw hash 选择规范实体，收到 RF3 签名持久收据后才能发布引用。映射、历史/备份根与回收保护共同决定可达性，不能把目录 Nlink 当 chunk 引用计数；严格 Raft 禁止在线物理 GC，孤儿不能假定及时回收。 |
| RAID / EC | [backend.Array](../fs/backend/array.go) 对压缩对象编码，RAID0/1/5/6/10/50/60/EC。更新为新 representation，不对共享 parity 原地做 partial stripe 更新。Put/PutImmutable/Delete/Repair 现在在选定组的主成员条件创建短生命周期 per-object lock，再读取、写分片、发布/复制记录或删除；另一个进程的并发可变修改返回 `ErrArrayBusy`，不再可能由 Repair 覆盖 Delete 的 tombstone 或把 partial recovery 当完整去重命中。同实例不同对象仍并行，同 key 不可变竞争在同进程等待后沿用 `ErrExists`。锁对象位于既有 `parts/<layout>/` 命名空间，不进逻辑 List、不改 superblock/CPFSAO01/卷格式；崩溃或释放失败会留下 fail-closed 锁，须确认无 writer 后离线清理。旧二进制不识别该锁，不能与新版并发修改；Afero 叶仍只有实例级不可变保证。新对象要求选定成员全部确认，已知引用可容错降级读。当前 Meta/Data 组装使用 RF3 placement，不能将其宣称为跨节点 RAID/EC。 |
| Cache / Sync | [core](../fs/core/staging.go) 区分 raw staging 的本地恢复与后台上传后映射持久化；旧脏引用在下一阶段确认前保留。严格远端 metadata 走权威读取，FUSE 强制 direct I/O 且默认 attr/dentry TTL 为零；显式 [MetadataCache](../fs/cluster/files/metadata_cache.go) 根据失效游标与代数做有限陈旧读取。干净 chunk 按内容寻址，命名空间读取仍需版本或屏障。 |
| API 与格式 | [core.Access/DataFile](../fs/core/access.go) 由 Native、Afero、FUSE、NBD 复用；NBD 暴露定偏移块写，不能从多进程块服务推导上层普通 ext4/XFS 能共享读写挂载。没有跨客户端 POSIX advisory 锁实现。[format](../fs/format) 固定卷版本、chunk 边界和 codec，历史 [DataVolume](data-volume.md) 已有明确的旧格式拒绝点；本阶段不改磁盘格式。 |

常规同步：本地 accepted 可以仍在内存；本地 durable 需 recoverable sync 且依赖原缓存；backend durable 需要对象和持久 metadata 的确认；配置了阵列的受保护确认还要求选定分片与记录全部持久。严格集群写窗口的确认顺序是 RF3 后 Meta quorum 并应用。超时、断线不能保证本次操作没有提交。全量备份、用于应用读视图的 snapshot 和 Raft snapshot 是三种不同能力。

共识选型核对（2026-11-21）：[HashiCorp Raft](https://github.com/hashicorp/raft) 的 [MPL-2.0](https://github.com/hashicorp/raft/blob/main/LICENSE)、已发布 v1.8.0，提供 FSM/LogStore/StableStore/SnapshotStore 接口，有独立 Pure Go bbolt 后端；[etcd Raft](https://github.com/etcd-io/raft) 的 [Apache-2.0](https://github.com/etcd-io/raft/blob/main/LICENSE)、已发布 v3.7.0，由调用方实现 WAL、网络及快照安装，提供 ReadIndex、流水线和批处理。两者未做相同 durability 条件下的实测，不给出性能排名。现有持久投票配置包含加权多数和丢盘 voter 约束，不能静默替换为等权引擎。先沿现有严格模式修补数据路径；新引擎或日志格式须独立提供迁移、回滚、持久化和实测证据。

环境与第一轮真实回归见[验证环境](multiwriter-environment.md)；这次基线不代表需求的全部故障、接口或性能验收。
