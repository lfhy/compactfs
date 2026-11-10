# placement：三副本对象索引

继承[集群层约定](../AGENTS.md)、[存储层约定](../../AGENTS.md)和[根约定](../../../AGENTS.md)。

- 作为 backend.Backend 适配器，复用 data，不修改现有 chunk 编码；存入的 payload 是 opaque raw 表示。
- 本地 bbolt 索引属于唯一 Meta writer。外部进程锁、主从复制和 fencing 由组装层承担；本包不声称提供跨 Meta 共识。
- weighted rendezvous选择三个不同且Healthy、非Draining的NodeID，先分散Region再按加权排名补齐RF3；空Region属于同一未知区域。显式Weight优先，否则按稳定总容量加权；FreeBytes仅准入。读取可优先同区有效副本，但不能修改持久记录或将新盘incarnation当成原副本。所有receipt验签且持久后才通过共识提交索引。
- 索引记录 NodeID 和 storage incarnation；读取重新解析当前入口并校验 incarnation，按副本故障回退，每次完整验证。
- Put 可更新索引到新实体，PutImmutable 不覆盖既有索引。Delete 只删除索引，不删除实体。元数据枚举设置上限，超限显式失败。
- 输入归调用方，返回前消费且不关闭；Get 返回已校验内存 reader，调用方拥有。并发及对象长度有界；Close 前调用方停止新操作。
- 一个副本失败时取消兄弟上传属于内部清理；调用方 context 有效时不得把这些 context.Canceled 混入返回值，否则上层可能映射 EINTR 并无限重试 fsync。先记录首个真实失败，回收全部请求，再区分调用方取消与副本失败。

验证：`CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/placement ./fs/cluster/data`，并运行相同包 race。使用真实 Local Data、HTTP 与 bbolt，覆盖三副本提交、重启、故障回退、不足副本、上传失败不发布和取消。

- Prepare/Publish 分离 RF3 规划与持久回执发布，后者由调用方先验签，再核对精确 descriptor/upload/attempt 和三个不同身份。SetCommitter 在共享 Authority gate 中提交确定 mutation；域 marker 与修改同事务持久化，全局 seq 允许其他域和 abort 占位。

- Snapshot/CheckSnapshot 导出和校验有界原生索引镜像；只有持共同 Authority barrier 时才可与 namespace/authority 配对为协调检查点。恢复核对域水位与副本持久身份。
- Scope(namespaceID) 返回借用同一个 rootState 的 view；数据库、对象槽、key lock、committer 和 placement authority 水位只保留一份，不能复制含锁 Store 或为每个 scope 新增 authority 域。view Close 不关闭 root，调用方须先停止所有 view 后再关闭 root。
- 默认空 scope 保留旧逻辑键与 descriptor v1；其他 scope 使用无法被普通 backend key 伪造的 NUL 前缀物理键与 descriptor v2。StorageIdentity 追加 scope；Put 自动创建绑定描述，Prepare/Publish 要求计划描述匹配当前 view。Get/Lookup/Stat/List/Delete 只访问本 scope，List 返回逻辑键。
- WalkRecords、Snapshot 和 WalkSnapshotRecords 是全 namespace 维护接口，返回物理键；备份用 ScopedKey/UnscopeKey 与 descriptor.NamespaceID 核对引用。Apply 在同一事务核对物理键/描述 scope，拒绝后不得推进 domain marker。服务端 ACL 由调用方实施，Scope 只提供持久存储隔离。
- Repair/Rebalance/RunMaintenance 由 root Store 扫描有界全 namespace 页面，共用一个 maintenance 槽与原 key lock/authority domain。每个旧副本实际 GET 并完整验表示；按持久 incarnation 匹配入口，新盘必须重新 PUT。新副本 receipt 必须额外验签，随后在 authority prepare 内 CAS 旧记录、重验当前成员，再提交 RF3 替换；取消、签名失败或 CAS 竞争只留下 orphan，不删除旧实体。Draining 保持可读；满盘上已有的有效副本不因 FreeBytes 变化而迁出。
- GC 必须由调用方 Freeze 覆盖根捕获、索引 CAS 与全部网络 inventory/delete，阻止 Prepare/Publish、metadata 和保留根发布。Roots 包含所有空间当前/历史及持久备份根，Validate 比较同一 authority/catalog generation；单独在网络外检查序号不构成安全门禁。先 CAS 清理非根索引、重捕获自身提交后的 generation，再按 Data mark epoch/最小年龄/保护租约删除精确实体。只给 descriptor 的根保守保留其全部物理副本，包含旧备份可能指向的旧 placement。
- GCOptions.PlacementCursor/NodeID/Cursor 从 GCReport.NextPlacement/NextNode/NextCursor 续扫，避免大卷前段活对象导致后段饥饿；每轮受对象数、字节数和时间限制。Repair/Rebalance 分别用 MaintenanceReport.Next。调用方取消并 join 后台维护后才可 Close Store/Client。
- Prepare 有有界内存保护集和 Expires；PrepareTTL 默认十分钟，必须覆盖调用方最长发布租约。Publish 拒绝过期计划；GC 保留尚有效的未 Publish descriptor。重启后旧会话不允许重新发布，Data 自身持久保护租约仍覆盖在途上传。
- snapshot_namespace.go提供不可变/离线索引的单scope筛选镜像，保留原namespace物理键、descriptor与全局format/applied水位，用约8MiB记录批次复制并0600 NOREPLACE发布。NamespaceReplacementMutations输出正常indexMutation删除/写入记录，按总字节有界且不改输入/其他scope；只在新代数未发布目录的离线restore WAL中应用，不能用来修改活动Meta索引。
- SnapshotPruneMutations 只读不可变镜像，以真实原始record字节生成确定 CAS-delete；offline restore必须把它们追加到新authority WAL，不能仅改native索引，否则空standby会从旧prefix复活孤儿。NamespaceReferencedReplacementMutations在目标scope只恢复真正被引用的selected记录，其他scope的当前record字节不变；旧NamespaceReplacementMutations继续提供全selected接口。两者记录/总payload有界、未知keep root拒绝、计划失败不修改输入。

- 单空间导出/恢复的 opaque ID 校验直接使用 fs/namespace；持久 scoped key、placement Record 与复制边界保持本包负责。
