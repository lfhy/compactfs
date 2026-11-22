# placement：三副本对象索引

继承[集群层约定](../AGENTS.md)、[存储层约定](../../AGENTS.md)和[根约定](../../../AGENTS.md)。

- 作为 backend.Backend 适配器，复用 data。通用 Put 的 payload 是 opaque raw 表示；chunk.RepresentationPutter 的 PutChunk 接受调用方确定的原文 hash/长度、codec 与编码长度，按实际编码字节生成精确 descriptor，不猜测压缩格式。ResolveChunkReference 返回 canonical codec、DataVolumeID 与 EncodedHash，供普通 core/chunk 写入和并发去重回读。
- 本地 bbolt 索引属于唯一 Meta writer。外部进程锁、主从复制和 fencing 由组装层承担；本包不声称提供跨 Meta 共识。
- weighted rendezvous选择三个不同且Healthy、非Draining的NodeID，先分散Region再按加权排名补齐RF3；空Region属于同一未知区域。显式Weight优先，否则按稳定总容量加权；FreeBytes仅准入。读取可优先同区有效副本，但不能修改持久记录或将新盘incarnation当成原副本。所有receipt验签且持久后才通过共识提交索引。
- 索引记录 NodeID 和 storage incarnation；读取重新解析当前入口并校验 incarnation，按副本故障回退，每次完整验证。
- Put 可更新索引到新实体，PutImmutable 不覆盖既有索引。Delete 只删除索引，不删除实体。元数据枚举设置上限，超限显式失败。
- 输入归调用方，返回前消费且不关闭；Get 返回已校验内存 reader，调用方拥有。并发及对象长度有界；Close 前调用方停止新操作。
- 一个副本失败时取消兄弟上传属于内部清理；调用方 context 有效时不得把这些 context.Canceled 混入返回值，否则上层可能映射 EINTR 并无限重试 fsync。先记录首个真实失败，回收全部请求，再区分调用方取消与副本失败。

验证：`CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/placement ./fs/cluster/data`，并运行相同包 race。使用真实 Local Data、HTTP 与 bbolt，覆盖三副本提交、重启、故障回退、不足副本、上传失败不发布和取消。

- Prepare/Publish 分离 RF3 规划与持久回执发布，后者由调用方先验签，再核对精确 descriptor/upload/attempt 和三个不同身份。SetCommitter 在共享 Authority gate 中提交确定 mutation；域 marker 与修改同事务持久化，全局 seq 允许其他域和 abort 占位。

- Snapshot/CheckSnapshot 导出和校验有界原生索引镜像；只有持共同 Authority barrier 时才可与 namespace/authority 配对为协调检查点。恢复核对域水位与副本持久身份。
- `InstallSnapshot` 只接受 `Snapshot` 产生的 canonical bbolt 镜像流，安装到调用方已准备、非 symlink 且私有可写的父目录树中尚不存在的新 leaf；调用方需在 `Open` 前提供 expect 的 placement 域 applied、持久 `format/storage-identity`（不带 scope 后缀），可选同时给出精确 Bytes/SHA-256 绑定完整流。实现先有界写同目录私有 staging，预检两个 bbolt meta、HWM/page span/freelist/树元素（含 inline bucket 顺序），再执行 `CheckSnapshot` 等 schema、记录、authority marker、身份与卷计数校验；文件 Sync 后用 hard-link NOREPLACE 发布并 Sync 父目录。拒绝缺失父目录、已存在目标、身份或摘要不一致，失败只清理本次 staging；目标已存在固定返回 `os.ErrExist`。返回的 Published/Durable 分离；link 后清理或目录 Sync 失败时目标可能已可见，外层 restore intent 应核对 marker/身份后判定前次是否已发布。reader 阻塞的 Read 与 bbolt `tx.Check` 不能强制中断；reader 必须响应 context。
- `SnapshotParticipant` 绑定 root Store、独立已知的持久 `StorageIdentity` 和显式 SnapshotLimits，供 Authority 注册 `placement` 域。Capture 校验 `SnapshotDomain.Version/Domain/Applied` 与实时 marker 精确一致，并在 applyMu 前后复核；`Store.Snapshot` 先写入私有临时文件，再用 `inspectSnapshot(..., canonicalSize=true)` 执行 MaxBytes/MaxRecords/MaxObjectBytes、schema、记录、卷计数、applied 和 identity 校验后才返回流。Restore 只验证启动侧已用 `InstallSnapshot` 安装并在 Raft 前打开的 Store，绝不原位覆盖或推进 DB：payload 同样有界写入私有临时文件并完成 canonical/limit/applied/identity 校验；相等 cut 再要求当前完整 Snapshot 流的长度/SHA-256 与 payload 精确一致。当前 marker 落后返回 `ErrSnapshotBehind`；marker 超前一律返回 `ErrSnapshotAhead` fail closed，不提供 AdvancedReplay 分支，生产必须从 exact-cut candidate 启动并由外层 Authority tail 推进最终 watermark。`authority-sequence` 缺失表示 0，非空但长度不是 8 时必须由 `Store.AppliedSequence` 明确报错。重复 Restore 幂等且不改 bbolt 字节。`Store.Open` 对已初始化索引不提交 no-op 事务，保留安装镜像的 canonical 字节；Apply 与 participant 的串行门禁使用可取消通道。CPFSAUS1 域镜像是本机持久可信状态，不是 Byzantine 认证；equal-cut 证明安装流与 payload 自洽，而非从 Authority WAL 重建或认证该 payload。
- v2 placement 镜像同时保存 data-volumes-v1 卷表与对象目录。Snapshot/Walk 在同一数据库事务内展开卷副本，禁止使用当前 RAM 路由拼接历史镜像；校验卷 ID、namespace 外键、每卷对象数及编码字节合计。单空间镜像携带该空间的卷表，离线恢复按旧对象删除、卷布局精确 CAS、所选对象重放的顺序重建计数；未选空间对象和卷行保持原始字节。SnapshotPrune CAS 摘要仍取真实对象行，不包含查询时展开的副本字段。
- Scope(namespaceID) 返回借用同一个 rootState 的 view；数据库、对象槽、key lock、committer 和 placement authority 水位只保留一份，不能复制含锁 Store 或为每个 scope 新增 authority 域。view Close 不关闭 root，调用方须先停止所有 view 后再关闭 root。
- 默认空 scope 保留旧逻辑键与 descriptor v1；其他 scope 使用无法被普通 backend key 伪造的 NUL 前缀物理键与 descriptor v2。StorageIdentity 追加 scope；Put 自动创建绑定描述，Prepare/Publish 要求计划描述匹配当前 view。Get/Lookup/Stat/List/Delete 只访问本 scope，List 返回逻辑键。
- WalkRecords、Snapshot 和 WalkSnapshotRecords 是全 namespace 维护接口，返回物理键；备份用 ScopedKey/UnscopeKey 与 descriptor.NamespaceID 核对引用。Apply 在同一事务核对物理键/描述 scope，拒绝后不得推进 domain marker。服务端 ACL 由调用方实施，Scope 只提供持久存储隔离。
- Repair/Rebalance/RunMaintenance 由 root Store 按 DataVolumeID 扫描全 namespace，共用一个 maintenance 槽和 authority domain。预算必须容纳完整卷，否则显式失败；先 GET 完整校验每个旧副本，持久 sealed+递增 epoch 拒绝新 Publish，再逐对象复制并验证新副本 receipt，最后 authority prepare 核对整卷行集合、布局 CAS 和当前成员，以单个卷映射 CAS 发布 RF3。每次只持有一个对象 payload；取消、签名失败或 CAS 竞争保留旧布局与旧实体，卷可以保持 sealed。Draining 保持可读；已有有效副本不因 FreeBytes 变化而迁出。
- GC 必须由调用方 Freeze 覆盖根捕获、索引 CAS 与全部网络 inventory/delete，阻止 Prepare/Publish、metadata 和保留根发布。Roots 包含所有空间当前/历史及持久备份根，Validate 比较同一 authority/catalog generation；单独在网络外检查序号不构成安全门禁。先 CAS 清理非根索引、重捕获自身提交后的 generation，再按 Data mark epoch/最小年龄/保护租约删除精确实体。只给 descriptor 的根保守保留其全部物理副本，包含旧备份可能指向的旧 placement。
- descriptor 根也保留迁移前布局及崩溃重试留下的相同实体副本；metadata 重启并重建同一 DataVolumeID 的 RAM 路由后仍遵守此边界。当前 GC 不保证活内容立即降回 RF3；精确回收额外副本必须另有持久旧布局及未过期读计划保护，不能只按当前卷成员删除。gc_test.go 用真实签名 HTTP 迁移、重启及 inventory/delete 验证历史副本保留到内容根消失。
- GCOptions.PlacementCursor/NodeID/Cursor 从 GCReport.NextPlacement/NextNode/NextCursor 续扫，避免大卷前段活对象导致后段饥饿；每轮受对象数、字节数和时间限制。Repair/Rebalance 分别用 MaintenanceReport.Next。调用方取消并 join 后台维护后才可 Close Store/Client。
- Prepare 有有界内存保护集和 Expires；PrepareTTL 默认十分钟，必须覆盖调用方最长发布租约。Publish 拒绝过期计划；GC 保留尚有效的未 Publish descriptor。重启后旧会话不允许重新发布，Data 自身持久保护租约仍覆盖在途上传。
- snapshot_namespace.go提供不可变/离线索引的单scope筛选镜像，保留原namespace物理键、descriptor与全局format/applied水位，用约8MiB记录批次复制并0600 NOREPLACE发布。NamespaceReplacementMutations输出正常indexMutation删除/写入记录，按总字节有界且不改输入/其他scope；只在新代数未发布目录的离线restore WAL中应用，不能用来修改活动Meta索引。
- SnapshotPruneMutations 只读不可变镜像，以真实原始record字节生成确定 CAS-delete；offline restore必须把它们追加到新authority WAL，不能仅改native索引，否则空standby会从旧prefix复活孤儿。NamespaceReferencedReplacementMutations在目标scope只恢复真正被引用的selected记录，其他scope的当前record字节不变；旧NamespaceReplacementMutations继续提供全selected接口。两者记录/总payload有界、未知keep root拒绝、计划失败不修改输入。

- 单空间导出/恢复的 opaque ID 校验直接使用 fs/namespace；持久 scoped key、placement Record 与复制边界保持本包负责。

- DataVolume 是 namespace 独占的逻辑地址，不改变物理 ObjectID。对象目录只存 DataVolumeID 与精确 descriptor，副本仅持久于卷表；文件引用保存 DataVolumeID+EncodedHash，ResolveReference 仅按卷 ID 查询 RAM，不查对象 bbolt、不快照成员表。RAM 布局在 Apply 原子写入并 Sync 成功后发布；Sync 失败则读写 fail-closed，后续成功 Apply 先落盘并全量重建 RAM，重复 authority sequence 也不能跳过恢复。
- 先按 namespace+rawhash 去重，再按 key 的固定 hash slot 分配当前卷；默认 64 slots、32MiB/64 canonical 对象滚动封卷，容量上限至少容纳一个最大对象。并发相同内容的不同 codec 共用卷/RF3，并按最大候选字节只预留一个对象；首个 canonical Publish 释放全部 sibling 容量预留，descriptor 的 GC TTL 保护不随之解除。卷容量计数只表示当前 canonical 行，删除或替换同事务递减。
- allocation gate 串行容量准入及 Publish，但 reservationMu 只保护有界 RAM，禁止跨 authority、Sync、网络或外部回调；ReleasePrepared/Abort 不等待 allocation gate，服务端关闭或回收会话时可在自己的锁内调用。返回的卷/副本切片归调用方，调用方不得修改 Store 内部 RAM。容量、TTL、并发、跨 namespace、codec 竞争、冷 core gzip/CDC 重开读取与整卷失败回退由 volumes*_test.go 覆盖。
