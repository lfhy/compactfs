# backup：协调集群备份与离线恢复

继承[集群层约定](../AGENTS.md)、[存储层约定](../../AGENTS.md)和[根约定](../../../AGENTS.md)。

- metadata 的 Authority 适配通过 fs/replica.NewEngine 组装，批次与持久 watermark 仍由 fs/meta 提供；manifest 名称/ID规则直接使用 fs/namespace。
- Checkpoint 必须由共享文件入口先 backend drain，再持统一 authority barrier 捕获 namespace、placement、authority 三个同 seq 镜像。不能把独立时刻的两库快照包装为协调备份；Capture 不再调用任何会递归取得 authority gate 的操作。
- 上传在屏障释放后进行；三镜像和不可变对象根列表写入有版本、长度、XXH3-128 的 manifest，manifest 最后发布。发现与保留只依赖独立备份 backend 中的 manifest，不依赖在线 placement index。
- Restore 只写全新目录：先验证镜像、namespace/placement 引用及每个 Data 对象，再更新新 incarnation/epoch 并原子发布整目录。恢复后 authority 仍不 Ready；加权 Raft 通过 server raft-init --journal 将完整 commit/abort 历史生成新组，重放 native DB、完成新 quorum 屏障和 Data 门禁 ACK 后才能激活。
- 持久 raw/staging 必须先排空，备份拒绝仍依赖本地 raw 或未消费 history journal 的 namespace。恢复不改源、不覆盖已有目标；损坏、未知版本、未完成上传不能作为可用备份。
- 通过 backend.Backend 复用独立 Local 目录或 S3；镜像用磁盘临时文件与流式 checksum，记录数、对象大小、镜像和 manifest 大小有界。
- 在线入口只接受 admin 控制 RPC；调用方必须先在共享文件服务 quiesce 中排空活动句柄和 backend，再进入统一 authority barrier。备份上传不得占用该屏障。离线恢复的 members 至少覆盖三个不同 Data nodeID/storage incarnation，并逐对象验证一个完整副本；输出配置必须匹配恢复后的新 incarnation/epoch，且不覆盖原配置。

验证：`CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/backup ./fs/cluster/placement ./fs/cluster/authority`；生命周期追加同包 race。真实 Local、双 DB、一致性屏障、失败上传/恢复、损坏/未知格式和源保留须覆盖。

- 多空间继续共享 namespace/placement 两个 WAL 域与三镜像；Header.Namespaces 完整列出 canonical 名称、固定 ID、独立 VolumeID/Format，非空列表使用 manifest v2（默认旧单卷仍 v1）。调用方先按稳定顺序 quiesce 全部文件入口，再进入唯一 authority barrier；捕获与上传分离。
- v2 的 namespace DB catalog 必须与 Header 双向完全相等；逐 scope 检查 format、raw/history 依赖及引用，placement 物理键用 ScopedKey，descriptor NamespaceID 必须与物理键一致。对象根列表包含全部 scope，不能用默认空间同 hash 的引用填补其他空间的缺口。离线恢复保留整份 catalog 和所有空间，校验后一次原子发布，不执行单空间物理回滚。
- manifest v3的Header.Scope只表示一个空间，只有独立逻辑namespace镜像与筛选placement两镜像，不携带可回退其他租户的全局旧WAL；Header.ProtectionID可关联运营保护根。NamespaceSource在现有quiesce+barrier捕获的私有全镜像上筛选，上传前逐引用验证scope；full Restore显式拒绝v3。Prune按cluster/namespace:ID分别保留，默认空间的备份不能挤掉整库备份。
- RestoreNamespace强制提供已停止Meta/导出且持writer锁的当前完整三库，以当前全库为基础只替换目标scope，保留其他空间最新状态。先验证全部merged对象，再在全新目录复制当前库、通过更高epoch/新incarnation的restore-only authority追加确定namespace/placement WAL，保留整个旧前缀供空standby重放；所有库与根验证完才原子发布。默认完整mutation批次64MiB、最大256MiB，单namespace payload最多4MiB；失败不发布半目录、不修改来源，输出仍inactive，需runtime门禁ACK/Recover/Activate。保护根按current+selected并集，不能回退较新备份的GC保护。

- 新 manifest 的 Objects 只列 namespace 当前/历史真正引用的 descriptor；完整 placement 镜像仍逐条校验 schema/namespace，孤儿记录不成为永久备份根。Restore 兼容旧 manifest 的额外根，但每条必须与镜像 record 完全相等，且额外对象也必须完整验证；缺少必要引用一律拒绝。
- 分布式 leaf 引用必须携带 DataVolumeID/EncodedHash，并与 placement canonical descriptor 和逻辑卷一致；缺少定位的引用不可发布为可恢复备份。placement 镜像同时包含对象目录和卷路由，manifest 展开各对象所属卷的 RF3；同一 DataVolumeID 的 namespace 和副本集合必须一致。单空间导出包含其卷表，离线替换先删除该空间旧对象、精确 CAS 安装所选卷布局并清零计数，再由普通对象回放重建计数；其他空间的卷与对象字节不变。
- Store.Hooks 在 manifest PUT 前绑定持久保护，Prune 确认 manifest 缺失和镜像删除后通知释放；Capture 返回已知 ProtectionID 后，无论选择/上传/保留失败均调用 Finish，使用有界独立清理上下文。PUT 报错不能证明远端未发布，Finish 不得直接解除对象保护。NamespaceSource 失败必须保留已知 checkpoint 身份供清理。
- Full Restore 在原镜像验证后对非引用placement追加确定CAS删除的restore WAL suffix（默认总payload64MiB），更新Header的seq/head/domain并重验三库；不让未来同hash Prepare复用已GC的对象。空standby必须能从完整旧prefix+suffix重放，Data仍逐次RF3确认。leader/follower可各自从同一manifest、相同新epoch/incarnation独立恢复；有孤儿的follower先以身份互换的临时offline leader追加相同suffix，再ExactGeneration克隆回目标follower，保持完整head/payload/native水位一致且never-active。单空间替换只重新插入其required根，其他空间当前placement字节不改。
- 离线 append 保留 RestoreRecord 返回的共识模式；weighted 日志只在预留且未发布、未启动 Raft engine 的目录中追加。未封存 batch 不得启动 Raft；完成后的镜像保留 weighted-raft 标记及完整 hash/domain 水位，再由新组 genesis 导入，不能改成 paired 模式绕过验证。
