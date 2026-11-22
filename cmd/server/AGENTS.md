# cmd/server：分布式存储服务命令

每空间 runtime 开启 1024 笔 Namespace RAM change journal，提供 files.ReadMetadataChanges；复制 authority 的 incarnation/epoch/term/activation 组成 MetadataCacheEpoch。构造失败关闭已接管资源；journal 仅作异步失效，不改变多数派、同步或备份边界。实际组装回归见 namespace_runtime_test.go，缓存限制见[说明](../../docs/metadata-client-cache.md)。

继承[命令层约定](../AGENTS.md)。`New` 返回真实 `server` 命令；本包拥有
init、meta/data/compress、旧 gateway、promote/supervise、maintain、backup/namespace-backup。
同一 namespace/authority/native 数据库的所有权集中在本包，不为 nested action 再拆生命周期。

- `command.go` 绑定 flags 并组装；通用配置直接用顶级 `conf`。实际存储参数和构造复用
  `cmd/storage.Profile`，共享 HTTP/WebSocket、gateway 租约、Raft 材料复用 `cmd/cluster`。
  不生产导入 auth/gw 等命令包，不增加命令转发或私有参数镜像。
- `init.go`、`init_raft.go` 一次生成各角色凭据、可选最多64个 namespace 和每空间1..16组
  AK/SK、独立 Meta/Auth 固定加权成员和0600一次性投票材料。失败清理本次产物、拒覆盖。
- `meta*.go`、`ha.go` 使用 `fs/replica` 组装 namespace/placement 域；外层持 writer 锁，
  注入 Namespace 不重复加锁。Raft 节点注册先做 quorum 和 Data/Compute 持久门禁 ACK，
  RF3就绪后才激活文件服务。新 term/Activation 撤下旧服务再关闭 core；停止 Apply 后才关 native DB。
  weighted Raft Meta 把 `writerlease.revoke|fence|list` 转交 `writerlease.AdminHandler`；
  paired/eventual 等无持久 lease manager 的路径由 `namespaceRegistry` 明确拒绝，不能落到节点注册 handler。
  `server writerlease list|revoke|fence` 只使用 admin 身份加载配置并调用认证 RPC；exact revoke 必须显式携带
  list 观察到的非零 `{id, epoch, fence}`，不自动探测或重试 mutation。`-c` 是应用 TOML，
  `--cluster-config` 是 admin 身份 JSON；selector 使用独立参数，file/range 必须带非空 namespace ID。
- `meta_snapshot_install.go` 提供尚未接入 `MetaServer.Run` 的 owner-only namespace 快照安装事务：
  完整校验 Authority payload 后安装同父目录 fresh candidate，要求 Published/Durable，再以唯一 backup 保留旧
  target、NOREPLACE 发布 candidate 并逐次同步父目录；持久 journal 只用于两次 rename 的崩溃恢复，备份永不自动删除。
  target symlink/类型不符、损坏 payload、未验证 candidate 和 journal/文件系统矛盾均 fail closed；正常启动顺序切换
  仍等待 placement 安装与 participant 接线完成。
- `namespaces.go`、`accounts.go`、`resources.go` 保持共享根 DB、独立 scope/core/cache/codec，
  可信在线 catalog 的资源构造成功后才发布，改名保留 ID。撤销 ACK 用冻结的同一游标；
  先停止全部文件服务，再关各 core 和共享 DB。`storage.ForNamespace` 只借用外层资源。
- `backup*.go`、`namespace_backup.go`、`roots.go` 在 quiesce 和统一 authority barrier
  捕获协调镜像，上传在屏障外；保护根和生命周期持久化，未知发布结果保守保留。
  单空间恢复保留其他租户及当前/选中保护根并集，保留WAL前缀、追加有界替换记录。
- `data_auth.go` 属于数据传输签名和回执验证，不是独立 Auth 服务。
  对象范围及 wire 复用 `fs/cluster/data`、`fs/cluster`，不复制协议 schema。
- `http_lifecycle.go` 仅组装 Data/Compute：关闭准入、取消 BaseContext、停止并等待注册，
  有界 Shutdown/Close 连接后仍 join 全部已进入 handler，最后关 inventory/codec/设备/锁。
  不用普通 WebSocket listener helper替代这个资源安全边界。
- `node_failover.go` 只重试幂等 register/heartbeat；不能用于重放存储写入。
  `failover.go` supervisor须实际 fence/provision、fresh standby全重放及门禁ACK，不能用发现替代选举。
- `meta_eventual_*.go` 通过显式 `--meta-consistency eventual` 选择 HomeEngine/后台 sender 或 typed MetadataReplicaServer，先于默认 Raft 分发。一个 Home 包含共享 namespace DB 的全部 scope/catalog，Data 仍 RF3。MetadataState 在 Namespace.ViewPublished 内采样 Home.Position；读热路径不加该屏障。复制专用副本不打开 core/placement、不进入默认文件路由，以目标 replica ID 向 Gateway 注册固定 follower 路径。后台只按完整 peer 集合 ACK 有界回收；先关闭文件服务/排空 core，再停止并 join sender、retention 和诊断 Status，最后关闭 Home/native DB。诊断准入与 Close 同锁避免 Wait/Add 竞态。新模式不隐式提升副本，不把缺快照的丢盘副本当成已恢复。
- `meta_eventual_accounts_test.go` 通过真实独立 Auth 管理/身份 RPC 和文件 RPC 验证多空间、多AK共享、同路径隔离及在线新增空间；整个 Home 流重放后，重开全部 scope 对比完整 snapshot/VolumeID 和 catalog。它验证元数据隔离及复制，不替代三份 Data 的跨机冗余或挂载吞吐测试。

验证：`CGO_ENABLED=0 GOWORK=off go test ./cmd/server`；生命周期/并发变更追加 race。
真实进程测试从仓库根定位二进制，`CPFS_COMPUTE_BINARY`显式指定真实产品，不冒充进程验证。
`CPFS_SUPERVISOR_BINARY`启用真实fence/replacement进程回归；paired场景必须显式生成paired测试材料，
不能在默认Raft init后假定存在meta-a/meta-b。Compute持久门禁的独立换代阶段使用受认证的后继控制面，
由生产注册handler实际安装门禁并取得ACK后发租约；不得让新代数节点向旧Meta注册成功。

- eventual 在线恢复由 `meta_eventual_snapshot.go` 拥有单份源 spool lease，维护 serial→Files.Quiesce→Home capture 顺序，不反向取 services.mu；捕获释放全部门禁后才传输。StopCaptures 封闭/cancel/join在 services.Close 前，delivery.Close 后才关闭 reader/spool，最后 Home；constructor失败同序回收。目标先 OpenReplicaStore 恢复 intent 再创建receiver，绑定同一稳定引擎，RPC MaxCallDuration覆盖配置snapshot时限；flags/TOML在meta.replication统一绑定snapshot_bytes/snapshot_timeout。

- `meta/promote` 的 `--data-volume-bytes/objects/slots` 统一绑定 `[meta.data_volume]`，默认32MiB/64/64；初始化验证8MiB..1TiB、1..10000对象、1..4096槽，Store按其MaxObjectBytes再检查。strict和eventual Home都使用相同placement配置；维护单轮预算至少容纳一个配置中的完整卷，不分批切换卷内路由。三种export共用files.Client/core，不另设DataVolume参数。见[逻辑卷与去重](../../docs/data-volume.md)。
