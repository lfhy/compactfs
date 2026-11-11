# cmd/storage：共享存储配置与实际组装

继承[命令约定](../AGENTS.md)。本包没有命令注册、Init/Run 或按名称分派；只连接 CLI 配置与公开存储组件，不承载存储算法。

- `Profile` 保留原始配置字段私有，`Flags` 绑定 storage/block.storage 的 backend、metadata、cache、writeback、chunking、history、worker 与 codec schema；`Validate` 沿调用方原有时机校验。只读取 worker 数时使用 Workers，不解析整组 Budget 或未使用的字段。
- `MountConfig`/`MountFlags`/`ParseMount` 拥有 mount、setup 初始化和 service enable 共用的完整 FUSE/daemon 配置校验；不打开卷或启动进程。FUSEConfig 只管理挂载身份和权限，不改变 core/Afero/blk 的存储语义。完整 mount 参数由命令保留。
- `Open`/`OpenWithCodec` 拥有完整本地 Runtime：writer 锁、cache/staging、codec/core 按构造顺序登记并逆序关闭。OpenWithCodec 在任何验证前接管注入 codec closer，所有早失败和最终关闭都恰好关闭一次。
- `Runtime.Backend` 是 runtime 使用的对象后端，供离线备份组装借用；自己打开的资源由 Runtime 关闭，注入资源由原 owner 管理。`BackendConfig.Open(ctx)` 只打开对象后端，与 `storage.Open(profile)` 不同。
- SPDK通过独立原生服务的Unix socket直接访问NVMe；BackendConfig统一storage/block.storage的spdk字段与CLI。解析只校验，不连接或格式化设备；显式SPDK失败不回退其他后端。Runtime登记自己打开的io.Closer，先排空core再关连接，构造失败也释放；注入backend仍借用。SPDKFlags供setup输出schema复用，不复制默认值与字段绑定。
- Array 的每个 type=spdk 成员通过 members.spdk 配置独立 socket、max_conns、expected_identity；两个配置作用域均展开 socket 的 ~。ArrayConfig 创建的客户端由 Array.Close 接入既有 Runtime io.Closer 链，FUSE/blk 和离线命令共用，不增加导出专属选项。
- `OpenExport` 创建 mount/blk 共享的本地或远程 Export；只有这两种导出允许远程配置，离线命令及 Open 拒绝退回本地卷。
- `export.go` 拥有 Export/OpenExport；本地 `Export.StartDiagnostics` 显式创建 fs/stat 服务，借用 Export.FileSystem 的统计/日志/同步能力；mount 在 FUSE Mount 前调用，blk 在开始 serve 前调用。远程 Export 保留原行为，不创建本地 socket。Export.Close 串行启停，先停止并等待诊断 listener/请求，再关闭引擎与资源；底层closer仍按其原有重复调用语义执行，Export不额外缓存该结果，不据此声称Client.Close会重试。失败清理和重复关闭不能提前释放仍被诊断请求借用的引擎。
- `ForNamespace` 浅拷贝 Profile 并保留外层 backend、native metadata 和 writer 锁的借用关系；命名空间关闭不得关闭共用 native DB。metadataPath 后缀仅作为 raw-cache owner，不能另开 native 库。CoordinatedBackup 禁用单 core 快照。
- `ForMaintenance` 只应用原有 CPU/raw/无后台备份策略和明确的 RequireExisting/History 开关，不扩大验证。history 在策略后校验，backup create、metadata export 在校验后应用策略。ForNewVolume 在原锁内拒绝已有状态。
- `MaintenanceConfig` 是 backup/compact/rebuild 共用的真实输入 schema；各命令分别执行操作。MetadataDiskSize 和 PrintMetadataResult 只做公共计数/展示，不分派操作。
- `MetadataSelection` 统一 auto/bbolt/pebble 与 cache 参数；不自动转换旧卷。`backend.go` 统一 Local/S3/Array/SPDK 配置、成员、CLI/TOML 和递归凭据隐藏。
- `codec.go` 管理本地与 worker codec 构造和 FPGA 设备租约；`PredictionOptions` 与独立 worker 共用预测 schema。进程级 GOMAXPROCS 仅由 worker 命令调整。
- 默认配置由 conf.DefaultPath 返回；参数、默认值、输出路径语义与优先级统一复用 conf/lfhy flag。不得导入任何命令包、根 cmd 或 clusterruntime。

验证：`CGO_ENABLED=0 GOWORK=off go test ./cmd/storage ./cmd/...`。所有权、并发、取消相关追加对应包 race。
