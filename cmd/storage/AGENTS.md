# cmd/storage：共享存储配置与实际组装

2026-12-15 FUSE `--max-write`/`fuse.max_write` defaults to zero (automatic): a remote Files client supplies its immutable handshake `MaxIO`, while local/unknown adapters keep the 1 MiB adapter fallback and any non-zero persisted/CLI value remains explicit. This is a transport hint only. Validate the FUSE config test and affected package race/vet/build; do not run unrelated full matrices, long tests or GPU FIO.

2026-12-11 `MountConfig` 增加共享 `--pprof-listen`/`mount.pprof_listen`、`--pprof-block`/`mount.pprof_block` 与 `--pprof-mutex`/`mount.pprof_mutex` 解析；默认全部关闭，采样开关无 listener 时 fail closed，listener 只接受 loopback 地址。配置层不启动 listener，真实生命周期由 `cmd/mount` 在打开存储后管理。见[工具记录](../docs/writepath-mount-pprof-tooling-20261211.md)。

2026-12-09 远程 scalar whole-file 聚合默认 `auto`（25 µs、max 8）：`--client-whole-file-coalesce=auto|on|off`（TOML `whole_file_coalesce`，mount 在 `storage.remote`，blk 在 `block.storage.remote`）；`auto`/`on` 下 `--client-whole-file-coalesce-window=0` 解释为 25 µs，最大 25 ms，`--client-whole-file-coalesce-max` 仍为 2..8。`RemoteWholeFileCoalesce` 对非 mount/blk 拒绝该参数；不带远端 endpoint 的本地 mount 返回 nil，不安装策略；`off` 保持 scalar lane。`OpenExport` 只在真实远程分支把策略交给 `clusterfs.Open`；`auto` 配置 `Optional: true`，对端缺少 whole-file batch capability 时保留 scalar lane，显式 `on` 仍返回 ENOTSUP 并关闭 client。未改变持久化边界或 FUSE 分块写路径。见[默认策略记录](../../docs/writepath-coalesce-default-20261209.md)。

`--client-metadata-cache-{ttl,entries,bytes}` 对应 storage.remote / block.storage.remote 的 metadata_cache_*，默认 TTL=0 严格查询。`--consistency strict|eventual` 以及可选的 `--home-epoch`、`--min-seq` 绑定同一远端 policy；默认 strict，Home writer fence 在 volume 握手/重连时校验。MetadataClientCache 统一校验并在 OpenExport 传入 RemoteConfig.MetadataCache；不与 Pebble 的 --metadata-cache-bytes 混用。不在 FUSE/blk 各复制配置，见[缓存说明](../../docs/metadata-client-cache.md)。

继承[命令约定](../AGENTS.md)。本包没有命令注册、Init/Run 或按名称分派；只连接 CLI 配置与公开存储组件，不承载存储算法。

- `Profile` 保留原始配置字段私有，`Flags` 绑定 storage/block.storage 的 backend、metadata、cache、writeback、chunking、history、worker 与 codec schema；`Validate` 沿调用方原有时机校验。只读取 worker 数时使用 Workers，不解析整组 Budget 或未使用的字段。
- StatFSMode 经共享 --statfs-mode 与 storage.statfs_mode / block.storage.statfs_mode 解析、校验并传给 option.WithStatFSMode，默认 logical，可选 physical；不在 CLI 重算容量或将显示选择当作配额/块几何变更，远程 Access 无容量 RPC 时保持未知。
- `MountConfig`/`MountFlags`/`ParseMount` 拥有 mount、setup 初始化和 service enable 共用的完整 FUSE/daemon 配置校验；不打开卷或启动进程。FUSEConfig 管理 FUSE 挂载策略、身份和权限，不改变 core/Afero/blk 的存储语义。完整 mount 参数由命令保留。
- `Open`/`OpenWithCodec` 拥有完整本地 Runtime：writer 锁、cache/staging、codec/core 按构造顺序登记并逆序关闭。OpenWithCodec 在任何验证前接管注入 codec closer，所有早失败和最终关闭都恰好关闭一次。
- `Runtime.Backend` 是 runtime 使用的对象后端，供离线备份组装借用；自己打开的资源由 Runtime 关闭，注入资源由原 owner 管理。`BackendConfig.Open(ctx)` 只打开对象后端，与 `storage.Open(profile)` 不同。
- Runtime 登记自己打开且实现 io.Closer 的 backend，先排空 core 再释放，构造失败也释放；注入 backend 仍借用。参数解析只校验，不打开对象后端。
- `OpenExport` 创建 mount/blk 共享的本地或远程 Export；只有这两种导出允许远程配置，离线命令及 Open 拒绝退回本地卷。
- `export.go` 拥有 Export/OpenExport；本地 `Export.StartDiagnostics` 显式创建 fs/stat 服务，借用 Export.FileSystem 的统计/日志/同步能力；mount 在 FUSE Mount 前调用，blk 在开始 serve 前调用。远程 Export 保留原行为，不创建本地 socket。Export.Close 串行启停，先停止并等待诊断 listener/请求，再关闭引擎与资源；底层closer仍按其原有重复调用语义执行，Export不额外缓存该结果，不据此声称Client.Close会重试。失败清理和重复关闭不能提前释放仍被诊断请求借用的引擎。
- `ForNamespace` 浅拷贝 Profile 并保留外层 backend、native metadata 和 writer 锁的借用关系；命名空间关闭不得关闭共用 native DB。metadataPath 后缀仅作为 raw-cache owner，不能另开 native 库。CoordinatedBackup 禁用单 core 快照。
- `ForMaintenance` 只应用原有 CPU/raw/无后台备份策略和明确的 RequireExisting/History 开关，不扩大验证。history 在策略后校验，backup create、metadata export 在校验后应用策略。ForNewVolume 在原锁内拒绝已有状态。
- `MaintenanceConfig` 是 backup/compact/rebuild 共用的真实输入 schema；各命令分别执行操作。MetadataDiskSize 和 PrintMetadataResult 只做公共计数/展示，不分派操作。
- `MetadataSelection` 统一 auto/bbolt/pebble/native 与 cache 参数；不自动转换旧卷。`backend.go` 统一 Local/S3/Array/Memory 配置、成员、CLI/TOML 和递归凭据隐藏。
- `codec.go` 管理本地与 worker codec 构造和 FPGA 设备租约；`PredictionOptions` 与独立 worker 共用预测 schema。进程级 GOMAXPROCS 仅由 worker 命令调整。
- 默认配置由 conf.DefaultPath 返回；参数、默认值、输出路径语义与优先级统一复用 conf/lfhy flag。不得导入任何命令包、根 cmd 或 clusterruntime。

验证：`CGO_ENABLED=0 GOWORK=off go test ./cmd/storage ./cmd/...`。所有权、并发、取消相关追加对应包 race。

- FUSEConfig.AllowDev经--allow-dev/fuse.allow_dev解析，默认false，Options显式传nodev或dev；Settings让setup/new/mkfs保存相同值。它只改变挂载客户端设备打开策略，不是存储backend或公共option开关，不适用于Afero/NBD。

- FUSEConfig.DirectIO 经 --direct-io / fuse.direct_io 解析，默认 false；Options 传给 FUSE，Settings 让 setup/new/mkfs 持久保存同一值。本地默认内核缓存与 write-through；显式 true 强制 direct，远程 Access 始终 forced direct，false 不能绕过远端 Gate。该策略仅影响 FUSE，不改变共享 core 的确认边界或 Afero/NBD；同 core 另有 SDK/导出修改数据时须显式 direct。默认值、TOML、CLI 覆盖、无效参数与生成配置重读由真实共享 schema 验证。

`--readdirplus-auto` / fuse.readdirplus_auto 默认false，Options和Settings共用；纯名字扫描可选AUTO，但随后逐项stat可能增加FUSE往返。默认保持目录携带属性，不能把名字页收益当成全部元数据操作提速。

`--kernel-metadata-cache` / fuse.kernel_metadata_cache 默认true，Settings供setup持久保存。Options不凭配置宣称独占；mount打开真实存储并确认local writer所有权及无history/staging/direct之后才设置ExclusiveMetadataCache。它是FUSE参数，不扩展core/Afero/NBD存储选项，详见[本地缓存契约](../../docs/metadata-kernel-cache.md)。

- `FUSEConfig.Kernel` / `--fuse-kernel` selects the kernel transport for direct FUSE mounts. The default `fuse` leaves the upstream `/dev/fuse` and `fuse.<Name>` fields unchanged. Explicit `cpfs` selects `/dev/cpfs`, filesystem type `cpfs`, and strict direct mounting; it requires an externally provisioned compatible kernel module/device and does not alter core or FUSE wire semantics. Unknown values are rejected and the normalized value is persisted in `Settings`.
