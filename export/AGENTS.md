# export：协议与应用接口

继承[根开发约定](../AGENTS.md)。本目录只作分组，公开实现位于 `fuse/`、`blk/` 和 `afero/`。

## 架构与开发思路

- 三种入口都使用 `fs/core`，不各自维护一套文件内容、缓存或上传调度。
- 分块、算法/对象 Store、缓存、备份、重试、配额和同步策略通过 `fs/option` 在创建 core 时配置一次。新增能力逐项核对 FUSE、Afero、blk 的配置入口、默认值、确认边界及真实读写验证，并更新三个子目录的指南/示例；不适用的协议能力说明原因。
- 导出自己的 Options/Config 只放协议参数和接口上下文；不能在适配器中改已运行引擎的分块或缓存。导出同步要求可以强于 core，但不能弱于 option.WithSyncBackend(true)。
- afero 提供应用内 Fs/File 适配，管理路径、句柄偏移与打开标志；调用方保留 core 及依赖资源的所有权。
- FUSE 的 inode/reply/splice 留在 `fuse/`；NBD 的协议、卷适配和 Linux 挂接合并在 `blk/`。
- 协议差异在适配器转换，不把 go-fuse 类型带回 core，也不让 blk 依赖 FUSE。
- 导出不启动诊断 listener。FUSE Mount 只管理挂载，NBD/Afero 只管理各自协议和句柄；CLI 或 SDK 显式组装 fs/diagnostics，并在释放被借用的引擎前 stop/join 诊断服务。Access 不要求 StartDiagnostics 或 RecordFuseMetadata；FUSE 请求计数是构造时发现的可选观察器。
- Flush、Fsync、FLUSH 与 FUA 必须按明确的持久化边界映射，不能只为了基准成绩提前应答。
- 新导出协议直接复用共享引擎，确有不同语义时先说明边界，再扩展必要接口。

验证：`CGO_ENABLED=0 GOWORK=off go test ./export/... ./fs/core ./cmd/...`；协议或持久化变化配套实际读回和重开验证，并更新 `codemap/` 流程。

- `option.WithMetadata(meta.Options)` 选择 bbolt/Pebble，由 core 创建和关闭数据库；注入 Namespace 时所有权仍属调用方。选项不打开资源、同库单 writer；三种导出复用同一 core。跨导出回归覆盖 fixed/CDC、raw 同步和跨引擎备份恢复。

- 三种导出接受 core.Access 与 core.DataFile；本地 *core.FileSystem 保持可直接传入，远端沿同一语义接口接入。导出不读取 Namespace/Store/Engine，不自行建立元数据副本；网络路由与认证放在存储接入层。
