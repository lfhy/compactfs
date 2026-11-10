# 目录与包依赖

模块路径为 `github.com/lfhy/compactfs`，根目录保留 `main.go`，可复用代码使用
公开包，不使用 `internal`。按实际职责分组，不再为同一导出模式重复拆包。

完整维护索引见[项目地图](../codemap/README.md)，其中分别记录[具体目录](../codemap/directories.md)、
[架构](../codemap/architecture.md)、[流程](../codemap/flows.md)和[技术选型](../codemap/technology.md)。
开发规则见[根 AGENTS](../AGENTS.md)，本页同时保留目录迁移和既有验证记录。
本次依赖与命令子包迁移见[结构评审](structure-review-20261110.md)，该页区分初始审查与已落地职责。

```text
compactfs/
  main.go                 CLI 入口
  conf/                   路径、单位、URL和全局/服务分层配置
  cmd/                    Main全局解析与真实命令注册
    mount/                FUSE挂载与后台进程
    setup/                新卷与配置引导（别名new/mkfs）
    service/              开机挂载任务管理
    umount/               同步卸载（别名unmount）
    blk/                  NBD服务与设备挂接
    array/                离线阵列修复
    history/              文件历史与恢复
    worker/               独立算法进程
    quota/                用量与配额（别名usage/stats）
    format/               卷格式查看
    backup/               离线元数据备份
    compact/              离线元数据空间回收
    rebuild/              离线元数据重建
    metadata/             元数据导出、导入与迁移
    config/               配置查看与修改（别名cfg）
    stat/                 挂载统计
    log/                  挂载事件
    sync/                 后台提交排空
    server/               Meta/Data/Compress及集群维护
    auth/                 独立Auth及账号管理
    gw/                   对等Gateway与join
    storage/              共享Profile、schema及存储/codec组装
    cluster/              共享服务传输、发现注册与Raft材料组装
    automount/            共享crontab开机挂载实现
    control/              共享挂载控制接口客户端
  export/                 导出协议所在目录
    fuse/                 FUSE 挂载、节点和 splice 回复
    blk/                  NBD 协议、块卷和内核挂接
    afero/                应用内 afero.Fs/File，无需挂载
  codec/                  编解码组合、预测、FPGA 调度与回退
    encoder/              编码接口和纯 Go 算法
    decoder/              解码接口和纯 Go 算法
    worker/               独立算法进程、RPC 与监督
    cluster/              远程压缩协议、成本调度与 CPU 回退
  utils/                  可复用任务池与持久化工具
    pool.go               有界任务队列、取消与排空
    durable.go            创建目录与目录项持久化
    state_lock_*.go       进程共享状态所有权锁
    raft/                 通用固定成员加权共识、WAL、离线命令初始化
  fs/                     文件系统相关组件
    core/                 各导出入口共享的文件读写引擎
    stat/                 Unix HTTP/pprof诊断、socket路径与请求生命周期
    option/               三种导出共用的存储配置和 With* 选项
    meta/                 命名空间、生产 bbolt/Pebble 与确定复制批次
      pebble/             独立实验 Store，尚未接入导出
    replica/              meta.Engine 与应用 Authority 的真实复制适配
    namespace/            共享空间展示名与 opaque ID 纯规则
    chunk/                分块、内容寻址、去重与对象提交
    format/               版本化卷格式、chunk 几何与 codec 注册表标识
    backend/              不可变对象接口、Local/Memory/Afero/S3/Array/SPDK/Prefix
    cache/                编码对象 SSD 读缓存
      reader/             解码块内存缓存、请求合并与预取
      writer/             原始块持久缓存、脏数据保护与恢复
    quota/                配额限制、容量与压缩比统计
    cluster/              RPC、HMAC/STS、身份、Registry与持久门禁基础包
      auth/               类型化账号/空间/AK库、内存快照与STS
      authority/          Meta/Auth共用应用WAL、quorum门禁和Raft适配
      placement/          RF3位置索引、CAS、修复与再均衡
      files/              文件RPC、服务端与远程core.Access
      backup/             协调三库、完整/单空间备份与离线恢复
      data/               不可变对象HTTP服务/客户端和签名证明
      gateway/            对等发现、服务租约与HTTP/WS转发
  native/                 独立原生进程，不是 Go 包
    spdk/                 原生 NVMe 对象服务，由纯 Go Unix 客户端连接
  examples/               公开 API 接入示例
    afero/                应用内持久化文件系统示例
  scripts/                构建、基准与恢复验证
  docs/                   使用说明与实测报告
  codemap/                当前目录、依赖、流程与技术选型
```

`export` 是分组目录。FUSE、blk 和 afero 分别在自己的 Go 包中实现导出，直接调用
`fs/core` 的共享文件引擎；NBD 协议与卷适配合并在 `export/blk`，没有额外的 nbd 包。
`export/afero` 适配应用内路径与句柄，使用指导见[README](../export/afero/README.md)。
`fs/core` 使用存储层自己的 `Handle`、`ReadResult` 和 `AttrUpdate`，不导入 go-fuse 或 afero；
FD 回复由 FUSE 适配器转换为 splice 或向量回复。
`core.Access` 只要求文件语义，不再包含启动诊断或 FUSE 元数据计数义务；FUSE 构造时发现
可选计数观察器。`fs/stat` 拥有实际 Unix socket/HTTP/pprof 服务并借用 core，
core 保留统计与日志 ring，不反导诊断包。CLI在FUSE Mount或NBD serve前显式启动；挂载与诊断均成功后才发布就绪。
SDK按需Listen/Close，先停止并等待诊断请求再关闭被借用的引擎，见[诊断API](../fs/stat/README.md)。
`stat` 借用 core 的文件系统统计、日志和同步语义，属于 `fs` 的运行服务；`utils` 保持通用工具职责，不依赖文件引擎。

文件系统的存储组件统一放在 `fs/` 下：`fs/meta` 的 Go 包名为 `meta`，
`fs/chunk` 负责内容寻址与去重，`fs/backend` 和 `fs/cache` 管理对象与本地缓存。
`fs/format` 固定卷的持久结构；压缩算法仍由每个 chunk 引用单独记录，
格式与挂载规则见[卷格式](format.md)。
`fs/option` 统一配置类型和 `With*`，在 `core.New` 中应用，再选择具体导出；见[选项指导](../fs/option/README.md)。
core 原来的 Config/ReadConfig/MetadataBackupConfig 保留为公共配置的类型别名。
这些包直接实现各自职责；`fs/`仅作目录分组。顶级`conf`拥有公共配置实现，生产代码不导入cmd。
根cmd直接注册每个命令包的真实实现；命令包之间不互相导入，别名复用同一命令。
`cmd/storage`、`cmd/cluster`、`cmd/automount`、`cmd/control`只提供实际共享组装或客户端，
不注册命令、不回导根cmd或具体命令包。共享存储行为通过Profile实际组装接口使用，CLI字段保留私有。
算法包 `codec` 可由独立 worker 使用，父包 `utils` 仅依赖标准库；独立子包 `utils/raft` 使用 bbolt/XXH3，拥有通用共识实现，不导入 fs/codec/cmd。

集群公开包统一放在 `fs/cluster` 目录族。父包 `cluster` 仍直接实现 RPC、身份、STS、
Registry 和持久门禁，只依赖通用存储规则，不导入自己的子包。各子包独立实现业务，不通过父包转发：
`files.Client` 实现三种导出共用的 `core.Access`；`placement` 管 RF3 归属和副本；
`data` 管实际对象传输；`gateway` 管发现与转发；`auth` 管持久账号和精确签票。
`authority` 提供 Meta/Auth 共用的应用 WAL、共识适配及准入门禁，名字不限定于 Meta。
Meta 与 Auth 仍各有独立共识组，发现和签票都不代替 Meta 的一致提交。

具体元数据复制适配器位于 `fs/replica`，依赖 `meta` 与 `cluster/authority`；
`meta` 只保留确定 edits、原子 Apply 和 native marker。空间名称/ID 规则位于
`fs/namespace`，与账号和传输分离。本地 core/option/export 不传递引入集群包或 Raft。
`fs/meta`、`fs/replica`、`utils/raft`、`codec/cluster` 的职责和位置保持不变。

`native/spdk` 单独构建和运行，直接管理 NVMe 对象存储；Go 产品仍以 CGO_ENABLED=0 构建，
`fs/backend` 中的 `SPDK` 客户端通过 Unix socket 连接服务。存储身份、CLI/TOML 和三种导出的共享接入见
[SPDK 后端](spdk-backend.md)，设备初始化不在 Go setup/mount 中执行。

`fs/core` 专指共享文件读写引擎，不作为所有本地组件的分组目录。`backend`、`chunk`、
`meta`、`format`、`cache` 等存储组件由本地引擎和分布式服务按需共享，继续作为 `fs` 的独立包。

生产 Pebble bucket 引擎是 `fs/meta/pebble.go`；`fs/meta/pebble/` 是独立实验包，
两者不是同一套 Store，不能互换 CLI 配置。

## 缓存与任务池

`fs/cache/reader` 是解码后的内存读缓存，提供容量限制、同块加载合并、预取和
统计。`fs/cache/writer` 是 NVMe 原始数据缓存，负责持久化、pin、恢复及淘汰。
父包 `fs/cache` 提供编码对象 SSD 缓存。三者由 `fs/core` 和组件组装层协调；父包不导入
这两个子包，避免子包经 `fs/chunk` 使用父包时形成循环依赖。

`fs/quota` 同时提供 `State` 的实时额度检查和 `Analyze` 的用量、压缩比统计；
`fs/core` 依赖配额包，配额包不反向依赖引擎。

`utils.NewPool` 创建通用的进程内任务池，支持有界队列、取消、错误传播与
排空，仅依赖标准库。独立算法进程仍由 `codec/worker` 管理。

`utils/durable.go` 提供 `MkdirAll` 和 `SyncDir`：前者创建目录并逐层同步目录项，
后者持久化创建或原子重命名后的目录变更，供 backend、元数据和原始缓存复用。

## 导入与 API 调整

| 原路径或 API | 当前路径或 API |
| --- | --- |
| `fs/clusterauth` | `fs/cluster/auth`，包名为 `auth` |
| `fs/clustermeta` | `fs/cluster/authority`，包名为 `authority` |
| `fs/clusterstore` | `fs/cluster/placement`，包名为 `placement` |
| `fs/clusterfs` | `fs/cluster/files`，包名为 `files` |
| `fs/clusterbackup` | `fs/cluster/backup`，包名为 `backup` |
| `fs/clusterdata` | `fs/cluster/data`，包名为 `data` |
| `fs/clustergateway` | `fs/cluster/gateway`，包名为 `gateway` |
| 原公共配置实现 `cmd/config` | 顶级 `conf`，直接导入 `github.com/lfhy/compactfs/conf`；当前 `cmd/config` 只实现 CLI 的 `config` 子命令 |
| 原本地命令集合 `cmd/storage` | 各命令移至 `cmd/mount`、`cmd/setup` 等独立包；原包只保留共享存储组装 |
| 原分布式命令集合 `cmd/cluster` | 实际入口移至 `cmd/server`、`cmd/auth`、`cmd/gw`；原包只保留共享服务组装 |
| `block`、`block/nbd` | `export/blk`；卷使用 `blk.VolumeConfig` |
| `fs.Node`、`fs.FileSystem.Mount` | `export/fuse.Node`、`export/fuse.Mount` |
| `fs.Config.Mount`、`fs.Config.AttrTTL` | `fuse.Options.Mount`、`fuse.Options.AttrTTL` |
| 顶层 `metadata` | `fs/meta`，包名与选择器统一为 `meta` |
| `meta.NewReplicatedEngine` / `meta.ReplicatedEngine` | `replica.NewEngine` / `replica.Engine`，不保留旧 API 别名 |
| `cluster.CanonicalNamespace` / `cluster.ValidNamespaceID` | `namespace.CanonicalName` / `namespace.ValidID`，直接共享纯规则 |
| 顶层 `chunk` | `fs/chunk` |
| 顶层 `backend` | `fs/backend` |
| 顶层 `cache` | `fs/cache` |
| `cache/writeback`、`cache/writer` | `fs/cache/writer`，包名 `writer` |
| `fs/readcache.go`、`cache/readcache`、`cache/reader` | `fs/cache/reader`，包名 `reader` |
| `worker`、`taskqueue` | `utils`，创建任务池使用 `utils.NewPool` |
| 共享文件引擎 `fs`、顶层 `core` | `fs/core` |
| `core.Config` 等共享配置类型 | 定义在 `fs/option`，core 保留类型别名；`core.New(config, options...)` 应用通用选项 |
| `fs/diagnostics` | `fs/stat`，包名为 `stat`；直接导入新包，不保留旧路径或 API 转发 |
| `core.ControlSocketPath(path)` | `stat.SocketPath(path)`，直接使用新包，保留原路径算法 |
| `(*core.FileSystem).StartDiagnostics(path)` | `stat.Listen(path, source)` 返回调用方拥有的 Server；关闭诊断后再关闭引擎 |
| `core.Access.StartDiagnostics` / `RecordFuseMetadata` | 从必需接口删除；计数仍由core的实际方法提供，FUSE构造时发现可选观察器 |
| `fuse.Mount` 隐式启动诊断 | Mount只挂载；本地CLI用storage.Export.StartDiagnostics显式组装，远程Export不建本地socket |
| 顶层 `quota` 与引擎配额状态 | `fs/quota` |
| `disk.MkdirAll`、`disk.SyncDir` | `utils.MkdirAll`、`utils.SyncDir` |

CLI、TOML 配置和磁盘中的 `<cache>/writeback` 路径保持原有含义。历史机器报告
保留当时实际执行的命令和包名，文档中的复现命令使用当前路径。

## 验证

全量纯 Go 测试与 vet，以及 `fs`、`export`、`utils`、`cmd` 的 race
检查通过。依赖检查确认 `fs/core` 和 `export/blk` 均不引入 go-fuse。

2026-11-10 将诊断包直接更名为 `fs/stat`。基于 `5085aae` 的更名工作树通过全量纯 Go 测试（启用 Compute/supervisor 真实进程用例）、vet、构建及 `fs/stat`、`cmd/storage`、`cmd/control`、`cmd/umount` 的 race；真实 CLI/FUSE 完成 stat/log/sync/umount、6MiB 内容重挂比对和诊断路径冲突清理。6 个 Go 文件归一包名及导入后，51 个声明和 252 个字符串不变；HTTP/socket 与关闭语义保持。日志和审计保存在 `/data1/cpfs-stat-layout-validation-f6rorm6s`，历史 JSON 保持原样。

2026-11-02 在 `/data1` 实际挂载 none/gzip 两种模式，各写入 16 MiB，验证跨块
修改、chmod、utime、重命名、截断、扩容和本地同步。排空后重挂，关闭 SSD
缓存，从 backend 两次完整读回并比对字节，再删除文件及目录，均通过。
原始结果保存在 `/data1/compactfs-protocol-check-_ylwl8vc/summary.json`。
NBD 的多连接同步、FUA 失败传播、稀疏卷与重开测试也通过。
