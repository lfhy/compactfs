# 架构与依赖

compactfs 提供 FUSE、NBD 与应用内 afero 三种导出，共用同一个文件内容引擎；编码算法可以放入独立
worker。目录导航见[代码索引](directories.md)，运行顺序见[核心流程](flows.md)。

## 主要 Go 包依赖

下图的箭头表示生产代码的导入方向，省略部分辅助依赖。worker 与 core 的运行时
交互经注入的 codec 接口完成，不等于 core 导入 worker。

```mermaid
flowchart TD
    MAIN[main.go] --> CMD[cmd]
    CMD --> FUSE[export/fuse]
    CMD --> BLK[export/blk]
    CMD --> OPTION[fs/option]
    CMD --> WORKER[codec/worker]
    CMD --> CLUSTERFS[fs/clusterfs]
    CMD --> CLUSTERSTORE[fs/clusterstore]
    CLUSTERFS --> CORE
    CLUSTERFS --> CLUSTER[fs/cluster]
    CLUSTERSTORE --> CLUSTERDATA[fs/clusterdata]
    CLUSTERDATA --> BACKEND
    CLUSTERDATA --> CHUNK
    FUSE --> CORE[fs/core]
    BLK --> CORE
    AFERO[export/afero] --> CORE
    AFERO --> META[fs/meta]
    CORE --> META[fs/meta]
    CORE --> OPTION
    OPTION --> META
    OPTION --> CHUNK[fs/chunk]
    OPTION --> CACHE[fs/cache]
    OPTION --> WRITER[fs/cache/writer]
    CORE --> FORMAT[fs/format]
    CORE --> QUOTA[fs/quota]
    CORE --> CHUNK[fs/chunk]
    CORE --> READER[fs/cache/reader]
    CORE --> WRITER[fs/cache/writer]
    QUOTA --> META
    QUOTA --> CHUNK
    META --> CHUNK
    META --> BACKEND
    META --> FORMAT
    READER --> CHUNK
    WRITER --> CHUNK
    CHUNK --> CACHE[fs/cache]
    CHUNK --> BACKEND[fs/backend]
    BACKEND --> CACHE
    CHUNK --> CODEC[codec]
    WORKER --> CODEC
    CODEC --> ENCODER[codec/encoder]
    CODEC --> DECODER[codec/decoder]
    BACKEND --> UTILS[utils]
    META --> UTILS
    WRITER --> UTILS
    CORE --> UTILS
```

- `cmd` 是组装层，选择 backend、本地 bbolt/Pebble 元数据引擎（auto 新库默认 bbolt）、缓存和算法，再交给导出协议。
- 嵌入应用自行组装 core，再注入 `export/afero`；无需通过 cmd、挂载或启动 daemon，适配器不拥有传入的引擎。
- `fs/option` 定义 Config/ReadConfig/MetadataBackupConfig 和公共 With*，不依赖 core 或导出包；core 保留配置类型别名，New 按顺序应用选项后统一校验。CLI mount/blk 同样使用这些选项，应用切换导出时复用存储配置。
- `fs/core.Access` / `DataFile` 是三种 export 共用的语义边界；本地 `*FileSystem` / `*File` 实现它。命名空间、块几何与同步操作都通过这个入口，不向导出泄漏 Engine 事务。`ReadResult` 明确持有缓冲/FD 直到 Done；core 不引入 go-fuse 或 NBD。
- `fs/meta` 管理 inode/目录/chunk 引用；`fs/quota` 不反向依赖 core。
- `fs/format` 只定义版本化卷结构；core 在创建时确保标记，meta 负责持久化和核对。
- 三类 cache 是独立包；父 `fs/cache` 不导入 reader/writer，因此图中没有缓存依赖环。
- `codec`、encoder、decoder、worker 的生产代码不依赖 `fs/`。算法库不拥有文件系统状态。
- `utils` 仅依赖标准库，不作为业务包反向导入入口。

## 跨层契约

| 边界 | 契约 |
| --- | --- |
| 协议 → core | 将调用和状态码转换为共享文件语义，属性 TTL、splice、NBD 消息留在适配层 |
| option → core 初始化 | 配置只在启动前应用，不打开资源；调用方拥有注入资源，core 统一默认值、校验及卷格式核对，运行中不改分块策略 |
| afero → core | 一个适配器中按 inode 共享 core.File、句柄各有偏移；打开标志、路径错误和目录游标留在适配器 |
| core → meta | 事务更新 inode 和 chunk 引用；后台替换必须比较预期引用，防止旧任务覆盖新数据 |
| core → format | chunk 大小、哈希和卷版本首次创建时固定；已有卷不一致或格式未知时拒绝打开 |
| core → writer | raw 文件发布完成后才可作为 staged 引用；pin 保护尚未完成后端确认的数据 |
| core → reader | 有界解码缓存、同块加载合并；返回内容不可被并发修改或提前复用 |
| chunk → codec | 编码结果报告真实格式/长度；保存格式决定后续解码，与当前板卡镜像无关 |
| chunk ref → decoder | 每个 chunk 保存实际 codec；注册表把 FPGA 名称规范化到标准 wire format，未知名称显式失败 |
| chunk → backend | 原始内容寻址，不可变对象原子发布；相同 hash 的并发写不能互相覆盖表示 |
| backend → 调用方 | Put 返回前消费输入；可选文件导入不支持时明确返回 ErrNotSupported |
| worker → 算法 | 版本与能力协商、请求大小/并发/超时有界；不会替文件系统确认 backend 持久化 |

## 持久状态与临时状态

| 状态 | 所在层与恢复依据 |
| --- | --- |
| 命名空间和引用 | `fs/meta` 的本地 bbolt B+tree 或 Pebble LSM，同时构建热路径内存索引 |
| 卷结构标记 | `format/volume` 元数据记录；固定版本、chunk 边界、哈希和 codec 注册表 |
| staged 原始块 | `<cache>/writeback`，与元数据实例绑定，按引用恢复 pin 和上传任务 |
| 已发布对象 | backend 中的 `chunks/xxh3-128/...` 不可变对象 |
| 编码 SSD 读缓存 | 可从 backend 重建，重启重新计量容量 |
| 解码内存、预取、可变缓冲 | 进程内有界状态；普通 Write 返回本身不构成持久化承诺 |
| 后台任务 | 内存中保存小型任务描述和磁盘引用，重启根据 staged 元数据重建 |

核心确认顺序为：原始缓存持久化 → staged 元数据 → backend 对象提交 →
条件替换元数据引用 → 元数据同步 → Unpin。clean raw 缓存继续服务读取，直到容量需要时淘汰。

当前完整性保证分布在写入哈希核验、codec 格式校验和核心加载长度检查中；
不能描述成所有读取（尤其 raw 范围读取）都重新计算整块 XXH3。

## 已实现范围与扩展点

- backend 当前实现为 Local、Memory、Afero、S3、Array 和 Prefix 视图；Afero 复用调用方的 Fs，同一 root 只使用一个写入实例，持久性依赖底层 Rename/Sync；AferoOptions 可选复用 fs/cache 的有界本地对象读缓存，默认关闭，实例命名空间隔离。S3 通过 AWS SDK v2 执行带校验的对象请求和条件不可变发布；mount/blk/quota 共用 Local/S3/Array/Memory 选择，默认仍为 Local，自定义 Afero 由嵌入应用注入。
- 命令通过 WithMetadata 选择并由 core 管理 bbolt/Pebble。Engine 仍可扩展为其他事务引擎，自动备份要求引擎支持一致快照；backend 备份不提供分布式多写者协调。
- 元数据事务和缓存 clean 淘汰不等于已实现全局 backend 垃圾回收。TRIM/删文件释放引用也不承诺立即回收物理对象空间。
- FPGA gzip 编码通过 SDK 适配；gzip 解码目前是 CPU 纯 Go 路径，含固定 Huffman 快速解码。
- 多算法 FPGA 依赖镜像与 SDK 能力，扩展构建用 `fpga_multialgo`；硬件细节不进入文件系统元数据接口。
- 新算法扩展 encoder/decoder 与 codec 注册，并按[卷格式](../docs/format.md)升级注册表；新 backend 扩展对象契约；新协议直接适配 core，避免增加重复存储引擎。
- Gateway/Auth/Meta/Data/Compress 分工、发现、异构压缩与一致性见[分布式设计草案](../docs/distributed-design.md)：namespace、placement、Registry 分开；Meta 发布布局与有界计划，Data 独立准入/副本确认。Meta 同步一主一从、隔离后手动提升，检查点备份、恢复 incarnation 与 Data 权威确认、逐跳授权共同定义发布边界；连续归档后续实现。单 Meta 仅开发，自动切换另需仲裁/fencing。完整HA和调度仍为规划；已实现单Meta开发拓扑的 server、远程 mount、Auth/Registry、RF3对象后端与独立Gateway，详见[运行说明](../docs/distributed-runtime.md)。客户端文件流当前经Meta，不含客户端Data直连计划、跨机worker或Meta主从一致性；固定Array仍不提供在线扩容。
- 分布式认证规划（未实现）采用每身份离线 AK/SK、WebSocket AUTH 和小型控制完整请求/响应的 HMAC-SHA256，绑定 request ID、序号及 Watch streamID。Auth 管身份、STS 和 Registry；首版与 Meta 同进程合部署，共用拟议的同步主从 WAL，不新增一致性系统。每个 MetaPlan 随附按目标节点隔离的临时 AK/SK、SecurityToken 和期限，计划内批次复用，目标节点本地验 HMAC/范围/代数并有界缓存，不逐 chunk 问 Auth。临时 SK 无签票权，凭据允许在可信内网明文分发；不引入 AEAD 或复杂公网防御，也不承诺保密。认证缓存不替代文件版本/租约或三副本与主从日志确认，恢复撤权仍须 Data 实际确认。
- 首版分布式传输规划（未实现）为标准 net/http 单明文端口的 WebSocket 控制 RPC 与原始 HTTP body，控制与数据资源有界。可选独立无状态 Gateway 只 forward 控制 WS/数据 body，不持长期 client SK、namespace 或签票权；Nginx 是唯一公网 TLS 入口，Meta 仅内网且默认开启 forward。客户端 `data-route=direct|proxy`，proxy 经接入入口 Gateway 或 Meta；direct 使用 Data 内网 IP:port 及 `--public-domain` 公布的完整 public URL，启动有界探测并缓存，读取只竞速同节点两入口，取先返回合法响应头者并取消另一方，完整 XXH3-128 验证后交付，写入不竞速。bulk 原文/编码表示只用现有 XXH3-128，不增加整份 SHA-256、逐帧 MAC、应用 TLS 或证书；HMAC 描述不提供 bulk 抗恶意篡改或保密，性能收益仍须同确认边界下实测。
- afero 已实现完整 Fs/File 方法及 io/fs.ReadDirFile；不提供符号链接、atime 或宿主权限检查。删除/覆盖打开目标返回 EBUSY，多个独立前端并发修改同一 inode 的打开状态尚未统一。

集群 `fs/clustermeta` 为 namespace 与 placement 提供统一全局 WAL；PREPARE 和 COMMIT 均由双副本持久确认，同 hash 与水位验证后才发布。结果不确定期间关闭读写，人工提升先执行外部 fencing，使用新 epoch/incarnation、替换同步 standby 和所有 Data 持久门禁 ACK 后重新服务。`meta.ReplicatedEngine` 只应用确定 edits，不重跑业务 callback。

元数据备份由 core 保护快照 raw pin 并上传本地依赖，meta 负责 bbolt 一致镜像、SHA-256、保留策略和恢复校验。cmd 提供离线 backup/compact/rebuild 与进程所有权锁，活动索引仍在本地，备份不提供远程多写协调。

集群协调备份由 `fs/clusterbackup` 独立实现：Meta 先 quiesce 文件入口并排空 backend，再在统一 authority gate 内捕获三库同序号镜像；上传到独立 Local/S3 发生在屏障释放后，manifest 最后发布。离线恢复只发布全新目录，校验镜像、Data 副本身份和对象内容，生成新的 authority incarnation/epoch；恢复不是 fencing，必须完成 Data gate ACK 和 Activate 才能服务。

内容分块位于 fs/chunk，保持 core 的固定 raw 窗口寻址、缓存聚合和异步队列不变。元数据 inline manifest 描述有序 CDC 叶子，core 不感知子块编码；quota/备份恢复展开叶子引用。窗口大小、分块策略与上下限由 fs/format v2 固化。

公共选项覆盖 chunk Store/算法、分块、缓存、队列、重试、配额、备份及同步策略；协议专属参数保留在导出的 Options/Config。共享 SyncBackend 是持久化下限，Afero/blk 的局部 false 不能降低到 local。选项与导出覆盖表见 [fs/option](../fs/option/README.md)。

`fs/meta/pebble` 是独立实验 Store：I/D 分离、snapshot 读取、串行 indexed batch 原子修改，不加载全库；未接入当前 chunk/quota/backup/导出依赖。当前默认 bbolt 不变，原型不能被标记为生产元数据切换。

`fs/meta.Open(Options)` 另提供可复用的生产 bbolt/Pebble bucket 引擎，共用现有 Namespace、schema v3、chunk/quota/format。Pebble 原生目录与 bbolt 文件相互转换为统一的二进制 bbolt 交换镜像，Import/Migrate 先构建并校验私有目标库，再原子发布。此实现保留 Namespace 全量 RAM 索引，不等同于上述按需查询原型；公共选项 WithMetadata 在 core.New 打开数据库，Close 在 workers/备份后关闭；注入 Namespace 保留调用方所有权。CLI mount/blk、format/quota 和维护命令已接入同一组选项。

对象阵列由 fs/backend.Array 包装 Local/S3/Memory，实现同一 Backend 契约；cmd 通过 ArrayConfig 打开，fs/option.WithChunks 供三个导出注入。ID、成员顺序和几何固化于成员 superblock 及元数据扩展键；不引入协议专属 RAID 状态。配置成员命名空间不得相同或嵌套，Memory 只用于测试。

历史记录位于现有 meta Engine 的扩展 bucket，引用不可变 backend chunk；增量对象也按内容寻址并共享，不进入 Namespace 全量索引。镜像交换和备份包含历史及其独占引用。RestoreEntry 以新 inode 原子发布，调用方必须管理导出生命周期。

可选 HistoryConfig 由 core 的固定条带锁保护，三种 export 共享 preimage 语义。Mode=backend 时每次 Write 远端确认；journal 时增量先入原 raw cache 下的有界日志，fsync 确认本地，checkpoint 将打包对象及版本提交远端。默认 nil 保留异步路径。离线 RestoreVersion 校验对象和配额，以新 inode 发布并保留 original-inode provenance，blk 用它验证卷几何。

历史维护命令在 writer 所有权锁内运行。backend 模式 list/show/status/prune 只读取 native DB；journal 模式先经 core 回放、提交本地日志，需要 backend 和 Namespace；checkpoint/restore 复用 core 配置，禁止新库隐式初始化，使用 CPU codec 并关闭自动备份。

单Meta运行依赖：三个 export → core.Access（由 clusterfs.Client 实现）→ WebSocket小型控制/HTTP文件body → clusterfs.Server → 本地core。core的chunk.Store注入clusterstore backend，由它并行通过clusterdata保存三个相同immutable表示，最后同步唯一writer的本地位置索引。namespace与位置索引是两个独立数据库，当前尚无在线协调备份；core/meta不导入集群或具体导出。Gateway只是HTTP/WS反代，Meta内Auth/Registry持密钥与租约，Data本地验STS、XXH3及持久回执。
