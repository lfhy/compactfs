# 对象存储 backend

`Backend` 提供 `Put`、`Get`、`Stat`、`Delete`、`List`，由 `chunk.Store.Backend`
注入。对象键是相对路径，`List` 按字符串前缀过滤，例如 `chunks/a` 能匹配
`chunks/aa`。命名空间仍由独立的 `meta.Engine` 保存。

| 实现 | 构造入口 | 适用范围 |
| --- | --- | --- |
| Memory | `NewMemory()` | 内存测试、临时存储，不提供重启恢复 |
| Local | `NewLocal(root)` | 本地文件系统（如 XFS）；支持 FD 读取、不可变文件硬链接导入 |
| Afero | `NewAfero(fs, root, AferoOptions{...})` | 调用方提供的 `afero.Fs`，可选有界本地对象读缓存 |
| S3 | `NewS3(ctx, S3Config{...})` | AWS S3 或支持条件写入的兼容对象存储 |
| Array | `NewArray(ctx, options)` / `ArrayConfig.Open(ctx)` | 跨 Local/S3/Memory 的 RAID0/1/5/6/10/50/60、通用 EC |
| Prefix | `Prefix{Base: objects, Prefix: "instance"}` | 在同一 backend 上划分对象键空间 |

## 文件系统容量

可选 `SpaceReporter.StorageSpace(ctx)` 返回底层文件系统的容量、空闲、普通用户可用字节及 inode 计数，
每个 `Space.ID` 表示一个共享容量池。这是整个底层文件系统的实时采样，包含其他目录和应用的占用，
不是当前卷的逻辑用量，也不预测压缩或去重后的容量。

Linux 和 macOS 的 `Local` 使用同一个临时目录 FD 的 `fstat/fstatfs`，查询返回前关闭 FD，不枚举或同步对象。
Linux 使用 `Frsize`，该值为零时回退到 `Bsize`。macOS 使用 `Bsize`，`Iosize` 只是建议的传输大小。
`Prefix` 透传池身份；RAID0 按池身份去重，因此同一 XFS 上配置多个成员目录不会将磁盘容量重复相加。
两次采样的空闲数可能随其他写入变化，重复池使用各项保守最小值。不同文件系统的容量由上层汇总，
查询本身不保证散列布局始终均衡，也不包含独立元数据、spool、写回缓存的容量限制。

RAID0 仅在所有叶支持且查询成功时返回完整列表，任何未知叶或失败都不返回部分容量。
镜像/EC 等其他布局、S3、Memory、Afero 以及其他平台的 Local 当前不提供该能力，返回 `ErrNotSupported`。
不把原始物理空间合计冒充镜像或校验后的逻辑容量。

FUSE 的 `df` 口径由共享 core 的 `Config.StatFSMode` / `option.WithStatFSMode` 选择，CLI 为 `--statfs-mode logical|physical`，TOML 为 `[storage] statfs_mode`（blk 为 `[block.storage]`）。默认 logical：有 quota 时显示独立逻辑额度；无 quota 时总量为逻辑已用加物理空闲，空闲/可用保留物理采样，物理容量未知则只报告已知逻辑用量和零可用。physical 始终显示真实物理池，不被 quota 遮盖。逻辑统计单位为 1 字节、inode 容量未知，物理单位为 4096 字节。显示模式不改变配额准入、卷格式或 NBD 几何；完整说明见[容量与 df](../../docs/storage-arrays.md#容量与-df)。

## Owner-safe mutation markers

可选 `ImmutableOwnerStore` 为短生命周期协调对象提供条件创建与条件删除。
`AcquireOwner` 原子发布唯一 owner marker，占用时返回 `ErrExists`；`ReleaseOwner`
只删除同一次 acquisition 的 marker，缺失返回 `ErrNotFound`，已被替换则返回
`ErrOwnerLost` 且保留替代者。发布后再读取 `Stat` 再 `Delete` 不满足该契约。

Memory 在对象锁内比较代次；Linux Local 在对象目录的 `flock` 内发布和比较完整
32-byte token，再删除并同步目录；S3 用 `If-None-Match:*` 发布并从同一响应取得
ETag，用 `DeleteObject.IfMatch` 删除。S3 ETag 条件删除需要
`s3:DeleteObject` 与 `s3:GetObject` 权限，并依赖服务端真正执行条件删除。
非 Linux Local、Afero 以及未实现该可选接口的自定义 backend 不提供此保证；
Array 对这类成员的可变操作返回 `ErrNotSupported`/`ErrArrayUnavailable`，不会退回
无条件删除。包装 backend 时必须显式转发 owner 能力；只嵌入 `Backend` 接口会自然失去
能力并 fail closed，嵌入具体 `*Local`/`*S3`/`*Memory` 会把方法提升到包装类型，可能绕过
包装器自己的键改写或故障注入。

该机制只解决 marker 的迟到释放误删。若在旧 owner 仍在执行时人工删除锁并让新
owner 接管，旧 owner 的其他提交并不因此自动被撤销；在线接管、TTL 和自动清理仍未实现。

崩溃残留的离线恢复使用另一个可选能力 `ImmutableOwnerMaintenance`。
`InspectOwner` 只接受本实现发布的 32-byte owner marker，返回完整 marker 的 SHA-256 和长度，
不暴露 acquisition token，也不生成 `OwnerLease`；它不能判断 owner 是否仍存活。
`RemoveOwnerIfUnchanged` 接受这个 opaque `OwnerMarker`，并在与 `AcquireOwner` 相同的
线性化边界重读 marker；只有 key、fingerprint 和 provider generation 精确匹配才删除；缺失返回
`ErrNotFound`，已经变化则返回 `ErrOwnerChanged` 并保留替代者。Memory 在同锁内执行，
Linux Local 在目录 `flock` 内执行，S3 重新 GET 后使用该 generation 的
`DeleteObject.IfMatch`；`Prefix` 只改写一次 key 并透传 fingerprint。Afero、非 Linux Local
或未实现维护能力的叶返回 `ErrNotSupported`，绝不退回普通 `Delete`。

这不改变“没有自动 TTL”的边界：运维必须先停止所有本地和分布式 writer，再由精确
fingerprint 显式删除。若旧 writer 仍在执行，删除 marker 后的新 owner 仍可能与旧 writer
已经开始的物理/记录写入竞争；该清理不是 fencing 协议。阵列运维入口为：

```bash
cpfs array lock inspect -c /data1/my-volume.toml --key 'chunks/...' --json
cpfs array lock remove -c /data1/my-volume.toml --key 'chunks/...' \
  --fingerprint '<lock inspect 输出的 SHA-256>' --yes
```

两条命令都取得 metadata writer lock，活动本地 core/mount 会使其拒绝执行；该锁不覆盖其他
机器上的 writer。`--yes` 只确认运维已经建立停写屏障，不是活性证明。

兼容 S3 的部署还必须在启用残留锁清理前显式验证服务端确实执行条件发布与条件删除。
`OwnerCleanupProber` 是可选能力，`array lock probe` 会在每个支持探测的成员下写入唯一临时
32-byte marker，验证重复 `If-None-Match:*` 被拒绝、错误 ETag 的 `DeleteObject.IfMatch`
返回 precondition failure、marker 未被该失败删除，最后按当前 ETag 条件清理并确认对象消失。
任何服务端静默忽略条件或返回不符合预期的结果都会使命令失败（能力不成立时报告
`ErrOwnerConditionUnsupported`），不会打印“已验证”。探测只输出成员 ID/index，不输出临时
key、token 或 ETag；它同样取得 metadata writer lock 并要求已存在的匹配阵列身份。

```bash
cpfs array lock probe -c /data1/my-volume.toml --yes --json
```

该命令仅用于部署/升级前的显式兼容性检查，不会自动在普通启动、inspect 或 mount 路径运行。
真实云 bucket、IAM 限制和对象锁策略仍需使用目标环境实际执行；本地签名服务测试不等于云上
部署已经验证。

## Afero 用法与边界

```go
objects, err := backend.NewAfero(afero.NewMemMapFs(), "/objects")
if err != nil {
    return err
}
chunks := &chunk.Store{Backend: objects, Codec: codec.Raw{}}
```

将 `afero.NewMemMapFs()` 换成应用已有的 `afero.Fs` 即可复用其他文件系统。
`export/afero` 则是将 compactfs 导出为 `afero.Fs`，两个适配方向不同。

可通过 option 启用有容量上限的本地磁盘对象缓存，省略 option 默认关闭：

```go
objects, err := backend.NewAfero(sourceFS, "/objects", backend.AferoOptions{
    CacheRoot:  "/data1/compactfs-afero-cache",
    CacheBytes: 1 << 30, // 1 GiB；目录与容量必须一起设置
})
```

已有 `*cache.Cache` 时可用 `AferoOptions{Cache: objectCache}` 注入并共享其容量预算，
与 `CacheRoot`/`CacheBytes` 互斥。缓存目录使用独立可信的本地目录，放在对象 root 外，
同一缓存目录由一个 `cache.Cache` 实例管理，多个 backend 共享同一个指针；
缓存 API 见 [fs/cache](../cache/README.md)。

- Get 命中返回调用方拥有的缓存文件 reader；未命中时按流填充完整对象，内存使用有界。
  缓存按容量淘汰，超过预算的对象直接读取源 Fs。填充失败不发布部分对象，读取回退源 Fs。
- Put/删除在发布锁内先清除旧缓存，再修改源 Fs；清除失败则中止修改并返回错误。
  已打开的缓存 reader 保持原对象内容，直至调用方关闭；缓存不代替文件与目录 Sync。
- 每次构造实例使用独立缓存命名空间，避免不同 Fs 串数据及重启后误用旧值；
  重开会重新填充，旧缓存文件仍计入容量并可淘汰，不提供跨实例热缓存复用。
- 应用通常在 `core.Config.Cache` 配置共享编码缓存；Afero backend 的缓存用于独立使用
  backend 的场景，需要时才启用，避免无必要的重复缓存。应用导出已有的 raw、编码、
  解码缓存配置见 [export/afero](../../export/afero/README.md)。

- 写入先保存同目录临时文件，验证长度、同步并关闭后再 Rename，最后同步目录；
  输入读取、Sync、Close、Rename 失败均向上传播，发布前失败保留旧对象并清理临时文件。
- 底层必须支持文件原子 Rename、文件及目录 Sync。持久性以该 Fs 的实际保证为准；
  MemMapFs 的 Sync 是空操作，不提供磁盘持久化。不忽略不支持 Sync 的错误。
- 同一 root 只使用一个 Afero 实例写入，调用方不得绕过它修改对象。该实例内的
  `PutImmutable` 串行检查与发布；afero.Fs 没有通用的跨进程“不覆盖重命名”操作。
- root 应为由应用管理的可信目录，键不能逃逸 root；不将有外部修改者的符号链接树
  作为隔离边界。`.compactfs-put-` 开头的路径分量保留给临时文件，List 隐藏遗留临时文件。
  root 使用底层 Fs 的平台路径格式，建议绝对路径；对象键始终使用相对 `/` 路径，
  不使用 `s3://` 等 URI，也不预先 URL 转义。
- Put 返回前消费输入，不关闭调用方的 reader；Get 返回的 reader 由调用方关闭。
  取消在复制/读取边界检查，底层 Fs 的阻塞调用仍受其自身取消能力约束。
- 适配器不拥有或关闭传入的 Fs，也不将 afero.File 冒充 `*os.File`。

## S3 用法与边界

```go
objects, err := backend.NewS3(ctx, backend.S3Config{
    URL:    "s3://compactfs-data/volumes/example", // 或 Bucket + Prefix
    Region: "us-east-1",
    // 兼容服务可指定 Endpoint: "https://s3.example.com" 和 AddressingStyle: "path"。
    // 如需显式凭据：AccessKeyID: accessKey, SecretAccessKey: secretKey,
    // 临时凭据还可指定 SessionToken: token。
})
if err != nil {
    return err
}
chunks := &chunk.Store{Backend: objects, Codec: codec.Raw{}}
```

`AccessKeyID`（AK）与 `SecretAccessKey`（SK）必须配对，`SessionToken` 可选。
未显式指定凭据时使用 AWS 官方 SDK v2 的[默认凭据链](https://docs.aws.amazon.com/sdk-for-go/v2/developer-guide/configure-gosdk.html)：
环境变量 `AWS_ACCESS_KEY_ID`、`AWS_SECRET_ACCESS_KEY`、可选 `AWS_SESSION_TOKEN`，
或共享配置、工作负载身份。显式 AK/SK 优先于默认凭据链；库调用也可注入
`Credentials` provider 和 `HTTPClient`，provider 与显式 AK/SK 不能同时配置。
Region 优先使用显式配置和 SDK 配置，均为空时使用 `us-east-1`。

- `URL` 使用 `s3://bucket/prefix`，与单独提供的 `Bucket`/`Prefix` 必须一致；
  URL 中空格、中文等按 URI 编码，禁止 userinfo、查询参数和 fragment，凭据单独传入。
  `Prefix` 与对象键直接传未转义的相对 `/` 路径，禁止反斜杠、绝对路径和越界 `..`。
- `AddressingStyle` 支持 `auto`（默认，SDK 选择）、`path` 和 `virtual`。
  对 endpoint `https://objects.example.com`，path 格式为
  `https://objects.example.com/bucket/prefix/key`，virtual 格式为
  `https://bucket.objects.example.com/prefix/key`。显式 virtual 要求 DNS 名称的 bucket/endpoint，
  TLS 下 bucket 不含点；IP endpoint 选择 path。原有 `UsePathStyle: true` 仍可用，
  与显式 virtual 冲突时直接报错。格式参见 [S3 寻址](https://docs.aws.amazon.com/AmazonS3/latest/userguide/VirtualHosting.html)。
- bucket 必须预先存在；构造函数不创建 bucket，也不修改其策略。对象放入独立的
  `Prefix/` 命名空间，List 自动分页并返回去除该前缀的键，ETag 作为不透明标识。
- `PutImmutable` 使用服务端 `If-None-Match: *`；412 映射为 `ErrExists`，409 冲突及
  其他错误向上传播，交由 SDK 或 chunk 重试。条件写不支持时返回错误，绝不退回覆盖写。
  语义依据 [S3 条件写入](https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes.html)。
- `AcquireOwner` 在同一 PutObject 响应中取得 ETag，`ReleaseOwner` 使用
  `DeleteObject.IfMatch` 条件删除；412 映射 `ErrOwnerLost`，不会退回无条件 DELETE。
  该操作需要 `s3:DeleteObject` 与 `s3:GetObject`，并要求兼容服务真正执行 ETag
  precondition。语义依据 [S3 条件删除](https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-deletes.html)。
- 上传验证长度并发送服务端校验的 `Content-MD5`。可 seek 的输入直接复用；其他 reader
  先以有界内存复制到 `TempDir`（默认系统临时目录），供签名和重试读取。
  临时文件在请求及重试完成或失败后关闭、删除；不关闭调用方的输入。
- 单对象使用原子的 PutObject，最大 5 GiB，不使用 multipart；通常 chunk 远小于此限制。
  Get 返回流由调用方关闭，不提供本地 FD 或文件硬链接导入能力。
- 访问需要对象的 GetObject、PutObject、DeleteObject 权限以及 bucket 的 ListBucket 权限；
  ETag 条件删除还要求 GetObject。Stat/普通删除存在检查通过 HeadObject 完成。
  服务端加密等额外策略需配套授权。
- 切换对象后端不迁移元数据或 raw 缓存。恢复仍需要对应的本地元数据数据库；
  条件对象发布也不提供多个命名空间写进程之间的协调。

S3 自动化测试使用真实 SDK 连接本地 HTTP/TLS 测试服务，覆盖签名、校验、条件竞争、
分页、重试与取消；还验证命令组装、原始/压缩数据提交、禁用缓存后的重开读回和 quota。
这些测试未连接真实云端 bucket。

## 命令与配置

CLI 默认 `--backend-type local`（`disk` 为别名），`--backend` 支持本地根目录，
也可传入 `s3://bucket/prefix` 自动选择 S3。显式选择 S3 时可用
`--backend-type s3 --s3-url s3://bucket/prefix`，或原有 bucket/prefix 参数。
凭据支持 `--s3-access-key-id`、`--s3-secret-access-key`、`--s3-session-token`，
也可写入 TOML 或使用上述 SDK 凭据链；`config show` 的文本/JSON 输出均隐藏这些凭据。
Memory、调用方自定义的 Afero Fs 由嵌入应用注入，不作为 CLI 的持久存储选择。

```bash
compactfs mount --backend-type s3 --s3-bucket compactfs-data \
  --s3-region us-east-1 --s3-prefix files --sync-mode backend /mnt/compactfs

# 兼容服务：按服务配置 endpoint、region 和寻址方式
compactfs blk --backend-type s3 --s3-bucket compactfs-data \
  --s3-endpoint https://s3.example.com --s3-region us-east-1 \
  --s3-addressing-style path --s3-prefix blocks --sync-mode backend

compactfs mount --backend s3://compactfs-data/files \
  --s3-endpoint https://s3.example.com --s3-addressing-style path /mnt/compactfs

compactfs quota show --backend-type s3 --s3-bucket compactfs-data \
  --s3-region us-east-1 --s3-prefix files
```

mount 与 quota 使用 `[storage]` / `[storage.s3]`；blk 使用
`[block.storage]` / `[block.storage.s3]`。参数覆盖对应的 TOML 值，例如：

```toml
[storage]
backend_type = "s3"
metadata = "/data/compactfs/metadata.db"
cache = "/data1/compactfs-cache"

[storage.s3]
url = "s3://compactfs-data/files" # 也可分别配置 bucket 和 prefix
region = "us-east-1"
# endpoint = "https://s3.example.com"
# addressing_style = "path" # auto/path/virtual；旧 path_style=true 仍可用
# access_key_id = "YOUR_ACCESS_KEY_ID"
# secret_access_key = "YOUR_SECRET_ACCESS_KEY"
# session_token = "YOUR_SESSION_TOKEN" # 仅临时凭据需要
# temp_dir = "/data1/compactfs-upload-tmp" # 目录需预先存在

[block.storage]
backend_type = "s3"
metadata = "/data/compactfs/blk-metadata.db"
cache = "/data1/compactfs-blk-cache"

[block.storage.s3]
bucket = "compactfs-data"
region = "us-east-1"
prefix = "blocks"
```

不同实例使用各自的前缀、元数据和 raw 缓存。指定 S3 时本地 `backend` 路径不生效，
元数据和缓存仍按原配置保存在本地。启用写回时默认 local fsync 只确认本地恢复；
`--sync-mode backend` 或 `compactfs sync` 才等待上传与元数据引用提交。
更换 bucket、prefix 或 backend 类型不会自动迁移旧对象，恢复现有命名空间需继续指向原后端。

验证：`CGO_ENABLED=0 GOWORK=off go test ./fs/backend ./fs/chunk`；并发检查使用
`CGO_ENABLED=1 GOWORK=off go test -race ./fs/backend ./fs/chunk`。

## RAID 与 EC 对象阵列

`NewArray(ctx, ArrayOptions)` 组合多个 Backend；成员可混合 Local、S3 和用于测试的 Memory，作为 `chunk.Store.Backend` 注入，FUSE/Afero/NBD 共用。它保护的是**压缩后的对象**，不是 Linux mdraid 或磁盘扇区。

| level | 布局 | 成员要求 | 每组可恢复的成员故障 |
| --- | --- | --- | --- |
| raid0 | 按对象散列条带 | 至少 2 | 0 |
| raid1 | 每个对象完整镜像 | 至少 2 | 镜像数减 1 |
| raid5 | 组内数据片 + 1 校验片 | 至少 3 | 1 |
| raid6 | 组内数据片 + 2 校验片 | 至少 4 | 2 |
| raid10 | 对象条带到两成员镜像组 | 偶数且至少 4 | 每对 1 |
| raid50 | 对象条带到 RAID5 组 | 至少两组，group_size ≥ 3 | 每组 1 |
| raid60 | 对象条带到 RAID6 组 | 至少两组，group_size ≥ 4 | 每组 2 |
| ec | k 数据片 + m 校验片 | 成员数 = k + m | 任意 m |

```go
local, err := backend.NewLocal("/data1/array/member-a")
// 检查 err；remote 可以是 backend.NewS3 创建的另一命名空间。
objects, err := backend.NewArray(ctx, backend.ArrayOptions{
    ID: "my-array-01", Level: "raid1", TempDir: "/data1/array/tmp",
    Members: []backend.ArrayMember{
        {ID: "a", Backend: local},
        {ID: "b", Backend: remote},
    },
})
// 检查 err，然后传入 chunk.Store{Backend: objects, Codec: algorithm}。
```

ID、成员顺序和布局固定在各成员的二进制 superblock 中，重开不能擅自修改。新成员必须使用空的独立目录/bucket prefix；Memory 不持久，不能作为重启后的唯一副本。TempDir 需预先存在，应用在 core 停止之后才释放成员资源。

正常写入要求所有选定成员的分片和提交记录落盘，再确认成功；本地 + S3 镜像的 backend 同步会等待 S3。前台异步性能仍由 core 的 NVMe raw 写回层提供。读取可以在容错范围内降级，校验每片和重建全文；`objects.Repair(ctx, key)` 重建损坏/缺失片和记录，可在更换空成员命名空间后使用原成员 ID 修复。布局变更需要另建阵列并复制逻辑对象，不提供原地 reshape。

`Stat` 要求组内记录完整，必要时补齐中断的复制，因此成员故障期间可能拒绝新写入/去重；已知引用的 `Get` 仍可降级。删除先完整复制 tombstone，再删除分片；旧版本、失败上传留下的孤立分片尚无自动空间回收。阵列的可变 `Put`、`PutImmutable`、`Delete` 和 `Repair` 会在所选组主成员上创建短生命周期 per-object owner marker，覆盖旧记录读取、分片写入、提交记录发布及删除；另一个进程同时修改同一逻辑对象时返回 `ErrArrayBusy`。释放必须使用 acquisition 返回的 owner lease 条件删除；旧 owner 的迟到释放不能删除新 owner marker，失去所有权时返回 `ErrOwnerLost`。同实例不同对象仍并行，同进程不可变竞争等待后按原路径返回 `ErrExists`。锁位于既有 `parts/<layout>/` 名称空间，不进入逻辑 List，不改 superblock、`CPFSAO01` 提交记录、指纹或卷格式；进程崩溃或释放失败会留下 fail-closed 锁，需确认无 writer 后离线清理。旧二进制忽略该锁，不能与新版并发修改；Afero、非 Linux Local 和缺少 `ImmutableOwnerStore` 的自定义叶对阵列可变操作 fail closed。

编码复用 [klauspost/reedsolomon](https://github.com/klauspost/reedsolomon/tree/v1.12.4)，支持无 cgo 构建。逐对象最多使用组宽 × 256 KiB 的编码 stripe，元数据备份不整体读入内存；物理容量还包括 padding、提交记录和校验片，List/Stat 的 Size 返回逻辑编码对象长度。

写入与读回的私有 spool 以固定 1 MiB 池缓冲复制并计算 SHA-256，每次复制结束后归还缓冲；
输入仍只消费一次，文件快照与调用方 Close 删除责任保持。内存随同时复制数增长，不随对象大小增长。

### 阵列配置文件

CLI 的 `--backend-type array` 使用 `[storage.array]`，块模式使用 `[block.storage.array]`。成员只从配置读取，几何和并发参数可由 CLI 覆盖：

```toml
[storage]
backend_type = "array"

[storage.array]
id = "my-array-01"
level = "raid1"
temp_dir = "/data1/compactfs/spool"
parallel = 8

[[storage.array.members]]
id = "nvme"
type = "local"
path = "/data1/compactfs/member-a"

[[storage.array.members]]
id = "s3"
type = "s3"
[storage.array.members.s3]
url = "s3://my-bucket/compactfs-mirror"
region = "us-east-1"
# endpoint = "https://s3.example.com"
# addressing_style = "path"
# 凭据默认使用 AWS SDK 链，也支持 access_key_id / secret_access_key / session_token。
```

通用 EC 额外设置 `level="ec"`、`data_shards=4`、`parity_shards=2`，并配置 6 个成员。RAID50/60 设置 `group_size`。测试成员使用 `type="memory"`；它们随进程退出消失。

每块本地盘可先挂载 XFS，再将各盘上的独立目录配置为 `type="local"` 成员；Array 负责对象级 RAID/EC 聚合，Local 负责文件和目录同步。

SDK 可用 `backend.ArrayConfig.Open(ctx)` 打开同样的成员配置，它会创建配置指定的临时目录。裸 `NewArray` 的 TempDir 则由调用方创建，成员资源也由调用方管理，先停止导出/core 再释放。成员目录或 S3 prefix 不得相同或互相嵌套。

卷元数据另外固定阵列布局指纹，打开其他阵列会报错，即使本地缓存仍命中。元数据迁移、导出和自动备份保留这一绑定；仅切换 TOML 不会迁移数据对象。各成员 ID、顺序和几何不能通过编辑配置在线改变。

离线 CLI 修复：停止挂载后运行 `compactfs array repair -c /path/volume.toml --all`，块卷追加 `--block`；单对象用 `--key`。命令复用存储锁且不启动 worker。Stat/不可变去重还检查各片存在及长度，逐对象修复后不会把尚缺片的其他对象确认成完整副本。

在线后台重建：服务继续读写时运行 `compactfs array rebuild -c /path/volume.toml --state-dir /path/operator-state`（块卷加 `--block`）。它只打开阵列成员，不打开或修复 metadata；state dir 必须显式提供且不能与任何 local 成员目录重叠。`--status` 读取持久进度，`--restart` 才重扫已完成状态。进度 sidecar 是 `compactfs-array-rebuild-state` v1（重建中/完成/失败、游标、计数、最后错误），不属于对象/超级块/分片格式。选中空替换成员的写入在首个对象修复前仍 fail closed；独立条纹全程可写。
2026-12-15 RAID0 raw upload fast path: seekable file representations use `Array.ImportFile` to avoid the array-wide spool; Local same-filesystem members hard-link the durable source and other members perform one direct immutable stream. RAID1/5/6/10/50/60/EC retain independent materialization. This does not change the array record/part format or failure and durability boundaries. See [record](../../docs/writepath-array-import-20261215.md).

## 按路径导入的本地文件

Linux 仍优先从已打开的文件描述符发布普通文件。非 Linux 的路径导入先以 `Lstat` 检查源目录项类型，再执行已有的临时硬链接和 `SameFile` 检查。部分系统会在创建硬链接时跟随源符号链接，只有后一次 inode 比较无法识别这种情况。源路径已移走或最后一项为符号链接时返回 `ErrNotSupported`，上层可从原句柄回退到流式存储。普通硬链接仍用不可覆盖发布，拒绝导入不会占用目标名。

```bash
GOWORK=off go test -race -count=3 ./fs/backend -run '^Test(LocalImport|LocalDescriptor|LocalConcurrentFirstPublish|DirectorySync)'
```

这项检查不改变非 Linux 上的数组成员所有权能力。需要 Linux 目录锁的阵列操作仍然不能使用该后端。

## 本地对象首次发布与同步顺序

`Local.Put` 和 `Local.PutImmutable` 首次遇到分片目录时，先在该目录内写临时文件并核对长度，执行文件 Sync 和 Close，再依次同步叶目录到后端根的每一级，随后才发布最终名称。不可变对象使用不可覆盖的硬链接，可替换对象使用 Rename。发布后仍需完成目标目录的同步才能返回成功。目录缓存只记录已经完成整条确认链的目录。缓存过的路径被移走时继续使用原有的重建和重试逻辑。ImportFile、成员锁、对象格式及跨进程的边界不变。

较早顺序在写临时文件之前就同步了祖先链。调整后，新目录创建和临时文件写入有机会在宿主文件系统的同一轮日志提交中落盘。具体收益随系统和目录复用率变化。取消、临时文件写入失败或目录同步失败都不能发布不完整内容。

```bash
CGO_ENABLED=1 GOWORK=off go test -race -count=5 ./fs/backend -run '^Test(LocalConcurrentFirstPublish|LocalPutRecreatesRemovedCachedDirectory|DirectorySync.*)$'
CGO_ENABLED=0 GOWORK=off GOMAXPROCS=4 go test ./fs/backend -run '^$' -bench '^BenchmarkLocalSmallImmutable$' -benchtime=512x -count=1
```

2026-12-30 在同机 Linux amd64、ext4、Hygon C86、Go 1.26.1 下，相同 48 KiB 原始对象直接交给本地后端，不包含编码和网络。以 `48def204` 为基线，单写入者、六轮交替、每端每轮 512 个不可变对象，结束后重开并逐字节比较。新分片目录的每次耗时中位数从 2.030 降到 1.654 毫秒，六轮均缩短。复用热目录时从 1.426 到 1.447 毫秒。独立的 180 次跟踪包含校准和准备，两版在新目录测试中各记录到 1,285 次成功同步，在热目录测试中各 394 次。没有测量整机断电或跨机接管。

## Linux 不可变对象的无名暂存

Linux 文件系统支持 `O_TMPFILE` 且可使用本进程的文件描述符时，`Local.PutImmutable` 在目标目录创建无目录项的文件，并另开独立的只读句柄。核对写入长度、文件 Sync、写句柄 Close 和首次目录链同步均成功后才用只读句柄链接最终名称。相同键冲突仍返回 `ErrExists`，发布后仍要同步目标目录。发布前强停时，内核在最后一个句柄释放后收回未命名的文件。普通替换写、导入和历史遗留的临时目录项不在此变更范围内。

平台或文件系统不支持无名暂存，或打开只读句柄时无法使用 procfs，就在消费输入前回到同目录命名暂存。如果文件已经写完但描述符链接受限，则从只读句柄起点重放一次命名暂存，仍使用不可覆盖的硬链接。遇到资源耗尽、数据写入或同步错误时返回错误。命名回退路径仍可能在强停后留下未发布文件。取消只在发布前中止，不能用取消省略已发布对象的目录同步。

```bash
CGO_ENABLED=0 GOWORK=off go test -count=3 ./fs/backend -run '^TestLocal(InterruptedImmutableLeavesNoTemporaryName|StagePublicationBoundaries|ConcurrentFirstPublish)$'
CGO_ENABLED=1 GOWORK=off go test -race -count=3 ./fs/backend -run '^Test(Local|DirectorySync)'
```

2026-12-31 在 Linux amd64、ext4、Go 1.26.1 上中断真实子进程。旧路径在第一段数据写完后留下一个未发布文件，修复后五次均无目录项，重写与重复发布核对通过。独立上游的普通用户后端测试通过 147 个顶层用例，跳过 7 个设备故障、历史程序和辅助入口。

同一台测试机，固定单写入者、四个 Go 调度线程、无编码、无网络和缓存层，按先后交替的六轮中位数比较内置版本修复前后。每轮 4 KiB 新目录和同目录各 384 个对象，256 KiB 新目录 192 个，计时后逐个读回。对应吞吐变化为 −0.03%、+3.9%、−3.1%，P95 变化为 +6.9%、−9.9%、−0.4%。256 KiB 的 P99 从 5.37 增到 8.00 毫秒，样本较少。此修改用于消除未发布残留，不承诺吞吐或尾延迟改善。

### 独占卷的空分片目录

`Local.PruneEmptyShardLeaves` 只供已完成盘点且持有发布屏障的独占卷使用。Linux 和 macOS 使用已打开的父目录与 `AT_REMOVEDIR` 逐个尝试移除 `chunks/xxh3-128/aa/bb` 中符合命名的空叶目录。逐层比对磁盘上的实际目录名，不接受大小写别名或符号链接。保留普通文件、链接、非空目录及非标准目录。删除后同步父目录，清除该叶目录的持久化与合并同步状态。相同地址再次发布时重新确保持久化。其他系统返回 `ErrNotSupported`。调用顺序见[独占维护](../../docs/private-local-reclaim.md#空分片目录)。
