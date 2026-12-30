# Chunk 对象 RAID / EC

阵列位于编码对象与叶 backend 之间：`raw cache → codec → backend.Array → Local/S3/Memory`。
内容寻址和去重仍由 chunk.Store 负责；编码不小于原数据时保存 raw，再做镜像或 EC。
元数据在本地 bbolt/Pebble 中，自动备份同样经过阵列保护。

支持 RAID0、RAID1、RAID5、RAID6、RAID10、RAID50、RAID60 和通用 k+m EC。
成员可以混用不同介质，例如 RAID1 的本地盘 + S3，或 EC 的多个本地盘 + 多个 S3 prefix。
独立 XFS 挂载点内的目录可作为 Local 成员；Array 不创建文件系统，也不改变对象散列、SHA-256、spool 和提交记录的确认边界。成员 TOML 见 [backend 指导](../fs/backend/README.md#阵列配置文件)。
引导和非交互命令见[创建文件系统](setup.md)，完整布局表、TOML 和 SDK 参数见[backend 指导](../fs/backend/README.md#raid-与-ec-对象阵列)。

| 布局 | 数据占用估算（编码后） | 故障恢复 |
| --- | --- | --- |
| RAID0 | 1 倍 | 无冗余 |
| RAID1 | 成员数倍 | 至少留一完整副本 |
| RAID5 | n/(n-1) 倍 | 任意 1 成员 |
| RAID6 | n/(n-2) 倍 | 任意 2 成员 |
| RAID10 | 2 倍 | 每对最多丢 1 |
| RAID50 | g/(g-1) 倍，g 为每组宽度 | 每组最多丢 1 |
| RAID60 | g/(g-2) 倍 | 每组最多丢 2 |
| EC k+m | (k+m)/k 倍 | 任意 m 成员 |

实际还包括小对象 padding、提交记录、superblock 和 tombstone。
RAID0 是按对象散列分布；RAID10/50/60 按对象选择固定子组，组内镜像或校验，
不是磁盘扇区级 mdraid。混合介质的空间均衡取决于对象与成员布局，不会自动按不同成员容量加权。

## 容量与 df

FUSE 的 `Statfs` 复用 core.StatFS，默认以 `logical` 模式显示命名空间逻辑占用，可切换为 `physical` 查看底层文件系统。用 `df -Th /cpfs` 查询挂载容量：

| 模式与配置 | 总量 | 空闲 / 普通用户可用 |
| --- | --- | --- |
| logical，有 quota | quota | `max(quota - logicalUsed, 0)` |
| logical，无 quota 且物理空间已知 | `logicalUsed + physicalFree` | 物理空闲 / 物理可用 |
| logical，无 quota 且物理空间未知 | 已知 logicalUsed | 0 / 0；空卷容量仍未知 |
| physical | 物理池总量 | 物理空闲 / 物理可用；不被 quota 遮盖 |

无 quota 的 logical 模式使 `df` 的 Used 对应命名空间逻辑文件大小；总量会随逻辑量和物理占用变化，不是固定压缩倍数的容量预算。逻辑统计单位为 1 字节，inode 容量保持未知；physical 统计单位为 4096 字节，支持时返回物理 inode 计数。 FUSE `statfs.f_bsize` 始终为 4096，表示首选 I/O 粒度；`f_frsize` 使用上述统计单位，`df` 按 `f_frsize` 换算容量，因此 logical 模式仍保留单字节配额和非块对齐用量的精度。

Linux 和 macOS 的 Local 可报告所在文件系统的物理空间。macOS 的容量查询不改变阵列可变操作对成员所有权的要求。RAID0 在所有成员都能报告空间时，按文件系统 ID 去重汇总。多个成员目录或 Prefix 位于同一文件系统时只计一次。其他阵列布局或不支持容量查询的 backend，其物理容量保持未知，不用简单相加推算镜像或 EC 容量；真实 I/O 错误会返回给调用方。

物理统计包括同一文件系统的其他使用者，不能当作当前命名空间的逻辑用量，也不承诺压缩后还能写入多少数据。RAID0 按对象散列，某个成员写满时，即使汇总仍有空闲空间也可能写入失败。

已有 `QuotaBytes` / `option.WithQuotaBytes` 大于零时，logical 模式显示独立额度，不与物理池取较小值；physical 模式仍显示真实物理空间。两种模式都只影响显示，不扫描对象、不等待后台上传，不改变配额准入、卷格式和持久化确认。

CLI 使用 `--statfs-mode logical|physical`，TOML 使用 `[storage] statfs_mode = "logical"`，blk 对应 `[block.storage]`。SDK 使用 `option.WithStatFSMode("physical")` 或 `Config.StatFSMode`，再通过可选 `core.StatFSProvider` 查询；afero.Fs 没有原生 Statfs 接口，应用直接查询所持 core。NBD 对外容量仍是持久化的卷几何，guest 文件系统的 `df` 不使用 backend 物理池统计。远程 Access 尚无容量 RPC，保持未知。

## 持久化、故障与布局

成员必须是独立命名空间，目录、bucket prefix 不允许相同或互相嵌套。
同一物理盘上的两个目录不提供磁盘故障保护；S3 不同 prefix 也不自动代表独立服务故障域。
Memory 内容随进程退出消失，只用于测试。

一个阵列原先把可变写入限定为单 writer；现在 `Put`、`PutImmutable`、`Delete` 和 `Repair`
会在所选组的主成员上条件创建一个短生命周期 per-object 锁，覆盖读取旧表示、分片发布、
提交记录复制和删除。另一个独立进程正在修改同一逻辑对象时，可变操作返回 `ErrArrayBusy`；
同实例不同对象仍可并行。同进程的不可变竞争会等待当前表示后再按原条件发布返回 `ErrExists`。
锁对象位于既有 `parts/<layout>/` 命名空间，不进入逻辑 List，也不改 superblock、提交记录或卷格式。
若进程在持锁时崩溃或释放失败，锁会保留为 fail-closed 标记；必须先确认没有写进程，再离线清理该物理锁。
旧二进制不认识锁对象，不能与新版并发修改同一阵列；Afero 叶的跨进程保证仍受其自身单写实例约束。
残留锁必须由运维先停止所有本地和分布式 writer，再诊断和精确清理；owner marker 没有身份或
TTL，工具不能据此判断 writer 是否死亡。`array lock inspect` 在 metadata writer lock 下以
`meta.OpenReadOnly` 检查已存在的阵列和卷身份，不初始化缺失数据库、不创建/更新 Pebble
`LOCK`、不修复 native 崩溃尾，并输出主成员、物理 lock key、marker SHA-256 与长度；
`array lock remove` 需要该 SHA-256 和 `--yes`，会重新 inspect 并按 opaque marker 条件删除，
marker 已变化时返回 `ErrOwnerChanged` 并保留替代者；FIFO、设备、目录等非普通 marker 无阻塞
拒绝。该流程不是在线 takeover，也不能 fence 仍在执行的旧 writer。配置了活动本地 core/mount
时命令拒绝执行；其他机器上的 writer 必须由运维显式停写。
新写入要求所选组全部成员完成分片和记录持久化，任一失败就报错，
上层可保留 raw 缓存并重试。混合 S3 的后台排空速度受远端服务约束。
已提交对象可降级读取；每片 SHA-256 检测损坏并重建，最终再次校验全文。
已知引用的读取不会因某个成员故障改用错误的对象表示。

阵列 ID、成员 ID/顺序与几何在成员 superblock 中固定，并另外绑定到元数据库；
仅编辑配置不能切换现有卷的阵列布局。更换故障成员需保留其 ID/位置并使用空命名空间，
然后离线修复全部对象：

```bash
fusermount3 -u /mnt/my-volume
# 保留成员 ID/顺序，仅将故障成员 path/prefix 改到空的新存储：
cpfs array repair -c /data1/my-volume.toml --all --timeout 1h
# 块模式：追加 --block；单对象：用 --key 'chunks/...' 代替 --all。
cpfs array lock inspect -c /data1/my-volume.toml --key 'chunks/...' --json
cpfs array lock remove -c /data1/my-volume.toml --key 'chunks/...' \
  --fingerprint '<inspect 输出的 SHA-256>' --yes
# 对配置中的条件后端执行显式写/删能力探测：
cpfs array lock probe -c /data1/my-volume.toml --yes --json
cpfs mount -c /data1/my-volume.toml
```

修复命令取得元数据所有权锁，活动挂载时拒绝执行，不启动编码 worker。
本地元数据丢失时也能先修复 backend 再用 rebuild 恢复；存在元数据则核对阵列身份。
SDK 的对应入口为 `Array.Repair(ctx,key)`。现有版本不提供在线扩缩容或原地 reshape。

`Stat` 会检查全部所选分片存在及长度，再检查组内提交记录并补齐中断复制，所以故障时可能拒绝新写入或去重；
`Get` 可以从现有有效片恢复。删除先提交 tombstone，避免 fallback 读取使删除对象复活。
失败上传和历史表示留下的孤立物理片尚无自动 GC。
List/Stat 返回的 Size 是编码后逻辑对象长度，quota 也不等于加入校验片后的物理账单。

## Go / Afero / FUSE / blk

```go
objects, err := cfg.Open(ctx) // cfg 是 backend.ArrayConfig
if err != nil { return err }
storage, err := core.New(option.Config{},
    option.WithMetadata(meta.Options{Path: "/data1/my-volume/metadata.db"}),
    option.WithChunks(&chunk.Store{Backend: objects, Codec: algorithm}),
    option.WithMetadataBackup(option.MetadataBackupConfig{}),
)
// 检查 err，再选择 compactafero.New、compactfuse.Mount 或 blk.Open。
```

共用选项与生命周期见 [fs/option](../fs/option/README.md)；
`ArrayConfig.Open` 构造 Local/S3/Memory 成员并按配置创建临时目录，不持有需要单独关闭的常驻连接。直接 `NewArray` 借用传入成员；应用先停止导出、关闭 core，再释放自己拥有的成员资源。
同一元数据库不能同时由独立 Afero 与 CLI mount 进程写入，切换导出先正常关闭前一个入口。

## 已验证范围

后端测试覆盖全部布局、小对象/多 MiB 对象、成员离线、损坏重建、
并发不可变发布、失败上传不发布以及成员替换。Local + S3 镜像使用本机签名 S3 协议测试服务，
没有连接真实外部云服务。三个导出共用 EC 的 gzip 读写、无旧缓存降级读和错阵列拒绝已覆盖。

2026-11-04 在 /data1（NVMe XFS）完成全部 9 种布局的真实 FUSE 流程：后台挂载、raw/gzip 写入、显式 backend sync、按容错能力移走成员、新缓存降级读、离线修复、从 backend 重建 metadata.db，再重挂读写。RAID10/50 对每个组分别丢失 1 个成员，RAID60 对每组分别丢失 2 个成员，校验全部通过。
复现、完整结果和限制见[实机验证记录](storage-arrays-validation-20261104.md)及[原始 JSON](storage-arrays-validation-20261104.json)。

并发可变对象锁的修复前复活复现、八种布局真实 Local 回归、独立子进程竞争和剩余边界见
[Array 多 Writer 锁验证](array-multiwriter-lock-validation.md)。

以下为保留的历史测试，所用 SPDK 实现与旧工具见[归档](spdk-archive.md)。2026-11-11 的五盘独立 NVMe 测试分开记录 XFS direct fio、Array 对象 API 和 FUSE。旧[性能对照](xfs-array-raid0-performance-20261111.md)的 SPDK 列使用原生服务自身多盘聚合；复用同一 `backend.Array`、只替换五个 Local/SPDK 叶成员的比较见[后续实测](spdk-array-raid0-performance-20261111.md)。RAID0 仍是对象散列分布且无冗余；两条 Array 路径保留相同 spool、SHA-256 和提交记录，不能用裸设备吞吐推算 FUSE，也不能把不同聚合实现的差值解释成叶 backend 收益。

原生服务有界双槽、GET 合并和 DMA 复用的后续[三轮交错 A/B](spdk-array-optimization-20261111.md)固定 Go 产品与五个单盘 store，仅更换原生二进制；该结果与历史 Local 参照分开。

成员在启动时无法打开（例如本地目录 I/O 失败）也可以降级读取；它不会被当成可写空目录。介质/凭据恢复后须重新打开配置执行离线修复，再重挂。所有成员均不可用时拒绝启动。

枚举要求每个条带组至少有一份有效成员目录；丢失完整组时会报错，空替换盘不会让不完整列表变成成功。物理提交记录损坏使枚举失败时，可用已知逻辑 key 执行单对象 Repair，修复后重新枚举。
