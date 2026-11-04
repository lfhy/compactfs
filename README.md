# compactfs

`compactfs` 是一个纯 Go 的压缩、去重存储项目，提供 FUSE 文件模式、NBD 块存储模式和应用内 `afero.Fs` 接口。三种入口复用同一套 chunk、NVMe 缓存、codec 和 backend：

```text
前台：FUSE 文件 / NBD 块设备 -> raw chunk 聚合 -> 有界的 NVMe 写入队列
fsync：等待原始缓存落盘 + 本地元数据同步
后台：磁盘任务引用 -> 算法 worker -> 压缩 chunk -> backend
读取：原始缓存范围读取 -> 编码对象缓存 -> backend 解码
```

CLI 挂载时，算法默认由独立的常驻 worker 进程执行。Linux 原始写回通过 Unix socket 传递只读文件描述符，worker 映射缓存文件，省去完整输入 chunk 的 IPC 复制；压缩输出和解码仍使用有界二进制 body。
挂载自动拉起和监督 worker，也可连接外部服务；指定独立 worker 二进制后可以单独升级算法，无需卸载 FUSE。
启动、升级、协议兼容性和实机验证见[算法 worker 指导](docs/worker.md)。

压缩后 chunk 通过内容哈希去重并保存到 backend。文件元数据通过可插拔 `meta.Engine` 持久化；CLI 支持本地 bbolt/Pebble，auto 新库默认 bbolt，不再重放无限增长的 append-only 操作历史。inode 属性、目录索引和文件 chunk 引用按独立二进制记录保存，更新一个 chunk 不会重写整个文件 manifest。bbolt 的高并发命名空间更新先进入有界异步队列，随后按 100 µs 窗口、最多 256 条合入一个 bbolt 事务；内存索引在队列接收后发布，后台每 50 ms 合并 fsync，显式 `fsync` 或 `compactfs sync` 会穿过队列并等待数据库同步。旧 `metadata.log` 不自动读取或迁移，需要新建 `metadata.db`。压缩 codec 支持纯 Go gzip/LZ4/Zstd/MinLZ 和 FPGA 算法；FUSE 和存储路径不依赖 cgo。

backend 提供 Local、Memory、Afero 和 S3。CLI 默认使用本地磁盘，可通过
`--backend s3://bucket/instance` 选择 S3 或兼容服务；也支持独立 bucket/prefix 参数。
mount、blk 和 quota 共用 AK/SK/token、endpoint 和寻址格式配置。活动元数据与写回缓存保存在本地；元数据默认定期生成可独立恢复的 backend 快照，
构造接口、凭据与 TOML 示例见[后端使用说明](fs/backend/README.md)。

元数据自动备份、离线空间回收和丢库恢复见[元数据维护](docs/metadata.md)：默认每 5 分钟备份、每卷保留 7 份；`metadata export/import/migrate` 支持 bbolt/Pebble 双向转换，`backup list/create`、`compact`、`rebuild` 提供显式维护入口。

项目仍在逐步实现中。当前仓库约定：根目录 `main.go` 是 daemon 入口，不使用 `internal` 包，所有可复用组件都放在公开子包中。

开发维护先读 [AGENTS.md](AGENTS.md)，具体目录、架构、数据流程和技术选型见[项目地图](codemap/README.md)。各分层目录均有自己的开发指南，按一个逻辑变更一步一 commit 维护。

Go 应用可以导入 `github.com/lfhy/compactfs/export/afero`，用 `New(storage)` 直接适配现有
`*core.FileSystem`，无需挂载。完整实现 `afero.Fs` / `afero.File`，可配合 `afero.ReadFile`、
`WriteFile`、`Walk` 及 `NewIOFS` 使用，见[应用内文件系统指导](export/afero/README.md)。

`compactfs blk` 零配置导出一个 100 GiB 稀疏卷，可直接挂接为 Linux `/dev/nbdN`，在上面创建 ext4/XFS 等文件系统；不需要先挂 FUSE。支持 Unix socket/TCP、多连接、FLUSH、FUA、TRIM、WRITE_ZEROES 和只读导出。启动、配置、持久化边界与 SDK 示例见[块存储指导](docs/block.md)，实机验证见[块设备验证记录](docs/benchmark-block-20261102.md)。

使用 `sudo bin/compactfs blk --device /dev/cpblk01 --cache /data1/compactfs-blk-cache` 可自动选择空闲 NBD 并发布 `/dev/cpblk01` 设备别名，一条命令完成导出及挂接。
完整 10 GiB 的不压缩、CPU/四核 FPGA gzip、64 KiB/4 MiB chunk 对比，以及 ext4、mdtest 结果见[块存储性能实测](docs/benchmark-block-performance-20261102.md)。百万个 0/4 KiB 文件、四层目录、raw FUSE 与原生 XFS 的对照、日志增长和重放开销见[百万小文件实测](docs/benchmark-smallfiles-20261104.md)。

FPGA gzip 读回新增纯 Go 固定 Huffman 快速解码：同一份 10 GiB 数据交替读取三轮，
关闭 raw SSD cache 后的 ext4 读取中位数从 834 提高到 1164 MiB/s，解码 worker
CPU 时间减少 31%。内存单路/四路解码、兼容性和复现条件见[解码优化实测](docs/gzip-decode-20261102.md)，
公开解码接口可直接使用 [`decoder.Gzip`](codec/decoder/README.md)。

公开包的模块路径是 `github.com/lfhy/compactfs`；gzip 只是 `codec` 包中的一个算法实现，存储层会按 chunk 的 `Ref.Codec` 选择 gzip、LZ4、Zstd、MinLZ 及其 FPGA 格式或 raw。新版独立 worker 支持 `--codec fpga-auto` 跟随可切换固件，构建与使用见[多算法固件指导](docs/multialgo-firmware.md)。
四种镜像在同一挂载切换、CPU 回退和关闭缓存后的混合读取结果见[多算法实测](docs/benchmark-multialgo-20261101.md)。
压缩组件与纯 Go 编码器的同数据集吞吐、压缩比和 CPU 占用见[算法性能对照](docs/benchmark-algorithms-20261101.md)。
新版 LZ4/Zstd 的组件吞吐和同一挂载切换固件后的冷读验证见[固件优化实测](docs/algorithm-optimization-20261101.md)。
MinLZ、S2、Snappy 的速度与空间取舍，以及 FPGA 数据通路限制见[新算法候选实测](docs/algorithm-candidates-20261101.md)。
MinLZ CPU 编码、FPGA worker、回退和历史对象读取见[MinLZ 使用说明](docs/minlz-worker.md)；250 MHz 板测与 gzip 对照见[MinLZ FPGA 实测](docs/benchmark-minlz-fpga-20261101.md)。新增依赖要求 Go 1.25，仍不使用 cgo。

新卷可以用 `--chunking fastcdc`（别名 `cdc`）启用按内容分块，默认 `fixed`。前台继续以 `--chunk-size` 的 raw 窗口聚合写入，后台按内容切成可变子块、分别去重和压缩；支持 gzip/FPGA/raw，随机改写和稀疏文件复用原缓存路径。参数、边界和 `/data1` 验证见[内容分块说明](docs/chunking.md)。

使用 `--codec none`（别名 `raw`）关闭新数据压缩：跳过预测、算法 worker 和编码缓冲复制，继续使用分块去重、原始写回缓存和异步 backend 提交。旧压缩对象按其记录格式解码，去重命中旧对象时复用已有表示，不会重写历史数据。作为库使用时选择 `codec.Raw{}`。

## 公开子包

目录与依赖边界见[项目结构说明](docs/layout.md)。

- `fs/core`：共享文件读写引擎，供导出协议和应用内接口复用，不使用 go-fuse 或 afero 类型。
- `fs/option`：三种导出共用的配置与 `With*` 选项；分块、缓存、备份、配额及同步等在 core 创建时配置一次，见[选项对照与示例](fs/option/README.md)。
- `fs/meta`：可插拔事务引擎、默认 bbolt 数据库、文件树、inode 和 chunk 引用，包名为 `meta`。
- `fs/format`：版本化卷格式标记，固定 chunk 边界、哈希与 codec 注册表版本。
- `fs/chunk`：chunk 标识、fixed/FastCDC 分块、去重键、有序子块 manifest 与对象提交。
- `fs/backend`：对象存储契约、本地目录、内存、Afero 与 S3 实现，见[后端使用说明](fs/backend/README.md)。
- `fs/cache`：可选的编码对象读缓存。
- `fs/cache/reader`：解码块内存缓存、同块加载合并和有界预取。
- `fs/cache/writer`：持久化原始 chunk，保护脏数据并保留已上传的热数据。
- `fs/quota`：实时配额检查，以及逻辑容量、chunk 用量、缓存与压缩比统计。
- `codec`：组合 encoder/decoder，提供存储与 worker 接口、FPGA 调度和自动回退。
- `codec/encoder`：gzip/LZ4/Zstd/MinLZ/raw 编码接口、统计信息和纯 Go 实现。
- `codec/decoder`：对应格式的纯 Go 解码实现，含 gzip 固定 Huffman 快速路径。
- `codec/worker`：独立算法进程、Unix socket 编解码代理和进程监督。
- `utils`：通用任务池，以及目录创建和持久化同步辅助函数。
- `export/fuse`：FUSE 节点、挂载和 splice 回复处理。
- `export/blk`：稀疏块卷与 NBD 服务端、客户端及内核挂接，无需 cgo 或 `nbd-client`。
- `export/afero`：应用内 afero.Fs/File 适配、路径与打开句柄管理，可桥接标准库 io/fs。

有 SSD cache 时默认启用原始数据写回：小请求先合并成 raw chunk，由本地工作池并发哈希、持久化到 NVMe 并提交 staged 元数据事务，再由另一个后台队列压缩和上传。本地写入队列有界，压缩队列只持有磁盘引用；缓存尚有空间时，前台无需等待压缩队列排空。FUSE 启用异步 direct I/O 和并发 direct writes，并跟踪乱序写入的覆盖范围。

不同 chunk 的缓存落盘可以并行，同一 hash 合并写入；原始缓冲池最多保留 64 MiB 空闲内存供复用（chunk 更大时保留一块）。复用缓冲按写入覆盖范围补零，完整覆盖可跳过清零，稀疏区域在读取或提交前初始化。缓存复用分片目录 FD，并合并并发目录同步，持久化完成后才发布引用。后台通过只读文件映射提交原始数据，继续校验内容哈希。raw 表示与本地 backend 位于同一文件系统时，backend 直接以独立硬链接接收不可变文件，避免同盘再写一份；不满足条件时自动退回普通提交。删除干净缓存不影响 backend 对象。

`fsync` 默认保证本地原始缓存和元数据可恢复；`compactfs sync /mnt/compactfs` 等待后台压缩和后端提交全部完成。需要每次 `fsync` 都等待 backend 时使用 `--sync-mode backend`。尾块由 `Flush`、`Release`、`Fsync` 或空闲后台检查点提交；可变 raw 缓冲受 `write-queue` 数量约束。禁用 cache 或使用 `--writeback=false` 时继续使用原有压缩后提交路径，`fsync` 等待 backend。

原始缓存命中时支持按范围读取，并通过 fd 交给 go-fuse 的 splice 路径；4 KiB 热随机读无需整块解压。backend 读取使用共享解压缓存、同块请求合并与有界顺序预取，加载和解压在文件锁外执行，详见[读取配置](docs/read.md)。容量分配和恢复流程见[原始数据写回说明](docs/writeback.md)。

内容寻址统一使用 XXH3-128：单次扫描原始 chunk，生成 32 个十六进制字符，backend 按 `chunks/xxh3-128/ab/cd/<hash>` 分片，`stat` 显示算法名。它是非密码学的 128 位哈希；数据完整性仍由后台重新计算内容哈希及 codec 校验保证。卷的 chunk 边界、哈希、结构版本和 codec 注册表版本记录在 `format/volume`，每个 chunk 另存实际压缩格式；切换 `--codec` 后仍能解码历史对象。未知格式不会回退到当前算法，详细字节布局见[持久格式](docs/format.md)。当前卷格式和 codec 注册表为 v2，元数据 schema 为 v3（持久 parent/name 目录索引）；不读取旧 schema，需要新建开发卷。当前为开发版本，不兼容旧的四路 xxHash64 / SHA-256 存储，也不自动认领缺少格式标记的旧 chunk 元数据；测试时使用新建的 backend、metadata 和 cache 目录。产品可 `CGO_ENABLED=0` 构建，最低 Go 版本为 1.25。

FPGA codec 需要匹配且已验证的 XDMA / packetizer 协议。原有 `fpga` / `fpga-gzip` 路径在硬件失败时回退 gzip level 1；新多算法 worker 按对应的 CPU 算法回退。gzip、LZ4、Zstd、MinLZ 均支持 `CGO_ENABLED=0`。正式依赖保持 `fpga-gzip v0.0.2`，新多算法 worker 通过临时 modfile 引用新版 SDK；库不修改宿主 `GOMAXPROCS`。XDMA 句柄按 chunk 打开并关闭，便于排空任务和切换固件。部署时参考 SDK 的 [XDMA 驱动补丁与安装指导](https://github.com/lfhy/fpga-gzip/blob/main/docs/driver-install.md)。每个 chunk 的 `Ref.Codec` 单独记录表示，读取按保存的格式选择解码器。

异步 chunk worker 默认对单次压缩和 backend 提交最多尝试 3 次；原始写回层在一次尝试最终失败后仍保留脏数据，并继续退避重试。后台提交成功且元数据持久化后才解除原始 chunk 的保护；原始数据继续作为读缓存，仅在需要空间时淘汰。脏缓存占满时才向前台施加容量反压。

如果压缩结果不小于原始 chunk，chunk store 会直接保存原始字节并把引用标记为 `raw`，读取时跳过解压。FPGA 事务失败会在同一个异步 worker 中回退对应的纯 Go 编码器，再按大小规则选择压缩或 raw 表示。去重命中旧对象时，chunk store 按大小和 gzip/LZ4/Zstd/MinLZ 帧头识别实际表示，切换主 codec 后继续复用原对象。

算法 worker 默认先分散取样 128 KiB，使用纯 Go Deflate level 1 预测收益；样本输出/输入达到 0.94 时，直接返回 raw，省去整块 CPU/FPGA 压缩。每个 chunk 独立判断；预测选项和 `stat` 跳过指标见[压缩预测指导](docs/compressibility.md)。

## CLI 与 quota

根目录的 `main.go` 提供 `mount`、`blk`、`worker`、`quota`、`format`、`metadata`、`backup`、`compact`、`rebuild`、`config`、`stat`、`log` 和 `sync` 子命令。零配置时默认读取 `~/.compactfs/config.toml`，目录不存在时会在 `config set` 时自动创建，也可以用 `--config` 指定其他文件：

```bash
# 查看逻辑用量、去重后的 chunk 用量、backend/cache 用量和压缩比
compactfs quota show --backend /data/compactfs/backend \
  --metadata /data/compactfs/metadata.db --cache /data1/compactfs-cache

# 只查看压缩比，或输出机器可读 JSON
compactfs quota ratio --backend /data/compactfs/backend --metadata /data/compactfs/metadata.db
compactfs quota show --config /etc/compactfs.toml --backend /data/compactfs/backend --json

# 设置 FUSE 逻辑容量上限；0 表示取消上限。省略 --config 会写 ~/.compactfs/config.toml
compactfs quota set --limit 100GiB
compactfs quota set --config /etc/compactfs.toml --limit 0

# 查看和修改默认配置
compactfs config path
compactfs config show
compactfs config set --backend /data/compactfs/backend --metadata /data/compactfs/metadata.db --cache /data1/compactfs-cache
compactfs config set --quota 100GiB
compactfs config set --key storage.backend --value /data/compactfs/backend

# 查看持久卷版本、chunk 边界、哈希与已引用 codec；挂载期间需先停止服务
compactfs format --metadata /data1/compactfs/metadata.db
compactfs format --metadata /data1/compactfs/metadata.db --json

# 启动一个 FUSE 挂载；backend、metadata、cache、codec 等参数可写入
# ~/.compactfs/config.toml，也可以在命令行覆盖
compactfs mount /mnt/compactfs
compactfs mount --backend /data1/compactfs/backend \
  --metadata /data1/compactfs/metadata.db --cache /data1/compactfs/cache \
  --cache-bytes 200GiB --codec gzip /mnt/compactfs

# 不压缩，仍保留 NVMe 原始缓存、去重和异步提交
compactfs mount --codec none --backend /data1/compactfs/backend \
  --metadata /data1/compactfs/metadata.db --cache /data1/compactfs/cache /mnt/compactfs

# 也可将不压缩设为默认模式
compactfs config set --key compression.codec --value none

# 使用 XDMA FPGA gzip；设备路径也可以写进 ~/.compactfs/config.toml
compactfs mount --codec fpga \
  --fpga-user-device /dev/xdma0_user \
  --fpga-h2c-device /dev/xdma0_h2c_0 \
  --fpga-c2h-device /dev/xdma0_c2h_0 /mnt/compactfs
```

`quota set` 写入 TOML 的 `[fuse] quota_bytes`。挂载时将这个值传给 `core.Config.QuotaBytes`，FUSE 写入会按所有普通文件的逻辑大小检查，超过上限返回 `ENOSPC`；压缩比例不会改变 quota 的语义。统计命令中的 `compression_ratio` 是唯一引用 chunk 的原始大小除以存储大小，cache 是独立持久缓存，backend 成功后仍会保留。

## 挂载诊断

每次通过 `export/fuse.Mount` 挂载都会在 `~/.compactfs/run/` 创建权限为 0600 的 Unix socket。`stat` 和 `log` 命令通过这个 socket 查询运行中的挂载，不会扫描 backend，也不会打断写回：

```bash
# 一次性查看 FUSE、队列、压缩、cache 和 backend 的累计统计
compactfs stat /mnt/compactfs

# 持续刷新；--json 适合脚本采集
compactfs stat --watch --interval 1s /mnt/compactfs
compactfs stat --json /mnt/compactfs

# 查看最近写回事件；--follow 持续跟踪，--errors 只看错误
compactfs log --tail 200 /mnt/compactfs
compactfs log --follow --errors --interval 1s /mnt/compactfs
compactfs log --path example.bin /mnt/compactfs

# 等待后台压缩和 backend 提交完成
compactfs sync --timeout 10m /mnt/compactfs
```

`stat` 的 `fuse_metadata` 报告独立 lookup/getattr/opendir/readdir/readdirplus/getxattr 请求，READDIRPLUS 内部属性填充不重复计为 Lookup。比较操作前后计数可以区分 VFS 缓存命中和实际 daemon 请求；FUSE 当前未实现 xattr，GetXAttr 返回不支持并由内核记忆。

`stat` 会报告原始缓存的 dirty/clean 用量、容量等待时间、`fsync` 模式及后台 pending 深度；编码对象 cache 的计数与原始写回缓存分别输出。结合 `encode_nanos`、`backend_put_nanos` 可以区分前台缓存写入与后台压缩/提交；`backend_import_bytes` 报告导入文件的数据量，`codec_worker.file_output_requests/bytes` 报告共享输出文件请求和编码字节，`write_buffer_allocations/reuses` 报告原始缓冲复用，`encode_buffer_allocations/reuses/pool_bytes` 报告 FUSE 编码输出缓冲的分配、复用和空闲容量，`read_cache` 报告共享解压缓存、并发合并和预取。`log` 保留最近 4096 个事件和重试错误；`/goroutines` 端点可用于抓取 Go goroutine 栈。

配置文件可以只写需要覆盖的项；完全不写时会使用 `~/.compactfs/backend`、`~/.compactfs/metadata.db` 和 `~/.compactfs/cache`：

```toml
[storage]
backend_type = "local" # 或 s3，S3 配置放入 [storage.s3]
backend = "/data/compactfs/backend"
metadata = "/data/compactfs/metadata.db"
cache = "/data1/compactfs-cache"
cache_bytes = "100GiB"

[storage.backup]
enabled = true
interval = "5m"
timeout = "10m"
retain = 7
prefix = "metadata/backups"

[writeback]
enabled = true
bytes = "0" # 自动分配 cache_bytes 的 80%，其余给编码读缓存
sync_mode = "local" # backend 表示 fsync 也等待远端提交
workers = 8
write_queue = 128

[read]
cache_bytes = "128MiB" # 解压内存缓存；0 禁用
workers = 4
ahead = 4 # 顺序预取块数；0 禁用
raw_refill = true # 有界异步回填 raw SSD 缓存

[compression]
codec = "gzip"
gzip_level = 1
zstd_level = 1
chunk_size = "4MiB" # raw 聚合/寻址窗口
chunking = "fixed" # 新卷可选 fastcdc
chunk_min = "0" # CDC 子块参数，0 自动；fixed 保持 0
chunk_avg = "0"
chunk_max = "0"

[worker]
mode = "auto"
max_procs = 4
concurrency = 4
timeout = "30s"
check = "deflate"
sample_size = "128KiB"
deflate_ratio = 0.94
entropy_threshold = 7.90

[fpga]
cores = 1 # 已验证四核 shell 可显式设为 4，需新版 SDK worker
user = "/dev/xdma0_user"
h2c = "/dev/xdma0_h2c_0"
c2h = "/dev/xdma0_c2h_0"

[fuse]
quota_bytes = 107374182400
```

缓冲覆盖、目录 FD 复用、算法 worker 输入 FD 和输出缓冲池的 `/data1` 10 GiB 实测见[最新基准](docs/benchmark-fd-20261031.md)：缓存与 FD 阶段的不压缩写入三轮中位数提高约 7%–9%，CPU gzip 的 0% / 50% 输入分别提高约 27% / 18%。随后独立对照输出缓冲复用，CPU gzip / 50% 写入从 1482 提高到 1661 MiB/s，FUSE CPU 用时下降约 48%。FPGA 的前台写入和后台压缩提交分别记录，不能把缓存突发速度当作持续压缩吞吐。

此前的 [XXH3 基准](docs/benchmark-xxh3-20261031.md)记录了内容哈希更换的收益；[缓存并发与文件复用基准](docs/benchmark-cache-20261031.md)记录了同盘 raw 设备写入量从约 20.14 GiB 降到 10.11 GiB 的过程。不同时间段存在波动，前后提升均以各自同轮对照计算。

最新 [bbolt 百万小文件元数据基准](docs/benchmark-bbolt-metadata-20261104.md)：百万零字节卷的目录创建、文件创建和文件删除分别约 2.92 万、1.77 万和 2.43 万 ops/s；活跃百万文件从新进程挂载约 5.23 s，空命名空间格式检查约 0.015 s，替代了随历史增长的日志重放。

[FPGA 持续压缩与挂载复测](docs/benchmark-fpga-capacity-20261101.md)：EOP 固件配合 XDMA 修补后，四核 64 MiB chunk、每轮 96 GiB 的 RAM 压缩为 50% 输入约 7.29 GB/s、随机 6.99 GB/s、文本 7.39 GB/s，全部输出解压比较通过。compactfs 的 `/data1` 10 GiB 三轮前台写入中位数为 1652 MiB/s、含 backend 排空为 1557 MiB/s，CPU 回退为 0。两种测试口径分别报告；正式 SDK 依赖仍为 v0.0.2，新版 SDK 由独立 worker 接入。

此前的 FPGA [四核接入基准](docs/benchmark-fpga-multicore-20261101.md)：10 GiB 交替对照的含后台排空吞吐从单核 426 提高到四核 1364 MiB/s，加入按状态复位后另测三轮中位数 1476 MiB/s。完整 CRC、强杀恢复和四核边界验证通过；独立 worker 的本地新版 SDK 构建方法见该文档。

此前共享 FD 解压、异步 NVMe raw 回填、全覆盖写、元数据删除、异步 direct I/O、gzip 编码器复用和 FPGA DMA 参数优化见[持续优化基准](docs/benchmark-optimization-20261031.md)，包含 10 GiB 三轮对照、mdtest、强杀恢复、无收益候选及剩余边界。

此前共享压缩输出文件、解压缓存与预取的 10 GiB 三轮对照见[读取与输出优化基准](docs/benchmark-output-read-20261031.md)。原始写回实现及恢复测试见[写回基准](docs/benchmark-writeback-20261031.md)，不压缩功能与优化前对照见[不压缩模式基准](docs/benchmark-none-20261031.md)。SDK v0.0.2 的压缩预测对照见[升级基准](docs/benchmark-v0.0.2-20261031.md)，挂载、裸盘和 jcli 的历史对照见[基准测试记录](docs/benchmark.md)。

## 元数据设计参考

元数据层参考了 JuiceFS 的分层方式，但没有复制其实现：文件名到 inode、inode 属性和 chunk/slice 位置分别建索引，更新通过事务提交，数据对象保持不可变。当前本地引擎把实时键空间保存在 bbolt B+tree 或 Pebble LSM，并为热路径维护同一份内存索引；事务视图只保存本次写入和删除，不会为每次更新复制整个命名空间。后续接入 Redis、SQL 或其他事务型 KV 时，应继续实现 `meta.Engine` 的原子 `View` / `Update` 语义。

参考资料：

- [JuiceFS 元数据引擎文档](https://juicefs.com/docs/community/databases_for_metadata)
- [JuiceFS 元数据与数据存储设计](https://juicefs.com/en/blog/engineering/design-metadata-data-storage)
- [JuiceFS 元数据引擎基准](https://juicefs.com/docs/community/metadata_engines_benchmark)
- [JuiceFS `pkg/meta` 接口源码](https://github.com/juicedata/juicefs/blob/main/pkg/meta/interface.go)

## 许可证

MIT

目录枚举采用有界分页，公共选项为 `option.WithDirectoryPageSize(256)`；FUSE/blk CLI 使用 `--directory-page-size`，分别从 `[storage]` / `[block.storage]` 的 `directory_page_size` 读取。FUSE 实现 READDIRPLUS 目录句柄与 cookie 重放，Afero 的有限数量 Readdir 不再预载整个目录。实际百万文件基线与限制见[元数据性能调查](docs/metadata-performance.md)。

独立的 [Pebble 元数据原型](fs/meta/pebble/README.md) 及[百万文件/L1 对比报告](docs/metadata-pebble.md)用于验证有界内存方案，仍是独立的按需查询原型。CLI 可选的生产 Pebble bucket 引擎沿用现有 Namespace/chunk/备份与三种导出，仍有全量 RAM 索引，不能套用该原型的指标。

嵌入应用可通过 `option.WithMetadata(meta.Options{Path: path, Engine: "pebble"})` 选择原生 Pebble，
同一 core 可用于 Afero/FUSE/blk，数据库在 core.Close 时同步关闭。bbolt/Pebble 支持统一二进制交换镜像与跨引擎恢复；
当前 Namespace 仍保留 RAM 索引，区别于独立的按需查询原型，见[公共选项](fs/option/README.md)和[元数据维护](docs/metadata.md)。

选择 Pebble 新库或离线双向迁移：

```bash
compactfs mount --metadata /data1/compactfs/meta-pebble --metadata-engine pebble /mnt/compactfs
# 停止写入、sync backend 并卸载后，将已有 bbolt 转为新 Pebble 目录
compactfs metadata migrate --metadata /data1/compactfs/metadata.db --to /data1/compactfs/meta-pebble --to-engine pebble
```

迁移保留源库，目标必须不存在；迁移后更新 metadata/engine 配置，并使用新 raw 缓存目录，backend 保持一致。
导出/导入、跨引擎备份恢复与完整步骤见[元数据维护](docs/metadata.md)。
