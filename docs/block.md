# NBD 块存储模式

`compactfs blk` 将持久化稀疏卷通过标准 NBD 协议导出。Linux 可以把它挂接为 `/dev/nbdN`，供 ext4、XFS、虚拟机磁盘或其他块设备用户使用。服务端无需挂 FUSE，服务端和挂接客户端均为纯 Go，保持 `CGO_ENABLED=0`。

```text
Linux 文件系统 / 虚拟机 / NBD 客户端
             ↓ Unix socket / TCP
        compactfs blk (NBD)
             ↓ 共享文件存储引擎
raw chunk → 本地 NVMe 持久化 → 独立算法 worker → 去重 backend
```

架构参考了 [ZeroFS 的共享 VFS / NBD 入口](https://github.com/Barre/ZeroFS)。本项目的 Go 协议实现依据 [NBD 上游规范](https://github.com/NetworkBlockDevice/nbd/blob/master/doc/proto.md)独立实现，没有引入 ZeroFS 的 Rust/FFI 依赖。

## 一条命令发布 /dev 设备

```bash
sudo ./bin/compactfs blk --device /dev/cpblk01 --cache /data1/compactfs-blk-cache
```

服务启动后自动挂接空闲的 `/dev/nbdN`，创建 `/dev/cpblk01` 指向该设备的符号链接，可以直接用于 `blockdev`、`mkfs.ext4`、`mount` 等命令。NBD 模块尚未加载时会尝试 `modprobe nbd`；不会重新配置或接管正在使用的 NBD 设备。该模式的服务进程同时管理导出和内核挂接，无需另开 attach 命令，产品仍保持无 cgo。

新卷首次格式化、挂载：

```bash
sudo mkfs.ext4 /dev/cpblk01
sudo mkdir -p /mnt/compactfs-block
sudo mount /dev/cpblk01 /mnt/compactfs-block

# 停止前先卸载，再断开；导出服务随后结束并移除自己创建的别名。
sudo umount /mnt/compactfs-block
sudo ./bin/compactfs blk detach /dev/cpblk01
```

已有卷再次启动后直接挂载，不再格式化。也可停止服务来断开已卸载的设备。异常终止留下的别名只在它仍指向空闲的 NBD 时复用；路径已有普通文件或指向活动设备时拒绝启动。分区设备仍使用内核的 `/dev/nbdNpM` 名称。

`--device /dev/nbd15` 可直接指定一个空闲 NBD，无需别名。省略 `--device` 保持仅导出 socket/TCP，可由普通用户启动。保存默认设备名称：

```bash
./bin/compactfs config set --key block.device --value /dev/cpblk01
```

## 零配置启动与挂接

```bash
CGO_ENABLED=0 GOWORK=off go build -trimpath -o compactfs .

# 终端一：默认 disk0、100 GiB 逻辑容量、gzip 独立 worker。
# 指定 /data1 作为原始写回和编码读缓存；容量按实际使用增长。
./compactfs blk --cache /data1/compactfs-blk-cache

# 终端二：查询已导出的卷。
./compactfs blk list
./compactfs blk info --json

# 加载系统自带的 NBD 模块，再挂接一个空闲的设备。
sudo modprobe nbd nbds_max=16 max_part=8
sudo ./compactfs blk attach /dev/nbd0
```

`attach` 在前台运行，默认建立四条连接；可以作为独立服务运行。它使用 Go 完成协议协商及 Linux ioctl，不要求安装 `nbd-client`。导出服务普通用户即可启动；内核挂接需要设备权限及相应系统权限。

首次使用新建空卷时，在另一个终端创建文件系统：

```bash
sudo mkfs.ext4 /dev/nbd0
sudo mkdir -p /mnt/compactfs-block
sudo mount /dev/nbd0 /mnt/compactfs-block
```

重新打开已有卷直接挂载其文件系统。停止时先卸载，再断开，最后停止导出服务：

```bash
sudo umount /mnt/compactfs-block
sudo ./compactfs blk detach /dev/nbd0
```

`detach` 拒绝仍被文件系统使用的设备，先 flush，再等待挂接进程释放内核配置；可以立即再次 attach。

## 卷、配置与目录

默认读取 `~/.compactfs/config.toml`。块模式使用独立的存储路径，默认不会与 FUSE 模式共用元数据数据库或缓存：

| 项目 | 默认值 / 配置键 |
| --- | --- |
| export 名称 | `disk0`，`block.name` |
| 逻辑容量 | 新卷 100 GiB；`block.size = "0"` 自动保持已有容量 |
| chunk | 64 KiB，`block.chunk_size` |
| 分块策略 | 默认 fixed；`block.chunking`，CDC 大小为 `block.chunk_min/avg/max` |
| Unix socket | `~/.compactfs/blk/nbd.sock`，`block.unix` |
| TCP | 默认关闭，`block.tcp` |
| 自动挂接设备 | 默认关闭，`block.device`；例如 `/dev/cpblk01` |
| backend | `~/.compactfs/blk/backend`，`block.storage.backend` |
| backend 类型 | 默认 `local`（别名 `disk`），或 `s3`、`array`；`block.storage.backend_type` |
| 元数据 | `~/.compactfs/blk/metadata.db`，`block.storage.metadata` |
| 元数据备份 | 默认开启，`block.storage.backup.*` |
| SSD cache | `~/.compactfs/blk/cache`，`block.storage.cache` |
| cache 上限 | 100 GiB，`block.storage.cache_bytes` |
| core 容量显示 | 默认 logical，可选 physical；`block.storage.statfs_mode` / `--statfs-mode` |
| NBD 并发 / 连接上限 | 32 / 128，`block.io_workers` / `block.max_connections` |
| 最大 READ/WRITE 请求 | 32 MiB，`block.max_request` |

算法的 `compression.*`、`worker.*`、`writeback.*`、`read.*` 和 `fpga.*` 与文件模式共享配置实现；chunk 大小和分块策略使用上表的 block 配置。命令行仍统一通过 `github.com/lfhy/flag` 解析，覆盖配置文件。修改默认值例如：

```bash
./compactfs config set --key block.storage.cache --value /data1/compactfs-blk-cache
./compactfs config set --key block.size --value 200GiB
./compactfs config set --key block.chunk_size --value 64KiB

./compactfs blk --name vm0 --size 200GiB --codec zstd
```

块模式也支持 `--backend-type s3 --s3-bucket <bucket> --s3-prefix blocks`，
对应 `[block.storage.s3]`，与文件模式的 `[storage.s3]` 分开。
元数据与原始写回缓存仍在本地；需要 FLUSH/FUA 等待远端提交时使用 `--sync-mode backend`。
兼容 endpoint、凭据链与完整配置见[对象后端说明](../fs/backend/README.md)。

容量与 chunk 大小记录在二进制元数据中。已有卷不能通过 `--size` 改变大小，修改 chunk 大小也会被拒绝；`--size 0` 自动读取已有值。切换压缩算法则可以继续读取历史 chunk。稀疏卷不会预先分配整个容量的数据文件，但当前 namespace 的内存 manifest 仍会随最高已写入 chunk 索引增长，超大稀疏卷需要考虑该内存开销。

`--statfs-mode logical|physical` 与 `[block.storage] statfs_mode = "logical"` 只选择共享 core.StatFS 的显示口径，SDK 对应 `option.WithStatFSMode`，默认 logical。logical 有 quota 时显示独立逻辑额度，否则总量为“逻辑已用 + 物理空闲”；physical 始终显示真实后端空间，不被 quota 遮盖。该选项不改变 NBD 的导出大小、guest 文件系统的 `df`、配额门禁或卷格式；详细口径和未知容量边界见[容量说明](storage-arrays.md#容量与-df)。

同一份元数据的 mount/blk 服务由进程锁保护，只允许一个存储所有者。CLI 每个服务导出一个卷；需要多个独立服务时，分别设置 `--metadata`、`--cache` 和监听地址。库的 `blk.Server` 可以注册多个 `Export`，共享同一个存储实例。

作为库使用时，分块、缓存、备份、配额、重试等统一通过 [fs/option](../fs/option/README.md)
在 `core.New` 时设置，再交给 `blk.Open(ctx, blk.VolumeConfig{FileSystem: storage, ...})`。
与 Afero/FUSE 复用同一份选项代码；VolumeConfig 保留卷名、大小、只读等块参数。
共享 `option.WithSyncBackend(true)` 要求 FLUSH/FUA 等待 backend，VolumeConfig 中的 false 不能削弱该要求。
CLI 同样可用 `--chunking fixed|fastcdc`，默认 fixed；CDC 与备份分别见[分块说明](chunking.md)和[元数据维护](metadata.md)。

## 持久化与并发

普通 WRITE 在有界内存/本地队列接收后返回；压缩和 backend 提交独立异步进行。写入不要求先完成压缩，缓存容量耗尽时会施加反压。

| 操作 / 配置 | 完成边界 |
| --- | --- |
| 普通 WRITE | 已接收写入；尚不保证断电持久化 |
| FLUSH 或带 FUA 的修改请求，`--sync-mode local`（默认） | 原始缓存已持久化，元数据已同步；重启须保留匹配的 cache 和元数据 |
| FLUSH / FUA，`--sync-mode backend` | 等待编码、backend 提交和元数据同步完成 |
| 不使用原始写回缓存 | FLUSH / FUA 等待 backend 及元数据同步 |

全部连接共享同一个卷和可见数据缓存。连接读取请求后，在派发 worker **之前**登记其屏障；任何连接的 FLUSH 都等待先前已接收的修改，FUA 在写入及其持久化完成后才回复。后续请求不能越过该屏障。只有具备这些语义时才向客户端报告 `CAN_MULTI_CONN`。

存储工作池、原始写回队列与 NBD 请求并发均有上限，READ/WRITE 缓冲按大小分级复用。默认最大 32 个在途请求，每个最多 32 MiB；配置可按内存和请求规模调低。Linux ioctl 挂接阶段固定在一个 OS 线程，因为内核按线程记录设置者；导出服务和压缩 worker 不限制为单线程。

## TRIM、零写与只读

- `TRIM` 删除完整 chunk 的映射，局部 chunk 只清零请求范围，保留相邻字节；后续读取返回零。后台编码通过比较原引用后替换，不能重新发布已丢弃的数据。
- `WRITE_ZEROES` 默认使用同样的空洞路径；`NO_HOLE` 请求保留普通零数据表示，并继续使用正常压缩/去重。
- TRIM 不立即删除可能被其他文件或卷共享的内容寻址对象。当前版本没有新增 backend 对象 GC；映射移除与 backend 物理空间回收是不同操作。
- `--read-only` 只导出现有卷，拒绝 WRITE、TRIM 和 WRITE_ZEROES；Linux 挂接后同样显示为只读设备。

```bash
sudo fstrim /mnt/compactfs-block
./compactfs blk --name disk0 --read-only
```

当前协议支持 fixed-newstyle 协商、LIST、INFO、GO、EXPORT_NAME，以及普通 simple replies；不报告未实现的 structured replies、块状态查询、在线扩容或 TLS 能力。默认 Unix socket 权限为 0600；标准 NBD TCP 接口没有 Token 认证。

## TCP、算法与诊断

```bash
# 只监听本地 TCP，关闭 Unix 监听。
./compactfs blk --unix '' --tcp 127.0.0.1:10809 --size 100GiB
./compactfs blk info --tcp 127.0.0.1:10809
sudo ./compactfs blk attach --tcp 127.0.0.1:10809 /dev/nbd0

# 关闭新数据压缩；仍保留分块、去重、缓存和 backend 提交。
./compactfs blk --codec none

# 使用 FPGA gzip；已发布的 fpga-gzip v0.0.2 仅支持单核。
./compactfs blk --codec fpga --fpga-cores 1 --chunk-size 1MiB

# 用元数据文件所在目录访问共享诊断。
./compactfs stat ~/.compactfs/blk
./compactfs log ~/.compactfs/blk
./compactfs sync ~/.compactfs/blk
```

可使用标准 `nbd-client`、QEMU/libnbd 等客户端连接同一导出，选择 export 名称 `disk0`。命令行 backend 支持本地目录、S3（含兼容服务）、对象阵列，也可用 `--backend s3://bucket/prefix`；AK/SK/token 和寻址选项见[对象后端说明](../fs/backend/README.md)。作为库使用时，`chunk.Store.Backend` 可以注入其他 `backend.Backend`。

## 库使用

CLI 在开始 NBD serve 前显式启动本地诊断服务，退出先等待 NBD 请求，再停止诊断并关闭引擎。库中的卷和 NBD 服务不隐式打开诊断 socket；SDK 可按需使用 [stat.Listen/Close](../fs/stat/README.md)，在释放引擎前停止并等待诊断请求。

卷、NBD 协议与内核挂接统一位于 `github.com/lfhy/compactfs/export/blk`，
包名为 `blk`。`blk.VolumeConfig` 配置卷，`blk.Config` 配置 NBD 服务。

`core.New` 按文件模式配置 namespace、chunk store、可选缓存和 writeback 后，不需要调用 Mount：

```go
volume, err := blk.Open(ctx, blk.VolumeConfig{
    FileSystem: storage,
    Name: "disk0",
    Size: 100 << 30,
    SyncBackend: false,
})
if err != nil { return err }
defer volume.Close(context.Background())

server, err := blk.NewServer(blk.Config{
    Exports: []blk.Export{{Name: volume.Name(), Device: volume}},
    Concurrency: 32,
})
if err != nil { return err }
listener, err := net.Listen("unix", "/run/myapp/volume.sock")
if err != nil { return err }
return server.Serve(ctx, listener)
```

这是已有存储实例中的函数片段。每个卷只创建一个 `Volume`，所有客户端共享它；`Serve` 停止后再关闭卷和存储。`export/blk` 包通过 `blk.Device` 接口访问数据，可接入其他实现该接口的块后端。

单元和协议测试无需 root：

```bash
CGO_ENABLED=0 GOWORK=off go test ./...
```

应用内块卷也可通过 `option.WithMetadata(meta.Options{Path: path, Engine: "pebble"})` 为 core 选择 Pebble；
原有 bbolt 可用 Engine="bbolt"，auto 识别已有数据库。blk.Open 复用此 core，不另外配置数据库。
core 拥有该选项创建的数据库，调用方仍须在关闭卷后关闭 core；参见[公共选项](../fs/option/README.md)。

CLI 块模式可设置 `--metadata-engine pebble --metadata /data1/compactfs-blk/meta-pebble`，
TOML 为 `[block.storage] metadata_engine / metadata_cache_bytes`。
离线维护加 `--block`：`compactfs metadata migrate --block --to /data1/meta-new --to-engine pebble`；
backup/rebuild/compact 同样使用所选引擎，`format --block` 可检查卷。详见[元数据维护](metadata.md)。

## 可选块镜像历史

共享 `option.WithHistory(option.HistoryConfig{})` 会保护每次块 WriteAt、TRIM 与 WRITE_ZEROES；默认关闭。版本属于 `/.blk/<volume>` 整体镜像，开启后每次写等待 backend，会影响 IOPS。恢复前先停止 guest 使用和 NBD 导出；恢复为新 inode 后由原始 provenance 校验固定几何。guest 应用一致性需冻结/卸载后 checkpoint。见[文件历史](history.md)。
