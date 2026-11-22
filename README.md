# compactfs

compactfs 是纯 Go 的压缩、去重存储引擎，提供 FUSE、NBD 块设备和应用内 Afero 三种入口。数据可存本地盘、S3 或混合 RAID/EC 阵列，NVMe 写回缓存可选，支持 CPU 压缩与匹配固件的 FPGA 加速；构建不需要 cgo。

| 使用方式 | 适合的接入场景 | 入口 |
| --- | --- | --- |
| FUSE | 像普通目录一样读写文件 | `cpfs mount` |
| Afero | Go 应用直接使用 `afero.Fs`，无需挂载 | [`export/afero`](export/afero/README.md) |
| NBD | 提供块设备，在其上使用 ext4/XFS 或虚拟机磁盘 | [`cpfs blk`](docs/block.md) |

Linux FUSE 也支持[Unix 路径 socket 与 FIFO](docs/setup.md#unix-路径-socket-与-fifo)：保存路径和属性，通信由当前主机内核处理，不跨主机转发。
同卷[硬链接](docs/setup.md#硬链接)共享 inode、属性和数据，不复制文件内容；[设备节点](docs/setup.md#设备节点)保存类型和设备号，默认 nodev；目录硬链接不支持；[符号链接](docs/setup.md#符号链接)支持相对、绝对和悬空目标。

## 快速使用

需要 Go 1.25 或更高版本；FUSE 挂载需要 Linux、`/dev/fuse` 和 `fusermount3`。在仓库根目录安装：

```bash
make install
# 无系统目录写权限时：
# make install PREFIX="$HOME/.local"
# export PATH="$HOME/.local/bin:$PATH"
```

安装会创建 `cpfs` → `compactfs` 符号链接，下面统一使用 `cpfs`。构建保持 `CGO_ENABLED=0 GOWORK=off`；只编译可用 `make build`。CPU 模式不需要 FPGA 或 XDMA 驱动；Afero 接入不依赖 FUSE。

创建一个本地 gzip 文件系统，后台挂载，写入文件后同步并卸载：

```bash
cpfs new --yes --mountpoint "$HOME/mnt/cpfs"
cpfs mount

printf 'hello compactfs\n' > "$HOME/mnt/cpfs/hello.txt"
cat "$HOME/mnt/cpfs/hello.txt"
cpfs stat "$HOME/mnt/cpfs"
cpfs log --tail 20 "$HOME/mnt/cpfs"
cpfs sync --timeout 10m "$HOME/mnt/cpfs"
cpfs umount
```

首次创建会保存 `~/.compactfs/config.toml`，默认将元数据、backend 和缓存放在 `~/.compactfs/volumes/config/`。后续只需 `cpfs mount`，不用再次 `new`。已有默认配置时直接挂载，或用 `-c` 创建另一个卷；`new` 拒绝覆盖已有配置和元数据。

把存储放到 NVMe（本机为 `/data1`）并使用独立配置：

```bash
cpfs new --yes -c ~/.compactfs/work.toml \
  --root /data1/cpfs-work --mountpoint "$HOME/mnt/cpfs-work"
cpfs mount -c ~/.compactfs/work.toml
```

维护这个卷时同样指定 `-c ~/.compactfs/work.toml`；挂载期间可直接用挂载点运行 `cpfs stat`、`cpfs log` 和 `cpfs sync`。应用内接入见下方 [Afero 快速使用](#在-go-应用中使用-afero)。

### 开机挂载与卸载

```bash
cpfs service enable                    # 默认 ~/.compactfs/config.toml
cpfs service enable -c ~/.compactfs/work.toml
cpfs service disable -c ~/.compactfs/work.toml

cpfs umount -c ~/.compactfs/work.toml   # 根据配置里的挂载点卸载
cpfs umount "$HOME/mnt/cpfs-work"      # 也可直接指定挂载点
```

`service enable` 为当前用户注册 crontab `@reboot`，下次启动自动后台挂载；立即挂载用 `cpfs mount`。`disable` 只取消开机挂载。需要安装 crontab 并运行 cron/crond；重复启用会更新同一配置的任务，保留其他任务。

也可在创建或本次挂载成功后直接注册，`-auto-mount` 与 `--auto-mount` 都支持：

```bash
cpfs new --yes --auto-mount --mountpoint "$HOME/mnt/cpfs"  # 首次创建时使用
cpfs mount -c ~/.compactfs/work.toml --auto-mount
```

`cpfs umount` 先同步 backend 再卸载，默认超时 10 分钟，可用 `--timeout 30m` 调整；同步失败会保留挂载。启动日志、cron 环境与完整用法见[开机挂载指导](docs/setup.md#开机自动挂载)。

## 创建文件系统并挂载

```bash
cpfs new                             # 默认创建 ~/.compactfs/config.toml；setup / mkfs 同义
cpfs mount                           # 默认读取该配置；挂载成功后返回，daemon 留在后台
```

`-c` 可省略，默认配置为 `~/.compactfs/config.toml`。用 `cpfs config path` 查看实际路径；多卷可用 `cpfs new -c ~/.compactfs/work.toml` 创建，再用 `cpfs mount -c ~/.compactfs/work.toml` 挂载。history、quota 等维护命令同样用 `-c` 切换对应卷。

引导选择本地盘/S3/Memory、RAID0/1/5/6/10/50/60 或 EC、元数据引擎、压缩、缓存和 quota，生成 TOML 并初始化新卷；拒绝覆盖已有配置或元数据。
`--yes` 支持非交互，`--config-only` 只生成配置。自定义安装位置可用 `make install PREFIX="$HOME/.local"`。
详见[创建与后台挂载](docs/setup.md)、[混合存储 RAID/EC](docs/storage-arrays.md)。

完整 mount 参数全部保留，CLI 覆盖配置：

```bash
cpfs mount -c ~/.compactfs/work.toml --workers 8 --read-cache-bytes 256MiB
cpfs mount -c ~/.compactfs/work.toml --foreground   # 前台调试或 systemd
```

本地 FUSE 默认使用内核缓存和 write-through，支持共享 mmap；普通写入等待 core 接受，fsync 的持久化边界保持原配置。同一 core 若还会被 SDK、Afero/NBD 或其他挂载修改，使用 `--direct-io` / `fuse.direct_io = true`；该模式不支持共享 mmap。远端始终强制 direct，让数据读写请求继续经过服务端 Gate，详见[数据缓存策略](docs/cache-policy.md)。

本地 CLI 独占且没有 history、raw writeback、direct 时，默认还启用由修改操作失效的内核元数据和目录页缓存，减少重复查询的 FUSE 往返；`--kernel-metadata-cache=false` 可关闭。其他组合及 SDK 默认保持原策略，适用条件见[元数据缓存](docs/metadata-kernel-cache.md)。

FUSE 支持属主和基础权限参数，默认由内核检查权限：

```bash
cpfs mount -c ~/.compactfs/work.toml --uid 1000 --gid 1000 --umask 027 --allow-other
```

`uid/gid` 默认 `-1`，保留各文件属主，新建文件使用实际创建者；显式指定时固定挂载的属主视图。
`umask` 同时限制文件和目录，`fmask/dmask` 可分别追加限制；也可在 `cpfs new` 中保存。
root 运行时默认开启 `allow-other`，普通用户默认关闭；配置和显式 `--allow-other=true/false` 可覆盖，文件权限检查保持开启。
支持 chmod/chown、setgid 继承和 sticky 目录，具体语义及 Go 接入见 [FUSE 权限](docs/fuse-permissions.md)。

## 直接使用 mount 参数

终端一运行，进程保持前台：

```bash
mkdir -p "$HOME/mnt/compactfs"
cpfs mount "$HOME/mnt/compactfs" --foreground
```

默认读取 `~/.compactfs/config.toml`，文件不存在也能启动。没有配置文件时，新卷默认使用 gzip level 1、固定 4 MiB 分块、bbolt 元数据和本地 backend，路径如下；通过 `new` 创建的卷则使用生成配置里的路径：

| 内容 | 默认位置 |
| --- | --- |
| 文件名、目录、属性及 chunk 引用 | `~/.compactfs/metadata.db` |
| 去重后的数据对象与元数据备份 | `~/.compactfs/backend/` |
| raw 写回与编码对象缓存 | `~/.compactfs/cache/`，容量上限 100 GiB，按使用增长 |

终端二读写、查看状态和同步：

```bash
printf 'hello compactfs\n' > "$HOME/mnt/compactfs/hello.txt"
cat "$HOME/mnt/compactfs/hello.txt"
cpfs stat "$HOME/mnt/compactfs"
cpfs log --tail 50 "$HOME/mnt/compactfs"
cpfs sync --timeout 10m "$HOME/mnt/compactfs"
cpfs umount "$HOME/mnt/compactfs"
```

`cpfs stat --watch` 持续显示队列、缓存和压缩指标；`cpfs log --follow --errors` 跟踪后台错误。挂载期间用这两个命令诊断；离线用量与压缩比用 `cpfs quota show` / `cpfs quota ratio`。

本地 CLI 由组装层显式启动 Unix socket 诊断服务。SDK 的 `core.New`、`fuse.Mount` 和 `afero.New` 只创建各自资源；需要统计、同步控制或 pprof 时使用 [fs/stat](fs/stat/README.md)，并在关闭引擎前停止和等待诊断服务。

分布式 `server meta`/`server data` 的进程级 Go pprof 默认关闭，与卷诊断 socket 和业务端口分离；仅在受控本机维护时显式设置 `--pprof-listen`（只允许 `127.0.0.0/8` 或 `::1`），用法和安全边界见[显式回环 pprof 诊断](docs/distributed-operations.md#显式回环-pprof-诊断)。

## 在 Go 应用中使用 Afero

可运行的[完整示例](examples/afero/main.go)包含引擎初始化、读写、错误检查和逆序关闭。在仓库根目录运行，数据目录可换成自己的路径：

```bash
CGO_ENABLED=0 GOWORK=off go run ./examples/afero /data1/compactfs-afero-demo
# 输出：hello compactfs
```

示例将元数据、数据对象分别保存到该目录下的 `metadata.db` 和 `backend/`，显式启用元数据备份，逻辑容量限制为 10 GiB。它没有 raw 写回缓存，文件关闭等待 backend 提交。

组装存储时使用共享的 `fs/option`，再把 core 交给 Afero：

```go
// objects: backend.NewLocal 创建的 backend
// algorithm: codec.NewGzip(1) 创建的编码器；root 为卷的绝对路径
storage, err := core.New(option.Config{
    Chunks: &chunk.Store{Backend: objects, Codec: algorithm},
},
    option.WithMetadata(meta.Options{
        Path: filepath.Join(root, "metadata.db"), Engine: meta.EngineAuto,
    }),
    option.WithChunkSize(4 << 20),
    option.WithQuotaBytes(10 << 30),
    option.WithMetadataBackup(option.MetadataBackupConfig{}),
)
if err != nil {
    return err
}
view, err := compactafero.New(storage)
if err != nil {
    return err
}
// view 和 storage 的逆序关闭见完整示例。
```

`compactafero` 导入路径是 `github.com/lfhy/compactfs/export/afero`。获得 `view` 后即可使用已有 Afero 工具：

```go
if err := view.MkdirAll("documents", 0o750); err != nil {
    return err
}
if err := afero.WriteFile(view, "documents/hello.txt", []byte("hello compactfs\n"), 0o640); err != nil {
    return err
}
data, err := afero.ReadFile(view, "documents/hello.txt")
if err != nil {
    return err
}
fmt.Print(string(data))
// afero.NewIOFS(view) 还可以接入标准库 io/fs。
```

关闭顺序是应用文件句柄 → `view.Close()` → `storage.Close()`；`WithMetadata` 创建的数据库由 core 关闭。**SDK 不自动读取 CLI 的 TOML**；缓存、CDC、配额、重试等在创建 core 时通过同一组 With* 配置。异步 NVMe 写回的代码、选项默认值和接口边界见 [Afero 指导](export/afero/README.md)与[共享选项](fs/option/README.md)。

### Afero 连接分布式集群

`afero.Fs` 的读写、目录、重命名和删除用法不变。把本地 `core.New(...)` 换成 `files.Open(...)`，再传给同一个 `compactafero.New(storage)`：

```go
// 额外导入 github.com/lfhy/compactfs/fs/cluster/files。
storage, err := files.Open(ctx, option.Config{},
    option.WithRemote(option.RemoteConfig{
        Server:          "http://127.0.0.1:7420", // 已部署的 Gateway
        CredentialsFile: "credentials/client.json",
        DataRoute:       "proxy", // 默认 direct；proxy 经入口转发数据
    }),
)
if err != nil {
    return err
}
// 后续仍调用 compactafero.New(storage)，关闭顺序仍为 view → storage。
```

SDK 显式传 Gateway 地址，或使用凭据里的 MetaServer，不自动读取 CLI 的 `-gw` 配置。凭据绑定命名空间；同空间的多个 AK/客户端可共享文件，不同空间隔离。客户端不打开本地元数据库或 raw 缓存，分块、编码、DataVolume 分配与内容去重由共享客户端/服务端处理，应用无需指定 DataVolumeID。

远端 direct/proxy 写入按成功窗口确认 RF3 对象及 Meta 提交；`view.Sync(ctx)` 显式同步，不等待 eventual 元数据副本全部 ACK。完整导入、错误处理、逆序关闭和可选一致性配置见 [Afero 分布式接入](export/afero/README.md#连接分布式集群)。

远端 Afero 的 `O_APPEND` 由 Meta 原子分配 EOF；Native 可使用同一 [AtomicAppender 能力](fs/cluster/files/README.md#原子追加)。一次成功追加在全部 Data 确认后提交连续映射，跨窗口时仍只有一次元数据发布。

### 把 Afero 写入的卷用 FUSE 挂载出来

Afero 和 FUSE 复用同一种文件卷格式。上面的示例退出后，先确认应用已关闭 view/core，再在终端一挂载同一个 backend 和元数据库：

```bash
mkdir -p "$HOME/mnt/compactfs-afero"
cpfs mount \
  --backend-type local \
  --backend /data1/compactfs-afero-demo/backend \
  --metadata /data1/compactfs-afero-demo/metadata.db \
  --metadata-engine auto \
  --cache /data1/compactfs-afero-demo/fuse-cache \
  --codec gzip --gzip-level 1 --chunk-size 4MiB --chunking fixed \
  --quota 10GiB \
  "$HOME/mnt/compactfs-afero"
```

终端二可以看到应用写入的文件，也可以继续写入：

```bash
cat "$HOME/mnt/compactfs-afero/documents/hello.txt"
printf 'written through FUSE\n' > "$HOME/mnt/compactfs-afero/documents/from-fuse.txt"
cpfs sync --timeout 10m "$HOME/mnt/compactfs-afero"
cpfs umount "$HOME/mnt/compactfs-afero"
```

卸载且挂载进程退出后，应用重新打开同一卷即可读取 `documents/from-fuse.txt`。该例为 FUSE 新建了一个缓存目录；如果应用原先启用了 raw 写回，切换前先停止写入并执行 `view.Sync(ctx)`。使用自定义 CDC 或 raw 窗口时，FUSE 必须传入相同分块参数。这种本地直开方式要求元数据库只有一个活跃实例；分布式 Afero/FUSE 客户端通过 Meta 共享文件，可同时连接，不直接共享数据库文件。

## 配置

CLI 参数覆盖 TOML 中的同名设置；未设置项使用默认值。下面适合将存储放到 `/data1`，可保存为 `~/.compactfs/config.toml`，也可保存到其他位置后用 `cpfs mount -c /path/to/volume.toml`：

```toml
[storage]
backend_type = "local"
backend = "/data1/compactfs/backend"
metadata = "/data1/compactfs/metadata.db"
metadata_engine = "auto"             # 新库默认 bbolt；可显式选 pebble 或 native
metadata_cache_bytes = "128MiB"       # Pebble block cache，不是进程总内存限制
cache = "/data1/compactfs/cache"      # 空字符串关闭磁盘缓存
cache_bytes = "100GiB"
directory_page_size = 256

[storage.history]
enabled = false                    # 逐次修改前版本；默认关闭
mode = "backend"                   # journal 为本地增量异步模式
journal_bytes = "64MiB"
journal_codec = "minlz"             # 日志轻量编码，不改变 backend 算法
max_versions = 64
max_age = "168h"
max_bytes = "256MiB"                # 记录上限，不含历史 chunk 数据

[storage.backup]
enabled = true
interval = "5m"
retain = 7

[compression]
codec = "gzip"                      # none/raw、gzip、lz4、zstd、minlz
gzip_level = 1
chunk_size = "4MiB"
chunking = "fixed"                  # 新卷可选 fastcdc，已有卷须匹配

[writeback]
enabled = true
bytes = "0"                         # 自动分配总 cache 容量的 80% 给 raw
sync_mode = "local"                 # backend：fsync 等待后端提交
workers = 8
write_queue = 128

[fuse]
quota_bytes = 107374182400           # 100 GiB 逻辑文件大小上限；0 不限
uid = -1                            # 保留原属主；指定 1000 等值可固定挂载 UID
gid = -1
umask = "000"                       # 八进制字符串；可设 "027"
fmask = "000"                       # 仅文件的额外掩码
dmask = "000"                       # 仅目录的额外掩码
# 未配置 allow_other 时：root 默认 true，普通用户默认 false。
# allow_other = false                # 取消注释可显式关闭
default_permissions = true          # 内核执行基础权限检查
allow_dev = false                   # 保存设备节点但默认禁止打开；--allow-dev 显式允许
kernel_metadata_cache = true        # 仅本地独占、无history/writeback/direct时启用操作失效缓存
```

使用 `config` 修改默认配置，无需手工编辑：

```bash
cpfs config path
cpfs config show
cpfs config set --backend /data1/compactfs/backend \
  --metadata /data1/compactfs/metadata.db --cache /data1/compactfs/cache
cpfs config set --key compression.codec --value gzip
cpfs config set --key storage.metadata_engine --value auto
cpfs quota set --limit 100GiB
```

修改配置在下次启动生效。quota 按逻辑文件大小计费，与压缩后的实际占用分开统计。S3 的 endpoint、bucket、prefix 和凭据配置见[后端指导](fs/backend/README.md)。块模式的路径与引擎配置放在 `[block.storage]`，不能直接套用 `[storage]`，详见[块模式配置](docs/block.md)。

## 压缩、缓存与同步

```text
FUSE / Afero / NBD → core → raw NVMe 写回（可选）
                              ↓ 后台任务
                         codec → 去重对象 → backend
读取：raw 缓存 → 编码缓存 / backend → 按 chunk 记录的格式解码
```

- 默认固定分块；[FastCDC](docs/chunking.md) 是显式选项，会增加扫描与小对象成本。分块参数固定在卷格式中。
- `--codec none` 关闭新数据压缩，保留去重和缓存。压缩后不更小则保存 raw，读取按每个 chunk 的格式解码。
- CLI 默认使用独立[算法 worker](docs/worker.md)，支持单独更新。SDK 由调用方注入 codec，不改宿主 `GOMAXPROCS`。
- 有 raw 缓存时，普通写入只确认接收，`fsync local` 确认 raw 和元数据本地可恢复；`cpfs sync` / `view.Sync(ctx)` 等待 backend。需要每次文件同步都等待 backend 时用 `--sync-mode backend` / `option.WithSyncBackend(true)`。
- 后台提交成功且元数据持久化后，raw 数据才可作为 clean 缓存淘汰；失败会保留脏数据并重试。恢复和容量反压见[写回指导](docs/writeback.md)。

FPGA 需要匹配的 XDMA shell/固件，并非任意 FPGA 都能直接使用。gzip 可以用 `--codec fpga`；四核及多算法 worker 的构建、设备配置和 CPU 回退见 [FPGA 接入](docs/benchmark-fpga-multicore-20261101.md)、[多算法指导](docs/multialgo-firmware.md)及 [XDMA 驱动安装](https://github.com/lfhy/fpga-gzip/blob/main/docs/driver-install.md)。正式 SDK 依赖为 `fpga-gzip v0.0.2`；扩展 worker 的性能依赖报告指定的新版 SDK、驱动和固件。

## 可选历史版本与误删恢复

创建卷时加 `cpfs new --history ...`，或已有卷挂载时加 `--history`。
SDK 使用同一个 `option.WithHistory(option.HistoryConfig{})`，Afero/FUSE/blk 都生效。
默认关闭；保存实际到达 core 的写入、截断、删除和替换前版本。高吞吐选择 `--history --history-mode journal`，以有界本地增量日志保护每次写，fsync 确认本地持久、sync/备份确认 backend；需要 raw cache。`--history-mode backend` 保留逐次远端确认的严格模式，仍为默认值。Afero 使用 `HistoryConfig{Mode: "journal"}`，配置的 Staging 需持久化。历史与当前文件共享不可变 chunk。

```bash
# 先卸载，等待 daemon 退出释放存储锁
cpfs umount /mnt/compactfs
cpfs history list /notes.txt
# 目录默认递归，包含子文件及已删除路径
cpfs history list /projects
# 查看版本的完整属性和数据引用
cpfs history show /notes.txt --version 42 --json
# 回滚现存文件；替换前会保护当前版本，默认拒绝覆盖
cpfs history rollback /notes.txt --version 42 --replace
# 按时间递归回滚目录；先预览选中的各文件版本
cpfs history rollback /projects \
  --at '2026-11-05T12:00:00+08:00' --replace --dry-run
cpfs history rollback /projects \
  --at '2026-11-05T12:00:00+08:00' --replace
cpfs mount
```

误删后使用 `cpfs history restore /notes.txt --version 42 --parents` 恢复原路径；restore 与 rollback 共用实现。
`--path` 是卷内路径（如 `/notes.txt`），版本 ID 从 list 获取；`--to /recovered/notes.txt --parents`
可另存历史内容。list 支持 `--inode`、`--after`、`--limit` 分页和 `--json`。

也可 `cpfs history checkpoint --path /notes.txt --label before-edit` 保存当前状态，
`cpfs history status` 查看记录用量，`cpfs history prune` 执行保留清理。以上命令省略 `-c` 时均读取 `~/.compactfs/config.toml`；其他卷使用 `-c /path/to/volume.toml`，操作前停止对应卷的导出并释放存储锁。
版本记录会随元数据备份、迁移和 rebuild 保留；历史清理暂不回收 backend 物理 chunk。
时间回滚为每个历史路径选择不晚于指定时间的最新保留镜像，包含子目录和已删除文件；不删除后来新增的文件，不承诺整棵树的原子快照。`--to /recovered/projects` 可另存目录树。目录 checkpoint 默认递归，逐项保存；单个目录版本号只代表该目录自身。块卷版本不保证 guest 应用事务一致。
配置、SDK 回滚见[文件历史](docs/history.md)，journal/严格模式的速度、内存和目录时间回滚实测见[11 月 5 日报告](docs/history-performance-20261105.md)；旧严格模式控制数据保留在[11 月 4 日报告](docs/history-validation-20261104.md)。

## 元数据选择、备份与迁移

支持 bbolt 文件和 Pebble 目录。`auto` 识别已有类型，新路径默认 bbolt；改引擎参数不会自动转换已有库。两者使用相同生产 Namespace，目前都会加载内存索引；Pebble 缓存大小不能作为整个卷的内存上限。

CLI 默认启动、每 5 分钟及正常关闭时备份元数据到 backend，保留最近 7 份。SDK 需显式使用 `WithMetadataBackup`。**对象数据和元数据备份都需要保留**；只扫描 chunk 无法重建文件名和目录树。

离线操作前停止写入、`cpfs sync`，再卸载并等待进程退出。以下示例使用独立配置文件：

```bash
cpfs backup create --config /path/to/volume.toml
cpfs backup list --config /path/to/volume.toml
cpfs metadata export --config /path/to/volume.toml --output /data1/volume-image.db
cpfs metadata import --input /data1/volume-image.db \
  --metadata /data1/compactfs/imported-pebble --metadata-engine pebble
cpfs metadata migrate --config /path/to/volume.toml \
  --to /data1/compactfs/meta-pebble --to-engine pebble
```

导入与迁移创建新目标、保留源库，不复制 backend 数据。切换后更新元数据路径、引擎及 raw 缓存目录；导出的二进制镜像可在两种引擎间交换。`compact` 回收元数据库空间，`rebuild` 从 backend 备份重建。完整步骤、恢复边界和命令见[元数据维护](docs/metadata.md)，跨引擎 FUSE 验证见[验证记录](docs/verification-metadata-engines-20261104.md)。当前是开发版本，不提供旧存储格式升级兼容。

## 块设备

Linux 上可以一条命令导出并挂接为设备，使用独立的块卷存储目录：

```bash
sudo cpfs blk --device /dev/cpblk01 --cache /data1/compactfs-blk-cache
```

默认创建 100 GiB 稀疏卷。新卷初始化、已有卷重挂、FLUSH/FUA、TRIM 和 SDK 接入见[块存储指导](docs/block.md)。块卷的内容是磁盘镜像；FUSE/Afero 文件卷的互通方式不适用于直接把块卷当作文件树挂载。

## 分布式部署

`cpfs auth -port 7430 -gw localhost:7420` 启动独立Auth，`cpfs gw -port 7420` 启动网关；`cpfs gw join -gw A B` 将两端对等组建集群。全局 `-gw`、各机HOME下的公共/端口实例配置和三机启动顺序见[Auth与网关部署](docs/gateway-auth.md)。

Meta/Auth 默认使用独立的加权 Raft 组；未配置成员时加入自身成为单节点，多机初始化可指定成员的投票份额和选主优先级。选举、写入和线性化读均要求严格加权多数，支持自动换主、日志追赶与空盘重建。Meta 的 namespace/placement 共用一条日志，Data 保存 RF3。公网只需公开各区域 Gateway，复制 RPC 和数据流经 owner 网关转发；region 可省略，默认空字符串，不影响启动与 RF3，填写后用于区域发现及副本放置。见[加权 Raft 部署与架构](docs/weighted-deployment.md)。

新卷可显式选择 `server meta --meta-consistency eventual`：Home 本地持久提交、outbox 后台复制，副本通过 Gateway 固定 follower 路径接收事件；同代数新副本和丢盘副本自动安装快照并续传。当前副本不提供文件服务或自动切主，Data 仍保持 RF3；配置、架构图和后续步骤见[最终一致模式](docs/distributed-consistency.md)。

远程挂载通过AK/SK的HMAC认证。`server init --namespaces team-a,team-b --namespace-keys 2` 初始化隔离空间与多组凭据，空名字/root是默认空间。独立Auth将账号、空间、AK revision和撤销日志事务持久化，再发布内存快照；在线namespace/key管理支持配额、共享资源预算和 `--wait` 撤销门禁确认。挂载只读取自己的0600私有凭据，不需要交互密码，见[多用户与命名空间](docs/namespace-multiuser.md)。

Meta 默认后台 repair/rebalance，Data 可 draining 迁出；Raft 模式尚未开放跨 leader 物理 GC。支持协调备份与保护根，独立 Auth 另行备份；严格恢复永久退休用户旧 AK。固定成员暂不支持在线变更票权，WAL 默认不自动压缩；只有显式开启且通过 active snapshot/leader/verified-proof 门禁后，admin 才能发起前缀回收，见[运行维护](docs/distributed-operations.md#显式-raft-wal-前缀回收)。恢复边界见[Auth Raft](docs/weighted-auth.md)，真实故障与重建证据见[跨机回归](docs/weighted-crosshost-validation-20261109.md)。

[DataVolume](docs/data-volume.md) 将 chunk 的逻辑定位与物理 Data 节点分开；同命名空间按原始内容去重，命中跳过压缩和上传。Meta 统一分配卷并维护 RAM 路由，迁移后文件引用不变；FUSE/Afero/blk 不需要增加定位或去重参数。卷容量、对象数和分配槽通过 Meta 的 `[meta.data_volume]` / `--data-volume-*` 配置，默认32MiB/64对象/64槽。O(1) 仅指卷表定位，读取仍申请 Meta 计划和 STS。

部署完成后，用自己的凭据连接已有 Gateway：

```bash
mkdir -p "$HOME/mnt/cpfs-cluster"
cpfs -gw http://127.0.0.1:7420 mount "$HOME/mnt/cpfs-cluster" \
  --cluster-credentials ./credentials/client.json --data-route proxy
```

`direct` 是默认数据路由，`proxy` 通过入口转发；两者使用相同去重和 RF3 确认边界。服务初始化与完整启动顺序见[部署指导](docs/weighted-deployment.md)，Go 接入见上方 [Afero 集群示例](#afero-连接分布式集群)。本次卷/元数据/通信格式已升级，旧格式会明确拒绝且不自动迁移，具体版本见 [DataVolume 格式边界](docs/data-volume.md#格式和验证范围)；真实功能结果见[验证记录](docs/data-volume-validation-20261118.md)。

公开集群组件归于 `fs/cluster`：基础 RPC/身份/STS 保留父包，`auth`、`authority`、`placement`、`files`、`backup`、`data`、`gateway` 分别实现账号、共识应用日志、RF3位置、远程文件、备份、对象流和网关。SDK直接导入对应子包，见[目录与导入路径](docs/layout.md)。

## 性能

[近期基准汇总](docs/performance.md#近期可复核基准更新于2026-11-19)按测量路径列出最近一次完整结果，保留各自的源码版本、缓存和同步边界。下表来自 2026-11-11 至 2026-11-18 的冻结版本，不是 DataVolume 合入后 HEAD 的新跑分：

| 测试 | 结果 | 条件与原始报告 |
| --- | ---: | --- |
| 五盘 Local/XFS + 项目 RAID0，真实 FUSE | 持久写 **6,697.63 MiB/s**；重挂校验读 **7,460.49 MiB/s** | 11-11，`3a2ee13`，每阶段64GiB、raw/4MiB、32并发、tmpfs spool，三轮中位；[报告](docs/xfs-spdk-final-comparison-20261111.md) |
| 热 stat，100k 文件，P1 / P16 | **951,562 / 5,905,202 次/s**，为同轮 XFS 的 **99.39% / 99.11%** | 11-16，`b1f4ede`，本地独占内核缓存、完整预热、相对路径；[报告](docs/metadata-warm-matched-xfs-validation-20261116.md) |
| 热 readdir，100k 项，P1 | **6,999,335 项/s**，为同轮 XFS 的 **116.29%** | 同上；逐项元数据 RPC 为0，反映缓存命中体验 |
| UNLINK，native，100k 文件/16目录，P1 / P16 | **37,060 / 53,374 次/s** | 11-17，`324514c` 加发布优化；API 返回计时，目录 fsync 另计；[报告](docs/metadata-unlink-publication-validation-20261117.md) |
| RENAME，native，100k 文件/16目录，P16 | **32,767 次/s** | 11-17，`9df24dc` 归档基点加属性域优化；API 返回计时，目录 fsync 另计；[报告](docs/metadata-rename-getattr-scope-validation-20261117.md) |
| Eventual Home 本地持久提交，native/P1，256B / 4KiB | **13,332 / 5,461 次/s** | 11-18，`268ebfb`，热点单键加持久 outbox，无发送器；[报告](docs/eventual-meta-performance-20261118.md) |
| 单副本后台追平，256B / 4KiB | **2,444 / 1,047 事件/s** | 同一报告；预存100事件，真实 HMAC、逐事件持久 ACK，同机 loopback |
| 完整元数据 RPC 快照重建 | **712.9 ms** | 同一报告；50k KV、8,750,089字节镜像，单副本、磁盘 spool |

热查询与命名修改是不同负载。UNLINK/RENAME 最新长窗只有 A/B、没有同批 XFS，不能借用热 stat 比例；命名修改仍有明显差距。Eventual 的 KV 基准不含 RF3 文件数据，也不是 FUSE/Afero 的文件吞吐。详细版本、默认 bbolt 的命名修改结果和原始 JSON 见总览。

DataVolume 最新完成的是[功能回归](docs/data-volume-validation-20261118.md)：同一1MiB文件第二次写入新增 Data payload **0字节**，尚无该版本吞吐复测。较早的百万文件、NBD、CPU/FPGA 压缩和解码结果继续保留在[性能总览](docs/performance.md)。

压缩组件的 GB/s 为十进制，文件读写使用 MiB/s；组件编码、缓存热读与完整持久化吞吐分别计量。

## 文档与开发

| 主题 | 指导 |
| --- | --- |
| Afero、异步缓存与应用内配置 | [Afero](export/afero/README.md)、[共享 option](fs/option/README.md) |
| 创建新卷、配置和后台挂载 | [Setup / new / mkfs](docs/setup.md) |
| 本地盘、Afero 对象 backend、S3、RAID/EC | [Backend](fs/backend/README.md)、[对象阵列](docs/storage-arrays.md) |
| 同步、恢复与读取缓存 | [Writeback](docs/writeback.md)、[Read](docs/read.md) |
| 元数据、迁移与灾后恢复 | [Metadata](docs/metadata.md)、[卷格式](docs/format.md) |
| 挂载进程的远端元数据缓存 | [配置、失效与一致性边界](docs/metadata-client-cache.md) |
| 多机存储架构与后续范围 | [加权 Raft 与跨区域网关](docs/weighted-deployment.md)、[共识规则](docs/weighted-raft.md)、[Auth 恢复](docs/weighted-auth.md)、[多用户隔离](docs/namespace-multiuser.md) |
| 性能与复现 | [指标总览](docs/performance.md)、[元数据分析](docs/metadata-performance.md) |
| FPGA、独立 worker 与算法 | [Worker](docs/worker.md)、[多算法](docs/multialgo-firmware.md)、[压缩预测](docs/compressibility.md) |
| 目录、架构、流程、技术选型 | [Codemap](codemap/README.md)、[开发约定](AGENTS.md) |

验证命令：

```bash
CGO_ENABLED=0 GOWORK=off go test ./...
CGO_ENABLED=0 GOWORK=off go vet ./...
```

## 许可

[MIT](LICENSE)。
