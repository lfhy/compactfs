# compactfs

`compactfs` 是一个纯 Go 的 FUSE 文件系统项目，目标是把普通文件操作转换成：

```text
daemon -> worker -> 可选 SSD cache -> codec chunk -> backend
```

算法默认由独立的常驻 worker 进程执行，通过 Unix socket 交换二进制 chunk。
挂载自动拉起和监督 worker，也可连接外部服务；指定独立 worker 二进制后可以单独升级算法，无需卸载 FUSE。
启动、升级、协议兼容性和实机验证见[算法 worker 指导](docs/worker.md)。

压缩后 chunk 通过内容哈希去重，文件元数据和 chunk 数据都保存到 backend。元数据不是 JSON 文件，而是通过可插拔 `metadata.Engine` 持久化；默认引擎是纯 Go 的 append-only 二进制日志，读路径使用内存索引，后台可以 compact 回收旧记录。inode 属性、目录索引和文件 chunk 引用按独立二进制记录保存，更新一个 chunk 不会重写整个文件 manifest；事务提交前不会发布内存索引。压缩 codec 支持 gzip、纯 Go zstd 和 `github.com/lfhy/fpga-gzip`；FUSE 和存储路径不依赖 cgo。

项目仍在逐步实现中。当前仓库约定：根目录 `main.go` 是 daemon 入口，不使用 `internal` 包，所有可复用组件都放在公开子包中。

公开包的模块路径是 `github.com/lfhy/compactfs`；gzip 只是 `codec` 包中的一个算法实现，存储层会按 chunk 的 `Ref.Codec` 选择 gzip、zstd、FPGA gzip 或 raw。

## 规划的公开子包

- `backend`：本地目录和对象存储抽象；元数据也通过 backend 保存。
- `cache`：可选 SSD chunk cache。
- `chunk`：chunk 标识、固定分块和去重键。
- `codec`：标准 gzip、纯 Go zstd、FPGA gzip 和自动回退。
- `metadata`：可插拔事务引擎、append-only 日志、文件树、inode 和 chunk 引用。
- `worker`：读写任务队列和并发调度。
- `codecworker`：独立算法进程、Unix socket 编解码代理和进程监督。
- `fs`：FUSE 节点和文件读写实现。

FUSE 写路径采用有界 write-back 队列：多个小写入先在同一个 raw chunk 中合并，完整 chunk 交给 worker 并行压缩和写 backend；`Flush` 和 `Release` 只负责把脏 chunk 入队，`Fsync` 和 `FileSystem.Close` 才等待队列完成并提交元数据。这样不会为每个 1 MiB FUSE 请求重复压缩同一个 4 MiB chunk，也不会让普通 `close(2)` 等待压缩和后端 I/O。需要严格持久化边界时调用 `fsync(2)`。压缩 codec 是变换编码，端到端绝对零拷贝并不可行；实现重点是复用 chunk 缓冲、避免重复压缩，并让 backend 写入与前台写请求解耦。

新建 `FileSystem` 时默认使用四路 xxHash64 内容寻址，保留 64 个十六进制字符的 chunk key 形状；直接使用 `chunk.Store` 时仍默认采用兼容性的 SHA-256，也可以通过 `Store.Hasher` 显式选择哈希算法。

FPGA codec 仍然适合已经验证过 packetizer 协议的硬件。FPGA 事务失败时，`fs.New` 默认使用 gzip level 1 作为 CPU 回退，这样 FPGA gzip 和纯 CPU gzip 保持同一种 chunk 表示；gzip 和 zstd 都可以通过 `CGO_ENABLED=0` 构建。当前使用 `fpga-gzip v0.0.2`，SDK 校验输出 CRC32/ISIZE 且不修改宿主 `GOMAXPROCS`；XDMA 设备句柄仍按 chunk 打开，因为一次事务结束会关闭 stream。部署时参考 SDK 的 [XDMA 驱动补丁与安装指导](https://github.com/lfhy/fpga-gzip/blob/v0.0.2/docs/driver-install.md)。每个 chunk 的 `Ref.Codec` 单独记录表示，不能只根据当前挂载的主 codec 解码历史数据。

异步 chunk worker 默认对压缩和 backend 提交最多尝试 3 次，并使用可取消的指数退避。SSD cache 是独立的持久缓存，backend 提交成功后仍保留；只有容量淘汰或检测到损坏缓存时才会移除文件。

如果压缩结果不小于原始 chunk，chunk store 会直接保存原始字节并把引用标记为 `raw`，读取时跳过解压。使用 FPGA codec 时，FPGA 事务失败会在同一个异步 worker 中回退到纯 Go gzip，再按大小规则选择 gzip 或 raw 表示；已有 gzip/FPGA gzip chunk 仍可读取。chunk store 会根据已存对象的 gzip/zstd 帧头识别表示，切换主 codec 不会把旧对象误标成新算法。

算法 worker 默认先分散取样 128 KiB，使用纯 Go Deflate level 1 预测收益；样本输出/输入达到 0.94 时，直接返回 raw，省去整块 CPU/FPGA 压缩。每个 chunk 独立判断；预测选项和 `stat` 跳过指标见[压缩预测指导](docs/compressibility.md)。

## CLI 与 quota

根目录的 `main.go` 提供 `mount`、`worker`、`quota`、`config`、`stat` 和 `log` 子命令。零配置时默认读取 `~/.compactfs/config.toml`，目录不存在时会在 `config set` 时自动创建，也可以用 `--config` 指定其他文件：

```bash
# 查看逻辑用量、去重后的 chunk 用量、backend/cache 用量和压缩比
compactfs quota show --backend /data/compactfs/backend \
  --metadata /data/compactfs/metadata.log --cache /data1/compactfs-cache

# 只查看压缩比，或输出机器可读 JSON
compactfs quota ratio --backend /data/compactfs/backend --metadata /data/compactfs/metadata.log
compactfs quota show --config /etc/compactfs.toml --backend /data/compactfs/backend --json

# 设置 FUSE 逻辑容量上限；0 表示取消上限。省略 --config 会写 ~/.compactfs/config.toml
compactfs quota set --limit 100GiB
compactfs quota set --config /etc/compactfs.toml --limit 0

# 查看和修改默认配置
compactfs config path
compactfs config show
compactfs config set --backend /data/compactfs/backend --metadata /data/compactfs/metadata.log --cache /data1/compactfs-cache
compactfs config set --quota 100GiB
compactfs config set --key storage.backend --value /data/compactfs/backend

# 启动一个 FUSE 挂载；backend、metadata、cache、codec 等参数可写入
# ~/.compactfs/config.toml，也可以在命令行覆盖
compactfs mount /mnt/compactfs
compactfs mount --backend /data1/compactfs/backend \
  --metadata /data1/compactfs/metadata.log --cache /data1/compactfs/cache \
  --cache-bytes 200GiB --codec gzip /mnt/compactfs

# 使用 XDMA FPGA gzip；设备路径也可以写进 ~/.compactfs/config.toml
compactfs mount --codec fpga \
  --fpga-user-device /dev/xdma0_user \
  --fpga-h2c-device /dev/xdma0_h2c_0 \
  --fpga-c2h-device /dev/xdma0_c2h_0 /mnt/compactfs
```

`quota set` 写入 TOML 的 `[fuse] quota_bytes`。挂载时将这个值传给 `fs.Config.QuotaBytes`，FUSE 写入会按所有普通文件的逻辑大小检查，超过上限返回 `ENOSPC`；压缩比例不会改变 quota 的语义。统计命令中的 `compression_ratio` 是唯一引用 chunk 的原始大小除以存储大小，cache 是独立持久缓存，backend 成功后仍会保留。

## 挂载诊断

每个 `fs.FileSystem.Mount` 挂载都会在 `~/.compactfs/run/` 创建权限为 0600 的 Unix socket。`stat` 和 `log` 命令通过这个 socket 查询运行中的挂载，不会扫描 backend，也不会打断写回：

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
```

`stat` 会分别报告 `encode_nanos`、`cache_put_nanos`、`backend_put_nanos` 和队列 pending 深度，可以区分压缩 CPU、SSD cache、backend 持久化或队列拥塞。`log` 保留最近 4096 个事件，记录 chunk 写回耗时、文件名、inode 和错误；`/goroutines` 端点可用于需要时抓取 Go goroutine 栈。

配置文件可以只写需要覆盖的项；完全不写时会使用 `~/.compactfs/backend`、`~/.compactfs/metadata.log` 和 `~/.compactfs/cache`：

```toml
[storage]
backend = "/data/compactfs/backend"
metadata = "/data/compactfs/metadata.log"
cache = "/data1/compactfs-cache"
cache_bytes = "100GiB"

[compression]
codec = "gzip"
gzip_level = 1
zstd_level = 1
chunk_size = "4MiB"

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
user = "/dev/xdma0_user"
h2c = "/dev/xdma0_h2c_0"
c2h = "/dev/xdma0_c2h_0"

[fuse]
quota_bytes = 107374182400
```

SDK v0.0.2、压缩预测前后、CPU/FPGA 及裸盘的 10 GiB fio / mdtest 结果见[最新基准](docs/benchmark-v0.0.2-20261031.md)。挂载、裸盘和 jcli 的历史对照见[基准测试记录](docs/benchmark.md)。

## 元数据设计参考

元数据层参考了 JuiceFS 的分层方式，但没有复制其实现：文件名到 inode、inode 属性和 chunk/slice 位置分别建索引，更新通过事务提交，数据对象保持不可变。当前本地引擎把事务记录追加到日志并在内存中维护索引；事务视图只保存本次写入和删除，不会为每次更新复制整个命名空间。后续接入 Redis、SQL 或事务型 KV 时，应继续实现 `metadata.Engine` 的原子 `View` / `Update` 语义。

参考资料：

- [JuiceFS 元数据引擎文档](https://juicefs.com/docs/community/databases_for_metadata)
- [JuiceFS 元数据与数据存储设计](https://juicefs.com/en/blog/engineering/design-metadata-data-storage)
- [JuiceFS 元数据引擎基准](https://juicefs.com/docs/community/metadata_engines_benchmark)
- [JuiceFS `pkg/meta` 接口源码](https://github.com/juicedata/juicefs/blob/main/pkg/meta/interface.go)

## 许可证

MIT
