# SPDK 原生 NVMe 对象后端

`--backend-type=spdk` 通过 Unix socket 将对象交给独立原生 SPDK 服务，服务直接访问
NVMe。Go 客户端位于 `fs/backend`，产品仍以 `CGO_ENABLED=0` 构建；SPDK 服务单独构建和启动。
这条路径不在 SPDK 上再挂 XFS。原生客户端也可作为 `backend.Array` 的叶成员，复用项目内部 RAID/EC 算法。
服务的初始化、启动及当前持久化和空间回收边界见[原生服务指导](../native/spdk/README.md)。

原生磁盘格式 v1 当前是实验性 append-only 日志：覆盖和删除追加记录，不回收旧 extent，
容量或索引上限耗尽时明确拒绝写入。成员有序清单固定，不能通过更改服务配置自动加盘或重排。
启动恢复检查已提交记录链，数据 payload 的 CRC 在 Get 时检查；不等于启动时扫描全部内容。

## 创建与挂载

先准备并启动原生服务，再创建文件系统配置和新的本地元数据：

```bash
cpfs new --yes -c /data1/spdk-volume.toml \
  --root /data1/spdk-state --mountpoint /mnt/cpfs-spdk \
  --backend-type spdk --spdk-socket /run/cpfs-spdk.sock \
  --spdk-max-conns 32 --codec none
cpfs mount -c /data1/spdk-volume.toml
cpfs stat /mnt/cpfs-spdk
cpfs sync /mnt/cpfs-spdk --timeout 10m
cpfs umount /mnt/cpfs-spdk
```

`new`、`setup`、`mkfs` 是同一入口。它们不格式化 NVMe，不启动原生进程；`--root` 仍保存
元数据、可选 raw/编码缓存和日志。`--config-only` 只生成配置，不连接服务。普通创建失败保留
已发布配置，便于检查服务后再次挂载。SPDK 模式不接受 setup 的 `--members` 或 RAID/EC 几何参数；
原生设备的选择由独立服务管理。

## CLI 与 TOML

```toml
[storage]
backend_type = "spdk"
metadata = "/data1/spdk-state/metadata.db"
cache = "/data1/spdk-state/cache"
cache_bytes = "100GiB"

[storage.spdk]
socket = "/run/cpfs-spdk.sock"
max_conns = 32
# expected_identity = "服务返回的固定存储身份"
```

| 参数 | 配置键 | 含义 |
| --- | --- | --- |
| `--spdk-socket` | `storage.spdk.socket` | 必填绝对 Unix socket 路径；CLI 支持展开 `~` |
| `--spdk-max-conns` | `storage.spdk.max_conns` | 连接上限 1..1024；省略或 0 使用 32 |
| `--spdk-expected-identity` | `storage.spdk.expected_identity` | 可选精确存储身份约束 |

blk 使用 `[block.storage]` 和 `[block.storage.spdk]`，同名 CLI 参数覆盖各自配置。
配置解析不连接服务；打开后端时握手取得持久存储身份，每条新连接继续核对身份。
core 将该身份绑定到元数据，已有缓存不能掩盖误连其他存储。连接失败不会改用 Local 或 S3。
修改 socket 不迁移对象；换盘、换库和恢复需要遵守原生服务的身份与恢复规则。

`backup create/list`、`rebuild`、`history`、`quota show/ratio` 和 metadata export 复用同一后端配置。
例如卸载后执行 `cpfs backup create -c /data1/spdk-volume.toml`；备份对象也保存在 SPDK 后端。
`compact`、metadata import/migrate 只操作本地元数据，不因此连接 SPDK。
分布式 `server data` 和集群备份目标选择不在此次接入范围内。

## SDK 与关闭顺序

```go
objects, err := backend.NewSPDK(ctx, backend.SPDKConfig{
    Socket: "/run/cpfs-spdk.sock",
    MaxConns: 32,
})
if err != nil { return err }
defer objects.Close()
storage, err := core.New(option.Config{},
    option.WithMetadata(meta.Options{Path: "/data1/spdk-state/metadata.db"}),
    option.WithChunks(&chunk.Store{Backend: objects, Codec: codec.Raw{}}),
)
if err != nil { return err }
defer storage.Close()
// 把 storage 交给 FUSE、Afero 或 blk；先停止导出并关闭文件句柄。
```

三个导出使用现有 `WithChunks`，没有独立 SPDK 存储选项。应用拥有客户端，先停止导出和请求，
再关闭 core，最后关闭 SPDK 客户端。Get 的流必须由调用方关闭；客户端不冒充本地 FD 或 hardlink。

上传客户端复用 1 MiB+4 B 的固定缓冲，按现有 CSP1 上限发送最多 1 MiB payload，长度前缀与正文
合并写入 socket；请求头/key 同样合并。缓冲在本次调用返回后归还，短读、总长和 CRC 校验保持，
不会为完整对象分配同等大小的缓冲。并发上传的固定缓冲成本比旧 256 KiB 配置更高。

同层 RAID0 对照可以用五个独立单盘服务作为 `ArrayConfig` 的五个 `type="spdk"` 叶成员，配置见[对象阵列](../fs/backend/README.md#阵列配置文件)。`cpfs setup --level raid0 --members 'spdk:/run/cpfs-a.sock,spdk:/run/cpfs-b.sock'` 可生成配置；各叶的预期身份和连接上限由 TOML 设置。配置打开的客户端随 `Array.Close()` 关闭，直接 SDK `NewArray` 注入的客户端仍由应用持有。

对象和 FUSE 基准均支持重复 `--array-spdk-socket PATH`，与 Local `--array-member`、单服务 `--spdk-socket` 互斥。两侧使用同一 `--array-id`、`--array-level raid0`、`--array-parallel`、`--array-temp`；工具先记录并固定每叶 UUID，复用完整 Array 的 spool/SHA-256/提交记录。FUSE 可重复 `--array-spdk-rpc PATH` 采集全部服务的 bdev 计数；SPDK 成员不执行文件 fadvise。FUSE daemon CPU 与 sidecar CPU/hugepage 应分别记录。
CLI Runtime 只关闭自己打开的后端；命名空间注入的共享 backend 继续由外层 owner 关闭。

有 raw 缓存时，`fsync local` 仍只确认本地可恢复；`cpfs sync` 和 backend 同步等待对象提交。
设备块吞吐、对象提交吞吐与 FUSE 端到端吞吐分别记录，写入返回和 backend 排空分别计时。
旧[文件 AIO 可行性测试](spdk-20261105.md)保留原结果，不能作为本后端的实测吞吐。

## 验证已有服务

在操作者已初始化并启动的专用测试服务上运行：

```bash
CPFS_SPDK_TEST_SOCKET=/run/cpfs-spdk.sock CGO_ENABLED=0 GOWORK=off \
  go test ./fs/option -run '^TestSPDKAcrossExportsAndBackupRecovery$' -count=1 -timeout=180s
```

该 opt-in 测试只使用随机对象前缀与新的临时元数据，验证 Afero、FUSE Node/Handle 和 blk
写入、无缓存重开、备份恢复及身份拒绝；不格式化设备、不启停服务，也不声称内核 FUSE 挂载或吞吐结果。
结束时仅删除本次前缀内的对象。

真实 NVMe 强杀后的确认前缀、三导出和内核 FUSE 回归见[功能验证记录](native-spdk-validation-20261110.md)。

两个性能工具使用新的隔离目录，原生服务由操作者事先启动：

```bash
CGO_ENABLED=0 GOWORK=off go run scripts/benchmark-native-backend.go \
  --output /data1/NEW-object-test --spdk-socket /run/cpfs-spdk.sock \
  --objects 16384 --object-mib 4 --concurrency 32 --runs 3
python3 scripts/benchmark-native-fuse.py --output /data1/NEW-fuse-test \
  --spdk-socket /run/cpfs-spdk.sock --gib 64 --jobs 32 --read-cache-mib 512
```

省略 `--spdk-socket` 使用输出目录内的 Local 后端。对象工具包含不可变发布确认与逐对象 XXH3
校验；FUSE 工具禁用 raw/编码缓存，写入包含 backend fsync，卸载重挂后校验读回。
512 MiB 解压缓存仅容纳活动窗口，不代表整个数据集缓存命中；应核对 backend 字节和设备计数。

读取并发由共享 `--read-workers` / `[read].workers` 控制，默认 4，与 `--workers` 和
`--spdk-max-conns` 独立。Local raw FD 范围读取可以绕过解码加载器，SPDK 整对象加载受其
并发限制；连接池变大不会自动提高该限制。测试应核对 `read_cache.workers`，将相同配置的
代码对照与增加读并发的调参结果分开。完整读取与缓冲边界见[读取指导](read.md)。
