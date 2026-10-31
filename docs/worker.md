# 独立算法 worker

`compactfs mount` 默认使用独立进程执行 gzip、zstd、FPGA gzip 的压缩和解压。
挂载进程保留 FUSE、元数据、去重、SSD cache、backend 和原有有界异步写回队列。
公开的 `codecworker` 包提供版本化的 HTTP/Unix socket 接口，chunk 通过二进制 body 传输。
产品仍使用 `CGO_ENABLED=0` 构建，不使用 `internal` 包。

`--codec none`（别名 `raw`）直接提交原始数据，不启动或连接算法 worker，也不做压缩预测。已有 gzip、FPGA gzip 和 zstd 对象使用进程内解码器读取；去重继续复用已有对象。`stat` 中 codec 名称为 `raw`，不出现 `codec_worker`，新数据的 encode 计数为 0。

```mermaid
flowchart LR
    F[FUSE] --> Q[有界异步写回队列]
    Q --> S[chunk.Store / 去重]
    S <-->|Unix socket / 二进制 chunk| W[独立算法 worker]
    W --> G[gzip / zstd / FPGA gzip]
    S --> C[SSD cache]
    S --> B[backend]
    F --> M[metadata.Engine]
```

启用原始写回缓存时，close/flush 把原始 chunk 交给本地工作池，默认 fsync 只等待本地数据和元数据持久化；卸载保留尚未上传的磁盘任务。`compactfs sync` 等待后台提交，或使用 `--sync-mode backend` 让 fsync 等待 backend。禁用原始写回时 fsync 仍等待 backend。详见[原始写回说明](writeback.md)。
worker 不拥有持久化元数据，不会提前确认数据已提交到 backend。

## 启动

零配置挂载会自动执行当前程序的 `worker` 子命令，创建私有目录和权限为 0600 的 Unix socket：

```bash
CGO_ENABLED=0 GOWORK=off go build -o compactfs .
./compactfs mount /mnt/compactfs
# 或选择 FPGA
./compactfs mount --codec fpga /mnt/compactfs
```

worker 常驻并复用连接，不会为每个 chunk 重启进程。
默认使用 4 个 Go P、4 个并发请求，FUSE 保留自己的调度设置；两者的并发数可分别配置。
父进程监督自动 worker，退出后会重启；父进程死亡时，worker 通过存活管道获知并退出。
正常卸载先排空写回，再关闭自动 worker。

单独发布算法程序时指定独立路径，该程序需实现兼容的 `worker` 子命令：

```bash
CGO_ENABLED=0 GOWORK=off go build -o /usr/local/bin/compactfs-codec .
compactfs mount --worker-binary /usr/local/bin/compactfs-codec /mnt/compactfs
```

也可由 systemd 等工具管理外部 worker，多个挂载共用服务：

```bash
# 一个终端或服务中启动
compactfs worker --socket ~/.compactfs/run/codec.sock --max-procs 4 --concurrency 4

# 另一个终端挂载
compactfs mount --worker-mode external \
  --worker-socket ~/.compactfs/run/codec.sock --codec gzip /mnt/compactfs
```

显式设置 `--worker-socket` 时，默认的 auto 模式也会连接外部服务。
卸载不会停止外部 worker。`--worker-mode local` 可用于进程内 codec 的兼容测试和性能对照。
外部模式下，级别、设备和调度参数由 worker 的配置决定，挂载的 `--codec` 选择算法。

同一卡的多个 FPGA 挂载应连接同一个 worker，硬件事务在服务内串行执行。
同一 Unix 用户的 worker 还对 user BAR 设备持有 advisory 文件锁；无法获得所有权时回退 CPU。
锁只约束采用这个约定的 worker，无法阻止其他直接打开 XDMA 的程序。
当前依赖 `fpga-gzip v0.0.2`，使用与已验证 shell 一致的 32 KiB C2H 请求。
SDK 不修改 `GOMAXPROCS`；`worker.max_procs` 只控制独立算法进程，FUSE 保持自己的调度并发。
FPGA 输出核对输入 CRC32/ISIZE，失败触发 circuit breaker 和 CPU gzip 回退。

worker 默认对每个 chunk 做分散取样的 Deflate 收益预测，不可压缩输入提前返回 raw，免去整块压缩和无用的 FPGA 传输。
预测配置、误判含义和指标见[压缩预测指导](compressibility.md)。

## 配置与诊断

仍使用 `~/.compactfs/config.toml`：

```toml
[worker]
check = "deflate"
sample_size = "128KiB"
deflate_ratio = 0.94
entropy_threshold = 7.90
mode = "auto"       # auto / external / local
binary = ""         # auto：空值使用当前程序
socket = ""         # 非空时连接已启动的服务
max_procs = 4
concurrency = 4
max_chunk = "64MiB" # 必须覆盖历史和当前 raw chunk 大小
timeout = "30s"     # 包括连接重试的单次调用时间上限
```

```bash
compactfs config set --key worker.binary --value /usr/local/bin/compactfs-codec
compactfs config set --key worker.max_procs --value 4
compactfs stat /mnt/compactfs
compactfs stat --json /mnt/compactfs
compactfs log --errors --follow /mnt/compactfs
```

`stat` 的 `codec_worker` 显示 PID、socket、软件版本、协议版本、重试次数、最近编码和 CPU 回退次数。
其中 `prediction` 显示预检、取样、跳过的 chunk/字节数及预检耗时；提前返回 raw 不计入 CPU 回退。
进程信息取自最近成功的响应；空闲期间重启 worker 后，下一次编解码请求会刷新 PID 和版本。
重试次数包括启动时等待 socket 就绪，不能直接当作数据写入失败次数。
`encode_nanos`、`decode_nanos` 包含 IPC 及等待时间，可结合队列深度和 cache/backend 耗时定位瓶颈。

## 单独升级

自动模式下，先生成新版，再通过 rename 原子替换配置的 worker 路径，最后给 **worker PID** 发送 SIGTERM。
旧进程停止接收新连接并排空已有请求后退出，挂载进程再从同一路径启动新版：

```bash
CGO_ENABLED=0 GOWORK=off go build \
  -ldflags '-X github.com/lfhy/compactfs/codecworker.BuildVersion=codec-v2' \
  -o /usr/local/bin/compactfs-codec.new .
mv /usr/local/bin/compactfs-codec.new /usr/local/bin/compactfs-codec
# 从 compactfs stat 获取 worker PID 后填写
codec_pid=12345
kill -TERM "$codec_pid"
```

不要直接覆盖正在执行的文件，也不要向 FUSE PID 发信号。
外部模式由进程管理器完成同样的停止、启动步骤。
连接中断、HTTP 503、响应中途断开会在超时范围内重试；完整接收并验证长度后才向调用方发布输出。
请求是无持久化副作用的 chunk 编解码，重试不会重复发布元数据或提交 backend。
升级超过超时会返回 I/O 错误，队列满时施加背压，不会无限积压或确认未提交的数据。

协议目前为 `/v1/info`、`/v1/encode?codec=...`、`/v1/decode?codec=...`。
启动检查协议及可用 codec，每次成功响应也检查协议版本。
软件版本仅用于诊断，磁盘 `Ref.Codec` 继续记录 `gzip`、`zstd`、`fpga-gzip`、`raw`。
预测使用可选响应头，协议版本仍为 1；旧客户端可忽略这些字段。
自动 worker 的预测设置通过私有 TOML 配置传递，旧 worker 可忽略新配置键并继续工作；旧 worker 不提供预测指标。
更新必须保留历史编码的解码能力；改变数据格式需要新的编码标识及对应存储兼容性设计。
软件更新不等于 FPGA bitstream 无停顿升级，刷卡还需协调 DMA 停止和设备重新初始化。

## 性能与验证

持久连接、并发限制及复用输出 buffer 减少 IPC 开销，分配输入 chunk 前先获取并发槽位。
压缩不能节省空间时，服务只返回 raw 标记，客户端复用原数据，不回传膨胀后的 payload。
Unix socket 传输仍有内存复制，当前尚未实现共享内存/FD 传递。
独立进程提供升级与故障隔离能力，实际吞吐需要针对 workload 测量。

2026-10-31 已验证：

- `CGO_ENABLED=0 GOWORK=off go test ./...`。
- `go test -race ./codecworker ./fs ./codec`；race 测试构建使用 cgo，产品保持 nocgo。
- SIGKILL 自动重启、响应断开后重试、取消、输出大小限制、不兼容协议拒绝、设备锁互斥。
- 实际挂载中将 worker-v1 原子升级至 worker-v2，FUSE PID 不变，写入正常完成、队列错误为 0。
- 改用 zstd 重挂载后，历史 gzip/raw 文件哈希一致；外部 FPGA worker 写入 4 个 4 MiB chunk，CPU 回退为 0。
- 再次挂载读回 gzip、zstd、FPGA gzip、raw 混合数据：5 个文件、168 MiB，SHA256 全部一致；卸载不停止外部 worker。

实机日志：`/data1/compactfs-worker-validation-20261031-wajnub2a/`。
脚本：`/data1/compactfs-worker-mount-validation-20261031.py`。
以上为功能及生命周期验证，不作为 fio 性能基准。

精简验证记录：[worker-validation-20261031.json](worker-validation-20261031.json)。

SDK v0.0.2、压缩预测及新旧 worker 互用的后续实测见[10 GiB 基准记录](benchmark-v0.0.2-20261031.md)。
