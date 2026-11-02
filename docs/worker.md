# 独立算法 worker

`compactfs mount` 默认使用独立进程执行 gzip、LZ4、Zstd、FPGA 算法的压缩和解压。
四种 FPGA 镜像切换、`fpga-auto` 和独立 worker 构建见[多算法固件指导](multialgo-firmware.md)。
挂载进程保留 FUSE、元数据、去重、SSD cache、backend 和原有有界异步写回队列。
公开的 `codec/worker` 包提供版本化的 HTTP/Unix socket 接口。Linux 上的压缩与解压优先通过只读输入 FD 和独立输出 FD 交互；没有共享文件能力时通过有界二进制 body 传输。
产品仍使用 `CGO_ENABLED=0` 构建，不使用 `internal` 包。

`--codec none`（别名 `raw`）直接提交原始数据，不启动或连接算法 worker，也不做压缩预测。已有 gzip、FPGA gzip 和 zstd 对象使用进程内解码器读取；去重继续复用已有对象。`stat` 中 codec 名称为 `raw`，不出现 `codec_worker`，新数据的 encode 计数为 0。

```mermaid
flowchart LR
    F[FUSE] --> Q[有界异步写回队列]
    Q --> S[chunk.Store / 去重]
    S <-->|Unix socket / 输入 FD 与编码输出| W[独立算法 worker]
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

worker 常驻，不会为每个 chunk 重启进程。普通 HTTP 请求复用连接；FD 请求单独建立连接，在同一连接中完成握手、传递输入 FD 和接收结果。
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

同一卡的多个 FPGA 挂载应连接同一个 worker。默认使用一个核、同核事务串行；已验证四核 shell 可指定 `--fpga-cores 4`，各核使用独立 DMA 通道与寄存器区并行处理完整 chunk。
同一 Unix 用户的 worker 还对 user BAR 设备持有 advisory 文件锁；无法获得所有权时回退 CPU。
锁只约束采用这个约定的 worker，无法阻止其他直接打开 XDMA 的程序。
正式依赖仍为 `fpga-gzip v0.0.2`，使用与已验证 shell 一致的 32 KiB C2H 请求。四核需要尚未发版的 SDK 寄存器分区接口，可用 `scripts/build-fpga-worker.sh /root/fpga-gzip /root/compactfs/bin/compactfs-fpga-worker` 构建，再指定 `--worker-binary`、`--fpga-cores 4 --worker-max-procs 8 --worker-concurrency 4`。脚本使用临时 modfile，不修改正式依赖或全局 Go 设置；旧 SDK 请求多核会明确报错。完整命令、资源用量和 10 GiB 校验见[四核基准](benchmark-fpga-multicore-20261101.md)。
compactfs 的有界 chunk 使用 4 个 1 MiB H2C 槽，将每次事务的发送缓冲从 SDK 长流默认的 32 MiB 降为 4 MiB；不同大小 chunk 循环复用这些槽。正式依赖和 C2H 协议保持不变，单核参数的完整校验见[此前优化基准](benchmark-optimization-20261031.md)。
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
`file_requests` / `file_bytes` 统计成功的 FD 编码请求和输入字节；`file_fallbacks` 统计能力不可用时改走字节 body 的调用数，与 CPU 回退计数不同。
进程信息取自最近成功的响应；空闲期间重启 worker 后，下一次编解码请求会刷新 PID 和版本。
重试次数包括启动时等待 socket 就绪，不能直接当作数据写入失败次数。
`encode_nanos`、`decode_nanos` 包含 IPC 及等待时间，可结合队列深度和 cache/backend 耗时定位瓶颈。

## 单独升级

自动模式下，先生成新版，再通过 rename 原子替换配置的 worker 路径，最后给 **worker PID** 发送 SIGTERM。
旧进程停止接收新连接并排空已有请求后退出，挂载进程再从同一路径启动新版：

```bash
CGO_ENABLED=0 GOWORK=off go build \
  -ldflags '-X github.com/lfhy/compactfs/codec/worker.BuildVersion=codec-v2' \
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

协议目前为 `/v1/info`、`/v1/encode?codec=...`、`/v1/encode-file?codec=...`、`/v1/decode?codec=...`、`/v1/decode-file?codec=...`。
启动检查协议及可用 codec，每次成功响应也检查协议版本。
软件版本仅用于诊断，磁盘 `Ref.Codec` 继续记录 `gzip`、`zstd`、`fpga-gzip`、`raw`。
预测使用可选响应头，协议版本仍为 1；旧客户端可忽略这些字段。
自动 worker 的预测设置通过私有 TOML 配置传递，旧 worker 可忽略新配置键并继续工作；旧 worker 不提供预测指标。
更新必须保留历史编码的解码能力；改变数据格式需要新的编码标识及对应存储兼容性设计。
软件更新不等于 FPGA bitstream 无停顿升级，刷卡还需协调 DMA 停止和设备重新初始化。

## 性能与验证

Linux 上，`chunk.Store.PutFile` / `PutFileWithHash` 通过可选的公开 `codec.FileEncoder` 接口共享不可变的原始缓存文件。worker 的 `/v1/info` 返回 `file_encoding=true` 后，客户端先以 `Upgrade: compactfs-file-v1` 握手，收到 101 才通过 `SCM_RIGHTS` 传入一个 FD，worker 以只读 mmap 读取同一份页缓存。输入数据不经过 socket body，不再在 worker 中分配完整输入缓冲。非 Linux 或不具备该能力的 worker 使用有界 HTTP body；普通 `Codec.Encode([]byte)` 保留字节传输。

worker 在接收 FD 前获取与普通请求共用的并发槽位；接收原子设置 `CLOEXEC`，拒绝可写、多个、截断的 FD 消息，以及类型、大小不符的文件。调用方必须保证整个调用期间 inode 内容不可变；只读 FD 本身不能阻止其他句柄修改文件。客户端保留 FD 的所有权及 offset，worker 关闭收到的副本并解除映射。连接断开会取消编解码；正常停止先停止 HTTP 接入，再排空 FD 请求，超时后取消，完成后才释放 FPGA 所有权锁。

压缩不能节省空间时，服务只返回 raw 标记。`EncodeFile` 此时不向输出 writer 写字节，chunk store 复用已校验的原始文件；同盘本地 backend 可以硬链接导入，其他 backend 正常读取原文件提交。返回的压缩 body 仍在完整接收和检查大小后才发布给调用方，断线重试不会追加半截输出。内容哈希校验、原始文件 fsync、缓存目录同步和元数据同步仍保留。

FD 通道省去输入的 IPC 复制；压缩输出、FUSE 写入复制和 DMA 传输仍有各自的成本，不能将其称为整条链路零拷贝。
chunk store 的编码输出缓冲在 cache/backend 消费完成后才复用，最多保留 16 个空闲缓冲、合计 64 MiB；超大缓冲不进入池。`stat` 中的 `encode_buffer_allocations`、`encode_buffer_reuses` 和 `encode_buffer_pool_bytes` 用于观察分配、复用及空闲容量。

支持 `file_results=true` 的 Linux worker 还通过公开 `codec.FileResultEncoder` 接口共享输出文件。客户端在原始缓存所在目录创建权限 0600 的 `.codec-output-*` 临时文件，以 `Upgrade: compactfs-files-v1` 一次传入只读输入 FD 和读写输出 FD。worker 使用原有有界编码缓冲生成结果，写入输出文件并关闭自己的写入句柄后，才以空 HTTP body 确认完成。客户端验证结果长度、打开只读结果，再交给 backend；同盘本地 backend 可直接硬链接导入编码文件，其他 backend 按文件流提交，不再经过 FUSE 进程的完整输出缓冲。

每次重试使用独立输出 inode；断线后的旧 worker 只能继续写旧临时文件。输出结果由调用方 `Close`，关闭和删除临时名字均在 backend 消费完成后执行；raw 结果没有输出文件，继续复用输入。取消和失败会清理私有输出，writeback 重开时回收进程崩溃遗留的 `.codec-output-*` 文件。后台仍负责文件及目录同步、对象发布，前台本地 fsync 的保证不变。`file_output_requests` 和 `file_output_bytes` 报告该路径的调用数及实际编码输出字节；普通字节输入或不具备该能力的服务继续使用原有接口。
独立进程提供升级与故障隔离能力，实际吞吐需要针对 workload 测量。

`file_decoding=true` 的 Linux worker 支持公开 `codec.FileDecoder.DecodeFile`。chunk store 从本地 backend 或编码缓存取得只读文件后，通过 `/v1/decode-file`、双 FD 协议传入编码文件和私有 memfd；输入只读映射，解压输出写入 RAM memfd，不增加 NVMe 输出写入。worker 校验解压后的精确长度、关闭输出 FD 后才返回确认。客户端核对协议、长度和空 body，为 memfd 加上禁止写入、伸缩及更改 seals 的封印，再只读映射并交给目标 writer。每次重试使用独立 memfd，失败及取消直接关闭回收。源 FD 的所有权和 offset 保持不变。

解压缓存仍接收一次最终字节复制，worker 仍使用有界解压缓冲，因此这个接口不是整条读取零拷贝。缺少文件来源、旧 worker、非 Linux 或内核不支持 memfd 时使用有界字节接口。`file_decode_requests`、`file_decode_bytes` 报告成功共享解压次数和原始字节。编码缓存以只读 FD 支持该路径；替换或淘汰缓存名字不会改变已打开的 inode。缓存解码失败且已向目标写入字节时直接返回错误，避免回退追加重复数据。

2026-10-31 已验证：

- `CGO_ENABLED=0 GOWORK=off go test ./...`。
- `go test -race ./codec/worker ./fs/core ./codec`；race 测试构建使用 cgo，产品保持 nocgo。
- SIGKILL 自动重启、响应断开后重试、取消、输出大小限制、不兼容协议拒绝、设备锁互斥。
- FD 编码 gzip/zstd/raw 往返、已 unlink 输入的 offset/所有权保留、预测跳过后原 inode 导入、能力关闭时走字节 body、断线重试、取消释放容量，以及错误/多余/截断/可写 FD 的拒绝与泄漏检查。
- 实际挂载中将 worker-v1 原子升级至 worker-v2，FUSE PID 不变，写入正常完成、队列错误为 0。
- 改用 zstd 重挂载后，历史 gzip/raw 文件哈希一致；外部 FPGA worker 写入 4 个 4 MiB chunk，CPU 回退为 0。
- 再次挂载读回 gzip、zstd、FPGA gzip、raw 混合数据：5 个文件、168 MiB，SHA256 全部一致；卸载不停止外部 worker。

实机日志：`/data1/compactfs-worker-validation-20261031-wajnub2a/`。
脚本：`/data1/compactfs-worker-mount-validation-20261031.py`。
以上为功能及生命周期验证，不作为 fio 性能基准。

精简验证记录：[worker-validation-20261031.json](worker-validation-20261031.json)。

SDK v0.0.2、压缩预测及新旧 worker 互用的后续实测见[10 GiB 基准记录](benchmark-v0.0.2-20261031.md)。

输入 FD 共享、编码输出缓冲复用及后续 10 GiB fio / mdtest、CPU profile 和强杀恢复见[缓存与 worker 优化基准](benchmark-fd-20261031.md)。

算法 worker 对 gzip / fpga-gzip 数据共用 `decoder.Gzip`：固定 Huffman 码流使用纯 Go 快速路径，其他码流回退 klauspost/compress，校验完整 CRC32 和 ISIZE，并支持标准 gzip 多 member 流。编码算法集中在 `codec/encoder`，解码算法集中在 `codec/decoder`，`codec` 将两者组合并接入 FPGA 调度和回退；单独使用编解码器见[编码接口](../codec/encoder/README.md)、[解码接口](../codec/decoder/README.md)。`codec.Gzip` 返回标准库 `gzip.ErrHeader` / `gzip.ErrChecksum` 哨兵错误。完整公开调用路径的基准可对真实 backend 对象运行：`COMPACTFS_GZIP_BENCH_FIXTURE=/path/to/object GOWORK=off go test ./codec -run '^$' -bench BenchmarkGzipProductionDecoder -benchmem -count 3`。

`codec.NewGzip` 最多保留 4 个空闲标准库编码器；每次使用后解除输出引用并清理错误，下次借用时重置。写出失败、取消或调用间更改 `Level` 不会把旧状态带进新流。直接使用 `&codec.Gzip{Level: ...}` 仍有效，采用新建编码器路径。这个池按实例限制数量，不按请求数无限增长。

CPU 编码替换与实例复用的对照见[持续优化基准](benchmark-optimization-20261031.md)。微基准用标准库完整解压输出后计时：`COMPACTFS_GZIP_BENCH_FIXTURE=/path/to/object CGO_ENABLED=0 GOWORK=off go test ./codec -run '^$' -bench 'BenchmarkGzip(Encoder|ProductionEncoder)' -benchmem -cpu 1 -count 3`。最终保留标准库编码及有界复用；另一编码器虽然单独编码更快，但本轮没有稳定提高文件写入吞吐，生成数据的空缓存解压还更慢。
