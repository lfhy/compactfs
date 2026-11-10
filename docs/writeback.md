# 原始数据的 NVMe 写回缓存

公开包路径为 `github.com/lfhy/compactfs/fs/cache/writer`，包名为 `writer`。
编码对象读缓存由父包 `fs/cache` 提供，原始块的持久化、pin 与淘汰由本包负责。

启用 `--cache` 后默认开启 raw writeback。前台接收与后台压缩是两个独立阶段；后台队列中的任务只保存 inode、chunk index、内容 hash 和长度，不持有整块原始内存。

`--codec none`（或 `raw`）提供不压缩模式：直接将原始字节提交 backend，不启动算法进程，不做预测或编码缓冲复制；仍然需要本地落盘、内容哈希、去重和 backend 提交。配置文件使用 `[compression] codec = "none"`，其他写回、同步和配额设置保持有效。已有压缩对象继续按引用格式解码，去重也可以复用历史压缩对象。

```text
Write -> 有界 raw 缓冲/本地写入队列 -> NVMe 原始 chunk + bbolt 元数据
                                     |
                                     +-> 预测/压缩 -> backend -> 元数据替换
```

## 写入和同步边界

- 默认 4 MiB chunk，聚合多个 FUSE 写请求。启用 `CAP_ASYNC_DIO` 和并发 direct writes，按覆盖区间聚合乱序请求。
- 完整 chunk 交给独立的本地工作池，并发计算哈希后持久化到 `<cache>/writeback`；先同步数据文件和父目录，再提交指向 raw chunk 的元数据记录。普通 `Write` 可以在入队后返回，本地 `fsync` 会等待这一阶段完成。
- 缓存锁只负责容量预留和索引更新，不同 hash 的文件写入、同步与发布可并行；相同 hash 合并为一次落盘，等待者仍分别持有 pin。预留容量计入预算，失败后归还。
- 最后不足一块的数据由 `fsync`、close 或空闲约一秒的检查点封口；`write-queue` 限制本地 raw 写入队列，并在可变 chunk 达到该数量时提前封口。运行中的写入任务和 FUSE 正在入队的请求也会占用 raw 内存，实际容量由 `write_buffer_bytes` 报告。磁盘中等待压缩的任务不受这条内存队列限制。
- `--sync-mode local` 是默认值。文件 `fsync` 等待本地原始数据与 bbolt 元数据持久化，不等待算法 worker 和 backend。
- `--sync-mode backend` 让文件 `fsync` 同时等待该 inode 的后台提交完成。
- `compactfs sync --timeout 10m MOUNTPOINT` 提交当前可变尾块并等待所有后台任务完成，失败或超时返回错误，脏数据仍保留。
- 正常卸载提交原始尾块、同步元数据并停止后台处理。未上传任务在下次挂载重建；卸载本身不要求排空 backend。

本地持久化依赖这块缓存盘。需要在离线、迁移或移除缓存盘前完成后端持久化时，先调用 `compactfs sync`。缓存有剩余容量时，后台速度主要影响积压量；前后台共享 CPU、内存和 NVMe 时仍可能竞争资源。

## 容量和缓存保留

`cache-bytes` 约束对象数据的合计预算，默认 80% 分配给原始写回层，20% 给编码对象读缓存。锁文件、绑定信息和目录元数据不计入数据预算。

```toml
[storage]
cache = "/data1/compactfs/cache"
cache_bytes = "100GiB"

[writeback]
enabled = true
bytes = "0"          # 0 自动分配；也可指定 70GiB 等值
sync_mode = "local"
workers = 8
write_queue = 128
```

同样支持参数 `--writeback`、`--writeback-bytes`、`--sync-mode`。原始预算至少需要容纳一块 chunk，并小于总 cache 预算。禁用写回可以使用 `--writeback=false`；禁用整个 cache 使用 `--cache=''`。

脏数据按元数据引用计数固定保留，不能被 LRU 淘汰。backend 提交完成、元数据替换并同步后才解除保护；clean 原始数据继续保留，后续写入需要空间时才淘汰。后台不再为新写入额外保存一份编码缓存；原始缓存淘汰后的 backend 读取仍可填充编码对象读缓存。编码缓存会在重启时重新计量存量，避免旧对象绕过预算。

原始预算全被脏数据占用时，新 chunk 写入等待后台释放空间，等待支持取消。压缩持续慢于输入时积压会增长，缓存不能无限吸收数据。

原始缓冲池在任务完成后复用已经分配的内存，最多保留 64 MiB 空闲空间；chunk 大于该值时最多保留一块。活跃缓冲继续受原有队列约束，池中空闲容量单独以 `write_buffer_pool_bytes` 报告。复用缓冲记录已初始化前缀和写入覆盖范围；完整覆盖跳过清零，其他范围在读取或封块前补零，保证稀疏写入和尾块不会暴露此前文件的内容。实际补零字节以 `write_buffer_zero_bytes` 报告。

原始缓存持有 256 个分片目录 FD 至关闭，避免逐块打开和关闭目录。文件数据同步及 rename 后领取目录同步票据；并发发布可以共享覆盖其票据的同步。同步期间新到的发布等待下一代，失败不会发布缓存引用，关闭会等待正在落盘的任务并关闭全部目录 FD。统计提供 `directory_syncs`、`directory_sync_nanos` 和 `directory_coalesced`。

## 后台文件提交

公开的 `chunk.Store.PutFile` 接收不可变普通文件，保留调用方的 fd 所有权和偏移。源 inode 在返回后也必须保持不可变，因为 backend 可能与其共享数据；调用方可以关闭 fd 或删除源路径。需要继续改写的源文件应先创建不可变副本再提交。Linux 上只读映射文件供哈希和编码使用，减少整块读回到匿名缓冲的复制；其他平台或映射不支持时使用普通读取。后台使用 `PutFileWithHash` 重新计算并核对原始内容哈希，在核验成功前不会向 backend 或编码缓存发布数据。重试复用本次调用已核验的哈希。

所有写入路径统一使用 XXH3-128 的 32 字符小写十六进制摘要；backend 对象键为 `chunks/xxh3-128/<前2字符>/<接着2字符>/<hash>`，raw cache 按摘要前两字符分片。内容寻址是非密码学的 128 位哈希，产品不依赖 cgo。开发阶段直接更换存储格式，旧的 64 字符 chunk key 不再接受；请为新版本创建新的 backend、metadata、cache。

backend 可实现 `backend.FileImporter`。当前本地 backend 在不可变源文件与目标位于同一文件系统时，通过硬链接发布独立的 backend 路径，并同步文件和目录；raw 对象可以复用原始缓存文件，支持共享输出文件的算法 worker 也可以直接导入压缩文件。发布前校验临时链接与源 fd 指向同一普通文件，发布时不覆盖并发写入的已有对象。源路径已被替换、跨文件系统或不支持硬链接时，自动从仍打开的 fd 按普通路径提交。其他 backend 通过文件流读取编码结果，不要求分配完整的 FUSE 编码输出缓冲。详见 [worker 文件协议](worker.md)。

删除 clean 缓存路径只移除它自己的链接，backend 路径及内容继续存在。同盘 raw 文件的数据区因而不必写入两次；cache 和 backend 的逻辑用量统计仍分别计数，不能相加作为物理盘占用。对象存储或其他磁盘不享有这项本地文件复用。

后台上传完成后先替换内存中的元数据引用；bbolt 每 50 ms 合并 fsync，后台维护约每
500 ms 执行一次元数据同步并解除已持久化引用的 pin。显式 `fsync`、`sync`、缓存容量等待
以及正常关闭会穿过异步写队列并建立同步屏障。这样不会让每个 chunk 都阻塞前台 inode
更新，同时保留本地恢复边界。

unlink/rmdir 同样不执行逐文件 fsync。待退休的 raw 引用进入现有退休队列，维护循环、缓存
压力或显式同步先使元数据删除越过持久化屏障，再调用 `Unpin`。已删除且没有在途 raw 任务
的 inode 会从 `stagedFile` 索引移除，避免百万小文件删除后保留无用的内存状态。

## 一致性和恢复

元数据使用本地 bbolt 引擎，旧 `metadata.log` 不自动迁移。暂存引用的 codec 名称是
`compactfs-raw-v1`，hash 对应本地不可变原始文件。后台使用原始内容 hash 进行正常 backend
去重。

首次创建目录时会创建并同步元数据数据库目录项。bbolt 事务原子发布 inode 和 chunk 引用；
后台 fsync 与显式 `Sync` 使用同一写队列屏障，重启读取当前 B+tree，不重放历史日志。

后台替换引用时对 inode 的最新元数据执行条件更新：原引用已被覆盖、截断或删除时，旧任务不会写回旧内容，也不会覆盖最新文件名和权限。

重启先从元数据重建 raw pin，再淘汰 clean 文件并恢复后台队列；原始数据缺失时挂载返回明确错误。缓存持有进程独占锁，并绑定 metadata 的绝对路径，避免另一命名空间把脏数据当成 clean 数据回收。存在暂存引用时，禁用写回或指定错误的缓存路径也会拒绝挂载。

原始 chunk 写入先于对应引用的元数据提交，崩溃可能留下未引用的 clean 文件；本地 `fsync` 成功的数据可从缓存和 bbolt 数据库恢复。尚未 fsync 的内存写入不保证跨崩溃保留。后台重试保持幂等：数据对象按内容寻址，元数据引用更新使用比较后替换。FPGA 失败回退 CPU、不可压缩数据保存 raw 的规则继续由算法 worker 执行。

## 读取

原始缓存同时服务 dirty 和 clean 数据。单 chunk 内的范围读取打开不可变文件 fd，go-fuse 在 Linux 上可使用 splice，fd 在内核消费完回复后关闭。即使 clean 文件并发淘汰，已打开 fd 仍然有效。

splice 需要 pipe 同时容纳响应头、数据和额外预留页；1 MiB 读取在本机默认 1 MiB pipe 上限下无法满足。超过该容量的读取直接使用 fd 填充回复缓冲，释放 fd 后通过向量回复，避免确定失败的 splice 和逐请求日志；较小请求仍可 splice。已经存在的字节回复也使用向量，避免 go-fuse 对其进行无效的 fd splice 尝试。因此不能把所有缓存命中都称为零拷贝。

元数据支持只取 inode 属性和指定 chunk，不会为一次 4 KiB 命中读取复制整个大文件的 chunk 列表。命中原始缓存时没有 4 MiB 编码对象读取或解压；缓存未命中时仍读取并解码 backend chunk。

## 诊断与验证

```bash
compactfs stat --json /mnt/compactfs
compactfs stat --watch /mnt/compactfs
compactfs log --errors /mnt/compactfs
compactfs sync --json --timeout 10m /mnt/compactfs
```

`stat` 的 `writeback` 对象包含容量、used/dirty/clean bytes、dirty chunks、reserved bytes、原始写入字节/耗时、容量等待耗时、waiters、淘汰及读取命中数。`raw_pending_jobs/bytes` 和 `raw_errors` 单独报告本地 NVMe 阶段，`write_buffer_bytes` 是可变缓冲及本地写入任务持有的 raw 内存容量，`write_buffer_pool_bytes` 是池中空闲容量，`write_buffer_allocations/reuses` 是累计分配及复用次数。后台 queue pending 是待压缩上传的逻辑引用，可能与去重后的物理 dirty 用量不同。

`backend_import_operations/bytes/nanos` 记录成功复用不可变文件的提交；`backend_import_fallbacks` 记录不满足条件后转普通提交的次数。`backend_put_bytes` 包含 import 对应的逻辑提交字节，不能当成 NVMe 实际写入量；后者需通过设备统计测量。

诊断 Unix socket 还提供 `/debug/pprof/profile?seconds=10`，可用 `curl --unix-socket SOCKET ...` 保存挂载进程的 CPU profile；该接口与其他诊断端点共用 0600 的 socket。本地 CLI 在组装层显式启动 [fs/diagnostics](../fs/diagnostics/README.md)，SDK 按需使用 Listen/Close；关闭引擎前必须停止并等待诊断请求，core 和 FUSE 挂载 API 不隐式创建 listener。

测试覆盖阻塞编码器时本地写入和 fsync、超小内存队列、跨句柄读写、重启后队列恢复、旧上传与覆盖/截断/重命名竞争、失败重试、脏缓存反压和 clean 缓存保留。产品构建使用 `CGO_ENABLED=0`。

基准脚本会分别记录本地 fsync 返回时的 backlog、额外 backend drain 时间，以及写入加排空的整体吞吐；两种同步边界不能直接混为同一个写入指标。

```bash
python3 scripts/benchmark-sdk.py --targets raw,none,cpu,fpga \
  --size-mib 10240 --writeback-mode local --mdtest /tmp/ior-4.0.0/src/mdtest

# 原路径对照（同一新二进制，禁用 raw writeback）
python3 scripts/benchmark-sdk.py --targets cpu,fpga \
  --size-mib 10240 --writeback-mode disabled

# 暂停算法 worker 后写入，强杀、重挂载，再从缓存与 backend 全量 CRC 读回
python3 scripts/verify-writeback-recovery.py --codec fpga --size-mib 10240

# 测量 10 GiB 不压缩写入的 CPU/设备写入量，并删除干净缓存后全量校验 backend
# 仅删除脚本自己创建的隔离目录中的 clean 缓存文件
python3 scripts/profile-cache.py --size-mib 10240
```

本机 XXH3-128 的 10 GiB fio、mdtest、CPU、设备写入量及恢复校验见[最新基准](benchmark-xxh3-20261031.md)。此前的缓存并发与文件复用见[缓存优化基准](benchmark-cache-20261031.md)，最初实现见[原始写回基准](benchmark-writeback-20261031.md)。各轮分别记录本地写入、后台提交与热缓存读取。
