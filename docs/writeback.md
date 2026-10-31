# 原始数据的 NVMe 写回缓存

启用 `--cache` 后默认开启 raw writeback。前台接收与后台压缩是两个独立阶段；后台队列中的任务只保存 inode、chunk index、内容 hash 和长度，不持有整块原始内存。

`--codec none`（或 `raw`）提供不压缩模式：直接将原始字节提交 backend，不启动算法进程，不做预测或编码缓冲复制；仍然需要本地落盘、内容哈希、去重和 backend 提交。配置文件使用 `[compression] codec = "none"`，其他写回、同步和配额设置保持有效。已有压缩对象继续按引用格式解码，去重也可以复用历史压缩对象。

```text
Write -> 有界 raw 缓冲/本地写入队列 -> NVMe 原始 chunk + append-only 元数据
                                     |
                                     +-> 预测/压缩 -> backend -> 元数据替换
```

## 写入和同步边界

- 默认 4 MiB chunk，聚合多个 FUSE 写请求。启用 `CAP_ASYNC_DIO` 和并发 direct writes，按覆盖区间聚合乱序请求。
- 完整 chunk 交给独立的本地工作池，并发计算哈希后持久化到 `<cache>/writeback`；先同步数据文件和父目录，再提交指向 raw chunk 的元数据记录。普通 `Write` 可以在入队后返回，本地 `fsync` 会等待这一阶段完成。
- 最后不足一块的数据由 `fsync`、close 或空闲约一秒的检查点封口；`write-queue` 限制本地 raw 写入队列，并在可变 chunk 达到该数量时提前封口。运行中的写入任务和 FUSE 正在入队的请求也会占用 raw 内存，实际容量由 `write_buffer_bytes` 报告。磁盘中等待压缩的任务不受这条内存队列限制。
- `--sync-mode local` 是默认值。文件 `fsync` 等待本地原始数据与元数据日志持久化，不等待算法 worker 和 backend。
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

## 一致性和恢复

元数据仍使用二进制 append-only 引擎。暂存引用的 codec 名称是 `compactfs-raw-v1`，hash 对应本地不可变原始文件。后台使用原始内容 hash 进行正常 backend 去重。

首次创建目录时同步新目录和已存在的父目录，创建元数据日志后同步其目录项；metadata compact 使用一次原子替换并同步父目录，避免切换日志时留下路径缺口。

后台替换引用时对 inode 的最新元数据执行条件更新：原引用已被覆盖、截断或删除时，旧任务不会写回旧内容，也不会覆盖最新文件名和权限。

重启先从元数据重建 raw pin，再淘汰 clean 文件并恢复后台队列；原始数据缺失时挂载返回明确错误。缓存持有进程独占锁，并绑定 metadata 的绝对路径，避免另一命名空间把脏数据当成 clean 数据回收。存在暂存引用时，禁用写回或指定错误的缓存路径也会拒绝挂载。

原始 chunk 写入先于对应引用的元数据提交，崩溃可能留下未引用的 clean 文件；本地 `fsync` 成功的数据可从缓存和日志恢复。尚未 fsync 的内存写入不保证跨崩溃保留。后台重试保持幂等：数据对象按内容寻址，元数据引用更新使用比较后替换。FPGA 失败回退 CPU、不可压缩数据保存 raw 的规则继续由算法 worker 执行。

## 读取

原始缓存同时服务 dirty 和 clean 数据。单 chunk 内的范围读取打开不可变文件 fd，go-fuse 在 Linux 上可使用 splice，fd 在内核消费完回复后关闭。即使 clean 文件并发淘汰，已打开 fd 仍然有效。

元数据支持只取 inode 属性和指定 chunk，不会为一次 4 KiB 命中读取复制整个大文件的 chunk 列表。命中原始缓存时没有 4 MiB 编码对象读取或解压；缓存未命中时仍读取并解码 backend chunk。

## 诊断与验证

```bash
compactfs stat --json /mnt/compactfs
compactfs stat --watch /mnt/compactfs
compactfs log --errors /mnt/compactfs
compactfs sync --json --timeout 10m /mnt/compactfs
```

`stat` 的 `writeback` 对象包含容量、used/dirty/clean bytes、dirty chunks、原始写入字节/耗时、容量等待耗时、淘汰及读取命中数。`raw_pending_jobs/bytes` 和 `raw_errors` 单独报告本地 NVMe 阶段，`write_buffer_bytes` 是可变缓冲及本地写入任务持有的 raw 内存容量。后台 queue pending 是待压缩上传的逻辑引用，可能与去重后的物理 dirty 用量不同。

诊断 Unix socket 还提供 `/debug/pprof/profile?seconds=10`，可用 `curl --unix-socket SOCKET ...` 保存挂载进程的 CPU profile；该接口与其他诊断端点共用 0600 的 socket。

测试覆盖阻塞编码器时本地写入和 fsync、超小内存队列、跨句柄读写、重启后队列恢复、旧上传与覆盖/截断/重命名竞争、失败重试、脏缓存反压和 clean 缓存保留。产品构建使用 `CGO_ENABLED=0`。

基准脚本会分别记录本地 fsync 返回时的 backlog、额外 backend drain 时间，以及写入加排空的整体吞吐；两种同步边界不能直接混为同一个写入指标。

```bash
python3 scripts/benchmark-sdk.py --targets raw,cpu,fpga \
  --size-mib 10240 --writeback-mode local --mdtest /tmp/ior-4.0.0/src/mdtest

# 原路径对照（同一新二进制，禁用 raw writeback）
python3 scripts/benchmark-sdk.py --targets cpu,fpga \
  --size-mib 10240 --writeback-mode disabled

# 暂停算法 worker 后写入，强杀、重挂载，再从缓存与 backend 全量 CRC 读回
python3 scripts/verify-writeback-recovery.py --codec fpga --size-mib 10240
```

本机完整 10 GiB fio、mdtest 和进程崩溃恢复结果见[原始写回基准](benchmark-writeback-20261031.md)，其中分别记录本地写入、后台提交与热缓存读取。
