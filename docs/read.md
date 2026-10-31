# 后端读取、解压缓存与预取

NVMe 原始缓存命中时，单个 chunk 内的读取继续直接返回文件 FD，供 go-fuse 的 splice 路径使用。未命中时，从 backend 或编码对象缓存加载、解码完整 chunk；同一引用的并发请求共享一次加载。解码结果按引用的 hash、codec 和长度缓存，多个文件句柄可以复用。

读取只在文件锁内复制可变缓冲和取得不可变引用，backend I/O、解压和等待共享加载都在锁外执行。跨块读取先打开并持有原始缓存 FD，缓存淘汰、覆盖写和截断不会改变这个已打开的 inode。写入从解压缓存取得数据后先复制，再修改；不会修改其他读者持有的缓存字节。后续读重新查询引用，避免句柄复用旧的内容版本。

```toml
[read]
cache_bytes = "128MiB"
workers = 4
ahead = 4
raw_refill = true
```

对应参数为 `--read-cache-bytes`、`--read-workers`、`--read-ahead`、`--read-raw-refill`，可通过 `compactfs config set --key read.cache_bytes --value 256MiB` 等方式保存到默认配置。

- 默认使用 128 MiB 解压内存缓存，LRU 淘汰；容量包括缓存中的原始数据和正在加载的 raw 字节预留。backend/编码缓存/算法进程的缓冲、FUSE 请求缓冲，以及返回后尚未完成回复的切片不计入这个预算。
- `workers` 限制同时加载和解压的 chunk 数；默认 4，与写入及算法 worker 的设置独立。同块等待不会增加加载数。
- 连续读取时尝试预取接下来的 `ahead` 个已提交 chunk。预取不排队等待容量，并为前台请求保留一个加载槽。窗口最多为缓存可容纳的完整块数减一；仅容纳一块时关闭预取，避免提前淘汰当前块。`workers=1` 也不会主动预取。
- `ahead=0` 仅关闭预取。`cache_bytes=0` 关闭解压缓存和预取；非零容量必须至少容纳一个完整 chunk。NVMe 原始缓存的读取路径独立保留。
- 读请求取消时终止该请求的等待，共享加载可以继续服务其他读者。卸载会取消并等待全部加载，再关闭底层资源。失败结果不会缓存，下次访问重新加载。

`compactfs stat` / `stat --json` 的 `read_cache` 报告容量、用量、加载预留、并发数、命中、首次加载、合并等待、预取、预取命中、淘汰和错误。`hits` 是已经完成的缓存命中；`coalesced` 是等待正在进行的相同加载。`prefetch_hits` 包括命中预取完成的结果和提前转为前台需求的加载。预取数不代表全部读取收益：FUSE 已经发出并发请求时，主要由同块合并和并行加载提速。

从现有、已卸载且完成 `compactfs sync` 的 10 GiB fio 测试目录复测空 compactfs 缓存读取：

```bash
python3 scripts/benchmark-read.py --binary ./bin/compactfs \
  --source /data1/benchmark/cpu --parent /data1 --repeat 3
```

源目录需要 `backend/`、已关闭的 `metadata.log` 和已提交的 `data-50.bin` 引用。每次挂载复制元数据并使用全新 SSD/内存缓存，backend 对象供读取复用，不清空 OS page cache；因此指标表示 compactfs 缓存未命中，不能作为物理冷盘吞吐。默认读完整 10 GiB，逐 MiB 校验 fio CRC32C，同时覆盖启用和禁用原始写回两条路径。

启用 raw 写回缓存时，`raw_refill=true` 默认把 backend 解压结果异步回填到同一个 NVMe raw 缓存。回填只持有不可变切片，由单个 worker 执行，正在写入及排队的数据合计最多 8 个 chunk（默认 32 MiB），队列满则跳过，不阻塞读请求。后台校验 XXH3-128，使用临时文件、文件 fsync、原子 rename 和目录 fsync 后发布为 clean 数据；不会修改命名空间、增加脏数据或占用逻辑 quota。

回填不等待容量、不淘汰已有缓存；脏写正在提交或等待容量时跳过，并预留 5% 容量（至少一个待回填块）供新写使用。已经开始的一次文件写入不会被抢占。因此扫描速度超过 SSD 回填速度时只会缓存部分数据，不能承诺一次读完即全部变为 raw 热缓存。后续缺失读取可继续补齐。`cache_bytes=0` 只关闭内存缓存，raw 回填仍可独立工作；`--writeback=false` 或没有 SSD cache 时不创建回填任务。卸载取消并等待回填，未完成的可重建数据直接丢弃。`stat` 的 `raw_refill` 和 `writeback.clean_put_bytes` 单独报告结果。
