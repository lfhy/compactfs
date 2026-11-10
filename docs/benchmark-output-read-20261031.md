# 共享压缩输出文件与后端读取优化：10 GiB 对照

2026-10-31 在 `/data1` 复测。旧版 `dcb7a30` 已包含原始缓存、输入 FD 和输出缓冲复用；共享输出文件为 `21259c4`，加入共享解压缓存与预取后的最终版为 `cfc5d9a`。二进制均从干净提交以 `CGO_ENABLED=0` 构建，SDK 保持 `github.com/lfhy/fpga-gzip v0.0.2`，本轮未刷新 FPGA bitstream。完整数值、逐轮结果及原始路径见 [JSON 数据](benchmark-output-read-20261031.json)。

## 实现与测量边界

编码时通过 Unix SCM_RIGHTS 同时传入只读输入 FD 和私有输出 FD；压缩完成后仅返回元数据，FUSE 进程从只读输出文件提交 backend。同盘本地 backend 可以硬链接导入压缩结果；其他 backend 从文件流读取。预测跳过或压缩膨胀时使用原始文件。每次重试创建独立输出 inode，断线旧请求不能修改后续发布的数据。worker 内仍使用编码缓冲，解码仍走 HTTP body，不代表整条链路零拷贝。详见 [worker 协议](worker.md)。

backend 读路径加入 128 MiB 共享不可变解压缓存，合并相同引用的并发请求，并限制最多 4 路加载；顺序读取尝试向前预取 4 块。文件锁内只处理可变数据快照和引用，加载、解压与等待在锁外执行。原始缓存命中继续使用 FD 范围读取。写入取得共享数据后先复制，读者按最新引用选择缓存版本。详见 [读取配置](read.md)。

- 双路 Xeon Gold 6336Y，96 逻辑 CPU；Go 1.26.0，Linux `6.12.0-211.69.1.el10_2.x86_64`。
- `/data1` 为 NVMe XFS，backend、metadata、32 GiB SSD cache 同盘；chunk 4 MiB，本地写入和上传各 8 workers，write queue 128。算法进程 GOMAXPROCS=4、并发 4，FUSE 调度器独立。
- fio 3.36，libaio、direct=1、单 job、1 MiB / iodepth 32；每次完整 10 GiB，写入以本地 fsync 结束，再等待 backend 排空并全量 CRC32C 读回。0% / 50% 为 fio 输入的可压缩比例。
- 空缓存读取每次新建 compactfs SSD/内存缓存，复制关闭且已提交的元数据，共享不可变 backend 对象；不清空 OS page cache。因此这里的冷读指 compactfs 缓存未命中，不代表物理冷盘吞吐。热读与裸盘 direct I/O 指标不能直接混用。
- 所有磁盘基准串行执行；CPU 秒是进程所有线程的 CPU 用时。MiB/s = 1024² 字节/秒。

## CPU gzip / 50%：三轮写入

旧版首轮为初始完整矩阵，新版首轮为最终完整矩阵；随后按旧 2、新 2、旧 3、新 3 的顺序交替测完整 10 GiB。每轮均校验 CRC32C，报告中位数。

| 指标 | 旧版 | 新版 | 变化 |
| --- | ---: | ---: | ---: |
| 异步写入 MiB/s | 1,537.31 | 1,624.62 | +5.68% |
| FUSE CPU 秒 | 10.25 | 7.67 | -25.17% |
| FUSE + worker CPU 秒 | 32.86 | 30.42 | -7.43% |
| 写入加 backend 排空 MiB/s | 1,446.95 | 1,533.88 | +6.01% |

| 版本 | 三轮写入 MiB/s |
| --- | --- |
| 旧版 | 1,498.17 / 1,537.31 / 1,754.63 |
| 新版 | 1,609.56 / 1,677.86 / 1,624.62 |

写入存在明显单轮波动，旧版第三轮也高于对应新版；这一轮的稳定收益主要体现在 FUSE CPU 用时和压缩结果无需完整返回 FUSE。最终版每组 2560 块的编码输出缓冲分配均为 0；可压缩组的 backend 文件导入从旧版 0 次增加到 2560 次。raw 预测跳过路径原本就能导入原始文件，不用其速度表示 FPGA 实际编码吞吐。

## backend 空缓存读取：三轮对照

读取相同的已提交 CPU gzip / 50% / 10 GiB 数据，每次使用全新 compactfs cache；首轮旧版先测，最终版第 1 轮后按旧 2、新 2、旧 3、新 3 交替读取。两条路径分别重新挂载，均全量 CRC32C 校验。

| 读取路径 | 旧 MiB/s | 新 MiB/s | 倍率 | 旧解压次数 | 新解压次数 |
| --- | ---: | ---: | ---: | ---: | ---: |
| 启用原始写回，原始缓存未命中 | 123.16 | 1,796.18 | 14.58× | 10,240 | 2,560 |
| 禁用原始写回 | 324.31 | 1,362.25 | 4.20× | 2,560 | 2,560 |

| 读取路径 / 版本 | 三轮 MiB/s |
| --- | --- |
| 启用写回 / 旧 | 123.23 / 121.06 / 123.16 |
| 启用写回 / 新 | 1,761.87 / 1,796.18 / 1,806.32 |
| 禁用写回 / 旧 | 334.18 / 324.31 / 318.74 |
| 禁用写回 / 新 | 1,373.39 / 1,337.69 / 1,362.25 |

旧默认路径在 inode 锁内等待 backend/解压，1 MiB FUSE 读重复解压相同的 4 MiB chunk：10 GiB 共 10240 次解压。新版共 2560 次，并发请求合并为一次加载。旧禁用写回路径已有单句柄一块缓存，解压次数原本就是 2560，但读取与解压串行；新版共享加载和顺序预取进一步提高并行度。新旧 backend 首次读取仍为 2560 块，不是将整份 10 GiB 文件常驻内存后重读。

最终版解压缓存使用量加加载预留不超过 128 MiB，读取结束加载数和预留均归零，解压及缓存加载错误为 0。默认路径在 fio 已发出并发请求时主要依靠同块合并提速；禁用写回路径的顺序预取也发挥作用。预取计数与逐轮 CPU、用量数据保存在 JSON 及每次 `read.stats.json`。

这组三轮读取使用 CPU gzip 生成的对象。FPGA 生成的压缩对象在下文恢复测试中单独读回，backend 读取为 352.97 MiB/s；本轮没有对 FPGA 压缩对象做三轮新旧空缓存对照，不能把 CPU gzip 的 1796.18 MiB/s 套到 FPGA 输出上。

## 最终版 fio 与 mdtest 回归

完整矩阵为单轮；热随机读使用 4 KiB / depth 64，运行 10 秒。顺序读和随机读均命中刚写入的原始缓存，不能用作解压速度。

| 模式 / 输入 | 写入 MiB/s | 热顺序读 MiB/s | 热 4 KiB IOPS | 写入加排空 MiB/s | 存储比 |
| --- | ---: | ---: | ---: | ---: | ---: |
| none / 0% | 1,540.78 | 6,388.02 | 109,071.49 | 1,457.25 | 100.00% |
| none / 50% | 1,659.11 | 6,610.72 | 110,980.30 | 1,568.84 | 100.00% |
| CPU gzip / 0% | 1,611.84 | 6,671.01 | 118,744.95 | 1,522.35 | 100.00% |
| CPU gzip / 50% | 1,609.56 | 6,340.56 | 111,914.72 | 1,511.10 | 50.05% |
| FPGA gzip / 0% | 1,686.15 | 6,428.12 | 124,077.48 | 1,581.40 | 100.00% |
| FPGA gzip / 50% | 1,633.17 | 6,236.30 | 116,970.81 | 294.35 | 53.64% |

FPGA 的前台写入主要反映 NVMe 缓存接收速度，真正持续吞吐应看写入加排空。50% 输入全部编码，0% 输入全部经预测跳过；本轮 FPGA CPU 回退为 0。共享文件减少进程间复制和 FUSE 开销，没有提高 FPGA 核心算法本身的吞吐。

`mdtest` 4.0.0，单进程 `-a POSIX -n 1000 -i 3 -P -u`；下表为 3 次迭代的平均 ops/s。本轮没有修改元数据引擎，表格作为最终版回归记录。

| 模式 | 文件创建 | 文件 stat | 文件读取 | 文件删除 | 目录创建 | 目录 stat | 目录删除 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| none | 16,659.24 | 890,065.35 | 32,888.49 | 5,478.64 | 22,746.63 | 901,522.23 | 9,081.72 |
| cpu | 19,975.60 | 875,958.39 | 40,996.95 | 5,530.70 | 25,312.91 | 841,120.82 | 9,383.22 |
| fpga | 20,294.85 | 892,734.27 | 42,617.23 | 5,436.46 | 27,788.56 | 900,027.12 | 9,411.60 |

## 强杀恢复与验证

最终版暂停 FPGA worker 后写完整 10 GiB 并完成本地 fsync，确认全部数据仍为 dirty，再 SIGKILL 挂载进程和 worker。重新挂载后恢复 10 GiB 脏数据，排空后 pending / dirty 均为 0；原始缓存全量 CRC32C 读取 6,131.74 MiB/s，再禁用 raw writeback 从 backend 全量 CRC32C 读回 352.97 MiB/s。FPGA CPU 回退与解压错误均为 0。

产品为 CGO_ENABLED=0。以下检查通过；竞态检查使用测试所需的 cgo，不影响产品构建：

```bash
CGO_ENABLED=0 GOWORK=off go test ./...
CGO_ENABLED=0 GOWORK=off go vet ./...
GOWORK=off go test -race ./fs/core ./cmd/... ./codec/worker ./fs/chunk ./fs/cache/writer
```

额外测试覆盖共享输出文件的只读所有权、导入与流式 backend、断线重试 inode 隔离、取消及孤儿临时文件回收；读取测试覆盖同块合并、单请求取消不影响其他读者、预取并发和容量上限、关闭取消等待、不同块并行、读等待不阻塞新块写入、覆盖写不修改共享数据以及其他句柄读取新版本。

## 复测命令与证据

```bash
CGO_ENABLED=0 GOWORK=off go build -trimpath -o ./bin/compactfs .
python3 scripts/benchmark-sdk.py --binary ./bin/compactfs --parent /data1 \
  --targets none,cpu,fpga --size-mib 10240 --random-read-seconds 10 \
  --mdtest /tmp/ior-4.0.0/src/mdtest

python3 scripts/benchmark-read.py --binary ./bin/compactfs \
  --source /data1/benchmark/cpu --parent /data1 --repeat 3

python3 scripts/verify-writeback-recovery.py --binary ./bin/compactfs \
  --parent /data1 --size-mib 10240 --codec fpga
```

`benchmark-read.py` 的 source 需要来自已卸载、已提交的 benchmark-sdk CPU 目录；不能使用仍含 staged 引用的独立元数据副本。新旧对照须分别使用对应提交的二进制和全新 cache，避免把热缓存算入空缓存读取。

本机完整证据目录：`/data1/compactfs-output-read-20261031-154041-fmjve2n4`。`run-final.py` 保存精确执行顺序，`final-run.json` 保存各阶段入口；各目录保留 fio 原始 JSON、命令、stat、CPU/RSS、挂载日志、mdtest 输出和构建信息。JSON 报告索引到全部原始路径。
