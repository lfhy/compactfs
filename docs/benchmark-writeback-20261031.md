# NVMe 原始写回缓存：10 GiB fio、mdtest 与崩溃恢复

2026-10-31 在 `/data1` 实测。原始写回实现提交为 `f0f5cb3`，SDK 仍为 `github.com/lfhy/fpga-gzip v0.0.2`。后续 `82ee98e` 补齐初始目录同步和元数据日志的原子替换，没有改变本轮测量的正常读写路径。以下是单轮测量，MiB/s 使用 1024² 字节。

前台已经可以在压缩 worker 停止时写入并完成本地 `fsync`。默认同步边界是本地原始缓存和元数据；等待 backend 持久化需要调用 `compactfs sync`，也可使用 `--sync-mode backend`。

## 本轮改动

```text
前台 Write -> 有界 raw 内存队列 -> 本地工作池 -> NVMe 原始 chunk + 元数据
                                                     |
后台                                     磁盘任务引用 -> 预测/压缩 -> backend
```

本地写入和后台编码使用各自的工作池。后台积压只保存磁盘引用，避免压缩队列的 RAM 上限限制前台速度。脏数据在 backend 提交、元数据替换并同步前不能淘汰；完成上传的原始块继续作为读缓存保留。原始缓存命中按范围读取，使用文件 fd 交给 go-fuse 的 splice 路径。

同时启用 FUSE 异步 direct I/O 和并发 direct writes，修复同一文件内的写请求串行化；元数据增加单 chunk 查询和更新，避免每次 4 KiB 读取都复制整个文件的引用列表。完整行为见[写回说明](writeback.md)。

## 条件与口径

- 双路 Intel Xeon Gold 6336Y，96 个逻辑 CPU，Go 1.26.0，产品以 `CGO_ENABLED=0` 构建。
- Linux `6.12.0-211.69.1.el10_2.x86_64`；`/data1` 为 `/dev/nvme3n1` 上的 XFS，backend、metadata、cache 均在该盘。
- 4 MiB chunk；本地持久化、后台编码各 8 个 worker，本地队列 128；cache 总预算 32 GiB，原始层约 25.6 GiB。各输入文件完整写入 10 GiB。
- 独立算法进程 `GOMAXPROCS=4`、并发 4，FUSE 进程不限制为单 P。默认 Deflate 预测取样 128 KiB，收益不足 6% 则存 raw。
- FPGA 使用一个硬件核和 XDMA 通道；驱动为中断模式，srcversion `4053DCC3523124C6CC000FA`。
- fio 3.36，`libaio`、`direct=1`、单 job，顺序 1 MiB / depth 32，写完 `end_fsync=1`。`refill_buffers=1`、`scramble_buffers=1`，输入分别为 0% 和 50% 可压缩数据。
- 每 1 MiB 写入 CRC32C 校验头，随后完整读回校验；4 KiB 随机读单独执行 10 秒、depth 64。没有测试随机写。
- mdtest 4.0.0，单进程 `-n 1000 -i 3 -P -u`，表中为三次均值。

未全局清空 OS page cache。compactfs 读取紧随写入和后台排空，命中保留的原始块，属于热缓存读取；即使 fio 使用 direct I/O，内部 raw cache 仍可命中 OS page cache。裸文件使用 direct I/O。热读不能代表压缩对象的冷缓存解码性能。

## fio

| 路径 | fio 输入 | 写入 MiB/s | 热顺序读 MiB/s | 热 4 KiB 随机读 IOPS | backend 输出/输入 |
| --- | --- | ---: | ---: | ---: | ---: |
| /data1 裸文件 | 0% | 2561.28 | 5895.22 | 357,974.70 | 100% |
| /data1 裸文件 | 50% | 3167.34 | 5995.32 | 362,167.18 | 100% |
| CPU gzip level 1 | 0% | 961.77 | 6198.55 | 121,002.10 | 100% |
| CPU gzip level 1 | 50% | 977.38 | 6593.69 | 112,739.25 | 50.05% |
| FPGA gzip | 0% | 1039.81 | 5868.19 | 125,076.08 | 100% |
| FPGA gzip | 50% | 1122.56 | 5688.89 | 120,749.83 | 53.64% |

0% 输入的 2560 个 chunk 全部被预测为不可压缩并保存 raw；FPGA 组这时没有执行整块硬件压缩。50% 输入的 2560 个 chunk 全部继续编码，FPGA CPU 回退为 0。热顺序读主要受内存、page cache 和 FUSE 调度限制，数值可能超过裸文件 direct I/O。

### 本地同步与后台提交

`fsync` 耗时仅指最后一次同步调用，不含此前的写入时间。积压快照在 fio 完成后立即采集；后台排空耗时是随后执行 `compactfs sync` 的额外时间。

| 路径 / 输入 | 最后 fsync ms | 本地同步后待提交 GiB | 额外 backend 排空秒 | 写入加排空的墙钟吞吐 MiB/s |
| --- | ---: | ---: | ---: | ---: |
| CPU / 0% | 3.57 | 0 | 0.0033 | 927.92 |
| CPU / 50% | 3.05 | 0 | 0.0033 | 940.76 |
| FPGA / 0% | 4.53 | 0 | 0.0037 | 1000.58 |
| FPGA / 50% | 3.12 | 7.47 | 26.1588 | 286.94 |

FPGA / 50% 本地同步后仍有 1912 个 chunk、8,019,509,248 字节等待后台处理；本地 raw 队列已排空。10 GiB 写入加 backend 排空共 35.6866 秒，说明前台已独立于编码积压，整条后台处理能力仍约 287 MiB/s。

墙钟吞吐包含 fio 进程启动和统计开销，和上一表的 fio 内部吞吐口径不同。后台排空只是写完后剩余的时间，不能用 10 GiB 除以 26.1588 秒当作完整后台吞吐。

### 与旧路径的关系

[旧基准](benchmark-v0.0.2-20261031.md) 在同机、同盘、相同 SDK 和预测配置下，FPGA / 50% 写入为 293.45 MiB/s，其 `fsync` 等待 backend。现在前台本地持久化为 1122.56 MiB/s，应用可约快 3.83 倍返回，但两者的持久化边界不同；计入 backend 排空仍是约 287 MiB/s，没有提升 FPGA 本身的编码速度。

CPU / 50% 旧路径为 1180.27 MiB/s，本轮为 977.38 MiB/s。原始写回增加整份原始数据的 NVMe 写入及持久化，快编码路径也会承担这部分成本；并非所有写入组合都更快。`--writeback=false` 可以保留旧路径。

旧路径热读命中编码对象，4 KiB 请求也可能整块读取并解码。本轮热读命中原始缓存，读放大已经消除；这些结果不能用来声称 CPU gzip 解码或 FPGA 输出解码变快。原始缓存被淘汰后，压缩对象仍有整块解码成本。

## mdtest

单位为平均操作/秒。空文件没有压缩 payload，stat 包含客户端缓存影响。

| 路径 | 目录创建 | 目录 stat | 文件创建 | 文件 stat |
| --- | ---: | ---: | ---: | ---: |
| 裸文件 | 107,655 | 944,053 | 89,385 | 934,240 |
| CPU gzip | 23,138 | 932,708 | 16,592 | 907,915 |
| FPGA gzip | 27,361 | 915,337 | 18,831 | 919,270 |

本轮没有提升小文件元数据创建速度。旧轮 CPU / FPGA 文件创建分别约 23,076 / 20,800 次每秒；本轮该指标更低，元数据与同步路径仍需单独优化。三轮迭代的小规模结果不代表 metadata 引擎的持久化吞吐上限。

## 10 GiB 崩溃恢复与 backend 校验

独立验证先暂停算法 worker，使其完全不能返回压缩结果，再写入 10 GiB / 50% 输入并执行本地 `fsync`。

- 写入 **1466.00 MiB/s**，本地 raw pending 为 0，全部 10 GiB / 2560 个 chunk 均为 dirty，后台完成数为 0。
- 对挂载进程执行 `SIGKILL`，卸掉失效挂载，再用同一 metadata/cache 重新挂载，自动重建全部任务。
- `compactfs sync` 后 dirty、pending 均为 0，FPGA CPU 回退为 0。
- 从保留的原始缓存完整读取 10 GiB，CRC32C 全部通过，热读 6368.16 MiB/s。
- 重新挂载并禁用 raw writeback，强制读 encoded backend 对象。再次完整读取 10 GiB 并校验通过，速率 **114.51 MiB/s**，backend 实际读取 5,759,225,565 字节，2560 次解码，decode error 为 0。

backend-only 读没有使用原始缓存，但没有清空 OS page cache；它验证压缩内容和解码链路，不能称作物理冷盘基准。本轮是进程崩溃恢复测试，没有模拟主机掉电。

## 检查与复测

全量 `CGO_ENABLED=0 go test ./...`、`go vet ./...` 通过；fs/writeback/metadata/cache/worker/cmd race 检查通过。单测覆盖阻塞编码器、超小队列、缓存容量反压、跨句柄读取、恢复、重试、覆盖/截断/重命名竞争，以及元数据日志替换失败。

```bash
CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/compactfs .

python3 scripts/benchmark-sdk.py --targets raw,cpu,fpga \
  --size-mib 10240 --random-read-seconds 10 --writeback-mode local \
  --mdtest /tmp/ior-4.0.0/src/mdtest

# 停止算法 worker 后写入，再 SIGKILL、恢复、backend CRC 全量校验
python3 scripts/verify-writeback-recovery.py --codec fpga --size-mib 10240

# 同一新二进制关闭原始写回，单独复测旧路径
python3 scripts/benchmark-sdk.py --targets cpu,fpga \
  --size-mib 10240 --writeback-mode disabled
```

每轮创建独立目录，测试正常结束自动卸载并关闭 worker，完整数据与日志保留在 `/data1`。复测 FPGA 需要已验证的 bitstream、XDMA 驱动与设备，不应与其他 FPGA 测试同时运行。

精简数据：[benchmark-writeback-20261031.json](benchmark-writeback-20261031.json)。本轮原始证据：

```text
/data1/compactfs-sdk-v0.0.2-20261031-105614-ntgyrhcq/
/data1/compactfs-writeback-recovery-mqt9f1fb/results.json
```

结果目录保留测量二进制 `compactfs-f0f5cb3`、build info、fio 命令/JSON、同步前后 stat、进程 CPU/RSS、mdtest、iostat、quota 和日志。测量二进制 SHA256：`9d34e5c58f4ed39e8f74b3e66a585136a285a5ec7c05ebfc399a34d2c78e1d34`。大文件及原始日志不加入 Git。
