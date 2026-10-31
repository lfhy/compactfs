# 缓存并发、文件复用和缓冲池：10 GiB 基准

2026-10-31 在 `/data1` 测量。主要优化提交为 `7130c47`；后续 `f9187ce` 完成对无效 splice 尝试的绕过。本报告主表使用后者重新构建的二进制，SDK 保持 `github.com/lfhy/fpga-gzip v0.0.2`。

## 已定位并修改的路径

1. 原始缓存的全局写锁曾覆盖写文件、同步和重命名，使不同 chunk 的落盘串行。现在仅短暂锁住容量预留及索引；不同 hash 并行，相同 hash 合并落盘，各引用独立持有 pin。失败会撤销预留，关闭会等待进行中的 I/O。
2. 后台曾整块读回原始缓存，再向同一 NVMe 的本地 backend 写第二份数据。`chunk.Store.PutFile` 在 Linux 上只读映射文件；最终为 raw 且目标同文件系统时，`backend.FileImporter` 用独立硬链接持久化对象。源路径发生变化或不支持链接时退回普通提交。压缩对象仍正常写入编码字节。
3. 后台曾在每个 chunk 上传后同步元数据日志，持锁期间前台 inode 更新也会等待。现在约每 500 ms 批量同步；同步前保留 raw pin。显式 fsync/sync、容量等待和关闭仍完成相应同步。
4. 原始 chunk 曾反复分配、缺页和释放 mmap。现在使用有界缓冲池，最多保留 64 MiB 空闲缓冲（chunk 更大时一块），复用前清零，活跃缓冲仍受原有队列约束。
5. 1 MiB fd 读取加协议头及预留页超过本机 1 MiB pipe 上限，go-fuse 每次尝试 splice 都会失败并写日志。现在这类读取直接从已打开的 fd 填充回复缓冲，不持有 inode 锁，使用向量回复跳过 splice；已经是字节缓冲的回复也直接使用向量。较小的 fd 请求保留 splice 路径。不修改宿主 sysctl。

同盘文件复用先校验临时链接与源 fd 指向同一普通文件，发布时不覆盖已存在对象，并同步文件及目录。缓存淘汰只删除缓存链接，backend 的内容继续存在。它适用于 `none`、预测跳过以及压缩膨胀后的 raw；其他盘和其他 backend 使用原有提交路径。

内容 hash、去重 key 和磁盘格式保持原有算法。后台仍重新计算内容 hash 并与暂存引用核对，没有跳过数据完整性检查。默认 fsync 仍保证本地 raw 缓存和元数据可恢复，`compactfs sync` 等待 backend；没有通过降低同步保证获得下表结果。

## 条件与口径

- 双路 Xeon Gold 6336Y，96 个逻辑 CPU，Go 1.26.0，产品 `CGO_ENABLED=0`。
- Linux `6.12.0-211.69.1.el10_2.x86_64`；`/data1` 是 `/dev/nvme3n1` 上的 XFS，cache、backend、metadata 共用该 NVMe。
- 4 MiB chunk，本地和后台各 8 个 worker，本地队列 128；cache 32 GiB，其中 raw 约 25.6 GiB。FUSE 不限制为单 P；独立算法进程 GOMAXPROCS=4、并发 4，默认 Deflate 预测。
- fio 3.36、单 job、libaio、direct=1；顺序 1 MiB / depth 32，每组完整 10 GiB，最后 end_fsync=1。0% 与 50% 输入均启用 refill/scramble，避免整块重复去重。
- 每 1 MiB 写入 CRC32C 头，随后完整读回校验；4 KiB 随机读 depth 64、运行 10 秒。没有测随机写。
- mdtest 4.0.0，单进程 `-n 1000 -i 3 -P -u`，报告三次均值。
- FPGA 使用一个硬件核及 XDMA 通道，中断模式，驱动 srcversion `4053DCC3523124C6CC000FA`。

以下是单轮结果，MiB/s = 1024² 字节。内部 raw cache/backend 是缓冲 I/O，未清空 OS page cache；顺序读与随机读为保留的原始缓存热读。裸文件使用 direct I/O。热读速率可能超过物理盘带宽，不能解释为 NVMe 冷读或解压速度。

## fio 主结果

| 路径 | fio 输入 | 写入 MiB/s | 热顺序读 MiB/s | 热 4 KiB 随机读 IOPS |
| --- | ---: | ---: | ---: | ---: |
| /data1 裸文件 | 0% | 2550.44 | 5960.42 | 360,467.35 |
| /data1 裸文件 | 50% | 3222.15 | 6041.30 | 358,831.72 |
| compactfs none | 0% | 1554.81 | 5891.83 | 128,966.00 |
| compactfs none | 50% | 1439.01 | 6564.10 | 122,388.72 |
| CPU gzip level 1 | 0% | 1308.12 | 5641.87 | 119,794.14 |
| CPU gzip level 1 | 50% | 1165.76 | 6593.69 | 116,685.99 |
| FPGA gzip | 0% | 1273.32 | 6404.00 | 117,052.79 |
| FPGA gzip | 50% | 1380.43 | 6589.45 | 117,456.45 |

0% 输入时 CPU/FPGA 的 2560 个 chunk 都被预测为不可压缩并保存 raw，全部通过文件 import 提交；这组没有整块 FPGA 编码。50% 输入则全部编码，CPU 和 FPGA 的 backend 输出/输入分别约 50.05% 和 53.64%，FPGA CPU 回退为 0。`none` 不启动算法 worker，预测及 encode 计数为 0，两组都 import 2560 个 raw 文件。

与优化前同机、同盘、相同 chunk/队列/同步设置的历史轮次比较：

| 路径 / 输入 | 优化前 MiB/s | 本轮 MiB/s | 提升 |
| --- | ---: | ---: | ---: |
| compactfs none / 0% | 1118.64 | 1554.81 | +38.99% |
| compactfs none / 50% | 1148.11 | 1439.01 | +25.34% |
| CPU gzip level 1 / 0% | 961.77 | 1308.12 | +36.01% |
| CPU gzip level 1 / 50% | 977.38 | 1165.76 | +19.27% |
| FPGA gzip / 0% | 1039.81 | 1273.32 | +22.46% |
| FPGA gzip / 50% | 1122.56 | 1380.43 | +22.97% |

不压缩基线来自 `81d0d9d`；CPU/FPGA 基线来自 `f0f5cb3`，完整配置和原始证据分别见[不压缩基准](benchmark-none-20261031.md)及[原始写回基准](benchmark-writeback-20261031.md)。它们是不同轮次的实测比较，并非多轮统计均值。

主要优化完成但尚未修复大读 splice 重试时，`7130c47` 的完整轮次不压缩写入为 1454.55 / 1416.32 MiB/s；前期仅跑 raw/none 的轮次为 1581.71 / 1546.36 MiB/s。保留这些不同轮次，不用最好的一次代替本报告主表。

## 同步与后台排空

| 路径 / 输入 | 最后 fsync ms | 后台 pending | dirty GiB | 额外排空秒 | 写入加排空 MiB/s |
| --- | ---: | ---: | ---: | ---: | ---: |
| none / 0% | 2.94 | 0 | 0.000 | 0.0030 | 1467.97 |
| none / 50% | 2.99 | 0 | 0.000 | 0.0033 | 1360.38 |
| cpu / 0% | 3.48 | 0 | 0.012 | 0.0038 | 1244.12 |
| cpu / 50% | 4.26 | 0 | 0.000 | 0.0034 | 1115.17 |
| fpga / 0% | 3.21 | 0 | 0.012 | 0.0035 | 1214.59 |
| fpga / 50% | 3.03 | 2044 | 8.012 | 28.3269 | 283.24 |

fsync 时间只指最后一次调用，不含此前写数据的时间。积压是在 fio 返回后立即采集；dirty 还可能包含已经上传、等待日志同步后解除 pin 的块，所以 queue pending=0 与少量 dirty 可以同时出现。显式 sync 后各组 dirty、raw pending、backend pending 均为 0。

FPGA 的本地缓存接收速度已提高，但写入加后台排空约 283 MiB/s，与优化前约 287 MiB/s 接近；它衡量整条后台链路，没有证明硬件编码能力提高。缓存容量不足以容纳长期积压时，仍会对前台施加反压。

## 设备实际写入量与 CPU profile

另用隔离目录对 10 GiB / 50% 不压缩输入抓取 profile，并在写入及显式 backend sync 前后读取设备 sector 计数和进程 `/proc/PID/io`。优化前为 `81d0d9d`，优化后为 `7130c47`；两者与主表是不同的运行轮次。

| 项目 | 优化前 | 优化后 |
| --- | ---: | ---: |
| 输入字节 | 10,737,418,240 | 10,737,418,240 |
| 设备写入字节 | 21,620,389,376 | 10,850,579,456 |
| 设备写入 GiB | 20.14 | 10.11 |
| 设备写入 / 输入 | 2.014 | 1.011 |
| 进程 write_bytes | 21,486,260,224 | 10,738,806,784 |
| fio 写入 MiB/s | 1251.83 | 1775.93 |
| FUSE 进程 CPU 秒 | 18.99 | 13.59 |

设备写入量降低约 49.81%，反映同盘 raw 文件复用消除了第二份数据写入；设备统计也包含文件系统日志及同期其他设备写入。这不是 NAND 内部写放大的测量。backend_put_bytes 仍是逻辑提交量，包含 import 字节，不能拿它替代设备计数。

优化前 8 秒采样中，xxHash 约占 43.34%，memmove 约占 16.08%；优化后分别为 63.68% 和 6.08%。采样窗口及忙碌时长不同，这些百分比只能描述各轮 CPU 分布。新的主要开销是前台内容寻址和后台完整性校验中的四路 xxHash，不能说缓存盘已经被完全跑满；主表写入仍低于裸文件。

本轮完整两份 10 GiB 不压缩输入中，缓冲池总计只新分配 5 个 4 MiB 缓冲、复用 5115 次，结束后保留 20 MiB。队列活跃内存与空闲池分别计量，没有无界内存积压。

## 数据及恢复校验

主表四条路径、两种输入共 80 GiB 完整顺序读的 CRC32C 全部通过，本地、queue、encode/decode、backend put/get 错误均为 0，FPGA CPU 回退为 0。

对 `7130c47` 另做两项验证：

1. **删除干净缓存**：10 GiB 写入后显式 sync、正常卸载，确认 2560 个缓存文件与各自 backend 对象共享 inode；删除这个隔离测试目录内全部 2560 个干净缓存文件，再以禁用 raw writeback 的方式重挂载。backend 实际读取 10,737,418,240 字节、2560 个对象，解码次数为 0，完整 CRC32C 通过，读取 689.89 MiB/s。backend 路径在缓存 unlink 后仍有效；未清空 OS page cache。
2. **FPGA worker 停止、强杀恢复**：SIGSTOP 算法 worker 后写入完整 10 GiB / 50% 输入，本地 fsync 成功，raw pending=0，全部 2560 块仍 dirty，后台完成数为 0。SIGKILL FUSE 和 worker 后重新挂载，重建 2560 个任务；sync 后 dirty/pending=0，CPU 回退为 0。从缓存完整读回 10 GiB，再重挂载禁用 raw writeback，从压缩 backend 再读完整 10 GiB，两次 CRC32C 都通过。缓存读 6360.25 MiB/s，backend 读 115.09 MiB/s，2560 次解码、解码错误为 0。此项模拟进程崩溃，没有模拟掉电。

这些持久化验证使用主要优化提交；之后完成的 `f9187ce` 只调整读响应在 splice 不适用时的复制及向量回复。新增单测覆盖缓存 unlink 后 fd 仍可读、较小请求保留 fd、较大请求释放 fd、EOF 短读、I/O 错误及向量回复复用字节缓冲，并重新运行主表的全量 CRC 基准。主表各 compactfs 挂载的日志中，splice 失败条数均为 0。

## mdtest

| 路径 | 目录创建 | 目录 stat | 文件创建 | 文件 stat |
| --- | ---: | ---: | ---: | ---: |
| /data1 裸文件 | 110,227 | 958,985 | 98,149 | 915,887 |
| compactfs none | 26,662 | 910,252 | 19,426 | 879,848 |
| CPU gzip level 1 | 25,721 | 901,488 | 19,420 | 908,818 |
| FPGA gzip | 25,349 | 924,372 | 17,766 | 895,919 |

单位为平均操作/秒。空文件没有压缩 payload，stat 包含客户端缓存。本次改动主要针对大块数据，未消除元数据创建/删除的 FUSE 与事务开销；不能用热 stat 的高数值解释为持久化元数据吞吐。文件创建仍明显低于裸盘，未宣称这一项获得改善。

## 复测与证据

纯 Go 全量测试、vet，以及 backend/chunk/writeback/fs/cmd race 检查通过。产品始终以 `CGO_ENABLED=0` 构建；race 测试工具本身使用 cgo。

```bash
CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/compactfs .
python3 scripts/benchmark-sdk.py --targets raw,none,cpu,fpga \
  --size-mib 10240 --random-read-seconds 10 --writeback-mode local \
  --mdtest /tmp/ior-4.0.0/src/mdtest
python3 scripts/profile-cache.py --size-mib 10240
python3 scripts/verify-writeback-recovery.py --codec fpga --size-mib 10240
```

`profile-cache.py` 只删除它自己创建的隔离目录中的干净缓存，保留 backend、二进制、CPU profile、goroutine、fio 和设备写入计数。测试脚本不会清空宿主 page cache、修改全局 Go 配置或使用 go.work。

主表证据：`/data1/compactfs-sdk-v0.0.2-20261031-120953-v3n7tjd3/summary.json`。主要优化首轮：`/data1/compactfs-sdk-v0.0.2-20261031-115716-pozasi1k/summary.json`。profile 前后分别为 `/data1/compactfs-cache-profile-before-5ml269_n/`、`/data1/compactfs-cache-profile-dedcd4fh/`；强杀恢复为 `/data1/compactfs-writeback-recovery-v7t_9zjy/results.json`。可移植汇总见[JSON 数据](benchmark-cache-20261031.json)，实现、容量和同步说明见[writeback](writeback.md)。

裸盘控制组在主测试结束后独立复测，参数相同，证据为 `/data1/compactfs-sdk-v0.0.2-20261031-121337-l_d0rohh/summary.json`；主目录首个裸盘用例与前一轮末尾读取有短暂重叠，未用作本报告控制值。
