# SPDK Array 叶服务：定位与优化实测

> 历史测试快照：本文保留当时的数字、版本与命令。所用 SPDK 实现和旧工具见[历史归档](spdk-archive.md)，复现需使用本文记录的 revision；这些入口不再属于当前产品。

2026-11-11，针对[同一 Array RAID0 对照](spdk-array-raid0-performance-20261111.md)中 SPDK 明显落后的问题，优化原生对象服务后，三轮交错 A/B 的 FUSE 持久写为 **4,084.48 → 5,311.67 MiB/s**、完整校验读为 **7,173.36 → 7,373.44 MiB/s**；对象持久写为 **5,568.37 → 7,470.66 MiB/s**。具体变化见下表。两侧使用相同 Go 产品、相同 `backend.Array`、同五个单盘 store；仅替换原生服务二进制。

## 问题在哪里

SPDK 的异步驱动需要上层保持足够并发，不能自动消除对象服务自身的串行等待。[SPDK 并发模型](https://spdk.io/doc/concurrency.html)描述了线程、消息和无锁 I/O 通道；我们旧实现却在每次 bdev 请求后通过条件变量同步等待。

从 [sidecar.c](spdk-archive.md) 和独立诊断得到以下证据：

- 一个 4 MiB DATA part 被拆成多个 DATA 帧，旧写路径逐帧等待 I/O 完成，再接收下一段；每盘 writer 锁覆盖接收、校验和提交。五个设备能够并行，但单设备数据段没有流水重叠。
- GET 分别读帧头和 payload。该负载一次 Array 读会读取 commit record 和 DATA part，旧实现合计 10 次 bdev 读；合并后为 5 次，数据字节数不变。
- 每个请求分配、清零和释放约 1 MiB DMA 空间，小型 commit record 也付出相似成本；上传再从 64 KiB scratch 复制到 DMA。
- 五个 NVMe 的 identify 均为 VWC=0。旧实现仍为已经不发设备 FLUSH 的操作跨线程传递消息并等待，增加控制面唤醒。

独立 5 秒 Go CPU profile：写阶段 SHA-256、memmove、Syscall6 分别占采样 CPU 的 30.87%、21.28%、35.81%；读阶段 SHA-256、清零、Syscall6 为 31.38%、7.52%、53.62%。Array.spool 累计占比约 47.43%/55.56%。这说明 Array 的整 part spool、完整性计算和数据搬运仍是后续重点。SHA/spool 两种叶 backend 共有，不能单独解释 Local/SPDK 差值；Syscall6 包括 FUSE、临时文件和 socket，CPU 采样也不等于 I/O 等待时间。该 profile 不包含 C 服务，未用它推算原生函数耗时。

## 实现的五步

| 提交 | 变化 | 所有权与确认边界 |
| --- | --- | --- |
| `3279076` | GET 有界读取帧头和 payload，小对象缩小窗口 | 只在已提交 DATA extent 内读取，保留逐帧头、序号、代数与全部 CRC 校验 |
| `c1d3930` | socket worker 懒分配并复用 GET DMA 工作区 | worker 退出时释放，完成释放后才报告 worker 结束 |
| `06714f9` | 每盘两个固定 DMA 写槽，DATA 异步轮换 | 槽复用前等待；成功、断连、坏 CRC、ENOSPC 和 I/O 故障均 drain 后才解锁 |
| `9ccfb3e` | 直接 NVMe 且无易失写缓存时省掉空 flush 消息 | 其他模块和有缓存设备保留原 flush；之前的数据完成仍需等待 |
| `37bdbb4` | 合法上传直接接收进当前空闲 DMA 槽 | 覆写前等待 completion；拒绝和故障路径仍用有界 scratch 排空协议流 |

每盘写槽固定约 2 MiB，GET 工作区按连接 worker 有界复用，不随对象大小增长。全部 worker 退出后才释放写槽和 bdev。保留 `DATA 完成 → flush → COMMIT → flush → anchor → flush → 发布/ACK` 的确认顺序，没有改提前确认、校验算法、wire 或 v1 卷格式。两个未完成的 bdev 请求不是物理 NVMe QD2；控制器 MDTS 还可能进一步拆分请求。

## 三轮交错 A/B

工件：`/data1/spdk-array-optimization-dhpv1w7d`。顺序为 A/B、B/A、A/B；每次版本切换只重启，五个 store UUID 不变、不重新格式化。对象 API 每轮使用新 key；FUSE 每组使用新随机 seed。连续同版本的两组不重启，索引、append 位置和工作区会随窗口积累，并非每组冷启动。以下中位数只来自正式六组，不混入逐步探索或 profile；变化为两组中位数之比，不是配对增益的中位数。三轮不足以声称统计显著或普遍收益。

| 指标，三轮中位数 | 旧原生服务 A | 优化服务 B | 变化 |
| --- | ---: | ---: | ---: |
| FUSE 持久写 | 4,084.48 | 5,311.67 | +30.0% |
| FUSE CRC32C 读 | 7,173.36 | 7,373.44 | +2.8% |
| 对象持久写 | 5,568.37 | 7,470.66 | +34.2% |
| 对象 XXH3-128 校验读 | 10,585.23 | 11,242.18 | +6.2% |
| 写FUSE CPU | 3.465 | 3.594 | +3.7% |
| 写五服务 CPU | 1.860 | 1.370 | -26.3% |
| 写合计 CPU | 5.325 | 4.964 | -6.8% |
| 写I/O 完成 p99 | 37.487 | 27.918 | -25.5% |
| 写五服务主动上下文切换 | 883,202 | 774,718 | -12.3% |
| 读FUSE CPU | 3.860 | 3.866 | +0.1% |
| 读五服务 CPU | 1.432 | 1.288 | -10.1% |
| 读合计 CPU | 5.292 | 5.154 | -2.6% |
| 读I/O 完成 p99 | 21.889 | 20.840 | -4.8% |
| 读五服务主动上下文切换 | 498,452 | 458,315 | -8.1% |
| 整对象工具 + 五服务 CPU / 处理 GiB | 3.167 | 2.948 | -6.9% |

CPU 单位为秒/GiB，p99 为 ms，吞吐均为 MiB/s。FUSE CPU 合计先在每轮内相加再取中位数，包含五个忙轮询 reactor；不减掉空闲轮询，wall 缩短本身也会降低轮询 CPU/GiB。fio、进程外 IRQ/kworker 未计入，不能称整机 CPU。p99 为 fio 数据 I/O 完成延迟，不包含单独 fsync、submission 和整个运行 wall 时间；持久写吞吐使用包含最后同步的 wall 时间。

| 轮 | A FUSE 写/读 | B FUSE 写/读 | A 对象写/读 | B 对象写/读 |
| --- | ---: | ---: | ---: | ---: |
| 1 | 4,136.49 / 7,131.19 | 5,311.67 / 7,460.70 | 5,574.80 / 10,585.23 | 7,470.66 / 10,815.83 |
| 2 | 4,071.55 / 7,253.53 | 5,355.06 / 7,334.50 | 5,568.37 / 10,226.99 | 7,442.26 / 11,515.76 |
| 3 | 4,084.48 / 7,173.36 | 5,247.42 / 7,373.44 | 5,567.32 / 10,655.76 | 7,477.16 / 11,242.18 |

三对分别计算的吞吐增益范围：FUSE 写 +28.4% 至 +31.5%；FUSE 读 +1.1% 至 +4.6%；对象写 +33.7% 至 +34.3%；对象读 +2.2% 至 +12.6%。

FUSE 写阶段 VmHWM 中位数 A/B 为 1,008.66/988.18 MiB，读阶段为 1,640.86/1,647.46 MiB。五服务 VmHWM 之和写阶段 456.49/437.16 MiB，读阶段 456.76/437.43 MiB；另各占 5,120 MiB hugetlb。这些 sidecar 峰值来自进程整个生命周期，可能包含前面的对象或轮次，既非阶段独立峰值也非同时采样峰值，RSS 不是总 DMA/整机内存。

对象工具的 CPU 是整个 64 GiB 写 + 64 GiB XXH3-128 校验读的累计 user+system CPU，按 128 GiB 归一化，含初始化和关闭；没有逐阶段 CPU，不能拆成对象写 CPU/读 CPU。

### 负载、缓存与版本

- FUSE：32×2 GiB，共 64 GiB；fio 3.36 libaio、direct=1、1 MiB、每 job QD4、end_fsync=1。raw codec、4 MiB chunk，write/read workers=32、queue=128、decoded cache=512 MiB、read-ahead=0，关闭 raw/encoded cache 和 writeback。backend sync，每文件 fsync 等待数据与元数据；卸载重挂清除 daemon 内存缓存后完整 CRC32C 读，未清设备缓存。Array parallel=8，spool 在 `/dev/shm`。
- 对象 API：16,384×4 MiB、32 并发，完整大小与 XXH3-128 校验；每 worker 使用固定随机种子的 4 MiB payload 并跨对象复用，共 32 份内容，每轮新 key、绕开 core 去重，设备计数确认每轮完整写入。Array spool 在 `/data1`，parallel=8。短命 spool 页可能由 RAM 吸收，不假定全部 spool 实际落盘。
- 五个独立单盘叶，每服务 1 GiB hugepage；reactor 分别绑核 24–28，socket workers 使用其他核。五盘型号为 INTEL SSDPF2KX038XZ，单盘 3.84 TB，VWC=0；本次设备 BDF、序列号、UUID、进程及完整参数见 JSON。保护 `/data1` 和 `/mnt/model` 的现有挂载。
- 双路 Intel Xeon Gold 6336Y，48 物理核/96 逻辑 CPU、两个 NUMA；Linux 6.12.0-211.73.1.el10_2.x86_64。SPDK v26.09，源码 `0bbb7fe4dccfb31e8d446da8822360704949d1e9`；本轮 raw 使用 CPU，无 FPGA 编码。
- 两侧 Go 产品均为干净 `2fe8a208`，SHA256 `7244d37a10fe3f7d78c0154c220cbcfa3337e534c23484e61cf85fda9592834a`；对象工具 SHA256 `72ff6dbe74f4183588ab7c7609d1c6bfcbdafa4bcd1ff6036f7d0576e073bd8a`。Go 1.26.0、CGO=0、trimpath。
- A 原生服务 SHA256 `4dfc46e8f9e30f6d82ad69819884fb096ccd90dbd86037642915ef69dbd0358f`；B 从干净 `37bdbb4132d12c3b94e372df57363700d00f0b45` 构建，SHA256 `ab0c5c59e06ea5ac309999d94895bb6899a54fa5f5843d21216e60afcbac5c4c`。这五步没有 Go 源码或依赖变化。

### 实际设备 I/O

每个 64 GiB FUSE 写阶段，两侧均写 69,659,000,832 B、180,224 次；附带读 402,653,184 B，读请求 98,304 → 49,152 次。校验读阶段均读 69,122,129,920 B、无写入，读请求 163,840 → 81,920 次。三轮计数一致，确认真实 NVMe 数据路径和相同提交开销。

以上来自逐盘 SPDK bdev RPC，不是物理 NVMe 命令数。GET 对本轮规范 DATA 帧将次数减半；合法但不均匀的短帧可能预取、重读后续 DATA，不能承诺所有布局的字节和次数都等比例减少。写流水线重叠等待，不减少写请求数；保留每个叶服务的原始 before/after 与完整校验。

### 单步诊断与旧 Local 参照

正式 A/B 前，每个中间版本只执行一次 64 GiB 对象和 FUSE 诊断，不能当三轮结论：

| 中间版本 | 对象写/读，MiB/s | FUSE 写/读，MiB/s |
| --- | ---: | ---: |
| 旧版复现 | 5,212.07 / 11,369.56 | 4,229.50 / 7,253.52 |
| 合并 GET | 5,342.03 / 11,691.55 | 4,313.18 / 7,418.52 |
| 复用工作区 | 5,459.24 / 11,758.91 | 4,371.12 / 7,460.56 |
| 双槽流水线 | 6,552.19 / 11,850.80 | 4,949.79 / 7,460.85 |
| 省空 flush | 6,838.53 / 9,789.35 | 4,968.58 / 7,418.91 |

写流水线是这些诊断中最大的写入提升；缓存工作区、合并 GET 和省空 flush 的收益较小。省空 flush 的对象读明显偏低且 Go caller CPU 偏高，保留该原值，不从单轮推断因果。最后直接接收 DMA 的完整组合只计正式 A/B。

此前五盘 Local/XFS + 同一 Array 的历史 FUSE 中位数为 6,838.38/8,879.65 MiB/s。本次优化 SPDK 为 5,311.67/7,373.44 MiB/s，数值仍分别低 22.3%/17.0%。这是跨窗口历史参照，没有重新交错测试 Local，不能作为同批因果结论。

剩余路径仍有 `Array spool/SHA-256 → Unix socket/CRC32C → 原生日志`，Local 则用文件、fsync 和目录发布。后续值得优先评估 Array 可验证的流式读取/写入与临时文件生命周期，减少重复搬运；改变 Array 格式或校验需独立设计与回归。本次没有删完整性检查来追求数值，也未声称已经达到裸盘吞吐。

## 正确性与恢复

最终版本 18 项独占 regular AIO 原生回归通过，包含：

- 非均匀 wire 帧、已知/未知对象长度、跨双槽复用、immutable 拒绝后同连接下一请求、失败后的 scratch 排空。
- 两个 DATA 未完成时的坏 CRC，以及一个未完成 DATA 加部分第二槽时断连，确认 drain 前后续写不能进入；真实 error bdev 的 WRITE/FLUSH 失败及 poisoned 状态。
- 多槽回绕、重开、超时连接、半上传强杀恢复、错误成员顺序与格式拒绝、索引/物理容量边界、损坏 header/frame/full CRC、非均匀合法落盘帧的有界 GET。

报告为 `/data1/cpfs-direct-aio-qg1l_oaz/regression/report.json`。真实 native Unix/AIO 服务上的 `fs/backend`、`fs/option` race 通过，覆盖 Afero、FUSE Node/Handle、blk SDK 与备份恢复；该 SDK 检查不冒称内核 FUSE/NBD 挂载。正式 NVMe fio 是实际内核 FUSE，六轮均完整校验 64 GiB，每轮对象工具验证 16,384 个对象；统计与 RPC 错误为 0。另外通过纯 Go 全量 test、vet 和 build。

正式最后一轮的五个单盘服务正常停机后，以相同 UUID 重启，64 GiB 再次完整 CRC32C 读回通过；`final-formal-restart-recheck.json` 保留 RPC、64 GiB 分母与结果，不计入性能中位数。A/B 切换中旧版也成功读取了新版写入的相同 v1 日志。这里和 AIO 强杀回归均不能等同于物理断电。

测试后停止全部临时叶服务，原子安装干净 `37bdbb4` 的 `/usr/bin/compactfs` 和优化 `/usr/bin/compactfs-spdk`，旧二进制保存在工件目录。`/cpfs` 恢复测试前的**单个原生服务管理五成员**拓扑，使用优化后的原生服务；这与上述同 Array/五独立叶的基准拓扑不同，不直接承诺 `/cpfs` 具有表中数值。新空卷 identity 为 `spdk-v1:d67e194c-c9f6-4452-a554-862bc8224c8e`，配置、`devices.py` 与实际 HELLO 一致。旧空卷元数据保存在 `/data1/compactfs-cpfs/metadata.db.pre-spdk-array-optimization-dhpv1w7d`。

恢复后的写入/fsync/读回/删除和整套服务重启通过，root 独立只读核验两服务 active、挂载与身份匹配、所有队列/错误为 0。`/data1` 与 `/mnt/model` 原挂载保留，`cpfs` 相对符号链接及 cron→systemd 的开机启动配置保留。本轮验证服务重启，没有重启服务器。证据为 `restore-evidence.json`、`root-final-verification.json`，部署二进制 hash 与干净构建戳见 `deployment-build-manifest.json`。

初次 prepare 编排会话退出、manifest 命名覆盖已修复并保留说明；AIO 与 race 服务曾并行启动碰到 SPDK core 0 锁，改顺序后通过。早期 recovery-only 辅助脚本误用首个 fio job 的 2 GiB 作 CPU 分母，三个 recovery JSON 的 CPU/GiB 高估 32 倍，排除这些字段；完整校验结论有效，主比较与正式 A/B 的 64/128 GiB 分母正确。全部记录在 `experiment-notes.json`，不改写旧原值。

## 复现与证据

原生服务独立构建见 [native/spdk](spdk-archive.md)，Array 路径和五个 socket 的基准参数见[同 Array 报告](spdk-array-raid0-performance-20261111.md#复现与验证)。分别固定 A/B 原生二进制，其余参数与 Go 产品不变，按 A/B、B/A、A/B 执行；每次用新输出目录和对象 key。runner 不自行格式化设备，五个服务的所有权与生命周期由单一执行器管理。

本次 `run-ab.py`、`run-rounds.py`、`fuse.py`、汇总脚本、各轮原始报告/RPC/profile 文本、源码和二进制摘要均在[配对 JSON](spdk-array-optimization-20261111.json)中索引并记录 SHA256。profile 与性能计时分开；原始二进制、profile 和运行数据留在 `/data1`，不入仓库。

结果只覆盖本机大块 raw 顺序吞吐；没有物理断电测试、长期容量/回收、压缩、小对象和随机负载结论。原生存储仍为实验 append-only，未在本步新增物理回收。
