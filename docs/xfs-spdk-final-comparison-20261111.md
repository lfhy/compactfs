# 五盘 XFS 与优化后 SPDK：最终比较与取舍

2026-11-11，按“SPDK 若没有足够收益就只保留 XFS”的要求，使用同五块 NVMe、同一 Go 二进制和同一 `backend.Array` RAID0，完成双方各三轮对象 API 与真实内核 FUSE 测试。结论是保留 Local/XFS：XFS 的 FUSE 持久写高约 43.5%，FUSE 读取相近；SPDK 对象读取仍有约 6% 优势，但需要额外五个服务、轮询核和 5 GiB hugepage。这个结论适用于本项目当前实现与本次负载。

[配对 JSON](xfs-spdk-final-comparison-20261111.json)保留每轮数据、逐盘计数、构建摘要、检查和部署证明；原始工件在 `/data1/spdk-xfs-final-x3vgr7kj`，最终代码验证在 `/data1/compactfs-xfs-final-validation-21ee8hqz`。旧结果与源码入口见[SPDK 归档](spdk-archive.md)，57 份已有 JSON 逐字保留。

## 三轮结果

吞吐单位均为 MiB/s，采用包含完整操作的 wall time；下面是三轮组中位数之比，不是交错配对收益或统计显著性声明。

| 指标 | 优化后 SPDK | Local/XFS | XFS 相对 SPDK |
| --- | ---: | ---: | ---: |
| FUSE 持久写 | 4,666.70 | 6,697.63 | +43.5% |
| FUSE CRC32C 读 | 7,374.20 | 7,460.49 | +1.2% |
| 对象不可变持久写 | 6,688.26 | 9,428.62 | +41.0% |
| 对象 XXH3-128 读 | 11,760.32 | 11,095.40 | -5.7% |

XFS 的 FUSE 读为 7,418–7,727 MiB/s，SPDK 为 7,371–7,865 MiB/s，区间重叠，不能将约 1.2% 的中位数差解释为确定优势。SPDK 对象读更快的结果也完整保留。

| 轮次 | SPDK 对象写 / 读 | XFS 对象写 / 读 | SPDK FUSE 写 / 读 | XFS FUSE 写 / 读 |
| --- | ---: | ---: | ---: | ---: |
| 1 | 6688.26 / 11693.93 | 9428.62 / 11077.58 | 4666.70 / 7374.20 | 6697.63 / 7727.01 |
| 2 | 6738.17 / 11879.90 | 9395.14 / 11130.54 | 4584.96 / 7370.69 | 6697.62 / 7418.16 |
| 3 | 6682.18 / 11760.32 | 9431.91 / 11095.40 | 4700.37 / 7864.94 | 6732.10 / 7460.49 |

## 条件与确认边界

主机为双路 Xeon Gold 6336Y、48 物理核/96 逻辑 CPU，Go 1.26.0、Linux 6.12。五盘均为 Intel SSDPF2KX038XZ；严格核对 BDF、serial 与原生 store UUID 后才操作，未触碰独立 `/data1` NVMe（`0000:cb:00.0`、`PHAO3305032X3P8UGN`）或 `/mnt/model`。五块测试盘 BDF 是 `ca:00.0`、`cc:00.0`、`cd:00.0`、`4c:00.0`、`4b:00.0`，完整身份和各文件系统 UUID 在 JSON 中。

- 两侧固定 Go 提交 `3a2ee13`，产品 SHA-256 `66b9a7c29e776e8b8c0b59b04ae3af7f361c56771ed2ac4283d11d605da2eaf4`；对象工具 `f4989ea48be72f3f8b127c1fe38dece706f1a7d36d4727b0349cbb5d45b7ead6`。使用一个 Array 连接五个独立叶，固定成员 ID、顺序、阵列 ID、SHA-256 spool、对象散列和提交记录，没有换成另一套原生多盘聚合。
- SPDK 原生服务包含最新流水、DMA 复用与首帧 CRC 复用，源码对应 `3e3ef7d`，二进制 `9cc4e37ebd06d55fba6a8bc04c5e2d157c9b26ddd636d8bfa48aa10cacf4f935`。它在提交前构建，精确源码清单、patch 和验证记录另存；SDK 为 v26.09。每盘一个 reactor（CPU 24–28）与 1 GiB hugepage，合计五份；Go GOMAXPROCS 为 96，原生 worker cpuset 单列记录。
- 每阶段 64 GiB：对象 API 为 16,384 个新 key、4 MiB 对象、32 并发，每 worker 确定随机内容；FUSE 为 32×2 GiB、新 seed、raw/固定 4 MiB chunk、32 write/read workers、128 写队列。fio 用 1 MiB、libaio/QD4、direct=1。关闭 raw 写回及编码缓存，读取解码缓存 512 MiB、read-ahead=0，关闭自动元数据备份。
- 对象写等待 `PutImmutable` 持久发布，读全量核对长度与 XXH3-128；FUSE 写包括每文件 `end_fsync=1`，读在正常卸载重挂后完整 CRC32C 验证。每轮断言精确 raw 对象数/字节以及队列、编码和 backend 错误。Array 的 SHA-256 与 SPDK 的原生 CRC 均保留。
- 双方对象 spool 同在 `/data1/.../object-spool`，双方 FUSE spool 同在 `/dev/shm/spdk-xfs-final-x3vgr7kj`。Local 读取前逐文件 FADV_DONTNEED，不调用全局 drop_caches；JSON 保留五盘 diskstats 或全部五服务 bdev 计数及独立 `/data1` 计数。SPDK bdev 请求与内核磁盘请求层级不同，不能用请求数量直接推导 NVMe 驱动效率。
- 固定顺序为 SPDK 对象1/FUSE1/对象2/对象3/FUSE2/FUSE3，再切同五盘 XFS，重复同顺序。XFS `mkfs -K` 跳过 discard，保留默认持久化与挂载选项；SPDK 各轮不重新 format。需要重新格式化才能切换，所以这次没有交错两种存储；三轮不能消除时间、温度与后台状态偏差。正式窗口暂停构建、测试及独立 profile。

## CPU、内存与延迟

CPU 是被统计进程的 user+system 时间；FUSE 行中，SPDK 合计 FUSE 进程和全部五服务，XFS 只计 FUSE 进程；对象行中，SPDK 合计对象工具和五服务，XFS 只计对象工具。保留 busy-poll 开销而不扣 idle。不包括 fio 和进程外内核工作，因此不是宿主总 CPU 或能耗。对象 CPU 的分母是完整 64 GiB 写＋64 GiB 校验读，包含初始化/关闭和 Local fadvise，不能拆成写 CPU。

| 三轮中位数 | SPDK | XFS |
| --- | ---: | ---: |
| FUSE 写合计 CPU 秒/GiB | 5.410 | 3.926 |
| FUSE 读合计 CPU 秒/GiB | 5.500 | 3.343 |
| 对象工具及后端服务合计 CPU 秒/处理 GiB | 3.101 | 1.800 |
| fio 写完成 p99，ms | 31.850 | 22.413 |
| fio 读完成 p99，ms | 21.365 | 20.578 |
| FUSE 写 VmHWM，MiB | 1277.828 | 1057.562 |
| FUSE 读 VmHWM，MiB | 1785.434 | 1724.195 |

VmHWM 是各阶段挂载进程自启动以来的峰值，不能当作稳态内存；SPDK 另有五服务的 RSS 和合计 5,120 MiB hugetlb，逐轮单列，未混入上表 FUSE RSS。fio p99 仅是数据 I/O 完成延迟，排除独立 fsync、提交和全阶段 wall time。

## 实现与回归

`f4e02bb` 删除 SPDK Go 客户端、native 服务、CLI/TOML 和专属工具，保留 S3/Memory/Afero 及项目 Array。当前 Local/Array 工具为 [benchmark-array-backend.go](../scripts/benchmark-array-backend.go) 与 [benchmark-array-fuse.py](../scripts/benchmark-array-fuse.py)。不提供旧原生日志到 Local 的隐式转换；删除前源码可用 `git show 3a2ee13:<path>` 访问。

保留 `3a2ee13` 的 Array spool 缓冲复用：每次借用固定 1 MiB 缓冲，复制完成后归还 sync.Pool；输入只消费一次，临时文件持有到操作结束，完整 SHA-256 和提交确认不变，FUSE/Afero/blk 共用。两侧硬件主表已经同时使用它，不能把上表差值归为该池优化。曾尝试的 seekable reader 重放在 Memory/tmpfs 微基准中更慢，已完全撤回；这些微基准不当作持久盘吞吐。

删除后完成 `CGO_ENABLED=0 GOWORK=off go test ./...`、`go vet ./...`、纯 Go 构建；相关 backend/chunk/option/storage/setup 的 CGO=1 race 通过，覆盖现有三导出 Array 行为与新增未知成员位置拒绝测试。裁剪后的对象工具 16×4 MiB XXH3 校验、真实内核 FUSE 1 GiB 写入/fsync/重挂 CRC 校验均通过。测试时工作树尚未提交，605 份源码/依赖/工具 hash 与随后干净提交构建一致；最终产品源码和构建摘要另存。

五服务正常重启后 UUID 不变，最后一轮 64 GiB 完整 CRC 读通过；五个 XFS 正常卸载、按同 UUID 重挂后，同一 64 GiB 再读通过。重启后的验证不计入性能主表，也不表示断电测试。

过程中保留的尝试包括：无 raw 写回配置时 `cpfs sync` 返回 503，空卷正常关闭后才 fsync/备份关闭的元数据库；控制器初始化期间首个 strict serial 检查失败，udev settle 后所有精确检查通过再 format，没有放宽校验；工具首个 FUSE smoke 误用另一个 Array ID 的对象 smoke 成员目录，产品正确拒绝，改独立新目录后通过；稳定路径迁移的 mount --move 被共享父挂载拒绝后，改为正常卸载及 UUID 挂载。原日志与说明全部保留。

## 最终部署

已安装干净提交 `f4e02bb2f02fb964c8a37e390d04f9e71b9d0826` 的纯 Go 产品到 `/usr/bin/compactfs`，`/usr/bin/cpfs` 是相对符号链接 `compactfs`。安装 SHA-256 为 `d989d137fdf6b5497f463eea48f79784cbe00b24962d927a00465e31322d33eb`，`vcs.modified=false`。

五盘按 UUID 在 fstab 固定至 `/srv/compactfs-xfs/disk0`–`disk4`；每盘使用全新 `cpfs-objects`，基准对象留在各盘独立 `objects` 目录。生产 Array ID 为 `a87a470045f3e3e87a25d2cbba93ba44`，volume ID 为 `b589d2f20dade11942a8998e1d31509e`，RAID0 按对象散列且没有冗余。元数据 `/data1/cpfs-xfs/metadata.db`、spool `/data1/cpfs-xfs/spool` 均为持久目录，配置在 `/etc/compactfs/cpfs.toml`；raw/4MiB、backend 同步、无 raw/编码缓存、512MiB 解码缓存，元数据备份开启（5 分钟、保留 7 份）。

`compactfs-cpfs.service` 用 `RequiresMountsFor` 依赖 `/data1` 和五盘，启动前 helper 核对 UUID/BDF/serial、内核 nvme 驱动、成员顺序、Array 配置与持久目录，启动后验证挂载/诊断 PID。`/etc/cron.d/compactfs-cpfs` 保留：

```cron
@reboot root /usr/bin/systemctl start compactfs-cpfs.service
```

实际创建 8×32 MiB 随机文件、逐文件 fsync，停止并启动整个服务后全量 SHA-256 校验，删除文件后再次服务重启，空根与空 spool 验证通过。最终独立只读复核确认五盘身份、两个保护挂载、安装 hash、运行 PID、零错误/队列和 cron；该快照不阻止用户随后写入测试数据。本轮尚未做整机重启验证。

旧 SPDK unit、binary、devices helper 和 JSON 均先备份再移除，服务为 not-found/inactive；五盘恢复内核驱动，NUMA hugepage 回到原值 0。SDK、历史工件与无关宿主设置保留。基准 tmpfs spool、关闭元数据备份与最终生产配置不同，主表不是该持久 spool 配置的吞吐承诺。

可只读查看当前状态：

```bash
cpfs stat --json /cpfs
systemctl status compactfs-cpfs.service
```
