# 5×XFS + compactfs Array RAID0 与 SPDK 后端实测

> 历史测试快照：本文保留当时的数字、版本与命令。所用 SPDK 实现和旧工具见[历史归档](spdk-archive.md)，复现需使用本文记录的 revision；这些入口不再属于当前产品。

2026-11-11（上海时间）在五块独立 NVMe 上分别创建 XFS，再由 compactfs `backend=array`、`level=raid0` 做对象级聚合，并与同一机器的五盘原生 SPDK 对象后端比较。**Local 经过 `backend.Array RAID0`，旧 SPDK 则由原生服务自身按对象散列到五盘，未经过 Array；两组不是同一种 RAID 实现。** 本轮测得 Local Array 持久写更快、完整校验读更慢，FUSE 进程的读 CPU 和尾延迟也更高；差值同时包含 Array 层与底层后端的成本，不能据此判断同一 RAID0 实现下 XFS 与 SPDK 的优劣。后续使用相同 Array 路径连接五个独立 SPDK store 的对照见[同层 RAID0 实测](spdk-array-raid0-performance-20261111.md)。

被测二进制为 commit `0520dae` 构建的 `/usr/bin/cpfs`，SHA256 `6d14db7b350f0102afd0567ab9e4542054422bc22b17f890c91c5d4ca029aa6d`。工件目录为 `/data1/xfs-raid0-validation-94198f`，基准工具的 Array 支持提交为 `d0ab552`。

## FUSE 对照

两组的文件系统负载相同：32 个 2 GiB 文件，共 64 GiB；fio libaio、`direct=1`、1 MiB I/O、每 job iodepth 4；raw codec、4 MiB chunk、关闭 raw/encoded cache 与 writeback；32 write workers、queue 128、32 read workers、512 MiB decode cache、read-ahead 0。写入使用逐文件 fsync，读取在卸载重挂后进行完整 CRC32C 校验。

| 指标（三轮中位数） | 5×XFS + Array RAID0 | 原生 SPDK 自身五盘散列 | 变化 |
| --- | ---: | ---: | ---: |
| 持久写，MiB/s | **6,838.38** | 5,966.05 | **+14.6%** |
| 完整 CRC32C 读，MiB/s | **8,879.65** | 11,747.76 | **−24.4%** |
| 写 FUSE CPU，秒/GiB | 3.827 | 1.495 | +155.9% |
| 读 FUSE CPU，秒/GiB | 3.185 | 2.056 | +55.0% |
| 写 I/O 完成 p99，ms | 23.72 | 23.99 | −1.1% |
| 读 I/O 完成 p99，ms | 18.22 | 15.66 | +16.3% |
| 写峰值 RSS，MiB | 948.88 | 942.64 | +0.7% |
| 读峰值 RSS，MiB | 1,631.34 | 1,724.98 | −5.4% |

在这两种不同聚合路径之间，Local Array 写吞吐更高，FUSE 进程每 GiB 写 CPU 则增加到约 2.56 倍。读吞吐下降近四分之一，FUSE 进程读 CPU/GiB 增加 55%，读 p99 增加 16.3%。CPU 和 RSS 仅统计 FUSE 进程，不包含 SPDK 原生服务或进程外的内核开销，不能作为系统总成本比较。写 p99 和写 RSS 的差异接近本轮噪声，不能单独据此判定优劣。

## 三层结果

| 层 | 持久写 MiB/s | 完整校验读 MiB/s |
| --- | ---: | ---: |
| 5×XFS direct fio 上限 | 17,250.59 | 27,108.82 |
| backend 对象 API，16,384×4 MiB，32 并发 | 9,291.50 | 13,107.15 |
| FUSE，64 GiB，32 jobs | 6,838.38 | 8,879.65 |

设备层用五个并发 fio 进程，以 7/7/6/6/6 jobs 分散到五个 XFS，1 MiB、`direct=1`、每 job QD4，写入包含 `end_fsync=1`。对象 API 三轮使用 16,384 个新 key 和 4 MiB 确定随机对象，读取执行完整 XXH3-128 校验。同样对象大小与并发下，原生 SPDK 自身五盘散列的既有参考为写 8,481.48、读 19,892.28 MiB/s；Local Array 对象层写比它高 9.5%，读低 34.1%。该参考没有经过 Array 的 SHA-256、spool 和提交记录路径，仍是两种聚合实现的比较。

逐轮原值如下：

- XFS 上限写为 17,370.87 / 17,250.59 / 17,201.81 MiB/s，读为 27,043.75 / 27,108.82 / 27,140.36 MiB/s。
- 对象 API 写为 9,384.80 / 9,291.50 / 9,243.80 MiB/s，读为 12,872.95 / 13,107.15 / 13,111.31 MiB/s。
- FUSE 写为 6,909.64 / 6,697.63 / 6,838.38 MiB/s，读为 8,474.79 / 8,881.13 / 8,879.65 MiB/s。
- FUSE 读 CPU 为 3.457 / 3.169 / 3.185 秒/GiB，读 p99 为 19.005 / 18.219 / 18.219 ms。

五盘 XFS 的直接读上限为 27,108.82 MiB/s，约 26.47 GiB/s，明显高于对象 API 和 FUSE 的校验读。这说明被测存储层仍有顺序读带宽余量，但三层的校验、调用和同步成本不同，不能仅据吞吐差额精确定位瓶颈。Local 写路径能让多个成员的文件和目录同步分散到五套 XFS/块栈；本配置的 SPDK sidecar 由单个 reactor 提交并处理 bdev I/O，socket 接收和 CRC32C 则由多个 pthread worker 执行。I/O 提交并行度、对象确认流程与文件持久化方式都是可能影响写速的因素，本轮没有分别量化其贡献。

读路径每次需要从 Local 成员取得 4 MiB part，Array 先将其写入 `TempDir` 并计算完整 SHA-256，再以临时文件返回；它也不能复用 Local raw FD 的直接读/借用快路径。该复制、哈希和临时文件返回与吞吐下降、CPU/GiB 上升和 p99 上升一致。这里是基于实现和三层数据的归因，不能把全部差值解释成单一函数成本。

## 正确性与边界

- 四条 FUSE 轮次全部通过卸载重挂后的 64 GiB CRC32C 读取校验；每轮新增 16,384 次 backend put 和 64 GiB 原文，没有跨轮去重。
- 三轮对象 API 均通过对象大小和 XXH3-128 校验。
- 每个成员每轮写约 12.56–13.22 GiB、读约 12.40–13.06 GiB，五盘合计与原文、part 和提交记录相符。成员文件数分别为 79,886 / 78,986 / 79,534 / 79,498 / 79,438，散列分布均衡。
- Array 是**对象 key 哈希选成员的 RAID0**，一个对象只写一个成员；无扇区条带、无冗余，任一成员故障会影响散列到它的对象。它不是 md/dm RAID0，也不能用五盘裸带宽之和推算 FUSE 吞吐。
- 每对象写路径包含 Array spool 和 SHA-256、Local 临时文件、数据 fsync、hardlink/rename、目录 fsync、commit record 写入、目录 fsync 和记录回读。16,384 个对象每轮约有 65,536 次数据/目录同步。这些步骤增加了工作量，但本轮没有把各步骤的 CPU 与持久化成本独立计时；旧 SPDK 参考未经过相同 Array 路径。
- 主轮将 Array spool 放在 `/dev/shm`，另跑一轮放在 `/data1`。后者写/读为 6,730.89 / 8,878.19 MiB/s，与主轮中位数在噪声内；本轮 64 GiB spool 脏页被约 235 GiB page cache 吸收，`/data1` 测量窗口内的磁盘增量不超过 0.12 GiB。内存压力或更大工作集下，spool 仍可能成为单盘瓶颈。
- `/data1` 和 `/mnt/model` 未改动。五块授权盘按 BDF + serial 校验后执行 `mkfs.xfs -f -K`，以默认 `rw,relatime` 挂载；测试后卸载、抹除签名并恢复 SPDK。

## 复现

以下 FUSE 命令只应在已按独立测试盘准备并用空成员目录挂载的环境中运行。`--array-temp` 必须显式指向预期工作盘，不能让它无意落到保留盘。

```bash
python3 scripts/benchmark-native-fuse.py \
  --binary ./bin/compactfs --gib 64 --jobs 32 \
  --read-cache-mib 512 --read-workers 32 \
  --array-member /mnt/cpfs-test/xfs0/array \
  --array-member /mnt/cpfs-test/xfs1/array \
  --array-member /mnt/cpfs-test/xfs2/array \
  --array-member /mnt/cpfs-test/xfs3/array \
  --array-member /mnt/cpfs-test/xfs4/array \
  --array-id xfs-array-test --array-parallel 8 \
  --array-temp /dev/shm/cpfs-array-temp \
  --output /data1/cpfs-xfs-array-test-r1
```

对象 API 使用同一组空成员：

```bash
CGO_ENABLED=0 GOWORK=off go run scripts/benchmark-native-backend.go \
  --output /data1/cpfs-xfs-array-object-r1 \
  --objects 16384 --object-mib 4 --concurrency 32 --runs 1 \
  --array-member /mnt/cpfs-test/xfs0/array \
  --array-member /mnt/cpfs-test/xfs1/array \
  --array-member /mnt/cpfs-test/xfs2/array \
  --array-member /mnt/cpfs-test/xfs3/array \
  --array-member /mnt/cpfs-test/xfs4/array \
  --array-id xfs-array-test --array-parallel 8
```

## 限制

- Local 使用 `backend.Array RAID0`，旧 SPDK 使用原生服务自身的多盘对象散列，两者不是同 RAID 实现；本报告保留首次方案对照的全部数字。同一 Array 实现下的后续比较见[独立 SPDK 叶成员 RAID0 实测](spdk-array-raid0-performance-20261111.md)。
- SPDK 主表使用同日同机、相同源码和相同负载的既有候选三轮，没有在重格式化后的新空 store 上重新交错执行。测试结束保留了新的空 SPDK store；恢复后的写入/读回/删除自检通过，但这不是新一轮 64 GiB 吞吐。
- 两组二进制来源提交相同，构建戳不同，因此 SHA256 不同。没有把不同日期、不同缓存或不同 I/O 大小混入主表。
- XFS 上限是多进程分散到五个挂载点，不是单一聚合设备；`direct=1` 绕开应用页缓存，但不控制 NVMe 内部缓存。结果适用于大块顺序读写，不能外推随机 I/O、压缩数据、小对象或持续稳态。
- `dm-stripe`/md RAID0 加单 XFS 是另一种架构，本轮未测。

## 恢复状态

新的 SPDK store identity 为 `spdk-v1:9583f678-fcfb-4a0d-b9a4-4e73cb7bee51`，已同步到 `/etc/compactfs/cpfs.toml` 和 `/etc/compactfs/devices.py`。`compactfs-cpfs.service` 与 `compactfs-spdk-cpfs.service` 均 active/running；`/cpfs` 重新挂载，空卷的写入、读回和删除自检通过，backend 错误计数为 0。旧元数据保留在 `/data1/compactfs-cpfs/metadata.db.pre-xfs-raid0-94198f`。

原始证据见配对 [JSON](xfs-array-raid0-performance-20261111.json)，以及工件目录中的 `ceiling-summary.json`、`object-r{1,2,3}/report.json`、`fuse-r{1,2,3}/report.json`、`fuse-r4-data1spool/report.json` 和 `restore-evidence.txt`。
