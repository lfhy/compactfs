# XXH3-128 内容寻址与 10 GiB 挂载基准

2026-10-31 在 `/data1` 测试。基线为 `b45d32d`，新实现为 `26ba0f1`；两者均以 `CGO_ENABLED=0` 构建，SDK 保持 `github.com/lfhy/fpga-gzip v0.0.2`。

## 实现

前台原始缓存与后台 chunk store 统一调用 `chunk.Hash`，使用 `github.com/zeebo/xxh3 v1.1.0` 的 XXH3-128 单次扫描，移除四路 xxHash64 和可变 Hasher。摘要为 32 个小写十六进制字符，backend 键为 `chunks/xxh3-128/ab/cd/<hash>`；缓存仍按摘要前两字符分片。`compactfs stat` 和 JSON 的 `hash_algorithm` 显示 `xxh3-128`。

这是开发阶段的格式更换，使用新建的 backend、metadata、cache 目录测试，不实现旧存储迁移或旧哈希回退。XXH3-128 是非密码学的内容哈希，有效摘要长度为 128 位。

后台 `PutFileWithHash` 仍从不可变 raw 文件重新计算哈希，核对暂存引用后才允许编码和发布 backend；不匹配时返回 `ErrChecksumMismatch`。同一次提交的重试复用已经核验的哈希，不反复扫描同一块数据。默认本地 fsync、元数据同步、raw pin、干净缓存保留和 backend sync 保证继续有效。

## 测量条件

- 双路 Xeon Gold 6336Y，96 个逻辑 CPU，Go 1.26.0；新依赖要求最低 Go 1.22。
- Linux `6.12.0-211.69.1.el10_2.x86_64`；`/data1` 为 `/dev/nvme3n1` 的 XFS，backend、metadata、cache 均在该 NVMe。
- 4 MiB chunk、本地和后台各 8 个 worker、write queue 128、cache 32 GiB；FUSE 不限制为单 P。独立算法 worker 的 GOMAXPROCS=4、并发 4，使用默认 Deflate 压缩预测。
- fio 3.36、libaio、direct=1、单 job、顺序 1 MiB / depth 32，每组完整 10 GiB、end_fsync=1；随后完整 CRC32C 读回，4 KiB 随机热读 depth 64、10 秒。
- fio 输入为 0% 和 50% 两组，启用 refill/scramble，检查每组 2560 个 chunk 均有独立 backend 提交，避免重复数据虚高。
- mdtest 4.0.0，单进程 `-n 1000 -i 3 -P -u`，报告三轮均值。所有基准串行运行。

MiB/s = 1024² 字节。内部 cache/backend 使用缓冲 I/O，未清空 OS page cache，热读结果不代表冷盘或解压速度。写入报告包含最后的本地 fsync，另外单列显式 sync 排空后台的耗时。

## 三轮不压缩写入对照

每个样本均完整写入 10 GiB 并执行最后的本地 fsync，再完整读回 CRC32C。首轮同时包含随机热读和 mdtest，另两轮仅做顺序写入及校验读取；所有写入和挂载参数相同。执行顺序为旧版首轮、新版完整矩阵、旧版第 2 轮、新版第 2/3 轮、旧版第 3 轮。

| fio 输入 | 旧版写入中位数 MiB/s | XXH3 写入中位数 MiB/s | 变化 | 旧版 FUSE CPU 秒 | XXH3 FUSE CPU 秒 | CPU 变化 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 0% | 1456.82 | 1625.65 | +11.59% | 13.45 | 5.99 | -55.46% |
| 50% | 1583.91 | 1772.24 | +11.89% | 13.72 | 6.33 | -53.86% |

CPU 秒为整个写入及 backend 排空阶段的 FUSE 进程 CPU 用时，包含所有线程，并非单核占用百分比。三次样本存在波动，结果不等于磁盘上限，也不代表所有负载都会获得同样提升。

| fio 输入 | 旧版三次 MiB/s | XXH3 三次 MiB/s |
| --- | --- | --- |
| 0% | 1369.35 / 1456.82 / 1557.41 | 1343.66 / 1631.87 / 1625.65 |
| 50% | 1378.57 / 1659.91 / 1583.91 | 1355.93 / 1795.55 / 1772.24 |

## 新版完整 fio 矩阵

以下为首轮完整矩阵的实测结果，三轮中位数见前表。

| 路径 | 输入 | 写入 MiB/s | 热顺序读 MiB/s | 热 4 KiB 随机读 IOPS |
| --- | ---: | ---: | ---: | ---: |
| /data1 裸文件 | 0% | 2375.32 | 5076.85 | 363,196.18 |
| /data1 裸文件 | 50% | 3179.14 | 5074.33 | 363,244.88 |
| compactfs none | 0% | 1343.66 | 5589.52 | 112,303.24 |
| compactfs none | 50% | 1355.93 | 6324.89 | 115,175.66 |
| CPU gzip level 1 | 0% | 1264.20 | 6436.20 | 112,198.86 |
| CPU gzip level 1 | 50% | 1125.40 | 6619.26 | 113,315.31 |
| FPGA gzip | 0% | 1234.18 | 5325.01 | 111,657.67 |
| FPGA gzip | 50% | 1246.50 | 5333.33 | 112,288.94 |

CPU/FPGA 的 0% 输入全部经预测跳过并存为 raw，不包含整块 FPGA 编码。50% 输入全部编码；CPU/FPGA 的存储字节比分别约 50.05% / 53.64%。none 不启动算法 worker。各组均无重复 chunk 导致的虚高，错误和 FPGA CPU 回退均为 0。

## 同步与后台排空

| 路径 / 输入 | 最后 fsync ms | 后台 pending | dirty GiB | 额外排空秒 | 写入加排空 MiB/s |
| --- | ---: | ---: | ---: | ---: | ---: |
| none / 0% | 1.95 | 0 | 0.000 | 0.0035 | 1275.51 |
| none / 50% | 1.90 | 0 | 0.004 | 0.0039 | 1291.43 |
| cpu / 0% | 2.42 | 0 | 0.000 | 0.0033 | 1207.51 |
| cpu / 50% | 2.00 | 0 | 0.020 | 0.0037 | 1079.71 |
| fpga / 0% | 2.03 | 0 | 0.008 | 0.0037 | 1179.67 |
| fpga / 50% | 2.04 | 1989 | 7.773 | 26.5299 | 291.69 |

FPGA 50% 输入的写入加排空约 292 MiB/s。哈希更换降低主机开销，后台整体吞吐仍受压缩、设备事务及提交路径限制；缓存持续满载后仍会反压。

## mdtest

以下为三次迭代均值，单位 ops/s。测试创建空文件，File read 仅 open/close，stat 可能命中属性缓存；这些速率不衡量压缩或哈希速度。

| 操作 | /data1 裸文件 | none | CPU gzip | FPGA gzip |
| --- | ---: | ---: | ---: | ---: |
| Directory creation | 105,885.81 | 22,623.47 | 26,259.12 | 22,996.36 |
| Directory stat | 865,945.53 | 884,130.50 | 898,574.96 | 832,067.49 |
| Directory rename | 142,632.74 | 23,728.83 | 28,150.91 | 24,657.31 |
| Directory removal | 123,890.76 | 8,899.74 | 9,532.59 | 9,240.51 |
| File creation | 96,018.09 | 16,260.48 | 18,194.96 | 16,379.00 |
| File stat | 808,476.70 | 852,399.64 | 889,277.74 | 820,171.05 |
| File read | 497,870.72 | 34,581.48 | 37,895.46 | 34,231.27 |
| File removal | 129,236.19 | 5,753.64 | 6,600.95 | 5,233.68 |
| Tree creation | 107,194.62 | 9,599.82 | 9,788.73 | 8,750.78 |
| Tree removal | 2,634.92 | 1,326.52 | 1,717.22 | 1,317.71 |

## CPU profile 与缓存文件复用

另以 10 GiB / 50% 不压缩输入采样 8 秒，写入 1772.24 MiB/s，采到 6.26 CPU 秒。XXH3 为 1.10 秒 / 17.57%，系统调用为 3.32 秒 / 53.04%，memmove 为 0.91 秒 / 14.54%，清零为 0.42 秒 / 6.71%。调用栈覆盖 FUSE 收发、原始文件写入和 chunk 聚合；后续应进一步分解这些路径的等待与复制。CPU 占比不能直接解释为写入墙钟时间占比。

此前 `7130c47` 独立采样的四路 xxHash 为 8.59 / 13.49 CPU 秒（63.68%），仅作历史对照。本轮三次进程 CPU 用时对照见上表。独立哈希微基准中单核 4 MiB 流式吞吐从 2.55 提高到 12.28 GiB/s，原始记录位于 `/data1/compactfs-hashbench-20261031-glrjyxw2/`；文件写入仍包含 FUSE、内存复制和持久化，因此实际增幅较小。

本轮设备写入 10,880,113,152 字节，约为输入的 1.013 倍；进程 write_bytes 为 10,738,642,944。2560 个缓存文件与 backend 对象全部共享 inode。显式 sync 后卸载，删除本轮全部 2560 个干净缓存链接，再禁用 raw writeback 挂载；backend 实际读取完整 10 GiB、CRC32C 通过，读取 752.83 MiB/s。未清空 OS page cache。

## 10 GiB FPGA 强杀恢复

1. SIGSTOP 独立算法 worker 后写入，速度 1865.21 MiB/s；本地 fsync 后 raw pending=0，backend completed=0，2560 块 / 10 GiB 全部仍为 dirty。
2. SIGKILL FUSE 和 worker 后重新挂载，新版从二进制元数据和 32 字符缓存键恢复全部 2560 个任务；显式 sync 后 dirty、pending 和错误均为 0。
3. 原始缓存完整 CRC32C 读取 6485.12 MiB/s；随后禁用 raw writeback，再从 FPGA gzip backend 完整校验 10 GiB，读取 119.67 MiB/s。decode 错误和 CPU 回退均为 0。

## 检查与复现

纯 Go 全量测试、vet 以及 chunk/writeback/fs/cmd/metadata race 检查通过。race 测试工具本身使用 cgo，产品是静态的 nocgo 二进制。

```bash
CGO_ENABLED=0 GOWORK=off go test ./...
CGO_ENABLED=0 GOWORK=off go vet ./...
GOWORK=off go test -race ./fs/chunk ./fs/cache/writer ./fs/core ./cmd/... ./fs/meta
CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/compactfs .
python3 scripts/benchmark-sdk.py --targets raw,none,cpu,fpga --parent /data1 \
  --size-mib 10240 --random-read-seconds 10 --mdtest /tmp/ior-4.0.0/src/mdtest
# 另两轮对照：分别传入保留的旧版及新版二进制；各自使用新目录。
python3 scripts/benchmark-sdk.py --binary /path/to/compactfs --targets none \
  --parent /data1 --size-mib 10240 --random-read-seconds 0
python3 scripts/profile-cache.py --parent /data1 --size-mib 10240
python3 scripts/verify-writeback-recovery.py --parent /data1 --size-mib 10240 --codec fpga
```

全部原始记录位于 `/data1/compactfs-xxh3-20261031-143512-18z3owp_`，含前后二进制、构建信息及 SHA-256、fio 参数和输出、stats、mdtest、iostat、CPU profile、强杀恢复和 CRC 记录。各轮路径和完整结果汇总见 [JSON 数据](benchmark-xxh3-20261031.json)。先前缓存实现见[缓存优化基准](benchmark-cache-20261031.md)。
