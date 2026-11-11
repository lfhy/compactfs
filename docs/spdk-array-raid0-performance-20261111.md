# 同一 Array RAID0：5×Local/XFS 与 5×SPDK 实测

> 历史测试快照：本文保留当时的数字、版本与命令。所用 SPDK 实现和旧工具见[历史归档](spdk-archive.md)，复现需使用本文记录的 revision；这些入口不再属于当前产品。

本报告保留优化前的测量快照。后续对原生服务的定位、有界流水线与固定 Go 产品的三轮交错 A/B 见[优化实测](spdk-array-optimization-20261111.md)；以下原始指标不改写。

2026-11-11，在同一台服务器、同五块授权 NVMe 上，保留 compactfs **同一套 `backend.Array(level=raid0)`**，只替换五个叶 backend。Local/XFS 的 FUSE 持久写/完整校验读三轮中位数为 **6,838.38 / 8,879.65 MiB/s**；独立 SPDK 叶为 **4,162.80 / 7,252.90 MiB/s**，分别变化 **-39.1% / -18.3%**。当前这套 SPDK 叶实现没有带来吞吐收益。

[前一份报告](xfs-array-raid0-performance-20261111.md)的 SPDK 列由原生服务自身聚合五盘，Local 则经过 Array，聚合实现不同。这里纠正比较口径；原始历史 JSON 保留。

## 相同的 RAID0 路径

```text
FUSE / 对象 API → backend.Array RAID0 → 5×Local → 5×XFS/NVMe
FUSE / 对象 API → backend.Array RAID0 → 5×SPDK client → 5×独立单盘 SPDK store
```

两组保留同样的对象 key 散列选盘、SHA-256、spool、part 和 commit record，未为 SPDK 绕过完整性或提交。一个对象落到一个成员，RAID0 无冗余；本轮不是 SPDK bdev、md 或 dm 的扇区条带。

SPDK 叶支持已提交为 `2fe8a208`：`MemberConfig.SPDK`、嵌套 TOML 和 setup 的 `spdk:/absolute/socket`；拒绝 socket 别名、重复实际 store identity 和错误身份，构造失败释放客户端，配置创建的 Array 关闭时释放自有连接。SDK `NewArray` 继续借用成员。FUSE/blk/维护命令共用配置，Afero 使用同一 backend。用法见[阵列配置](spdk-archive.md)和[SPDK 指导](spdk-archive.md)。

Local 轮来自同日 `0520dae`，SPDK 使用干净 `2fe8a208` 构建；这两个版本间 Array 放置/读写/格式、core、export、codec、native SPDK 源码未变，Array 只新增成员连接所有权。它们是同数据路径、不同构建提交，并非同二进制交错 A/B。

- SPDK 产品 SHA256：`7244d37a10fe3f7d78c0154c220cbcfa3337e534c23484e61cf85fda9592834a`，Go 1.26.0、CGO=0、trimpath、vcs.modified=false。
- SPDK 对象工具 SHA256：`72ff6dbe74f4183588ab7c7609d1c6bfcbdafa4bcd1ff6036f7d0576e073bd8a`。
- Local 原始证据：`/data1/xfs-raid0-validation-94198f`；本次工件：`/data1/spdk-array-raid0-validation-173v3d_u`。

## 负载与 FUSE 结果

32×2 GiB 文件，共 64 GiB；fio 3.36 libaio、`direct=1`、1 MiB、每 job QD4、`end_fsync=1`。raw codec、4 MiB chunk，32 write workers、queue 128、32 read workers、512 MiB decode cache、read-ahead=0，关闭 raw/encoded cache 和 writeback。`sync-mode=backend`，每文件 fsync 等待后端与元数据；写阶段 wall 时间包含 fio 启动和最终同步。卸载重挂后执行完整 CRC32C 读。两组 Array parallel=8，FUSE spool 均在 `/dev/shm`。

| 指标（三轮中位数） | Array → 5×Local/XFS | Array → 5×SPDK | SPDK 相对 Local |
| --- | ---: | ---: | ---: |
| 持久写，MiB/s | 6,838.385 | 4,162.799 | -39.1% |
| 完整 CRC32C 读，MiB/s | 8,879.649 | 7,252.895 | -18.3% |
| 写 FUSE CPU，秒/GiB | 3.827 | 3.341 | -12.7% |
| 读 FUSE CPU，秒/GiB | 3.185 | 3.810 | +19.6% |
| 写 I/O 完成 p99，ms | 23.724 | 36.962 | +55.8% |
| 读 I/O 完成 p99，ms | 18.219 | 22.151 | +21.6% |
| 写 FUSE VmHWM，MiB | 948.875 | 995.230 | +4.9% |
| 读 FUSE VmHWM，MiB | 1,631.340 | 1,635.094 | +0.2% |

CPU、VmHWM 先列 FUSE 进程，不能当成系统总成本。SPDK 五服务另计：写/读 CPU 中位数 **1.833 / 1.402 秒/GiB**；FUSE 加五服务的合计为 **5.168 / 5.212 秒/GiB**。未扣除忙轮询：五个 reactor 绑核 24–28，空闲也约占五个 CPU；普通 worker 避开这些核。Local 的 FUSE CPU 包含其线程内系统调用，但两侧进程外 IRQ/kworker 和 fio CPU 均未纳入，故该合计不是完整机器 CPU 对照。

五 sidecar 写/读阶段结束 RSS 中位数约 364.3/364.6 MiB，**另有 5,120 MiB hugetlb**；不能只比较 FUSE RSS 就说 SPDK 占用更低。各服务 VmHWM 相加是历史峰值之和，不是同时采得的峰值。

## 对象 API 与逐轮原值

对象 API 为 16,384×4 MiB、32 并发，每轮新 key，完整大小和 XXH3-128 校验；不经过 core 去重。主组两侧 spool 均在 `/data1`，Array parallel=8。

| 层（三轮中位数），MiB/s | Array → 5×Local/XFS | Array → 5×SPDK | SPDK 相对 Local |
| --- | ---: | ---: | ---: |
| 对象持久写 | 9,291.50 | 5,475.69 | -41.1% |
| 对象完整校验读 | 13,107.15 | 11,137.56 | -15.0% |

| 轮 | Local FUSE 写/读 | SPDK FUSE 写/读 | Local 对象写/读 | SPDK 对象写/读 |
| --- | ---: | ---: | ---: | ---: |
| 1 | 6,909.64 / 8,474.79 | 4,149.54 / 7,417.87 | 9,384.80 / 12,872.95 | 5,475.69 / 11,137.56 |
| 2 | 6,697.63 / 8,881.13 | 4,189.45 / 7,252.90 | 9,291.50 / 13,107.15 | 5,598.32 / 9,781.71 |
| 3 | 6,838.38 / 8,879.65 | 4,162.80 / 7,173.06 | 9,243.80 / 13,111.31 | 5,261.07 / 11,341.73 |

SPDK 对象工具 CPU 由外层采整进程的 64 GiB 写 + 64 GiB 读，按 128 GiB 归一化，含初始化、关闭与五 sidecar 的中位数为 **3.061 秒/处理 GiB**；没有逐阶段 CPU 采样，不拆成写 CPU 和读 CPU。

另外先跑了 SPDK 对象 `/dev/shm` spool 三轮，写/读中位数为 5,143.24/9,781.41 MiB/s，作为敏感性样本，不混入主组。两组按先后执行而非交错，读取波动明显，不能据此声称 `/data1` spool 本身有固定加速收益。短命 spool 页可由 RAM 吸收；没有将每轮 64 GiB spool 都计成 `/data1` 的实际落盘。

## 完整性、持久边界与归因

- 三轮 FUSE 均通过卸载重挂后的 64 GiB CRC32C；每轮 16,384 次 backend put、64 GiB raw，没有去重；raw/backend 错误为 0。对象主组和敏感性组共六轮均验证 16,384 个对象。
- 五盘 RPC 计数逐轮逐盘保留。FUSE 每轮写阶段合计写 69,659,000,832 B、读 402,653,184 B，读阶段合计读 69,122,129,920 B，无写入；包含对象记录、索引和 commit 开销，验证真实 NVMe I/O，并非只读应用缓存。
- 五个控制器 identify 均为 VWC=0。持久确认沿原生对象日志的数据→commit 提交路径，没有改成缓存提前确认。额外正常服务重启读回是功能检查，不能等同于掉电验证。
- 本轮真正统一了 Array 算法，但叶协议仍不同：SPDK 另有 Unix socket CSP1、CRC32C、用户态缓冲和原生日志；Local 使用文件、fsync 和目录发布。不能把全部差值归给 NVMe 驱动，也不能用裸盘带宽推断端到端吞吐。
- 两侧共有的 Array spool、SHA-256、临时文件返回仍存在。SPDK 额外服务与协议路径是后续 profile 的候选点；这组没有独立 CPU profile，不据吞吐差值断言某个锁、校验或 reactor 是唯一瓶颈。
- 原生 store 为实验 append-only，未在本轮新增物理回收；只覆盖大块 raw 顺序读写，不外推小对象、压缩、随机读写、长时间稳态或断电结果。

## 复现与验证

先用[原生服务指导](spdk-archive.md)准备五个**独立单盘** store，分别监听 `/run/cpfs-spdk0.sock` 至 `4.sock`；下列 runner 不启动服务、不格式化设备。使用同一 array id，禁止把同一五盘 store 的多个 socket 冒充独立成员。

```bash
CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/compactfs .
CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/object-bench scripts/benchmark-native-backend.go
python3 scripts/benchmark-native-fuse.py \
  --binary ./bin/compactfs --gib 64 --jobs 32 \
  --read-cache-mib 512 --read-workers 32 \
  --array-spdk-socket /run/cpfs-spdk0.sock \
  --array-spdk-socket /run/cpfs-spdk1.sock \
  --array-spdk-socket /run/cpfs-spdk2.sock \
  --array-spdk-socket /run/cpfs-spdk3.sock \
  --array-spdk-socket /run/cpfs-spdk4.sock \
  --spdk-max-conns 64 --array-id spdk-array-test \
  --array-temp /dev/shm/cpfs-array-test --array-parallel 8 \
  --output /data1/cpfs-spdk-array-fuse-r1
```

对象工具使用相同五个 `--array-spdk-socket`、同一 `--array-id` 和 `--array-parallel 8`，参数为 `--objects 16384 --object-mib 4 --concurrency 32 --runs 1 --spdk-max-conns 64`，主组 `--array-temp /data1/cpfs-array-object-spool`。每次使用不存在的 `--output` 目录，连续三轮。上述 FUSE 命令可对每个成员追加 `--array-spdk-rpc /run/cpfs-spdkN.rpc` 保存设备计数；Go 对象工具的五服务 RPC 计数由外层独立采集。进程 CPU/RSS 另采 `/proc/PID/stat,status`。本次 FUSE runner 只在 fio wall 时间外追加五服务快照，原脚本和修改版 hash 均在配对 JSON 中。

已通过 `CGO_ENABLED=0 GOWORK=off go test ./...`、`go vet ./...` 和纯 Go 构建；相关 `fs/backend`、`cmd/storage`、`cmd/setup` race 测试通过。错误身份、重复底层身份、失败清理、自有/借用客户端关闭和 RAID1 不可达成员降级有边界测试。

## 重启与恢复

五个叶服务正常停机并以同五个 UUID 重开，没有重新格式化；正式 FUSE 第三轮的 64 GiB 数据在重启后再次通过完整 CRC32C，结果位于 `formal-fuse-r3/recheck.json`，不计入性能中位数。

测试后恢复测试前的五盘原生 SPDK 部署：`/cpfs` 为空卷，新 store identity 为 `spdk-v1:dfd90c96-4e1a-44d6-bee0-060cfc7699dd`，同步写入 `/etc/compactfs/cpfs.toml` 和 `devices.py`。写入/fsync/读回/删除及整套服务重启通过，root 另行只读确认两服务 active、队列和错误为 0；`/data1` 与 `/mnt/model` 原挂载保留。安装的 `/usr/bin/compactfs`、`cpfs` 链接与原生服务二进制保留原版本，cron 仍通过 systemd 在开机启动。这里验证了服务重启，没有重启整台服务器。旧空卷元数据保存在 `/data1/compactfs-cpfs/metadata.db.pre-spdk-array-raid0-validation-173v3d_u`。证据为 `restore-evidence.json`、`root-final-verification.json`。

前期编排尝试及修正保存在 `experiment-notes.json`：初次会话退出后子进程消失（未采信号，原因仅推断）、残留自有 socket 拒启，随后改独立 session 并以同 UUID 重开；正式重读前曾因一服务 RPC 尚未 READY 失败，fio 未启动，等待全部 READY 后通过完整校验。前期 smoke 使用工作树二进制，均未纳入主表。

原始轮次、逐盘字节/操作数、版本、完整性与证据 SHA256 见[配对 JSON](spdk-array-raid0-performance-20261111.json)。
