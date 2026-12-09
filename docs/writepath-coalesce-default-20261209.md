# Remote scalar whole-file coalescing：25 µs 默认策略（2026-12-09）

本记录把远程 `mount`/`blk` 的 per-Client scalar whole-file 聚合从“默认关闭”
改为 **`auto`（25 µs、最多 8 项）**，并给出支持该决定的受控 fixture A/B 与
产品路径诊断。此前的 200 µs 产品 A/B 仍是历史证据，不改写。

## 1. 行为与配置

- `--client-whole-file-coalesce=auto|on|off`，TOML `[storage.remote] whole_file_coalesce`
  （blk 为 `[block.storage.remote]`）。远程 `mount`/`blk` 默认 `auto`。
- `auto`/`on` 下 `--client-whole-file-coalesce-window=0` 解释为 **25 µs**；
  显式正值不得超过 25 ms。`--client-whole-file-coalesce-max` 仍为 2..8，默认 8。
- `off` 保持 scalar lane；仅有 `window=0` 不再表示关闭（`auto`/`on` 下取 25 µs），
  旧脚本若要关闭必须显式写 `--client-whole-file-coalesce=off`（或 TOML
  `whole_file_coalesce='off'`）。
- 不带远端 endpoint 的本地 `mount` 不安装任何 coalescing 策略；`mkfs`、`worker`
  等非 mount/blk 命令仍拒绝该远程参数。只有真正打开远程 `OpenExport` 时才把
  策略交给 `files.Client.EnableWholeFileCoalescing`。
- `auto` 生成的策略是 optional：对端没有 whole-file batch capability（例如滚动
  升级中的旧 Meta）时 Open 保留 scalar lane，不因 ENOTSUP 拒绝挂载；显式 `on`
  仍是 strict，缺 capability 时 Open 返回 ENOTSUP。
- 不改 server 方法、wire、卷格式、capability、Sync/RF3/Lease/CAS 或
  `durable_closed`；每个请求仍独立确认。

## 2. 受控 fixture A/B（25 µs）

同一进程、同一 commit（`1a19a1e5` 之后的 dirty 工作树，仅含本次 `cmd/storage`
默认化）、disk4 隔离根、真实三 voter + 三个 `backend.Local` RF3 Data，
`BenchmarkDirectWholeFileConcurrentWriteLanes/writers={1,8,32}-files=1`，
`-benchtime=64x -count=1`，`CPFS_WHOLEFILE_BENCH_COALESCE=1` 且窗口 25 µs：

| writers | off files/s | on 25 µs files/s | ratio | off proposals/file | on proposals/file | on meta-commits/file |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 70.25 | 70.41 | 1.00 | 3.016 | 3.016 | 2.000 |
| 8 | 104.6 | 219.4 | 2.10 | 2.283 | 0.4102 | 0.2773 |
| 32 | 107.9 | 206.5 | 1.91 | 2.267 | 0.4658 | 0.3447 |

单 writer 不退化的原因是 25 µs 的等待相对约 14 ms/file 的固定成本可以忽略；
8/32 writer 的收益来自把同一 `(parent, generation)` 的 create/prepare/publish
合并到既有 K≤8 batch。该表是同进程 fixture 诊断，不是产品跨进程或正式性能。

## 3. 产品 SDK 诊断（25 µs）

同一 dirty 工作树 `--build-binary --allow-dirty-source`，`benchmark-multiwriter.py
--profile coalesce --coalesce-files 1000`，每格一个 SDK 进程、1/2/4/8 个 goroutine
共享一个 Client、同一父目录、4 KiB × 1,000 文件、全量读回。off 与 on 是两次
独立 fresh cluster（不是交错配对），因此低并发差异不能全部归因于窗口：

| client threads | off files/s | on 25 µs files/s | ratio | off p99 µs | on p99 µs |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 102.28 | 94.36 | 0.92 | 12,408 | 13,699 |
| 2 | 140.75 | 127.40 | 0.91 | 21,602 | 22,475 |
| 4 | 149.67 | 157.91 | 1.06 | 43,201 | 44,947 |
| 8 | 152.55 | 181.00 | 1.19 | 95,390 | 62,936 |

报告：

- off：`/srv/compactfs-xfs/disk4/cpfs-multiwriter-benchmark-3y_8rt1a/report.json`
  （SHA-256 `47f8ea00…`）
- on：`/srv/compactfs-xfs/disk4/cpfs-multiwriter-benchmark-ufcs1oxx/report.json`
  （SHA-256 `6c899c3b…`）

每格 1,000 文件 `durable_closed`、0 失败、1,000/1,000 读回。c=8 从 152.6 升到
181.0 files/s 且 p99 从 95.4 ms 降到 62.9 ms；c=1/2 在独立 cluster 上低 8–9%，
与 25 µs 最大等待量级不吻合，按未配对噪声记录，不能宣称低并发无退化。c=4 中性偏正。

## 4. 决定与边界

- 选 25 µs 而不是此前产品 A/B 使用的 200 µs：受控 fixture 已显示 25 µs 能得到
  与 200 µs 相近的 8/32 writer 收益，同时把最坏附加等待缩小到 1/8；200 µs 产品
  10k 矩阵的 c=1–4 退化 7–10% 不再直接适用，但 25 µs 的 10k/100k 产品矩阵仍未跑。
- 默认只影响 SDK/Afero 的 `CreateDataWriteClose` 并发形态；真实 kernel FUSE 写
  走 core 分块 `WriteAt`，本策略不改变 FUSE 路径。独立 writer 进程各自一个
  Client，也不会跨 Client 聚合。
- 仍未闭合：25 µs 的 10k/100k 产品矩阵、跨 Client/进程聚合、32+ writer 尾延迟、
  FUSE deferred-create 聚合、跨机、掉电、24h 与正式性能资格。

## 5. 验证

```bash
CGO_ENABLED=0 GOWORK=off go test ./cmd/storage -count=1
CGO_ENABLED=0 GOWORK=off go test ./cmd/mount ./cmd/blk ./fs/option -count=1
```

`TestRemoteWholeFileCoalesceConfiguration` 覆盖默认 25 µs/8 optional、显式 `off`、非法
mode/窗口/容量，以及无远端 endpoint 的本地 profile 拒绝显式窗口。
`TestOpenDegradesOptionalCoalescingWithoutServerCapability` 覆盖 auto 对旧 peer 的
scalar 降级，`TestOpenRefusesCoalescingWithoutServerCapability` 仍覆盖 strict `on` 的
ENOTSUP 拒绝。
