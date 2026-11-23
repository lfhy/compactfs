# Multi-Writer evidence 基准资格：`34ff102`（单主机三 Meta / RF3）

日期：2026-11-23。运行状态：**自然结束，`success=true`，退出码 0**。本文只资格化这一次 `evidence` profile 运行；它不是 1M 上限、RAID/EC、崩溃恢复、跨物理主机吞吐或旧版单 Writer 对照的证据。

## 运行身份

| 项目 | 值 |
|---|---|
| 产品源码 | `/srv/compactfs-xfs/disk4/cpfs-crosshost-run-9Hpx7Pyh/src` |
| 产品提交 | `34ff102fa982ba3325a0f1786e12069cccbf925e`，`git_status_clean=true` |
| 父提交 | `47873d9954104c1aed8b436da8bbb3eb5aa5277b` |
| 二进制 | `bin/compactfs`，SHA-256 `29c83cf9431d0d45f08b751a9e22a236c1c6a9363c85258619d6c1da9063f29e` |
| 构建 | `CGO_ENABLED=0 GOWORK=off go build -trimpath`，`CGO_ENABLED=0`，`vcs.modified=false` |
| benchmark harness | SHA-256 `419ae3eb2c4fac1e32784a3c71743bc9024da9c415407504ad5fa7818747107d`，与 tracked 版本一致 |
| 客户端 helper | SHA-256 `b394f1ee09202fa4b4dcd8dad955a0cfed819a3d736650e6f88e9d1955a05d46` |
| 工作目录 | `/srv/compactfs-xfs/disk4/cpfs-mw-evidence-current-Uqw8VdAu` |
| 时间 | `2026-11-22T17:43:47Z` – `2026-11-22T20:16:47Z`，2h33m |
| 拓扑 | 单共享主机、loopback TCP、1 Gateway、独立 Auth、3 Meta Raft voter、3 独立 RF3 Local Data、独立 writer 进程 |
| 主机 | `pve30.ihep.ac.cn`，Linux `6.12.0-211.73.1.el10_2.x86_64`，2× Intel Xeon Gold 6336Y，96 logical CPUs，约 461 GB RAM |
| 数据路径 | strict metadata reads；data route proxy；Write 走 RF3 backend commit 加显式 `File.Sync(true)` |
| codec | `raw`，压缩比 1.0 |

## 原始证据

| 文件 | Bytes | SHA-256 |
|---|---:|---|
| `evidence/report.json` | 1,753,382 | `10e0ac77b268a4050189d23571bbb545666ea5bf12c417ca80e09622db55de30` |
| `evidence/summary.json` | 1,283,187 | `e3743e16144e3a0d495aa424443f1a4b2b5d8904ce00c8f69ef57bb0729cd229` |
| `evidence/summary.json.artifacts.json` | 455 | `68478e5e2bed47ca6af84f6d85de3f6c7affa872c945932cbbfc31d39d77f9bb` |
| `evidence/run.log` | 31,800 | `22f61f080a7802825fb27cf910a6c16b0513677efad2af647dae679b7a054376` |

`summary.json.artifacts.json` 内嵌的 report/summary 大小与 SHA-256 已复核一致。

## 覆盖与正确性

- 326 个 stage 全部完成；`error=null`，所有 stage 的 `errors`/`failures` 为空。
- 6105 个 owned 进程（6093 writer）已停止；`still_running_owned=[]`；结束时无自有 mount、端口或进程残留。
- 1k/10k 的 create、delete、rename、lookup、stat、list、open、random read/write、append、write 均覆盖 c=1/2/4/8/16/32；100k 的 lookup/stat/list/open 覆盖 c=1 与 c=32，而 create/delete/rename/random read 仅覆盖 c=32。2026-11-23 重新核对原始报告中各 stage 的 `scale`、`action`、`setup_only`、`concurrency` 与 `operations` 后更正，不改写原始 JSON。
- CAS：`RenameEntryCAS` 在 1k 全并发与 10k c=1/32 覆盖；两个独立进程竞争同一目标产生唯一 winner。
- 同 inode 两个 1 MiB 窗口、独立第三方全量 SHA-256、RF3 seed 三节点对象集合与逐对象 SHA-256 spot check 通过。
- 在 100k 文件命名空间创建 1 个真实 Authority 快照，耗时 1.808 s，约 66.13 MiB/s。

RF3 校验边界：只覆盖 `RF3 seed-1000` 的 2000 个新对象；报告明确 `status=spot_check_content_correlation_only`、`dataset_coverage_complete=false`，后续 random write、append、new write、chunk write、sync 对象集没有被推断为已验证。

## 未运行 / 明确跳过

- 1M create/delete/rename/lookup/stat/list：由独立 `cap1m` 证明，不能从本次 evidence 推断。
- 100k/1M 的 random write、write、append：为限制 RF3 immutable history 和运行时间未运行。
- 1M open 与 1M snapshot：未运行；快照受 Authority `CPFSAUS1` 单 payload 1 GiB 限制。
- RAID/EC、SIGKILL/掉电、跨物理主机扩展：分别由独立布局/故障 runner 和两机报告负责，本报告不声称。

## 观测吞吐（selected）

下表来自 `report.json` 的 stage 记录。延迟为客户端操作级 P50/P95/P99；数据吞吐按操作字节计时，不含 setup 字节。

| 操作 | scale | c | ops/s | MiB/s | P50 | P95 | P99 |
|---|---:|---:|---:|---:|---:|---:|---:|
| create | 10k | 1 | 415.3 | – | 2.4 ms | 2.8 ms | 3.4 ms |
| create | 10k | 32 | 436.2 | – | 72.3 ms | 75.2 ms | 76.7 ms |
| delete | 10k | 1 | 444.3 | – | 2.3 ms | 2.6 ms | 3.0 ms |
| delete | 10k | 32 | 475.3 | – | 66.8 ms | 70.9 ms | 72.3 ms |
| rename | 10k | 1 | 413.7 | – | 2.4 ms | 2.8 ms | 3.4 ms |
| rename | 10k | 32 | 444.5 | – | 70.9 ms | 73.7 ms | 76.7 ms |
| lookup | 10k | 1 | 2,182.8 | – | 0.46 ms | 0.51 ms | 0.84 ms |
| lookup | 10k | 32 | 3,350.3 | – | 8.7 ms | 17.0 ms | 18.4 ms |
| stat | 10k | 1 | 1,099.8 | – | 0.91 ms | 1.00 ms | 1.43 ms |
| stat | 10k | 32 | 1,709.8 | – | 17.7 ms | 27.9 ms | 29.7 ms |
| open | 10k | 1 | 619.8 | – | 1.6 ms | 1.8 ms | 2.4 ms |
| open | 10k | 32 | 881.9 | – | 36.1 ms | 44.1 ms | 46.8 ms |
| list | 10k | 1 | 55,236 | – | 1.2 ms | 3.7 ms | 4.9 ms |
| list | 10k | 32 | 216,895 | – | 9.8 ms | 14.5 ms | 15.7 ms |
| list | 100k | 1 | 72,443 | – | 3.4 ms | 3.9 ms | 4.0 ms |
| list | 100k | 32 | 598,230 | – | 10.4 ms | 15.7 ms | 17.7 ms |
| random read | 10k | 1 | 189.7 | 11.86 | 5.1 ms | 5.8 ms | 6.5 ms |
| random read | 10k | 32 | 276.2 | 17.26 | 116 ms | 121 ms | 123 ms |
| random write | 10k | 1 | 57.7 | 3.61 | 17.4 ms | 18.8 ms | 21.2 ms |
| random write | 10k | 32 | 72.1 | 4.51 | 447 ms | 456 ms | 465 ms |
| append | 10k | 1 | 58.4 | 0.228 | 17.0 ms | 18.8 ms | 21.2 ms |
| append | 10k | 32 | 62.7 | 0.245 | 513 ms | 524 ms | 534 ms |
| write | 10k | 1 | 48.8 | 3.05 | 20.4 ms | 22.0 ms | 24.3 ms |
| write | 10k | 32 | 58.2 | 3.64 | 556 ms | 567 ms | 578 ms |
| chunk write | 128 ops | 1 | 41.5 | 41.47 | – | – | 27.4 ms |
| chunk write | 128 ops | 32 | 52.4 | 52.37 | – | – | 567 ms |
| backend sync | 256 ops | 1 | 1,507 | 94.2 | 0.66 ms | 0.72 ms | 0.76 ms |
| backend sync | 256 ops | 32 | 1,846 | 115.4 | 16.7 ms | 17.7 ms | 17.7 ms |
| snapshot | 100k | 1 | 0.553 | 66.13 | 1.808 s | 1.808 s | 1.808 s |

## 扩展性事实（不是因果结论）

同一 dataset 上的 c=1→c=32 观测比值，除注明的 CAS 为 10k：

- create 1.05×，rename 1.07×，delete 1.07×，append 1.07×，write 1.19×；
- CAS 1k 1.03×，10k 1.12×；
- random read 1.46×，random write 1.25×，open 1.42×，stat 1.55×，lookup 1.54×，list 3.93×。

这些 cell 按并发升序各执行一次，后面的 cell 复用热数据集，random write 保留更多 immutable version，append 扩大文件；因此只能作为**有序观测**，不能解释成纯并发加速或因果扩展性。

## 存储

- 最终 checkpoint：1,807,404 个 backend 对象，allocated 56,280,735,744 bytes，logical API write 17,537,892,352 bytes，allocated/logical 3.209×，backend/logical 3.010×。
- codec raw，payload 压缩比 1.0；dedup 未单独宣称。
- 比例包含 RF3 复制、对象和 inventory 开销，不是 codec 压缩率。

## 结论与边界

该运行可作为：

- 单主机 3 Meta + RF3 拓扑下、326 个正常路径 stage 的 Multi-Writer 观测与正确性证据；
- 1k/10k 文件规模的 1–32 并发，以及上文明确列出的 100k 部分并发 cell 的 P50/P95/P99 与吞吐历史基线；
- 后续优化可在工作负载和环境可比时参考的 `34ff102` 历史基线；不同提交、载荷或同步边界不能直接宣称因果提升。

不能作为：

- current HEAD 的 1M 上限（必须独立 `cap1m`）；
- 旧版单 Writer 对照（c=1 是本分布式产品的单 writer）；
- RAID/EC、崩溃恢复、物理掉电、跨物理主机吞吐或任意网络分区证据；
- RF3 每次成功写 durability receipt 的证明（只有 seed spot check）。

