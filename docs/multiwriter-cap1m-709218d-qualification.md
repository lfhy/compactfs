2026-11-26 拓扑勘误：本次保留的三 Meta 配置实际权重为 **1/1/1**，优先级 **100/80/60**；下方历史表及 raw/summary 的 120/100/80 是报告误写。原 20 项 PASS 未验证该维度，拓扑元数据完整资格撤回，性能数值保留。详见[独立补审](multiwriter-cap1m-topology-erratum-20261126.md)。末尾复算命令是历史记录：原 worktree 已换 HEAD，`/tmp` 也不符合当前测试目录约束，请勿照抄。

# `709218d` 百万文件 cap1m 资格报告（2026-11-24）

本报告资格化一次在干净源码上真实启动的 `cap1m` 运行。这里的 1,000,000 是
**namespace 基数**（普通文件对象数），不是 1,000,000 字节，也不是 1,000,000 个
数据对象。该运行只回答“100 万文件命名空间下的元数据读扩展”，不能外推为数据
吞吐、RAID/EC、崩溃恢复、跨物理机或旧版单 Writer 对照结论。

## 运行根与工件

```text
/srv/compactfs-xfs/disk4/cpfs-multiwriter-benchmark-y_rxb73r
```

| 工件 | SHA-256 |
|---|---|
| `report.json` | `cb6f4ebe8d335639f7115a3602b32e0d9be5a09efb7438f35d5131bf810a2ce4` |
| `report-summary.json` | `c64c80917b982632edacfe7c531a31ba132db44e5cfe6d0275903e29d8e1b082` |
| `report-summary.json.artifacts.json` | `d8af688ce6c68cdae688ec8679e3317bd7c9dc55d82bd48b2399aa78a910fae1` |
| 产品二进制（运行用） | `506681b28fb640f02f335e83a4c2a7032410bf80bd6b9914e603346850a63c93` |
| 产品二进制（独立重建） | `506681b28fb640f02f335e83a4c2a7032410bf80bd6b9914e603346850a63c93` |
| SDK 客户端 | `c2b10cf9dba05be28e4ebecd4e721d6b9c4ca2592fbfb6c34ae1e7bcc49e1c3a` |
| runner `scripts/benchmark-multiwriter.py` | `daa4750916d977d5fffeebb41dfe237eebd8f43ac9bd44f3292855b1319e1776` |
| 控制台日志 | `a7bd62176348f3228df7f0b84fd1e21dd63c0bb828f4fe3fb67cca1692ddea91` |
| 独立审计脚本 `audit-cap1m-709218d.py` | `9cbd1ec1c9798595c818c1732b850504c4e712787a35602181587a9690de9c3f` |
| 独立审计结果 `audit-verification.json` | `9782bb177a96ea5b871a99015ba3b92fe9084dc3cb9ff52fe61739d2b708db75` |

审计脚本只读：它重算 hash 链、从保留的 worker JSON 复原每个 stage 的
ops/failures/wall/P50/P95/P99、解析 100 万项 inode sidecar、复核双 Writer
32 MiB 校验、检查 3 voter Raft 状态与端口清理，并核对源码/二进制身份。
20 项检查全部通过，`status="pass"`。

## 源码身份

- 干净 detached worktree：`/root/compactfs-bench-100k`
- commit `709218debca4916d73b470385917202c41bae884`，tree `6e060293b08c3cf97d878865a8de0aefc093ccf0`
- 运行前 `git status --porcelain` 为空（无修改、无未跟踪文件）。
- 构建命令：`CGO_ENABLED=0 GOWORK=off go build -trimpath`。
- 同一 tree 重新构建得到**逐字节相同**的二进制
  `506681b2…a63c93`，因此运行用二进制与上述 commit/tree 内容对应。

已知局限：Go 不会为 linked worktree 写入 `vcs.revision`，`go version -m`
显示 `(devel)`；本报告不使用“二进制自述 commit”作证明，而用
“干净 worktree + tree hash + 可复现重建 + 二进制 SHA”绑定。若要 `vcs.revision`
自述，需要从带 `.git` 的独立 clone 重新构建并重跑，本报告未作该替代声明。

## 规模与结果

运行区间 `2026-11-23T22:59:22Z` – `2026-11-23T23:53:10Z`，共
**3,227.5 秒 / 53m47s**，`success=true`、`error=null`。

| Stage | 并发 | 操作 | 成功/失败 | 耗时 | 速率 | P50 / P95 / P99 |
|---|---:|---:|---|---:|---:|---:|
| Seed（setup-only） | 32 | 1,000,000 files | 1,000,000 / 0 | 2,326.275 s | 429.873 files/s | 73,739 / 83,043 / 103,253 µs |
| Lookup | 32 | 1,000,000 | 1,000,000 / 0 | 280.947 s | 3,559.473 ops/s | 9,039 / 9,784 / 10,590 µs |
| Stat | 32 | 1,000,000 | 1,000,000 / 0 | 567.635 s | 1,761.788 ops/s | 18,437 / 19,566 / 21,179 µs |
| List | 1 | 1,000,000 entries / 3,908 pages | 1,000,000 / 0 | 14.082 s | 72,250 entries/s（13.841 s 测量窗）；71,011 entries/s（14.082 s wall） | 3,564 / 3,708 / 4,520 µs/page |

- Seed 是 **setup-only**，不是带逐次持久化的 timed Create 吞吐；它证明
  100 万文件可以在单次运行内建成，并不证明 Create 的 IOPS。
- Lookup/Stat/List 是元数据读；没有 1M Open、mutation、Sync 或随机 I/O。
- 双 Writer 正确性：同 inode、互不相交的两个 1 MiB 窗口共写入 32 MiB，
  32/32 操作成功，第三方进程完整读回 SHA-256
  `62663047dec9493b5c9686e6222e8a54dca4cf498dd8900e13cc073b7309d283`；
  这是并发正确性检查，不是吞吐资格。

## 身份与对象计数

- List sidecar：`results/list-n1000000-c1/worker-0.inodes.bin`，8,000,000 B；
  审计解析为 1,000,000 个 little-endian `uint64`，全部非零、全局唯一、严格递增。
- `regular_files_high_water = 1,000,000`，`namespace_entries_high_water = 1,000,000`，
  `directories_high_water = 0`，单 stage 最大操作记录 = 1,000,000。
- 累计 measured operations 3,000,032（3 个 1M stage 加 32 次双写），
  累计 setup-only 1,000,000；累计值不是本 profile 的上限域。

## Raft、存储与清理

- 3 个独立 Meta 进程组成 Raft voter，leader `meta-3`，三者
  `applied == committed` 且 `head_hash` 相同；3 个 RF3 Data 全部注册。
- 三个 `namespace.db` 各 318,844,928 B；data backend 观察到 192 个对象、
  101,056,512 B allocated（零字节文件命名空间，没有 1M 数据对象）。
- 工作目录 14,454,267,103 B / 14,500 个文件。
- Runner 拥有 110 个子进程（8 startup、100 writer），`still_running_owned=[]`；
  审计时报告中的 8 个端口均无 LISTEN。
- disk4 used：`686,194,700,288 → 700,632,387,584 B`（+14,437,687,296 B ≈ 14.44 GB）。

## 环境（实际检测）

| 项 | 值 |
|---|---|
| OS / kernel | AlmaLinux 10.2，`6.12.0-211.73.1.el10_2.x86_64` |
| CPU | 2 × Intel Xeon Gold 6336Y，48 物理核 / 96 逻辑 CPU |
| 内存 | 472,208,465,920 B ≈ 439.8 GiB，无 swap |
| Go / Git | go1.26.0 linux/amd64；git 2.52.0 |
| 文件系统 | `/srv/compactfs-xfs/disk4` 独立 XFS，总 3.84 TB |
| 拓扑 | 单共享宿主、loopback TCP；1 Gateway、1 独立 Auth、3 Meta voter（权重 120/100/80）、3 个独立 RF3 Local Data |
| 元数据 | bbolt；`maintenance_interval=0`；raw codec；无 writeback |
| 端口 | gateway 44701，auth 38351，meta 56959/47935/32853，data 39427/48669/52223（均为本次动态端口） |

本次没有使用 `/data1` 作为工作目录。宿主同时存在其他开发/测试进程与既有
jwanfs 负载，因此这是共享宿主观察值，不是隔离峰值。

## 边界（明确未证明）

- 1M 只是命名空间基数；不是 1M 数据对象、1M 字节或 1M 次数据写。
- 没有 1M write / random_write / append / sync / chunk_write / snapshot 阶段。
- 没有 Open 的 1M cell（lookup/stat 是 c=32 代表读单元）。
- 没有 RAID/EC 布局、物理盘/控制器故障或 partial stripe 场景。
- 没有 SIGKILL、Leader kill、网络分区或掉电恢复；这些由独立回归覆盖。
- 单宿主 loopback，不是跨物理机、隔离峰值或网络吞吐。
- 不与旧单 Writer 实现做对照，因此不构成性能回归或加速比证明。
- 二进制无 `vcs.revision` 自述（linked worktree 限制），见上文源码身份。

## 复算命令

```sh
python3 -B /srv/compactfs-xfs/disk4/cpfs-multiwriter-benchmark-y_rxb73r/audit-cap1m-709218d.py
sha256sum /srv/compactfs-xfs/disk4/cpfs-multiwriter-benchmark-y_rxb73r/report.json \
          /srv/compactfs-xfs/disk4/cpfs-multiwriter-benchmark-y_rxb73r/report-summary.json \
          /srv/compactfs-xfs/disk4/cpfs-multiwriter-benchmark-y_rxb73r/report-summary.json.artifacts.json
cd /root/compactfs-bench-100k && CGO_ENABLED=0 GOWORK=off go build -trimpath -o /tmp/rebuild . \
  && sha256sum /tmp/rebuild
```
