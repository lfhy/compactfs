# base-padded FUSE 元数据布局筛选（2026-11-16）

这份报告记录了 `base` 与仅在 Namespace 热锁后插入 `cpu.CacheLinePad` 的 `base-padded`，以及同盘 XFS 的正式 FUSE 命名修改对照。结论是 **base-padded 不进入主线**：CREATE 有局部优势，但 UNLINK/RENAME 方向混合，不能把 padding 作为通用元数据优化。此前 [Namespace 统一 inode V1/V2/V3 component 筛选](metadata-inode-record-screen-20261116.md)也没有进入 FUSE；本报告只测已冻结 `base`/`base-padded` ELF，不把两个候选合并归因。

完整数值、配对、离散度与证据索引见[配套 JSON](metadata-fuse-layout-screen-20261116.json)。

## 结论与口径

- 6 个交错 cell（CREATE、UNLINK、RENAME × P1、P16），每 cell 的 `base`、`padded`、`xfs` 各 6 个配对样本，共 **108 个样本、216 个挂载代、432 份完整 manifest**。formal raw report、独立 analyzer 和 summary 均通过，失败列表为空，所属挂载和 daemon 在结束时均为零。
- 吞吐是冻结 helper 从 API 开始到 `create-close`/`unlink`/`rename` 返回边界的 `100000 / api_seconds`。该边界包含格式化、逐项时钟、延迟收集、worker 启动等共同 helper 成本；目录 fsync 与 `open/fsync/close` 在下面单独报告，不能合并成一个“持久吞吐”。
- `padded/base` 的 `ratio_of_medians` 大于 1 表示 padded 更快；括号是六个交错 pair ratio 的中位数（原始六个 pair 仍在 JSON 和 summary）。XFS 比率为 compactfs 吞吐除以 XFS 吞吐，因此小于 1 表示落后 XFS。

## 吞吐结果

| 动作 | 并发 | base median ops/s | padded median ops/s | padded/base（paired; 胜出） | base/XFS ratio | padded/XFS ratio |
|---|---:|---:|---:|---:|---:|---:|
| CREATE | P1 | 14330.128 | 15078.829 | 1.0522 (1.0596; 4/6) | 0.2052 | 0.2159 |
| CREATE | P16 | 17545.939 | 18315.710 | 1.0439 (1.0405; 5/6) | 0.2461 | 0.2568 |
| UNLINK | P1 | 30084.300 | 29989.275 | 0.9968 (0.9773; 3/6) | 0.3064 | 0.3054 |
| UNLINK | P16 | 28116.197 | 27293.508 | 0.9707 (0.9970; 3/6) | 0.4602 | 0.4468 |
| RENAME | P1 | 16730.300 | 17083.270 | 1.0211 (0.9886; 2/6) | 0.1850 | 0.1889 |
| RENAME | P16 | 16076.133 | 16261.535 | 1.0115 (1.0069; 4/6) | 0.2340 | 0.2367 |

CREATE 的 ratio-of-medians 在 P1/P16 为 **+5.22%/+4.39%**（paired 中位 **+5.96%/+4.05%**），但这只是创建局部结果。UNLINK 的 ratio-of-medians 为 **−0.32%/−2.93%**，paired 中位为 **−2.27%/−0.30%**；RENAME 为 **+2.11%/+1.15%**，paired 中位为 **−1.14%/+0.69%**。因此删除和重命名没有稳定胜出，base-padded 未采用。compactfs 在这些 action/concurrency 下仅达到 XFS 的约 **18.5%–46.0%（base）**、**18.9%–44.7%（padded）**，仍有明显 FUSE/XFS 差距。

## 目录同步边界

下表均为秒的中位数。

| 动作 | 并发 | fsync-only base | fsync-only padded | fsync-only XFS | open/fsync/close base | open/fsync/close padded | open/fsync/close XFS |
|---|---:|---:|---:|---:|---:|---:|---:|
| CREATE | P1 | 3.77084e-05 | 3.73565e-05 | 3.05835e-06 | 0.000162422 | 0.000191079 | 1.9797e-05 |
| CREATE | P16 | 3.6468e-05 | 3.77324e-05 | 0.00109105 | 0.000203887 | 0.000175232 | 0.00110434 |
| UNLINK | P1 | 4.2233e-05 | 3.80735e-05 | 0.152709 | 0.000183351 | 0.000193827 | 0.152729 |
| UNLINK | P16 | 3.83136e-05 | 3.7891e-05 | 0.00334415 | 0.000194237 | 0.000194223 | 0.00335761 |
| RENAME | P1 | 3.63761e-05 | 3.6522e-05 | 0.136131 | 0.000181422 | 0.000196835 | 0.136156 |
| RENAME | P16 | 4.18249e-05 | 4.5349e-05 | 0.141177 | 0.000198578 | 0.000197993 | 0.141201 |

`fsync_only_seconds` 只计目录 `fsync`；`open/fsync/close` 包含打开、同步和关闭。XFS 各格的长尾使 mean/CV 与 median 差异很大，完整 min/max/mean/stddev/CV 在 JSON 中保留。普通关闭可能触发同步；这里的 seed close 与同配置 reopen 证明普通关闭后的恢复，而不是 fsync-only 或断电崩溃持久性。

## 正确性、来源与审计

独立 audit 核对了 **28,802,160** 个 manifest 字段行、432 次 inode alias 检查和 108 次 hard-link guard 不变检查；seed→before、post→reopen 字段相等，命令流和挂载日志哈希全部通过。字段为 `path`, `ino`, `mode`, `size`, `nlink`, `uid`, `gid`, `rdev`, `atime_ns`, `mtime_ns`, `ctime_ns`。时间戳校验原始结果按样本保留，并使用 helper 外层 realtime window；时钟粒度或跳变是 harness 限制，报告没有静默放宽条件。

formal raw report 的 SHA-256 为 `ed78c290b8ccc113e5943469f891ba06d7ad17f524e334f363b79c47f44e77b0`，独立 summary 为 `a1598c7d5a692a9f7fd12925e830ae9305a81868b7dfeba713db02491a487891`；runner `ec21afc9ab5948138ef75eedf9a96b6f1e3d66532a2cbbe53a67d25599c77e3e`，analyzer `e80a020aa46c9f6de0fbfb29bbf566a15ae154f492244bb3f0c5a3e65501536d`。base/padded ELF、helper、helper source、构建记录和 source manifest 的路径及 SHA 在配套 JSON 的 `artifacts` 与 `source` 中逐项列出。构建记录绑定冻结 revision `c0af2fa`、Go `go version go1.26.0 linux/amd64`、纯 Go、`-buildvcs=false` 以及两份 build command；ELF/source hash 本身不能证明构建关系，必须以该 build record 为准。

每格有 100,000 个空的 timed file 和独立 hard-link guard；CREATE 从无 timed file 开始，UNLINK/RENAME 在 prepare 和精确名字校验后开始。进程身份为 UID/GID 0、umask 0022，未覆盖 mount UID/GID/mask，保留 `default_permissions`。CLI 独占本地缓存仍按冻结源码使用一小时的正向属性/dentry 和 negative lease，既有 mutation fence/reply validation 保留；base 与 padded 没有 TTL/权限差异。

正式环境为 kernel `6.12.0-211.73.1.el10_2.x86_64`、controller CPU `0`、workload CPU `8,9,10,11,12,13,14,15`、`GOMAXPROCS=8`，`GOGC`/`GOMEMLIMIT`/`GODEBUG` 未设置，且 whole-host CPU exclusive 为 false。daemon NumGC、CPU ticks 和 FUSE request counters 是相邻诊断窗口，不是 API 精确 CPU/GC 成本；本轮没有 Green Tea A/B，不能把结果归因 Go 1.26 Green Tea GC。

## 范围限制

- formal matrix 使用 native metadata、raw codec、4 MiB chunk、local worker、`--writeback=false`、`--metadata-backup=false`、空 `--cache=` 和 `--kernel-metadata-cache=true`；这是本机同盘 FUSE/XFS mutation screen，不是远端、共享 writer、冷缓存或完整 xfstests 结论。
- formal report 明确 `smoke_or_reduced_matrix=false`。任何 smoke/reduced 运行单列保存，不与本报告的 108 样本、配对或比率合并。
- common helper 的格式化、时钟、收集和启动成本属于 API 计时；目录 fsync 和 close 不能被当作同一确认边界。XFS 保持挂载且没有全局 drop cache，路径/FD reopen 不是 XFS remount 或冷态 parity。
- 普通 close/reopen 不是 fsync-only crash recovery；没有声明断电恢复、远端一致性或完整 xfstests。统一 inode component 未进 FUSE，padding 也没有改变格式、选项、RAM 发布或持久化确认边界。

原始证据保留在 `/data1/compactfs-inode-record-validation-1794819125868198580`；本仓库只提交聚合说明和 JSON 索引，避免把 432 份 manifest 复制进源码。
