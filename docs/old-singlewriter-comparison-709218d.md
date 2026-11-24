# 旧单 Writer / 分布式 c=1 对比（current `709218d`，1 轮 × 1k/10k）：非正式资格

状态：生产者报告 `status=pass`，独立复核脚本 32 项检查通过；**但仓库自带的正式
verifier 硬编码 3 轮 × 1k/10k/100k 与 current commit `8f8c9b6`，对本次运行直接
拒绝**（`configuration rounds must be 3`）。因此本记录是**真实、可复算但非正式
资格**的对比，不能写进“正式 old/current 性能资格”，也不能声称 speedup。

## 宿主干扰披露

本轮 current 侧执行窗口 `00:03:47Z` 起，前约 8 分钟与上游仓的一次 `go test -p=2 ./...`
门禁有 CPU 时间重叠（该门禁在 `00:12Z` 前结束）；legacy 侧是单进程、时长仅数秒，
受影响更小。因此 current 的绝对 ops/s 只能当作数量级与瓶颈形状，不能当作干净隔离
峰值；写类 54–66 ops/s 与 `34ff102` evidence 的 53–63 ops/s 同量级，说明结论没有
依赖这次重叠。若要做正式资格，必须重新安排无并发门禁/基准的窗口。

## 为什么不是 3×3

- 2026-11-23 的正式 3×3（`cpfs-oldcmp-formal-IuDBLg5W`）实际耗时
  `01:43:53Z → 11:13:04Z`，约 **9.5 小时**，且当时 verifier 仍判 `INCOMPLETE`
  （整秒时间边界 + 缺 coordinator provenance）。
- 本次按“最多两个规模”的要求跑 `1 轮 × {1000,10000}`、256 B data / 64 B append。
  `n=10000` 的 current 侧单独耗时 1,071.6 s；按同速率，加 `n=100000` 的
  current 侧需要约 3 小时，3 轮则远超可用窗口。
- 自带 verifier 只接受 3 轮 × 3 规模，并且固定 current `8f8c9b6`。因此本轮
  无论跑多干净都不可能被它判 PASS；报告不伪造配置去迎合它。

## 身份与命令

| 项 | 值 |
| --- | --- |
| current commit / tree | `709218debca4916d73b470385917202c41bae884` / `6e060293b08c3cf97d878865a8de0aefc093ccf0` |
| legacy commit / tree | `f761ef6e81df0251e7d88975bea052b35d62916c` / `12c5a669cb345c45d94996a6805a4b35e434297f` |
| current checkout | `/srv/compactfs-xfs/disk4/oldcmp-current709218-a`（detached、clean） |
| legacy checkout | `/srv/compactfs-xfs/disk4/oldcmp-legacy709218-a`（detached、clean） |
| coordinator SHA-256 | `6eaf227cb34299653873f751d2a67d96b465620fd8c81007af12752efcb9a19b` |
| 运行根 | `/srv/compactfs-xfs/disk4/cpfs-oldcmp-nilT9XUj`（报告）与 `cpfs-oldcmp-2lw9ju16`（raw slots） |
| 开始 / 结束（UTC） | `2026-11-24T00:03:47.873746831Z` / `00:27:17.858175375Z`（1,409.98 s） |

```sh
cd /srv/compactfs-xfs/disk4/oldcmp-current709218-a
python3 -B scripts/compare-old-singlewriter.py \
  --legacy-source /srv/compactfs-xfs/disk4/oldcmp-legacy709218-a \
  --current-source /srv/compactfs-xfs/disk4/oldcmp-current709218-a \
  --work-root /srv/compactfs-xfs/disk4 \
  --output /srv/compactfs-xfs/disk4/cpfs-oldcmp-nilT9XUj/reports/compare-709218d-1x2.json \
  --rounds 1 --scales 1000,10000 \
  --payload-bytes 256 --append-bytes 64 \
  --gomaxprocs 2 --gogc 200 --min-free-gib 50 --execute
```

拓扑：1 Gateway、独立 Auth、3 Meta weighted Raft voter、3 个 RF3 Local Data；
current 每阶段 1 个短生命周期 SDK writer 进程，raw codec、1 MiB chunk、
`sync-mode=backend`；legacy 是 `f761ef6` 的进程内 Native Afero + bbolt + Local。
两侧 `GOMAXPROCS=2`、`GOGC=200`，未 taskset、未丢页缓存。

## 结果（中位数）

`ops/s` 是对应规模的聚合中位数；`p50` 单位 µs；比率 = current / legacy。
两个数字分别为 `n=1000 / n=10000`。

| Action | current ops/s | legacy ops/s | current p50 | 比率 |
| --- | ---: | ---: | ---: | ---: |
| append | 56.1 / 56.8 | 1936.0 / 1908.5 | 17721 / 17374 | 0.0290 / 0.0297 |
| create | 473.3 / 438.1 | 16263.7 / 14222.5 | 2088 / 2260 | 0.0291 / 0.0308 |
| delete | 481.5 / 460.1 | 587814.1 / 454127.2 | 2047 / 2173 | 0.0008 / 0.0010 |
| list | 67149.1 / 74505.6 | 3606215.7 / 3380268.4 | 3358 / 3358 | 0.0186 / 0.0220 |
| open | 749.2 / 703.8 | 545715.4 / 519523.8 | 1324 / 1405 | 0.0014 / 0.0014 |
| random read | 224.3 / 228.0 | 95206.7 / 85199.2 | 4520 / 4344 | 0.0024 / 0.0027 |
| random write | 65.0 / 65.9 | 2025.7 / 1910.2 | 15428 / 15125 | 0.0321 / 0.0345 |
| rename | 469.2 / 427.0 | 273039.3 / 304012.2 | 2088 / 2305 | 0.0017 / 0.0014 |
| stat | 1247.2 / 1303.7 | 943605.4 / 920289.8 | 807 / 761 | 0.0013 / 0.0014 |
| sync | 480.9 / 496.5 | 382438.1 / 346978.4 | 2088 / 1968 | 0.0013 / 0.0014 |
| write | 55.3 / 54.1 | 2444.6 / 2334.8 | 18076 / 18076 | 0.0226 / 0.0232 |

解释：current 侧每个元数据变更都要经过 RF3 数据回执（写类）或 Raft 提交与
namespace 事务，而 legacy 侧是单进程内存/本地 bbolt；这些赔率主要反映
**路径形状与持久化边界不同**，不是同一实现的开销。写/append/random write 约
55–66 ops/s，与 `34ff102` evidence 的 53–63 ops/s 同量级，说明当前瓶颈稳定在
RF3 + 单 Raft group 提交，而不是两轮之间漂移。

## 校验

- 生产者：`status=pass`、`success=true`、`errors=[]`，4 个 raw slot 全部
  `success=true`（`compare-709218d-1x2.json` SHA-256
  `8f1d3d9482a2245e7814582ea95d8f8024e0d7338fb281ca9ffcf6acfc4013c4`）。
- 独立复核脚本 `audit-709218d.py`（只读，重开 raw report）：32 项检查通过，
  重新核对了 4 份 raw 的 SHA-256、11 类 action 的 operations/successes/bytes、
  current `ops/s = operations / global_measurement_seconds`、以及按纳秒时间戳
  重建的两对顺序（1k 为 legacy→current，10k 为 current→legacy）。
  `audit-709218d.json` SHA-256 `4e142638f0821e080c76e2997b029bb3c1c3621d055cf73a3e38cdfe7b596648`。
- 正式 verifier：`status=fail`，`failures=["FormalVerificationError: configuration rounds must be 3"]`
  （`verification-stock.json` SHA-256 `c306ed335fbe27e84929a989fc8444fcef31690d3475b43e0c9805bdf57c3e1d`）。
  即使改成 3 轮，它还会因 fixed scales 与 fixed current commit `8f8c9b6` 拒绝。
- 清理：每次 current 运行 35 个自有进程、`still_running_owned=[]`；
  收尾后按路径扫描 0 个残留 benchmark 进程；无新增监听端口；`/data1` 未使用。
  disk4 观测 used 约 `653 GiB → 653.8 GiB`（`df -B1` 后观测 `702,057,816,064 B`；
  256 B payload 的动态数据只占约 1 GiB，前后为近似值而不是逐字节审计）。
- 环境：2× Xeon Gold 6336Y（96 逻辑 CPU）、472,208,465,920 B RAM、
  Linux `6.12.0-211.73.1.el10_2.x86_64`、XFS、Go 1.26.0、Git 2.52.0。

## 边界（不得外推）

- 只有 1 轮、1k/10k；**没有 100k、没有 100 万数据对象、没有跨物理机**。
- 不是正式资格：自带 verifier 的固定 commit/规模规则未被满足，也没有 3 轮
  交替漂移控制；单轮数字只能作量级与瓶颈定位。
- 两侧路径不同（legacy 无网络、无 RF3；current loopback + 3 Meta + 3 Data），
  不能当作同一算法的 speedup；`sync_reopen` 等适配器归一化仅在同名边界内比较。
- 未 taskset、未丢页缓存；宿主上还有 datanext/jcli 等低 CPU 活动进程。
- 未覆盖真实网络分区、leader kill、物理掉电、RAID/EC 或压缩/去重路径。
