# Files whole-file entry-gate fold exact-ELF A/B（2026-12-02）

## 结论

绑定基线 `82746aa22352ebe0b15945d33c2abcac7f68b387` 与候选
`4d3fec93ec254cab118c9d5e2ed4ad8c644cf844` 的三对同宿主、多进程、loopback
c=1 exact-ELF smoke A/B 已完成。三对增益分别为 **+7.890580%**、
**+6.071698%** 和 **+6.238937%**，中位 **+6.238937%**，三对全部正向，达到
预先冻结的“至少两对正向、配对中位不低于 5%”门槛。六 case 均为 `PASS`，
12,000 次 measured write 的 c1/c2 outcome 全部是 `durable_closed`，没有 stage
failure，也没有仍由本轮拥有的 cleanup 进程。

这一结果只采纳“whole-file create 与 final 各自复用其 Authority range 内已有
代际准入、避免两次独立 fresh dispatcher Gate”的优化。它没有减少 Raft range、
namespace/quota/writerlease/placement 业务 command、三副本 RF3 PUT、native
Apply/Sync、Lease/Fencing/CAS、quorum 或确认边界，也不能据此宣称历史约 20.54x
单 Writer 写差距已经关闭。

仓库 official verifier 当前只接受 `profile=evidence`。本轮对 smoke 仍执行该
verifier 并保留实际 `FAIL`，没有把 local exact-ELF verifier 的 `PASS` 改写成
official `PASS` 或正式性能资格。权威 adoption 判定来自 root c 中冻结的独立
local verifier 及预先声明的 smoke 门槛。

## 冻结身份

| 项目 | 值 |
| --- | --- |
| 执行根 | `/srv/compactfs-xfs/disk4/cpfs-entryfold-ab-20261202c` |
| baseline commit / tree | `82746aa22352ebe0b15945d33c2abcac7f68b387` / `67a346f12e956cd9632b5fd3bb45d152994201a1` |
| baseline ELF SHA-256 | `02d6a09fa5f2309368202aab0b69fefa824b4e207d457152499a16e4ef13f63a` |
| candidate commit / tree | `4d3fec93ec254cab118c9d5e2ed4ad8c644cf844` / `129d9a2fcf26e15faebe5e5967a23727ebdf13f3` |
| candidate ELF SHA-256 | `8d3cd721205479a35e85eb01919d4c6d9f5cc60288992e3790f60c4c3f3853ef` |
| common SDK runner commit / tree | `4d3fec93ec254cab118c9d5e2ed4ad8c644cf844` / `129d9a2fcf26e15faebe5e5967a23727ebdf13f3` |
| SDK client SHA-256 | `8e178172854a642f88ac99aaae444364d93215d7d6035810726d4f517eb9abad` |
| harness SHA-256 | `6d840d882c3fafaeefab563a8ce07fd0fee1837a7bfd891788c5e7c878678a72` |
| plan SHA-256 | `095b0b26e5fabc79de7b328aa8aff63ee0972a69ee2b33e131aa58bbefb8c713` |
| run_ab.py SHA-256 | `f9b4271b2746c0c5a2c4bbba8b2db0004b054879563256c31cc3ebe5ede5a442` |
| local verify_case.py SHA-256 | `60920f53c2921a07de6d274f880b763cfee55eb9626570d74b89bd7c06da815d` |
| official verifier SHA-256 | `8cf14f15377996d221fe4bbbc69ad6ab9a3fb14dc06ac543b60ad341f30ed239` |
| predeclaration SHA-256 | `1371a824584c657f442f790e753d3349b3c2b017a3744f6c5042823574c0bb4a` |
| DRY_BINDINGS SHA-256 | `ee0970752aa085d5ddf5f6aa1962491e578dc31a0c3d2ee88572cef20d018fd5` |

两变体使用完全相同、从 runner HEAD 构建的 SDK client；baseline client 对
`82746aa2` server ELF 运行，candidate client 对 `4d3fec93` server ELF 运行。
这避免把 server 与 client 同时改变造成的混合归因。root c 在任何测量前通过
dry preflight，并返回 `READY_NO_MEASUREMENT`。

## 实测结果

固定顺序为 `pair1-baseline, pair1-candidate, pair2-candidate,
pair2-baseline, pair3-baseline, pair3-candidate`；每个 case 均执行相同的
smoke profile，c1 measured write 每项 1,000 个、每个 64 KiB。

| pair | baseline c1 ops/s | candidate c1 ops/s | paired gain |
| ---: | ---: | ---: | ---: |
| 1 | 118.905179 | 128.287487 | **+7.890580%** |
| 2 | 121.823159 | 129.219894 | **+6.071698%** |
| 3 | 121.149991 | 128.708463 | **+6.238937%** |

冻结 adoption gate 的结果为：

- `status=COMPLETE`、`gate_status=PASS`、`adoption=ADOPTED`；
- three eligible pairs，`positive_pairs=3`；
- paired median `+6.238937%`，门槛为 `>=5%`；
- `all_stage_failures=0`、`cleanup_still_running_owned=0`；
- 至少一个 RF3 checkpoint 被验证；
- candidate c1 每个 case 的 actual path 都是 `combined=1000`，没有
  `create_lease_fallback`、`ordinary_fallback`、`scalar_no_api` 或 `unknown`。

c2 的少量 `create_lease_fallback` 是原有 cleanup permit 背压时的 definite、
zero-mutation fallback，不是 candidate c1 命中路径，也没有变成 scalar final
重放：

| pair / variant | c2 combined | c2 create-lease fallback |
| --- | ---: | ---: |
| 1 baseline / candidate | 989 / 991 | 11 / 9 |
| 2 baseline / candidate | 988 / 992 | 12 / 8 |
| 3 baseline / candidate | 990 / 992 | 10 / 8 |

## 验证边界

本证据属于：

- 同宿主真实多进程；
- 三 Meta weighted Raft、三 RF3 Data、独立 Auth 与 gateway；
- exact-ELF、固定 SDK client、loopback；
- 1,000 个 c1 measured file 的 smoke A/B，重复三对；
- 配对增益及 durability-close/path/RF3/cleanup 证据。

本证据不属于：

- 跨物理机或真实网络分区资格；
- 物理掉电、存储掉线、RAID/EC 重建期间写入；
- 正式 1k/10k/100k 多轮矩阵或 official verifier PASS；
- 1M 文件数量重新资格；
- 20.54x 单 Writer 写差距关闭。

两个前序故障根保留作历史证据，不用于本次 adoption：root a 在源码 depth-1
`HEAD^` 预检失败；root b 的 pair1-baseline 在 workload 后被旧 verifier 常量
拒绝，整个 root 标为 INVALID。root c 修复了冻结注入，测量前确认旧 root、旧
commit 和旧 verifier 路径字符串均不命中。

原始 ledger、六份 report/summary、local/official verifier 输出、server/Data
日志、ELF/client/harness SHA 和 predeclaration 均保存在上述 disk4 执行根。
