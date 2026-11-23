# 旧单 Writer / 分布式 c=1 正式 3×3：INCOMPLETE 资格记录

状态：**独立 verifier 结论为 `INCOMPLETE`，不是性能资格，也不支持旧/当前性能优劣结论**。生产者最终报告自述 `status=pass`、`success=true`，但 verifier 从 18 份 raw report 重建顺序证明时发现三个整秒时间边界不可判定，并发现生产者没有发布 coordinator provenance；因此不能把最终报告的 PASS 文案当成正式通过。

## 已验证身份与范围

| 项 | 值 |
| --- | --- |
| Legacy commit / tree | `f761ef6e81df0251e7d88975bea052b35d62916c` / `12c5a669cb345c45d94996a6805a4b35e434297f` |
| Current commit / tree | `8f8c9b640e485e0e8f61f8cc2b49e60716503cd9` / `884870c40e37309c66e70c03e61486016b9e80e4` |
| Current product SHA-256 | `b145f173f843f3d6dd03ece82e1cd94ef593287eb7c4acabf65e9b0295938276` |
| Current client SHA-256 | `33e5f3fde21e40c71dfe519f1a63c528e3b5cabf53a9cc88901a7bf2defc097c`（已删除，无法重哈希） |
| Legacy helper SHA-256 | `a8bd54580fef45500876437f15744d5702670fb0d2f596b129e4ae11ee4cb7a2` |
| Current harness SHA-256 | `cf2ebdc18adf5369abb11a882b30cf457d8ccd72d0ba76a04eec1e6197add294` |
| 规模 / 轮数 | `1,000 / 10,000 / 100,000` 文件或操作，3 轮 |
| Payload | 4,096 B data、1,024 B append |
| 当前拓扑 | 1 Gateway、1 独立 Auth、3 Meta Raft voter（权重 `[120,100,80]`）、3 个 RF3 Local Data；每个阶段 1 个 SDK writer |
| 固定运行参数 | `GOMAXPROCS=2`、`GOGC=200`、raw codec、1 MiB chunk、backend sync |

旧侧是 `f761ef6` 的进程内 Native Afero + bbolt + Local backend；当前侧是分布式产品的单 writer，不能把 `c=1` 冒充旧实现。两侧使用不同路径形状，旧侧没有网络数据路径，当前侧使用 loopback TCP。

## 独立验证结果

独立 verifier 重开并核对了 56 个 artifact，结果：

- `status=incomplete`、`success=false`、`failures=[]`；
- 18 份 raw report、SHA 链、27-stage 有序拓扑、action/count/bytes/抽样读回、资源/loopback 观察和数值重建检查通过；
- `final_and_raw_success=true`、`raw_artifact_hash_chain_exact=true`、`action_operation_success_failure_error_bytes_verified_exact=true`；
- 72 个自有进程与 72 个端口检查后无存活进程、监听端口、mount 或 run-root 引用；`mounts_clean=true`；
- `alternating_pair_order=false`、`proof_qualified=false`；
- `pair_order_from_raw.status=degraded`，三个无法证明先后的配对为：
  - r2 n=10,000；
  - r3 n=1,000；
  - r3 n=100,000。
- `provenance.git_objects.coordinator.sha256.status=unproven`、`coordinator.argv.status=unproven`：生产者报告没有发布 coordinator SHA/argv，verifier 不根据自身调用参数补造；
- current client ELF 位于已删除的 per-round work 目录中，状态为 `not_rehashable`；记录的 SHA 保留，但本次无法从 ELF 重新取得。

时间不可判定不是“确定重叠”，也不是“顺序正确”。该 producer 将 current 时间写为整秒，legacy helper 写为纳秒；当一个整秒区间的上下界既不早于也不晚于另一侧记录时，verifier 只能降级。三处边界使整份正式矩阵无法升级为 PASS。后续 producer 已改为纳秒输出，但这不能追溯修复本次旧 raw 的时间精度。

## 观测值（仅诊断，不构成资格或结论）

以下是从 verifier 重建的 100,000 规模中位数。它们说明本次 workload 实际跑完并可供下一步优化定位，但受上述顺序证明失败影响，**不得引用为正式旧/当前性能结果，也不得据此计算合法 speedup**。

| Action | Current ops/s | Current p50/p95/p99 µs | Legacy ops/s | Legacy p50/p95/p99 µs |
| --- | ---: | ---: | ---: | ---: |
| append | 54.387 | 18,076 / 19,957 / 33,396 | 1,858.680 | 463.113 / 864.753 / 1,777.784 |
| create | 465.215 | 2,130 / 2,447 / 3,358 | 13,169.062 | 65.669 / 137.360 / 238.524 |
| delete | 494.718 | 2,007 / 2,352 / 3,165 | 442,174.462 | 1.527 / 2.278 / 3.865 |
| list | 75,481.975 | 3,358 / 3,708 / 4,990 | 2,637,439.546 | 91.028 / 123.295 / 169.307 |
| open | 724.778 | 1,351 / 1,462 / 1,891 | 497,372.233 | 1.595 / 2.019 / 2.456 |
| random read | 222.716 | 4,431 / 4,702 / 5,964 | 65,490.810 | 12.718 / 14.124 / 17.593 |
| random write | 63.054 | 15,428 / 17,721 / 29,073 | 1,913.573 | 445.481 / 841.347 / 1,722.880 |
| rename | 450.144 | 2,130 / 2,810 / 4,014 | 273,641.717 | 2.435 / 3.488 / 5.643 |
| stat | 1,293.818 | 761 / 824 / 1,065 | 827,879.320 | 0.859 / 1.093 / 1.387 |
| sync | 483.040 | 2,047 / 2,216 / 2,810 | 344,229.358 | 2.245 / 5.542 / 6.802 |
| write | 52.847 | 18,437 / 22,034 / 36,149 | 2,360.716 | 404.793 / 582.429 / 704.322 |

完整 1k/10k/100k 数值、资源、存储 checkpoint 和逐阶段数据在独立 verification JSON 中重建。current 的 CPU/RSS 是自有 Gateway/Meta/Data/writer 进程合计，不是逐节点归属；legacy 的整套卷占用与 current 三个 Data root 口径不同，不能计算存储放大比。loopback 网络计数是主机级计数，不是应用 payload 吞吐。

## 原始证据与哈希

- 运行根：`/srv/compactfs-xfs/disk1/cpfs-oldcmp-6av5sy0h`
- 最终报告：`/srv/compactfs-xfs/disk1/cpfs-oldcmp-formal-IuDBLg5W/reports/compare-formal-3x3.json`
  - bytes `512093`
  - SHA-256 `edd2ee91cf1581628cfde9752b3c879d85b6b134c7526a08edc33f9b9f2645bf`
- 独立 verification：`/srv/compactfs-xfs/disk1/cpfs-oldcmp-formal-IuDBLg5W/reports/verification-formal-3x3.json`（以及独立重跑的同字节副本 `verification-formal-3x3.fresh-20261123.json`）
  - bytes `96948`
  - SHA-256 `bc5d2d1725990623178ee534561635baca38df1dc94dad05dcdfb0e58846dc87`

原始报告、两份 verification、18 份 raw report、summary、manifest 和二进制均保留；不得删除或覆盖。本次文档提交只引用外部证据，不复制大体积 raw 数据。

## 复现验证

```bash
PYTHONDONTWRITEBYTECODE=1 python3 -B \
  scripts/verify-old-singlewriter-formal.py \
  --report /srv/compactfs-xfs/disk1/cpfs-oldcmp-formal-IuDBLg5W/reports/compare-formal-3x3.json \
  --run-root /srv/compactfs-xfs/disk1/cpfs-oldcmp-6av5sy0h \
  --json-output /srv/compactfs-xfs/disk1/cpfs-oldcmp-formal-IuDBLg5W/reports/verification-formal-3x3.repro.json
```

该命令必须启用 runtime probe；`--skip-runtime-probe` 只用于静态测试。输出应复现 `status=incomplete`、`success=false`、`failures=[]` 和相同 SHA 链。命令写入新文件时会拒绝覆盖已有 artifact。

## 环境

实际报告记录：Linux `6.12.0-211.73.1.el10_2.x86_64`、`x86_64`、Intel Xeon Gold 6336Y、96 logical CPUs、472,208,465,920 B memory、XFS `/srv/compactfs-xfs/disk1`、Go `1.26.0`、Git `2.52.0`、Python `3.14.8`、`GOMAXPROCS=2`、`GOGC=200`。系统页缓存未丢弃，两 variant 在同宿主机按声明顺序交替运行；run 期间还存在已记录的轻量测试重叠，不能称为主机完全空闲。

## 仍未证明

- 旧/当前正式三轮性能对比没有通过独立顺序证明，不能给出性能胜出、回归或 speedup；
- 1M mutation/open 仍由独立 cap1m 的 metadata 基数证据覆盖，不由此 100k comparison 推断；
- RAID/EC、跨物理主机吞吐、物理掉电、torn write、控制器缓存重排不在此工具范围；
- Raft commit latency、fencing latency、跨节点缓存失效延迟没有采集；
- 后续必须从新 clean HEAD 用纳秒 producer 重跑，并在 producer 中发布 coordinator SHA/argv；如果要独立重哈希 current client，需保留 client ELF 或采用可重建的构建产物绑定。
