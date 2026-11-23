# 小载荷 100k Multi-Writer evidence 资格（`db20639`，2026-11-24）

## 结论

这次运行是 **100,000 个 256 B 数据文件的小载荷分布式 Multi-Writer evidence**，绑定 clean detached source `db2063902d1e56c510d23dd113d91df3bf03012a`（父提交 `f8914295`）。producer 报告 `success=true`、`error=null`，326 个 stage 全部记录完成，独立进程/端口/挂载检查为零残留。

它不是一次性能资格：仓库内的独立只读 verifier 返回 **`INCOMPLETE` / `success=false` / `failures=[]` / 20 项显式 degraded**。它证明了报告链、stage 计数、worker 算术、payload 与矩阵覆盖在可重算范围内一致，但没有 raw worker 的 producer SHA 链、独立 wall/resource 计时、逐对象 RF3 receipt 映射或快照原始输出。因此不得把 producer 的 `success=true` 或本页数值写成正式吞吐 PASS、current-HEAD 结论或百万对象结果。

## 运行身份与产物

| 项目 | 值 |
|---|---|
| run root | `/srv/compactfs-xfs/disk4/cpfs-evidence-small-100k-rrEGv3Xb` |
| source HEAD | `db2063902d1e56c510d23dd113d91df3bf03012a` |
| source parent | `f8914295e4e16ea8e9625cb9ec2b9085251b6876` |
| source clean | 运行记录 `git_status_clean=true`；保留 worktree 直接复核 `status --porcelain` 为 0 行 |
| product | `CGO_ENABLED=0`、`-trimpath`、runner 构建；`vcs.revision=db2063…` |
| topology | 单共享宿主、loopback TCP、1 Gateway + 独立 Auth + 3 Meta Raft voters + 3 独立 RF3 Data + 独立 writer 进程 |
| codec / sync | `raw`；strict metadata reads、data route proxy、Write 使用 RF3 backend commit + 显式 `File.Sync(true)` |
| 开始 / 结束 | `2026-11-23T15:22:41.636Z` / `2026-11-23T17:49:20.670Z` |
| producer wall | `8799.034 s`（2h26m39s） |
| stage | 326 条完成记录；196 个预期 measured cell 全部覆盖；325 个 raw stage 目录可检查；1 个 snapshot stage 无原始 worker 输出 |
| 数据 payload | read/write/random/sync 数据集为 256 B/文件；append 64 B/次；lookup/stat/list stage `bytes=0`；chunk write 1 MiB/次；cas-rename 64 KiB/次；correctness disjoint ranges 32 MiB 完整校验 |
| 清理 | `owned_processes=6105`、`writer_processes=6093`、`startup_processes=8`、`still_running_owned=[]` |
| 独立残留 | 0 个仍引用该 run root 的 product 进程、0 个挂载引用；8 个已记录端口均无 LISTEN |
| 保留数据 | work root 约 45 GiB；它是本次 evidence 数据所有者，未归档/删除 |

产物 SHA-256：

| 产物 | SHA-256 |
|---|---|
| `evidence/report.json` | `bf7c4604a42349a28b1627b10d4b9adcc26c8ff54a77fb41074ef283563e5cab` |
| `evidence/summary.json` | `bbaa90849a6480fee8427dc1bce87ef593397a6bb517b05febb9d25fa70797e6` |
| `evidence/summary.json.artifacts.json` | `d3c22072c3f404c176aa70d960d3f56787b77e0446b0ce8e1c176aeffe4d964c` |
| `run.log` | `532641b808e089f3bb21e958561162033d635f4ac8d63e084064e3ff7dccaa6c` |
| `bin/compactfs` | `0ec6407c7e53f1d8c927ba881012eab3762341fd9a0c2636ae9ffaa20db9e658` |
| retained client binary | `06363ce7c2a23dff0d0eb5b442b239e20899ab23d6da2e3f444f550881afce8d` |
| retained harness | `daa4750916d977d5fffeebb41dfe237eebd8f43ac9bd44f3292855b1319e1776` |
| retained client source | `3fc6f11524f2591aec35f53b152d36d6bff647e1465446336e017e6fd17297b7` |

`summary.json` 的 `report_artifact` 与 manifest 的 report/summary 两级 size/SHA 均匹配；运行日志末尾记录的 report/summary SHA 也一致。

## 矩阵覆盖与对象上限

- `regular_files_high_water=100000`、`directories_high_water=256`、`namespace_entries_high_water=100032`、`max_measured_operations_per_stage=100000`；四个具名域均不超过 1,000,000。
- `cumulative_measured_operations_all_stages=1956771`、`cumulative_setup_only_operations_all_stages=811154` 是诊断累计值，不是全局上限域；per-stage 记录仍各自受限。
- RF3 物理对象峰值 `1807404`，由三个独立 Data 后端的复制副本组成；producer 明确把它作为存储放大观察，不与 client-visible namespace 对象或 operation 上限混算。
- 100k 只测 lookup/stat/open/list 的 c=1 与 c=32；100k 的 create/rename/delete 与 random read 仅 c=32；100k/1M mutable data 矩阵未运行。
- 100k seed 是 setup-only，不能当作带持久化的 Create 吞吐。
- 1M metadata、1M mutation/open、百万数据 payload、RAID/EC、崩溃恢复与跨物理主机吞吐不由本运行覆盖。

## 独立只读验证

对保留的 report、summary、manifest、run.log、work、source-root、product binary 与 client 执行：

```sh
PYTHONDONTWRITEBYTECODE=1 python3 -B scripts/verify-multiwriter-evidence.py \
  --report  /srv/compactfs-xfs/disk4/cpfs-evidence-small-100k-rrEGv3Xb/evidence/report.json \
  --summary /srv/compactfs-xfs/disk4/cpfs-evidence-small-100k-rrEGv3Xb/evidence/summary.json \
  --manifest /srv/compactfs-xfs/disk4/cpfs-evidence-small-100k-rrEGv3Xb/evidence/summary.json.artifacts.json \
  --log     /srv/compactfs-xfs/disk4/cpfs-evidence-small-100k-rrEGv3Xb/run.log \
  --work    /srv/compactfs-xfs/disk4/cpfs-evidence-small-100k-rrEGv3Xb/work/cpfs-multiwriter-benchmark-mazns1gr \
  --source-root /srv/compactfs-xfs/disk4/cpfs-evidence-small-100k-rrEGv3Xb/source \
  --binary  /srv/compactfs-xfs/disk4/cpfs-evidence-small-100k-rrEGv3Xb/bin/compactfs \
  --client  /srv/compactfs-xfs/disk4/cpfs-evidence-small-100k-rrEGv3Xb/work/cpfs-multiwriter-benchmark-mazns1gr/compactfs-multiwriter-client
```

结果摘要：

- `status=INCOMPLETE`、`success=false`、`failures=[]`、`degraded=20`。
- `raw_stages_checked=325`、`worker_json_read=6093`、`measured_operations_reported=1956771`、`setup_operations_reported=811154`、`snapshot_stages_unverifiable=1`。
- 校验通过：artifact 两级 size/SHA、report/summary 投影一致性、stage 唯一性与顺序、measured/setup 计数、逐 worker operations/bytes/wall/percentile 重建、payload 观测、固定矩阵覆盖与 `not_run`/`unsupported` 边界。
- 明确 degraded：raw worker/log 没有 producer SHA 链；wall/resource 指标不是独立计时；RF3 只有一个内容相关性 spot-check，没有逐对象 receipt；worker exit code 未与 JSON 独立绑定；producer 未提供完整快照原始输出；source Git 身份由直接 `git` 复核但 verifier 不自行证明运行期 linkage。
- 完整 verifier JSON 保存在 `/tmp/verify-100k-rrEGv3Xb-full.json`，SHA-256 `4f44cbec39690bef731233ad260ef7129e00047a6a41eb198904c7edc94eabe5`；它是运行后本机临时证据，不是 producer artifact。

## 关键观测（单次观测，不是因果扩展性）

| stage | ops | c | wall | p50 / p95 / p99 |
|---|---:|---:|---:|---|
| `lookup-n100000-c32` | 100000 | 32 | 24.049 s | 7,563 / 8,688 / 14,829 µs |
| `stat-n100000-c32` | 100000 | 32 | 48.482 s | 15,428 / 17,374 / 22,924 µs |
| `open-n100000-c32` | 100000 | 32 | 91.853 s | 28,503 / 47,698 / 57,003 µs |
| `create-n100000-c32` | 100000 | 32 | 212.643 s | 52,662 / 172,785 / 256,749 µs |
| `rename-n100000-c32` | 100000 | 32 | 223.476 s | 53,715 / 187,028 / 277,913 µs |
| `delete-n100000-c32` | 100000 | 32 | 199.487 s | 48,652 / 162,819 / 241,940 µs |
| `seed-readdata100000` | 100000 | 32 | 1556.128 s | 483,854 / 718,981 / 842,400 µs |
| `randomread-n100000-c32` | 100000 | 32 | 344.534 s | 107,424 / 176,241 / 210,624 µs |
| `write-n10000-c32` | 10000 | 32 | 160.881 s | 493,531 / 733,360 / 859,248 µs |
| `randomwrite-n10000-c32` | 10000 | 32 | 128.898 s | 396,929 / 566,912 / 651,203 µs |
| `append-n10000-c32` | 10000 | 32 | 147.673 s | 465,065 / 651,203 / 748,028 µs |
| `chunkwrite-n100000-c32` | 128 | 32 | 2.418 s | 438,241 / 625,916 / 677,512 µs |
| `sync-n10000-c32` | 256 | 32 | 4.449 s | 16,699 / 20,356 / 32,099 µs |

这些数字由 report/worker 重建，但 wall 与资源侧不是独立计时；并发 cell 按升序各执行一次并复用热数据，不能据此计算 speedup 或声称纯并发扩展性。100k seed 的 p50 约 484 ms/文件，与 100k 无 payload create 的 p50 约 53 ms/文件不同，二者确认边界和 payload 不同，不能直接互换。

RF3 最终 checkpoint：`objects=1807404`、`apparent_bytes=4148716614`、`allocated_bytes=11113488384`、backend/logical ratio `3.253776`、allocated/logical ratio `8.716141`、codec `raw`、payload compression ratio `1.0`。RF3 验证状态是 `spot_check_content_correlation_only`、`dataset_coverage_complete=false`、`verified_checkpoint_count=1`，只覆盖显式 seed checkpoint，不证明之后 random write/append/write/chunk/sync 的每个对象。

## 未证明边界

- 不是 1,000,000 文件/对象或 1M 数据操作；1M 只由独立的 metadata cap1m 报告家族覆盖，不能与本次 100k 数据矩阵互换。
- 不是 current HEAD 结果；本页只绑定 `db20639`。当前主树已有后续提交和未提交工作，须另行复跑。
- 不是 RAID/EC 布局证据；RF3 只是三个独立 Local Data 目录。
- 不是物理掉电、torn write、控制器缓存重排、跨物理主机网络分区或自动恢复证据。
- 不是正式吞吐/IOPS 资格，也不是旧单 Writer 同提交对照；旧/current 3×3 仍为 verifier `INCOMPLETE`。
- work root 约 45 GiB，是数据所有者；任何归档/清理必须单独批准并保留可恢复副本。

## 复现

完整命令、环境、端口、二进制/harness/source SHA 与原始 artifact 均保留在上述 run root。重跑必须使用新的隔离根，不覆盖本 run；运行期间共享宿主和其他开发测试可能影响 wall/resource，不能称为隔离峰值。
