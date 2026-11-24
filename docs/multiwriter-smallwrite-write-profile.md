# 小写写路径 profile 与一次轮次消除（2026-11-24）

## 结论

在单宿主 loopback、1 Gateway + 1 Auth + 3 个 weighted Meta voter + 3 个 RF3 Local Data 的真实多进程集群上，2,000 次 256 B `CreateData + WriteAt + File.Sync(true) + Close` 的最终静默 A/B 为：

| 并发 | before `184b2a1` | after `ea4d14f` | 变化 |
|---:|---:|---:|---:|
| c=1 | 50.314 ops/s，P50/P95/P99 19,957/21,602/22,924 µs | 55.231 ops/s，18,076/19,957/20,763 µs | **+9.77%**；P50 -9.42% |
| c=8 | 57.233 ops/s，136,240/183,361/206,494 µs | 63.421 ops/s，123,397/166,075/190,768 µs | **+10.81%**；P50 -9.43% |

两档均为 2,000/2,000 成功、0 failure、0 error；c=1 阶段另有 4,000 个新 backend 对象路径及逐对象 SHA-256 在三个 Data 根一致。

后续源码优化将已由 Raft quorum 持久提交的 command 在 Authority FSM 中用
`storeCommittedEntry` 一次写入 journal/decision/`Committed`，native Apply 成功后再写
`Applied`/domain watermark；旧 profile 的三次 Authority writable transaction 因而降为两次。
事务计数与 Apply 失败重开重放回归见[提交事务记录](authority-apply-transaction-20261124.md)。
该优化尚未取得新的正式 old/current 资格样本，以下历史 profile 数值保持原始绑定。

这不是“小写瓶颈已解决”。Profile 支持的安全优化是：`CreateFile` 原先把初始 logical size 放在 dentry 创建后的第二个 metadata transaction，实际可见结果与一次 create 相同；`d3f004a` 改为 `Namespace.CreateSized`，把 inode、dentry 和 size 在同一持久事务发布，随后 `afe280c`/`ea4d14f` 把 quota reservation 前移并用 `quotaSync` 封住 create admission/publication 与全局 reconcile。RF3 receipts、mapping commit、metadata sync 与 backend sync 均未跳过。

## 环境与配置

| 项 | 实测值 |
|---|---|
| Host | `pve30.ihep.ac.cn` |
| Kernel | Linux 6.12.0-211.73.1.el10_2.x86_64 |
| CPU | 2× Intel Xeon Gold 6336Y，96 logical CPUs（48 cores/2 sockets） |
| RAM | 439 GiB total |
| Evidence disk | `/srv/compactfs-xfs/disk4`，`/dev/nvme0n1`，XFS，3.5 T（运行后 673 G used） |
| Go | go1.26.0 linux/amd64 |
| Git | 2.52.0 |
| Cluster | 1 Gateway、1 Auth、3 Meta（weighted voters 120/100/80）、3 Data（RF3 Local 独立目录） |
| Storage | bbolt metadata、raw codec、1 MiB chunk、backend sync、关闭 writeback/read cache |
| Client | 每个并发槽一个独立 Go SDK 进程，经 Gateway proxy |

以上是实际检测值；不是推荐容量或跨机部署参数。所有测试目录均在 `/srv/compactfs-xfs/disk4`，未使用 `/data1`。

## 工作负载和命令

自定义 harness（仓库外，只复用 `scripts/benchmark-multiwriter.py` 的进程/集群/报告生命周期）把 smoke 收窄为两个 stage：c=1 和 c=8 各 2,000 个新文件，每次写 256 B，执行 `File.Sync(true)` 后关闭。c=1 后做 RF3 路径集合差分和逐对象 SHA-256；每阶段抽样 Lookup/OpenData/full readback。

最终静默命令为：

```bash
SMALLWRITE_COUNT=2000 /opt/miniconda3/bin/python3 -B \
  /srv/compactfs-xfs/disk4/cpfs-write-profiling-harness/run-smallwrite.py \
  --source-root /srv/compactfs-xfs/disk4/cpfs-smallwrite-finalquiet-source-ea4d14f \
  --binary /srv/compactfs-xfs/disk4/cpfs-smallwrite-after-final-ea4d14f/compactfs-after-ea4d14f \
  --work-root /srv/compactfs-xfs/disk4 --profile smoke \
  --report /srv/compactfs-xfs/disk4/cpfs-smallwrite-finalquiet2-ea4d14f/report.json \
  --summary-report /srv/compactfs-xfs/disk4/cpfs-smallwrite-finalquiet2-ea4d14f/summary.json \
  --stage-timeout 1800 --max-total-hours 2 --min-free-gib 100
```

before 的同一 harness 命令仅替换 `--source-root` 为绑定 `184b2a1` 的 clean detached worktree、`--binary` 为 `cpfs-smallwrite-before-quiet-184b2a1/compactfs-before-184b2a1`、输出为 `cpfs-smallwrite-before-quiet-184b2a1/`。after 中间提交 `d3f004a` 另有同参数静默运行；最终修复后的 `ea4d14f` 是指标主表，`d3f004a` 只作优化本体复现。

Profile harness 命令从 manifest 原样保存，代表性命令为：

```bash
/opt/miniconda3/bin/python3 -B \
  /srv/compactfs-xfs/disk4/cpfs-write-profiling-harness/run-smallwrite.py \
  --profile smoke --pprof --work-root /srv/compactfs-xfs/disk4 \
  --min-free-gib 100.0 --max-total-hours 2.0 --stage-timeout 1800 \
  --network-interface lo \
  --report <evidence-dir>/benchmark-report.json \
  --summary-report <evidence-dir>/benchmark-summary.json \
  --source-root <bound-clean-source> --binary <bound-binary>
```

CPU profile 由 `184b2a1` 的 first-small-write-stage 触发，固定 60 秒；Meta/Data 的 heap、allocs、mutex、block、goroutine 从 readiness 采集。两份 run 均 36/36 capture 完成。harness SHA-256 为 `5cf1d3483a4815a5c583c866ab50d9f1b38047b9cee9c12b4a314455d60000ef`（5,945 bytes）。

## CPU profile 归因

Leader Meta CPU profile，before 使用 `meta-2`（leader），after 使用 `meta-1`（leader）；两者都覆盖 c=1 与 c=8 的 60 秒窗口，但采样总量和阶段分布不同，不能把百分比差直接当作 A/B。以下是对原始 profile 执行 `go tool pprof -top -cum` 后裁剪的累计行，百分比均以该 profile 的全部样本为分母：

```text
before: 56.93s samples
7.43s 13.05%  encoding/json.Unmarshal
7.21s 12.66%  go.etcd.io/bbolt.(*DB).Update
7.06s 12.40%  internal/runtime/syscall/linux.Syscall6
5.60s  9.84%  authority.(*Authority).applyWeighted
5.59s  9.82%  raft.(*Node).entryLocked
4.50s  7.90%  authority.(*Authority).Transact
4.49s  7.89%  authority.(*Authority).weightedTransact
3.76s  6.60%  files.(*Server).directHandle
3.13s  5.50%  authority.(*Authority).storeEntry
1.56s  2.74%  files.(*Server).handleCreateData

after: 57.41s samples
7.68s 13.38%  encoding/json.Unmarshal
7.09s 12.35%  go.etcd.io/bbolt.(*DB).Update
7.01s 12.21%  internal/runtime/syscall/linux.Syscall6
5.97s 10.40%  authority.(*Authority).applyWeighted
5.10s  8.88%  raft.(*Node).entryLocked
4.06s  7.07%  files.(*Server).directHandle
3.40s  5.92%  authority.(*Authority).storeEntry
0.88s  1.53%  files.(*Server).handleCreateData
```

`applyWeighted` 的 line profile 直接显示每一条 Authority entry 的多个独立持久提交：

```text
before  2.74s  storeEntry(e)          // undecided
        1.34s  storeEntry(e)          // decided
        1.55s  applyEntry(e)          // domain apply + applied watermark

after   2.06s  storeEntry(e)
        1.34s  storeEntry(e)
        1.80s  applyEntry(e)
```

`storeEntry` 在 `authority.go:360` 调 `a.db.Update`；`applyEntryTx` 在 `authority.go:411` 调 `saveStateTx`；`directHandle` 的 `Store.Publish` 与 `commitDirect` 分别约 1.0 s 和 1.2 s（after leader），而 `handleCreateData` 的 `FileSystem.CreateData` 从 before 1.51 s 降到 after 0.87 s。这里不是 `s.mu` 主导：Meta 的 mutex/block profile 都是 0 samples；运行时也未开启 block/mutex 采样率，故不能把 0 samples 解释成“不存在等待”。

Data CPU 60 秒只有 2.65 s（before）/2.83 s（after），但 `PutImmutable -> Local.put -> File.Sync` 是显眼栈，`Syscall6` 约占 Data CPU 的 42–47%。这说明小写主要是同步持久提交和 RPC/等待，而不是 Data 编解码 CPU。

## fsync / round-trip 观测

另一次 200-op/档的 leader `strace -f -yy -ttt -T -e trace=fsync,fdatasync` 保留在 `cpfs-smallwrite-strace-short-before-184b2a1/`。按 benchmark stage 的 Unix 时间窗统计 leader 进程：

| Stage | 200 ops wall | `fsync`+`fdatasync` | authority.db | weighted-raft.db | namespace.db | placement.db |
|---|---:|---:|---:|---:|---:|---:|
| c=1 | 6.872 s | 15,491（77.46/op） | 7,758 | 5,174 | 1,773 | 786 |
| c=8 | 6.072 s | 14,721（73.61/op，非单 op 关键路径） | 7,405 | 4,937 | 1,769 | 610 |

这些是时间窗内的 leader 调用总数，包含后台与批处理，不代表每一次都属于某个客户端的严格因果链；但它与 profile 的 bbolt `Update` + Raft/Authority 持久提交栈一致，排除了“单次写只多一个微不足道的 RPC”这种解释。单个 256 B 逻辑写会触发多个 domain/Raft 提交，因此优化一个冗余 metadata transaction 能测到 9–11% 的端到端收益。

## 实施的优化

提交 `d3f004a perf(write): commit CreateFile size in the create transaction`：

- 新增 `meta.Namespace.CreateSized`，把普通文件初始 non-zero size 与 inode/dentry/父目录属性写入同一 `applyCreate`。
- `core.CreateFile` 删除 create 成功后单独的 size `Namespace.Modify`，不再为同一可见结果多走一轮共识元数据事务。
- 未写范围保持无 chunk 的空洞；读取、稀疏语义和现有卷格式不变。

随后两个独立安全修复：

- `afe280c fix(core): reserve create quota before publication`：`Namespace.CreateSizedAdmitted` 在 RAM/名字发布前调用 `quota.BeginCreate`；事务失败 `AbortCreate`，成功才 `CommitCreate`，避免“全尺寸 dentry 已可见但配额拒绝”或回滚失败留下孤儿名字。
- `ea4d14f fix(core): serialize quota reconciliation with create`：`quotaSync` 读锁覆盖 create admission/publication，所有完整 `Reconcile` 走写锁，防止重建用量越过 pending create；所有 core reconcile 调用点统一走 `reconcileQuota()`。

`CreateFile` 的 API 确认边界没有改变：仍先等待 RF3 durable receipts、placement publish 和 metadata commit/sync，才向 Writer 返回成功。此次删除的是一个**结果等价且原先额外串行**的 metadata transaction，不是 fsync、receipt 或 fence 检查。

## 精确 A/B 表

主表为最终 `ea4d14f` vs `184b2a1`，同 harness、同 flags、同 profile smoke 拓扑，每档重新生成数据目录：

| Stage | ops | wall s | ops/s | P50 µs | P95 µs | P99 µs | MiB/s | failures/errors |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 256 B c=1 before | 2,000 | 39.768 | 50.314 | 19,957 | 21,602 | 22,924 | 0.012284 | 0/0 |
| 256 B c=1 after | 2,000 | 36.263 | **55.231** | 18,076 | 19,957 | 20,763 | **0.013484** | 0/0 |
| 256 B c=8 before | 2,000 | 34.963 | 57.233 | 136,240 | 183,361 | 206,494 | 0.013973 | 0/0 |
| 256 B c=8 after | 2,000 | 31.558 | **63.421** | 123,397 | 166,075 | 190,768 | **0.015484** | 0/0 |

资源观测（同 report 的 `/proc` 采样，不是隔离峰值）：

| Stage | CPU s | write_bytes | `wchar` | 峰值 RSS 合计 | loopback rx+tx MiB/s |
|---|---:|---:|---:|---:|---:|
| c=1 before | 108.42 | 7,320,584,192 | 5,044,887,562 | 288,026,624 | 24.70 |
| c=1 after | 96.49 | 6,784,122,880 | 4,300,718,056 | 288,227,328 | 25.28 |
| c=8 before | 112.32 | 6,441,279,488 | 5,113,251,943 | 487,665,664 | 29.10 |
| c=8 after | 101.93 | 6,522,949,632 | 4,376,794,166 | 531,533,824 | 30.13 |

c=1 的 host `write_bytes` 降 7.3%，`wchar` 降 14.8%；c=8 的 `wchar` 降 14.4%，但 `write_bytes` 因 RF3/文件系统分配与 checkpoint 时点变化而 +1.3%，不能据此宣称所有物理写入下降。IOPS/延迟表才是本报告的端到端主证据。

中间优化提交 `d3f004a` 的静默复测为 c=1 54.472 ops/s、c=8 62.678 ops/s；最终安全修复后的 `ea4d14f` 更好，说明 quota reservation/门禁没有把收益吃掉。profiled run 为 55.124/62.476 ops/s，和静默值接近，但 pprof 运行只作诊断，不作为资格。

## 正确性和持久化验证

- before/after 报告均 `success=true`，两档 2,000/2,000 成功、0 failure、0 error。
- 最终 c=1 阶段 RF3 checkpoint：4,000 个新 backend 路径在三个 Data 根存在且逐对象 SHA-256 一致；这是内容相关抽查，不是每个 API success 的 receipt transcript。
- 最终 smoke 报告保留 24,000 个 RF3 对象、raw codec、`payload_compression_ratio=1.0`；去重未在本工作负载单独声称。
- 最终真实 smoke 还覆盖 disjoint 32 MiB 双 Writer 读回、CAS 单 winner、rename/delete/chunkwrite/sync/snapshot；cleanup `still_running_owned=[]`。
- `CGO_ENABLED=0 GOWORK=off go test ./...` 在 `ea4d14f` 全仓通过（日志保留）；`CGO_ENABLED=1 GOWORK=off go test -race ./fs/core ./fs/quota ./fs/meta` 通过；`go vet ./...` 与 `CGO_ENABLED=0` Pure-Go build 通过。最终二进制与重建副本 SHA-256 均为 `e10405015f4b797b830120c3ceb5f6230d2bf643f618399303e98b122bac0a59`。

## 原始证据

全部保留在 `/srv/compactfs-xfs/disk4`，每个目录有排序后的 `SHA256SUMS`：

| 内容 | 路径 | `SHA256SUMS` SHA-256 |
|---|---|---|
| before profiles | `cpfs-smallwrite-pprof60-before-184b2a1/` | `15a2a0f27acb33ed1c758e9dac3b61d1f47b56487b10d50df20b3b5840cc66fc` |
| after profiles | `cpfs-smallwrite-pprof60-after-d3f004a/` | `ab6325d0173d5857e560552443579a1f92ea4f1075cbf1c8011c6abb056d6768` |
| before quiet A/B | `cpfs-smallwrite-before-quiet-184b2a1/` | `8559725a565e9dd15bcb8143d5292828061ee76596c7ecfcb5f3b6bf309b43dd` |
| after `d3f004a` quiet | `cpfs-smallwrite-after-quiet-d3f004a/` | `911eaaef65465f075a333f39f949565a58f2a2e994d8b7964107dd25fb9438c8` |
| leader fsync trace | `cpfs-smallwrite-strace-short-before-184b2a1/` | `f6eee79acc21c30574e7e5dad0f2f04924cd7c8162e330d0adcafcd0056a1723` |
| final smoke + binary | `cpfs-smallwrite-after-final-ea4d14f/` | `6c925a49035b54daf0ac9d0d90340c9c904b1c03addc7f388d744c2dd17e7461` |
| final quiet A/B | `cpfs-smallwrite-finalquiet2-ea4d14f/` | `30f9927a58c9699c73482428eacc36cf0c2a5b59e2559b0af2aa5d215706811e` |

关键 profile SHA-256：

- before leader Meta CPU `57bdff86655adbda57c2f76ba6146908c8253d69340f2f629b1750d7297633ca`
- after leader Meta CPU `8d387a6debe149801b3b5c90a4b7dd91f4fe47a6ef584ebebd69b2a087a8e953`
- before Data-1 CPU `95d3a3f4712aff49a085d5378439e4310bb4b6c9fa870fbc6591d412d07b2b78`
- after Data-1 CPU `15741aed9e714d052949eb2eda7ac4833a6b3d7eb6bbf0a1703d79ac066d342d`

关键报告：

- before quiet report `023edde1a879d256b11fa7919e66fdf374fb9d1c4b47fbca4f482fd8bdc891a4`
- after `d3f004a` quiet report `1a477e77c2dfc80f8dd0b02b3739842d2884f7b553c02771ef7bfbe6d36fd595`
- final smoke report `201e8e7516c40f03b8acb78db0615e382018419a51ffce95caddaebda2d48be1`
- final quiet report `1663d18115a7129b492fb3a56891eefebe6f840d38aff2c3032074b67469fe77`

profile 源码行号可用 `go tool pprof -source_path=/srv/compactfs-xfs/disk4/cpfs-smallwrite-pprof-source-d3f004a` 展示；实际是指向工作树的 `github.com/lfhy/compactfs` 子项用于解析路径，只辅助行号展示，不替代 profile 自身的源码 mapping。

## 未解决边界

- 仍是单个 weighted Raft group；特别复杂的分区化/Multi-Raft 没有在测量证明是必要之前引入。
- Authority apply 仍串行；每 entry 写入 undecided、decided 和 applied 状态，`storeEntry` 的 bbolt transaction 默认同步，Raft log 也独立持久化。安全 group commit/comparator batching 尚未实现。
- RF3 `Publish`、`commitDirect` 和跨 Meta/Data RPC 的等待仍未被压缩；Data CPU 很低，不表示 Data 路径没有尾延迟。
- 本次只覆盖 2,000×256 B、单机 loopback、1 KiB/256 B 小写；不是 100k/1M 全矩阵，也不是跨物理机扩展性结论。
- pprof 会扰动时延；profile run 是诊断证据，不是正式性能资格。静默 run 也未做多次重复、置信区间或隔离主机。
- **既有、未修复**：普通 Write 的 `quota.Grow` 与并发陈旧 `Reconcile` 仍有一个可能少计的窗口；`ea4d14f` 只关闭 create path，不把 create 的锁结论外推到全部 quota 操作。
- 尚无法用本报告宣称小写路径已经达到目标吞吐；下一次优化应先做不降低 RF3/metadata durable receipts 的 group commit 设计，再用同一真实 cluster 复测。

## 复现与回滚

代码在隔离 worktree `/root/compactfs-write-profile`，分支 `perf/write-profile`，基线 `b54ebfd`。测试数据只写 `/srv/compactfs-xfs/disk4`；最终二进制和 profile 都在该盘。若需回到优化前行为，可 checkout `184b2a1` 对应二进制/源码；`d3f004a` 只改 create 的可见元数据提交次数，不改卷格式。`afe280c`/`ea4d14f` 增加 create 配额预占与 reconcile 门禁，生产回滚时应同时回退这三个提交，不能只回退性能提交而保留半套配额时序。
