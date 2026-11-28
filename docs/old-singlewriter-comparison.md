2026-11-28 8cd3639已完成声明3×(1k/10k)、12rawround+6current summary与18顶层检查；10k写仍慢20.5397倍，不因证据PASS宣称性能目标达成。下文规范性拓扑权重纠正为实际1/1/1及priority100/80/60；历史raw和独立verifier输出均保留。 见[正式对比记录](old-singlewriter-qualification-8cd3639.md)。

# 旧单 Writer 与当前分布式 c=1 的同机对比

状态：**正式 3×3 已实际完成，但独立 verifier 结论为 `INCOMPLETE`，没有性能资格**。2026-11-23 从 clean detached `a896b9c` 完成了旧/当前 n=1000 单轮 smoke；随后从绑定产品源码 `8f8c9b6` 的 clean source 完成 `--rounds 3 --scales 1000,10000,100000`，使用 legacy `f761ef6...`、4 KiB payload 和 1 KiB append。生产者最终报告自述 `status=pass`、`success=true`，但独立 verifier 重开 18 份 raw 后发现 r2 n=10,000、r3 n=1,000、r3 n=100,000 三处整秒时间边界无法证明 legacy/current 先后，且生产者没有发布 coordinator SHA/argv；因此不能把报告自述 PASS 当作正式性能资格。完整边界见[非合格资格记录](old-singlewriter-formal-3x3-incomplete-20261123.md)与[精简 JSON](old-singlewriter-formal-3x3-incomplete-20261123.json)。

已完成的非正式负载验证：

- `a896b9c` 的 n=1000 smoke 为 `status=pass`、`errors=[]`、10 项 correctness 全通过，315.374 s；旧/当前身份固定，append 后三组 `verify_samples` 各 `16/16`，current random-read `1000/1000`、random-write/append/write 各 `16/1000` 抽样。详见[smoke 记录](old-singlewriter-smoke-a896.md)与[精简 JSON](old-singlewriter-smoke-a896-summary.json)。
- 2026-11-23 正式 3×3 的 current source 是 clean detached `8f8c9b6`；`8f8c9b6..b9e40d1` 仅改 `.agents/note/ISSUES.md` 和 `.agents/note/NEXT.md`，产品源码无差异。这个源码身份不能冒充最终 HEAD 二进制的 Go VCS stamp。

已完成的非负载验证：

- 旧分支曾生成 `7725939` 的默认 dry-run，报告位于 `/srv/compactfs-xfs/disk1/cpfs-oldcmp-dryrun.T3bJHzDl/compare.json`，SHA-256 为 `371bf97fe664ea7733cb5f6966b4ee944c21f637dad6fe10257332b71238f1dc`，状态为 `planned_dry_run`。该报告发生在 cherry-pick 和 provenance 修复之前，只能作为历史分支 provenance，**不是**当前目标树的 dry-run，也不能作为性能结果。
- 该历史 dry-run 曾绑定旧提交 `f761ef6...` 和当时的 clean detached 当前提交 `7725939...`，确认首个分布式后代为 `0213c49...`、旧树不含 `fs/cluster`，没有构建或启动任何 workload。
- 三个纯 Go helper/binary 均静态链接：旧 `benchmark-singlewriter` 直接针对旧模块编译，当前 `benchmark-singlewriter` 和 `benchmark-multiwriter-client` 针对当前模块编译；目标 Go 单测、`go vet` 与 Python 单测通过。它们不构成性能证据。
- `6c4e105` 的 clean detached dry-run 已通过：原始报告 SHA-256 为 `2fbec02e16b361ade3b0e6fd10c96ff56379c1ed595a0719ce04cfc103ed9084`，`status=planned_dry_run`、无 rounds/stages/errors，未构建 workload helper 或启动集群。详见[dry-run 记录](old-singlewriter-dryrun-6c4e105.md)。

## 基线与真实性

旧侧只使用提交 `f761ef6e81df0251e7d88975bea052b35d62916c`，不是用当前分布式产品的 `c=1` 冒充：

- `fs/cluster` 在该提交中不存在。
- `f761ef6` 的直接后代为 `0213c4937e59f96449be7f6cc24e30b852e2617c`；该提交新增 `fs/cluster`、分布式 server 命令和 RF3 拓扑。
- 旧提交的 Native/Afero 路径由进程内 core、bbolt 元数据和 `Local` backend 组成；旧文档明确写“同库单 writer”，CLI 维护操作还要求先停止导出并释放卷所有权锁。
- 旧侧没有 Raft、Lease、Fencing、RF3、Gateway 或独立 Meta/Data 进程。
- 旧提交不包含可复用的独立“单 Writer 性能 CLI”；旧 CLI 的 FUSE 路径会额外引入内核协议成本。因此旧侧使用该提交公共 Go 包直接组装 Afero、bbolt、raw codec 和 Local backend，记录为 adapter-normalized 对照。

当前侧保持真正分布式产品拓扑：3 个 Meta Raft voter、1 个 Gateway、独立 Auth 和 3 个 RF3 Data 进程；每个计量阶段只有一个独立 SDK writer 进程。当前侧的 `c=1` 必须始终称为“分布式产品单 writer”，不能称为旧实现。

## 二进制与源码身份

legacy helper 和 current client 均由 `go build` 直接编译文件列表，`go version -m` 不包含 Go VCS stamp；current product 使用 `go build -trimpath .`，可能存在 `vcs.revision`/`vcs.modified`，但协调器不把 VCS stamp 当作唯一身份。统一身份依据是可信协调器在 clean detached 源码上取得的 commit/tree、实际执行命令、runner 构建标志以及协调器重新测量的最终 ELF SHA-256。协调器强制 legacy helper 与 `--current-source/scripts/benchmark-singlewriter.go` 为同一文件、SHA 相同且被 Git 跟踪，避免构建来自未受 guard 覆盖的旁路副本。

legacy 二进制额外由协调器在编译时通过 `-ldflags -X` 注入 `buildSourceCommit`、`buildSourceTree`、`buildHarnessSHA` 和 `buildVariant`。helper 把这些值以及 variant、files、payload/append、`verify_every` 和 workload 写入每份 report，协调器逐项核对。legacy ELF 在每轮执行前后都重新计算 SHA-256；current product/client 也由协调器重新哈希，并要求与 runner 报告及所有轮次一致。报告另列 `harness_source_sha256`、`binary_source_commit` 和 `binary_source_tree`，不会把 harness SHA 冒充二进制 SHA。

## 报告与证据校验

- legacy report 必须与 runner 创建的精确 volume root、workload、scale、payload/append、bbolt/raw/1 MiB、backend sync、零读缓存、单 worker、队列、warmup、GOMAXPROCS 和 `verify_every` 一致。
- current report 必须来自固定 `oldcmp-c1` plan、c=1、完整且有序的十二阶段 operation 集、相同 payload/append；configuration 必须绑定 1 Gateway、独立 Auth、3 Meta bbolt Raft voter、权重 `[120,100,80]`、3 个 RF3 Local Data、raw/1 MiB、backend sync、关闭 writeback/backup/read-ahead 和 Gateway proxy 路径。
- current 集群目录必须是本轮 `rounds/r*/current-n*/work` 下新建、带 `cpfs-multiwriter-benchmark-` 前缀的直接子目录；`environment.work_root`、client 父目录和报告均指向该目录。product 与 client 路径还会重新哈希。
- current 的 report、summary 和 manifest 三条 artifact 路径必须互异、非 symlink；summary 的 report 字节数/SHA-256 和 manifest 的 report/summary 字节数/SHA-256 都会重新计算并核对。只保留失败 partial report，不覆盖已有证据。
- 每个 measured stage 必须显式包含 `failures`、`errors` 和 `successes`；缺失不会被当成零失败。legacy 恰好三个 `verify_samples` 阶段，每阶段 `operations=successes=verified_operations=ceil(scale/verify_every)`。current `random_write`、`append`、`write` 的 verified 数必须等于 `ceil(scale/64)`；`rename`、`delete`、`sync_reopen` 在每次第 1024 个操作（含第 0 个）抽查，verified 数必须等于 `ceil(scale/1024)`；positive random-read 必须逐文件等于 scale。
- SCP 形式 remote 只有在恰好一个 `@` 且余下部分可无歧义识别为 `host:path` 时保留去身份后的 host/path；凭据或路径中再出现 `@` 时写固定 `<redacted-scp-remote>`，绝不回退原始字符串。URL 始终去除 userinfo、query 和 fragment。

## 对比工具

| 工具 | 职责 |
| --- | --- |
| `scripts/benchmark-singlewriter.go` | 从指定源码树编译的单进程 Native Afero 端到端 workoad；同一文件可对旧/当前源码编译，但协调器只将旧提交产物标为 legacy |
| `scripts/benchmark-multiwriter.py --profile oldcmp` | 当前分布式单 writer 阶段、独立 SDK 进程、现有真实集群生命周期与 RPC 确认边界 |
| `scripts/benchmark-multiwriter-client.go` | 新增 `sync_reopen`，在同一个计时操作内执行 Lookup、OpenData、`Sync(true)` 和 Close |
| `scripts/compare-old-singlewriter.py` | 校验两个 detached、干净源码树，配对构建与执行，交替轮次，聚合中位数和比率，拒绝覆盖历史报告 |

协调器默认 dry-run。只有同时提供 `--execute` 和全新的输出路径时才构建并启动真实负载。它拒绝 `/data1`，要求 work root 与报告目录位于同一文件系统，并检查当前侧确实包含 `fs/cluster`/`cmd/server`、旧侧确实不含 `fs/cluster`。

## workload 对照

默认规模为 1,000、10,000、100,000；1,000,000 只作为显式可选规模，受磁盘、时间和 12 小时轮次预算约束。默认 4 KiB 数据、1 KiB append，均可用参数缩小；零字节 metadata 数据集始终存在。

| 动作 | 旧侧 Native Afero | 当前侧分布式 c=1 |
| --- | --- | --- |
| Create | `OpenFile(O_CREATE|O_EXCL)+Close` | Create RPC，RF3 数据不参与 |
| Stat / Open | 本地 Stat；Open+Close | strict Lookup/GetAttr；Lookup+OpenData+Close |
| List | 单目录 256 项分页 ReadDir | 分页 ReadDirectory，延迟按页、吞吐按 entry |
| Random read | 确定性置换后的全量读和字节比较 | 确定性置换后的全量读、逐文件完整字节比较、Close |
| Random write | 全量覆盖 + `File.Sync` + Close；按 `--verify-every` 抽样回读 | 全量覆盖 + `Sync(true)` + Close；按 runner 的 sample interval 抽样回读 |
| Append | `O_APPEND` + Write + Sync；抽样回读 | `AtomicAppender.Append` + RF3 + inode CAS + `Sync(true)`；抽样回读 |
| Sync | 已持久文件 Open + Sync + Close | `sync_reopen`：Lookup + OpenData + `Sync(true)` + Close |
| New write | Create + 全量写 + FS + Close；抽样回读 | CreateData + WriteAt + `Sync(true)` + Close；抽样回读 |
| Rename / Delete | 平面名字 `f... -> r...`，再删除 `r...` | 同一平面数据集上的 SDK RenameEntry / Unlink |

旧侧 create/rename/delete 不额外 `File.Sync`；数据写和 append 明确使用 `WithSyncBackend(true)`。当前侧数据写使用 server `--sync-mode backend`，即 RF3 三副本持久回执之后才提交元数据映射。两者的线性化点不同，报告必须保留该差异。

## 公平性与限制

- 这是同一宿主机、同一文件系统、交替顺序的端到端比较；不是相同代码路径 A/B。两侧使用相同 payload/append 参数和操作数量，但路径形状不同（旧侧 `d/f/r/w` 分目录与 9 位名字；当前旧对比用根目录 `<dataset>-f` 与 10 位名字），因此数据集只是 adapter-normalized，不是字节级完全相同的 namespace。
- 旧侧只有一个进程，当前侧始终保留三个 Meta 和三个 Data 进程；网络为 loopback TCP。不能把结果外推为跨物理机吞吐。
- 当前 `sync_reopen` 是适配器归一化：把路径查找和远端打开放进旧侧 open+Sync+close 的同类边界。它不是产品原有的已建队列 Sync 屏障。
- 当前侧每个阶段创建短生命周期 SDK 进程；旧侧每个 round 创建一个 Native Afero 进程。两者都不是进程内 goroutine 冒充 writer。
- 两侧都固定 `GOMAXPROCS`、`GOGC`，raw codec、1 MiB chunk、零读缓存、关闭 writeback，并可选 `taskset`。系统页缓存不全局丢弃；通过重复轮次和交替顺序控制漂移。
- 旧侧最终磁盘观测是完整 benchmark 卷（bbolt、Local backend、保留的 data/written）的 apparent/allocated 字节；当前侧只在“metadata/mutable 已删除、data/written 尚保留”的对应命名空间状态采集三个 Data object root，并包含 immutable overwrite/append 的保留版本。报告明确 suppression 跨域物理占用比率，不把缺少 Meta/WAL/inventory 的数值冒充同口径。
- 两侧的 positive random-read 每个文件都做完整 payload 字节比较；write、append 和 new-write 在计时写完成后按各自 sample interval 回读抽样，不是逐写全量校验。抽样期望值由 independent operation payload 生成，不把 append 数据误当成 `offset+length` 流的尾部。两侧 `List` 的 entries 必须等于配置 scale，每个非 list action 的 operations/successes 必须等于 scale，数据 action 的 bytes 必须等于 `scale × payload` 或 `scale × append`；任一配置 scale 缺少完整 action 集时协调器失败。
- 任一侧失败、来源变脏、每轮 ELF hash 漂移、构建不是由 runner 完成、构建路径/harness SHA 不一致、report/summary/manifest 链不一致、work root 不是本轮新目录、缺少同动作操作数或 payload 字节不一致时，协调器失败并保留 partial report，不补造 PASS。

## 执行

先确认没有活动 cap1m/其他 benchmark，再准备同一 XFS 上的全新隔离根；以下路径只是模板，不得使用 `/data1`：

```bash
work_root=/srv/compactfs-xfs/disk1
run_root=$(mktemp -d "$work_root/cpfs-oldcmp-XXXXXXXX")
mkdir -p "$run_root/reports"
cd /path/to/isolated/compactfs-checkout
python3 -B scripts/compare-old-singlewriter.py \
  --legacy-source /path/to/isolated/f761ef6-checkout \
  --current-source /path/to/isolated/compactfs-checkout \
  --work-root "$work_root" \
  --output "$run_root/reports/compare.json" \
  --rounds 3 \
  --scales 1000,10000,100000 \
  --payload-bytes 4096 \
  --append-bytes 1024 \
  --gomaxprocs 2 \
  --gogc 200 \
  --min-free-gib 10
```

上述命令在无 `--execute` 时只做 provenance/environment dry-run。真实执行时追加 `--execute`，并在启动前记录 `date`、`df -B1`、`nproc`、`/proc/cpuinfo`、Go/Git 版本及当前 benchmark 进程；确认旧、当前源码均为 detached HEAD 且 clean。

典型产物：

- `run_root/bin/compactfs-legacy-singlewriter`
- `run_root/rounds/r*/legacy-n*/report.json`
- `run_root/rounds/r*/current-n*/report.json`、`summary.json`
- 最终 compare JSON 包含来源 commit/tree、harness/product/client SHA、命令、硬件/文件系统、P50/P95/P99、IOPS、MiB/s、CPU/RSS/GC、usage checkpoint 和 correctness checks。

当前侧每次运行创建的 raw cluster 目录默认在证据提取后删除；`--keep-current-work` 用于保留现场。旧侧卷、报告和当前侧原始报告不得覆盖。

## 独立验证

正式报告生成后，必须用独立 verifier 重开报告引用的全部 raw artifact，而不是只相信顶层 `success`：

```bash
report=/srv/compactfs-xfs/disk1/<formal-run>/reports/compare-formal-3x3.json
run_root=$(jq -r .run_root "$report")
python3 -B scripts/verify-old-singlewriter-formal.py \
  --report "$report" \
  --run-root "$run_root" \
  --json-output "$(dirname "$report")/verification.json"
```

`--run-root` 必须等于 final report 记录的 `run_root`，不能使用只承载报告的外层启动目录；正式资格必须启用 runtime probe。历史 formal 绑定默认仍是 current `8f8c9b6`/其 tree；从新的 clean HEAD 验证时，必须从同一 source checkout 取得 Git object 并显式传入，例如：

```bash
current_commit=$(git -C "$current_source" rev-parse HEAD)
current_tree=$(git -C "$current_source" rev-parse HEAD^{tree})
python3 -B scripts/verify-old-singlewriter-formal.py \
  --report "$report" \
  --run-root "$run_root" \
  --expected-current-commit "$current_commit" \
  --expected-current-tree "$current_tree" \
  --json-output "$(dirname "$report")/verification.json"
```

这两个参数只是 verifier 的操作者提供的 Git object 期望，不从 report 自取；省略时仍拒绝非历史 formal current。`--skip-runtime-probe` 仅供静态/单元测试，输出固定为 `status=incomplete`、`success=false`。probe 扫描运行根时会排除 verifier 自身及启动它的祖先 shell，避免把 `--report`/`--run-root` 参数误报为残留 benchmark。

它默认固定 current commit/tree `8f8c9b640e...`/`884870c40e...` 与 legacy commit/tree `f761ef6e81...`/`12c5a669cb...`；显式 `--expected-current-commit/tree` 时只替换 current 的操作者期望，legacy 绑定、Git object 校验、checkout HEAD、commit/tree 映射、ancestry 和 harness/client source blob 检查均保持不变。raw `environment.git_commit`、`source_root`、`client_source_sha256`、`binary_built_by_runner`、tracked harness 和二进制 SHA 必须与传入绑定一致，另一棵自洽树不能满足身份。current raw `configuration` 的全部字段固定 1 Gateway、独立 Auth、3 Meta voter/实际权重 `[1,1,1]`、选举优先级 `[100,80,60]`/bbolt、3 个 RF3 Local Data、raw/1 MiB/backend sync、关闭 writeback/backup/read-ahead 和 Gateway proxy 路由；27 个 current stage 必须精确匹配有序 key/action/scale 序列，其中 10 个 warmup/setup、12 个 measured、5 个 scale setup/cleanup（共 15 setup），所有 setup 零失败且 operations 全成功。

验证器默认仍按 3 轮 × 1k/10k/100k 检查正式报告，但现在从 final report 的 `configuration.rounds` 与 `configuration.scales` 读取声明矩阵，并动态核对 pair、raw、聚合、storage 和 work slot 数量。它接受 1..10 轮及 1..1,000,000 的非重复 scale；这只改变验证器的矩阵形状，不放宽固定 current/legacy commit、拓扑、阶段顺序、身份链或清理要求。历史正式报告仍按原 3×3 结果与 `INCOMPLETE` 边界解释。

pair 顺序也不仅依赖报告声明：verifier 从每份 raw 的 `started_utc`/`finished_utc` 重建 variant 顺序，并核对每轮 scale 顺序、pair/round 不重叠；时间缺失、非法或无法区分时写入 `proof_degraded_fields`，整体输出 `status=incomplete`/`success=false`，不会把声明值当作 raw proof。current producer 的 report、summary 与 stage-start marker 使用 `time.time_ns()` 生成的 RFC3339 UTC 纳秒（固定9位小数、`Z`）；wrapper 仍接受历史整秒 marker，但正式 current 运行不再以整秒值承担可排序性证明。current 的 report、summary 和 manifest 必须分别是同一 `rounds/r*/current-n*/` slot 下的 `report.json`、`summary.json`、`summary.json.artifacts.json`，product 必须位于该 slot 的 `bin/compactfs`；work 必须是真实非 symlink 目录，默认要求 producer 已删除，`--keep-current-work` 则要求 work/client 均保留并实际重哈希 client。

它还会核对配置矩阵对应的 legacy/current slot、完整 action/计数/字节/抽检字段、配置 scale 数量 × 11 个聚合 stage、资源与 loopback 观察、SHA 链、进程/端口/mount 清理及 storage-ratio suppression。更关键的是，最终逐轮 stage 的计数、吞吐/percentile、entries/pages、current `resources`/`writer_go` 与 disk checkpoint，以及聚合 `round_values`、median、`current_over_legacy`、`resource_observation` 和 `storage_observation`，都必须从配置矩阵对应的 raw measured stage/usage checkpoint 独立重建并逐项相等；只修改最终报告、再用报告内 `round_values` 自证 median 不会通过。producer 未发布逐轮/聚合 `failures`/`errors`，verifier 对 raw 强制零失败和空错误，并在输出 `checks` 的 degraded 字段中明确该公开字段未回连。对于未发布 `coordinator_sha256`/`coordinator_argv` 的报告，只标为 `unproven`；public round 未发布 `raw_work_directory` 时，按 fixed producer schema 回退到 raw `work_directory` 并在 checks 记录发布缺口。时间量化若既不能证明先后也不能证明重叠，同样回连为 `degraded`，只有确定重叠才失败。输出是确定性 JSON、默认拒绝覆盖；历史 `/data1` 证据只可按迁移路径读取，CLI run-root 和输出路径仍拒绝 `/data1`。current client ELF 若已不存在，只能标为 `not_rehashable`，不能把报告记录的 SHA 冒充为本次重哈希。静态测试覆盖默认 3×3 与动态 2×2 fixture，但不能替代对正式报告的运行。

## 尚未证明

正式 3×3 已实际跑完且 18 份 raw 的 SHA 链、逐 stage 数值重建、抽样读回和清理检查均通过；独立 verifier 仍因 r2 n=10,000、r3 n=1,000、r3 n=100,000 三处整秒时间顺序不可判定而输出 `INCOMPLETE`。producer 未发布 coordinator SHA/argv，current client ELF 也已随 work 目录删除而 `not_rehashable`。因此没有合法旧/当前性能胜出、回归或 speedup 数字，也没有 1M comparison 结果；100k 观测值仅在[非合格记录](old-singlewriter-formal-3x3-incomplete-20261123.md)中作为诊断数据保留。当前侧 CPU/RSS 是自有 Gateway/Meta/Data/writer 进程合计，没有逐角色拆分；Raft commit latency、fencing latency、跨节点缓存失效和故障注入延迟没有独立测量。RAID/EC 不在该 RF3 对比中；它也不会因为本工具存在而获得多 Writer 或吞吐结论。
