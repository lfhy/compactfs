# `8cd3639` 旧/新单 Writer 正式对比

本次预声明的 **3 轮 × 1,000 / 10,000** 矩阵完成：producer 和原独立 verifier 均 exit 0、`status=pass`、`success=true`，verifier 有 **18 个顶层检查项、0 failures**。PASS 表示此精确源码和矩阵的证据/正确性资格通过，**不表示达到性能目标**；实际性能差距仍 OPEN。

10k write 聚合中位吞吐为 current **107.676**、legacy **2,211.629289 ops/s**，current/legacy **0.048686279**，旧版吞吐约为 current **20.54 倍**；10k random_read 为 **391.996** / **71,188.052931 ops/s**，比值 **0.005506486**。这不是同路径或同确认边界的 A/B，也不证明某个优化的单独净收益。

隔离工件根为 `/srv/compactfs-xfs/disk4/cpfs-oldcmp-8cd3639-5kyysuxo/`。实测源码、原始结果和验证器输出均保留。本步补充审计与 QA 见末尾；原 report、verification、raw 和日志均未改写。

## 精确源码、矩阵与实际环境

| 项目 | 实际绑定值 |
| --- | --- |
| current commit | `8cd36397b142b8cd9f0e59afe3792671e703044a` |
| current tree | `d948f3ac73e55fae0820b86fe9758f455849a077` |
| legacy commit | `f761ef6e81df0251e7d88975bea052b35d62916c` |
| legacy tree | `12c5a669cb345c45d94996a6805a4b35e434297f` |
| source 状态 | 两个独立 clone 均 clean、detached；原 verifier 检查 Git object/source/harness 绑定 |
| 当前证据边界 | 仅上述精确 commit/tree；后续报告或文档 commit 不自动继承量测 |
| current/legacy source | `/srv/compactfs-xfs/disk4/cpfs-oldcmp-8cd3639-5kyysuxo/current` / `/srv/compactfs-xfs/disk4/cpfs-oldcmp-8cd3639-5kyysuxo/legacy` |
| 声明矩阵 | 3 轮 × 1,000 / 10,000；一个 SDK Writer/stage（c=1） |
| payload / append | 4,096 / 1,024 bytes；verify-every=64，directory-page-size=256 |
| Go 环境 | `CGO_ENABLED=0 GOWORK=off GOMAXPROCS=2 GOGC=200` |
| Host | 共享宿主机，`Intel(R) Xeon(R) Gold 6336Y CPU @ 2.40GHz`，96 logical CPUs |
| 内核/运行时 | `6.12.0-211.73.1.el10_2.x86_64`，`go version go1.26.0 linux/amd64`，linux/amd64 |
| 文件系统和临时目录 | disk4 XFS；`TMPDIR=/srv/compactfs-xfs/disk4/tv32` |
| 网络与缓存 | current 使用同宿主 loopback TCP；legacy 无网络数据路径；不全局 drop page cache |
| 实际 run root | `/srv/compactfs-xfs/disk4/cpfs-oldcmp-8cd3639-5kyysuxo/work/cpfs-oldcmp-ti2334vu` |
| producer UTC | `2026-11-28T12:30:27.578713778Z` → `2026-11-28T13:07:00.546988911Z` |
| producer wall | **2192.968275 s**（约 36.549 min；包含编排/构建等，不是单一 stage 延迟） |

每个 variant 使用新卷，current 使用新集群；实际先后顺序由 raw 时间戳重建并通过 verifier：r1/1k legacy→current、r1/10k current→legacy、r2/1k current→legacy、r2/10k legacy→current、r3/1k legacy→current、r3/10k current→legacy。全局缓存未清空和宿主其他活动仍是限制，不能把交替顺序描述为冷缓存保证。

本次共有 **12 个 variant-round-scale raw reports（6 current、6 legacy），另有 6 current summaries**；共同 11 个 action 形成 **22 行聚合**。current 每个 raw 有 12 measured + 15 setup stages；额外 lookup stage 不冒充第 12 个共同 action。verifier 的 **18** 指顶层检查项，包含结构/数组，不能说成 18 个独立布尔值。其固定 `limitations` 中仍写“18 raw reports”，是未随本次声明矩阵变化的文字限制；本报告依据实际 matrix/round records 明确为 12 raw rounds + 6 summaries，不修改原 verification，后续应独立修正该标签。

没有执行或宣称 100k/1M 矩阵。计划写“历史同矩阵约 37 min”只用于安排等待，本次实际 wall 约 36.55 min；它不是吞吐预测或受控改善证明。

## 对比路径和确认边界

| 属性 | legacy | current |
| --- | --- | --- |
| 产品路径 | pre-distributed native Afero，单进程 Local backend | 一个 SDK Writer，三 Meta weighted Raft voter、三 RF3 Data 进程 |
| Meta 设置 | 本地 bbolt | 三 voter weight `[1,1,1]`，election priority `[100,80,60]` |
| 数据/缓存 | raw codec，1 MiB chunk，read cache 0 | raw codec，1 MiB chunk，read cache 0，writeback=false |
| 写确认 | legacy 本地 metadata/backend 路径，`sync_backend=true` | 原 Raft quorum、ordered Apply/native Sync 和 RF3 backend receipts；backend sync 保持开启 |
| sync stage | open + Sync + Close | SDK Lookup + OpenData + Sync(true) + Close，即 raw `sync_reopen`，聚合别名 `sync` |
| 一致性机制 | 无 RF3/Raft/Lease/Fencing | 分布式 Lease/Fencing 和真实 quorum 路径保持 |

本次比较是同宿主、适配器归一的端到端操作吞吐与延迟。c=1 表示 current 只有一个 Writer，仍保留三 Meta、三 Data，不能称作旧单 Writer 实现。两边协议、同步和故障容忍边界不同；不以相同 action 名称声称逐指令等价，也不能把端到端差距单独归因于一次 Sync、quorum 或某一 DB。

## 正确性、保留与 verifier 结果

原 producer 的 `errors=[]`，原 verifier 的 `failures=[]`，且 `proof_qualified=true`、`runtime_probe_qualified=true`。本次重新读取 12 个 raw reports，逐一核其 SHA 与最终报告一致：

| raw 范围 | measured stages | measured operations/successes | measured failures/errors | setup stages | setup operations/successes | setup failures/errors |
| --- | ---: | ---: | --- | ---: | ---: | --- |
| current 6 reports | 72 | 396,000 / 396,000 | 0 / 空 | 90 | 168,840 / 168,840 | 0 / 空 |
| legacy 6 reports | 66 | 363,000 / 363,000 | 0 / 空 | 30 | 34,563 / 34,563 | 0 / 空 |

这些操作总数按各 raw 的 stage 字段求和，不是 namespace 文件数或 RF3 物理对象数。full random-read payload 校验、write/append sampled readback、每 stage 的 operation/success/bytes、list entries=scale 均由原 verifier 复核；不因 final aggregate 未发布 failures/errors 字段就推断零失败，零失败来自 raw。current 和 legacy 的采样/额外操作粒度不同，不把其 verified_operations 计数强行合并成同一工作负载。

producer 实际 argv 与独立 verifier 都启用 `--keep-current-work`；6 个 current work root 均 observed retained。producer schema 未在 round entry 直接发布 keep flag/raw work 字段，verifier 从原 current raw 的 `work_directory` 取值并显式用该 flag 验证，不能声称 schema 自带了这些字段。

原 verifier 的 runtime/cleanup 检查记录：48 个进程、48 个端口已检查，`processes_still_alive=[]`、`ports_still_listening=[]`、`processes_referencing_run_root=[]`、`mounts_clean=true`。这是其实际检查范围；补充 owned 身份和 sidecar 复算见末尾，不把 48 条检查扩大为任意进程或设备的全宿主证明。

18 个顶层检查项的原记录如下：

| check | 原 verifier 结果 |
| --- | --- |
| `action_operation_success_failure_error_bytes_verified_exact` | true |
| `alternating_pair_order` | true |
| `binary_identity_chain` | 结构化结果；无 failures |
| `current_artifacts_contained_in_round_slot` | true |
| `current_stage_sequence` | 结构化结果；无 failures |
| `current_topology` | 结构化结果；无 failures |
| `current_work_directory` | 结构化结果；无 failures |
| `final_and_raw_success` | true |
| `pair_order_from_raw` | 结构化结果；无 failures |
| `proof_qualified` | true |
| `raw_artifact_hash_chain_exact` | true |
| `raw_cleanup_and_runtime` | 结构化结果；无 failures |
| `raw_to_final_numeric_chain` | 结构化结果；无 failures |
| `resource_and_loopback_observation_present` | true |
| `runtime_probe_qualified` | true |
| `sampled_readback_exact` | true |
| `source_provenance` | 结构化结果；无 failures |
| `storage_ratio_suppressed` | true |

## 全部 22 行聚合

每个值为该 variant 三轮相应字段的中位数，ratio 是两边中位吞吐相除。rate 除 `list` 为 **entries/s** 外均为 **ops/s**；list 延迟按页。current 延迟使用约 2% 宽 sparse histogram 的 bucket 上界，legacy 是每次操作/页的 nearest-rank；分位数方法不同。current 吞吐 raw 公开到三位小数，多位 ratio 仅表示公开值的算术精度，不是更高量测精度。

| action | scale | current rate | legacy rate | current/legacy | current P50/P95/P99 µs | legacy P50/P95/P99 µs |
| --- | ---: | ---: | ---: | ---: | --- | --- |
| create | 1,000 | 692.992 | 15,066.516713 | 0.045995502 | 1,434.000/1,713.000/2,260.000 | 53.658/128.297/254.061 |
| create | 10,000 | 730.839 | 14,067.482832 | 0.051952365 | 1,351.000/1,614.000/2,305.000 | 60.296/139.675/235.936 |
| stat | 1,000 | 1,794.547 | 931,642.588364 | 0.001926218 | 554.000/588.000/874.000 | 0.769/0.932/1.158 |
| stat | 10,000 | 1,818.367 | 899,861.925186 | 0.002020718 | 544.000/577.000/776.000 | 0.792/0.897/1.170 |
| open | 1,000 | 1,050.114 | 532,316.396090 | 0.001972725 | 946.000/1,004.000/1,324.000 | 1.493/1.891/2.415 |
| open | 10,000 | 1,046.574 | 516,791.058274 | 0.002025140 | 946.000/1,004.000/1,273.000 | 1.526/1.911/2.210 |
| list | 1,000 | 82,925.623 | 3,562,001.987597 | 0.023280622 | 2,982.000/3,103.000/3,103.000 | 68.350/79.448/79.448 |
| list | 10,000 | 86,154.937 | 3,346,527.576057 | 0.025744577 | 2,924.000/3,358.000/4,344.000 | 74.724/84.978/89.670 |
| random_read | 1,000 | 410.647 | 72,224.798240 | 0.005685679 | 2,399.000/2,596.000/3,165.000 | 11.034/13.135/20.379 |
| random_read | 10,000 | 391.996 | 71,188.052931 | 0.005506486 | 2,545.000/2,755.000/3,228.000 | 11.461/13.267/17.094 |
| random_write | 1,000 | 119.324 | 1,872.682041 | 0.063718238 | 8,350.000/9,219.000/9,979.000 | 427.792/928.732/1,110.101 |
| random_write | 10,000 | 116.830 | 1,876.199411 | 0.062269500 | 8,517.000/9,404.000/12,909.000 | 475.715/880.404/1,076.714 |
| append | 1,000 | 101.567 | 1,813.421702 | 0.056008484 | 9,784.000/10,802.000/11,463.000 | 500.802/951.539/1,203.720 |
| append | 10,000 | 97.179 | 1,830.591106 | 0.053086131 | 10,179.000/11,238.000/15,736.000 | 518.482/910.937/1,087.213 |
| sync | 1,000 | 758.218 | 386,326.215402 | 0.001962637 | 1,324.000/1,378.000/1,747.000 | 2.120/2.577/4.802 |
| sync | 10,000 | 742.886 | 363,509.994344 | 0.002043647 | 1,351.000/1,434.000/1,647.000 | 2.147/5.442/7.906 |
| write | 1,000 | 113.113 | 2,341.246847 | 0.048313146 | 8,688.000/10,179.000/11,238.000 | 380.778/620.127/716.187 |
| write | 10,000 | 107.676 | 2,211.629289 | 0.048686279 | 9,219.000/10,590.000/14,829.000 | 442.326/645.189/782.628 |
| rename | 1,000 | 703.256 | 337,332.864216 | 0.002084754 | 1,405.000/1,680.000/2,130.000 | 2.138/2.915/5.017 |
| rename | 10,000 | 727.570 | 278,981.723405 | 0.002607949 | 1,378.000/1,583.000/2,399.000 | 2.260/4.645/9.351 |
| delete | 1,000 | 724.384 | 355,630.158860 | 0.002036903 | 1,378.000/1,647.000/2,130.000 | 1.607/3.569/7.608 |
| delete | 10,000 | 756.735 | 476,235.423743 | 0.001588994 | 1,324.000/1,614.000/2,173.000 | 1.380/2.262/3.876 |

10k write 三轮 current 的 measured window 分别为 92.870816578 / 92.889224945 / 88.863901664 s，吞吐 107.676 / 107.655 / 112.532 ops/s；它们是 write stage 的原始时间窗，不能把整 case 或 producer 总 wall 称为 write stage wall。完整逐轮数值、raw 的测量窗口和全部资源字段留在原 report/raw 中。

历史 `4e75209` 报告有不同的时间段、源码与宿主运行状态。本次与该历史数值的差异不构成受控提速或回归证据，不能归因到本次 Gate、某一 Sync 或某一 DB。本次只确认当前精确源码在本矩阵中仍存在明显端到端差距；正式性能目标保持 OPEN。

## 空间预算与对象计数的限制

| current scale | heuristic logical bytes | metadata allowance | required free bytes（含 10 GiB headroom） | 三轮 backend-object checkpoint |
| --- | ---: | ---: | ---: | --- |
| 1,000 | 13,312,000 | 67,108,864 | 10,857,775,104 | 每轮 24,768 |
| 10,000 | 133,120,000 | 67,108,864 | 11,337,007,104 | 每轮 240,768 |

六次启动前 raw 的 available free bytes 为 2,916,305,055,744 至 2,930,127,036,416，均满足各自声明预算。预算公式是 heuristic baseline + positive configured-payload growth（backend multiplier=4），不是实际 disk use、metadata 上限或持久化保证。不能用起止空闲空间差给本次分配量作精确归因。

当前 raw 对 namespace regular files/directories/entries 和单 stage logical operation records 分别实施上限；RF3 物理 backend 文件数仅作 checkpoint 观察，**并未实施连续 backend 物理对象数门禁**。三轮两规模 checkpoint 合计 796,608，但各 checkpoint 的最大值为 240,768，合计不是同一时刻峰值；这些观测不能证明瞬态物理峰值。legacy whole-volume 与 current 三 Data-root 的 scope 不同，原报告正确 suppress storage ratio，不得计算一个等价空间倍率。物理对象数采用保留 checkpoint；本批未额外执行三副本内容全 hash 或逐写 receipt transcript 关联，六份 raw 的 `rf3_verification.status=not_run`。这不改变原 formal verifier 的口径。

## 进程资源 sidecar 的范围

本次运行已产出 `resources.processes_file` 引用、`writer_go` 和 identity 侧车，它们只作为本次原始采样的补充：PID/PGID/starttime 和角色用于绑定进程身份，阶段边界采样用于解释 CPU/RSS、逻辑 I/O、`/proc/io` 计数等观察。原 verifier 检查已发布聚合资源的 numeric chain/观察存在性；它没有替代 sidecar 文件的独立重开复算，补充核验见末尾。这不构成全生命周期采样。

这些 sidecar **不是第二套独立 rawstat 量测**。独立 verifier 或复算人员重新读取同一 raw/sidecar，可证明绑定、完整性和算术，不能把它说成独立采样所得一致结果。`rchar/wchar` 与 `read_bytes/write_bytes` 不能混为同一指标，也不能据此给某个 DB、一次 fsync 或物理设备作因果归属。角色采样不等于精确全 stage/lifetime 覆盖；writer Go 统计只是子集，不能代表所有服务端 GC。各进程耗时或等待时间不能直接相加当作 wall 占比。

legacy 的资源范围是整个本地进程；current 是若干进程的身份绑定观察。legacy 最终完整卷占用与 current RF3 Data-root checkpoint 范围不同，不输出一个等价 storage ratio。checkpoint 计数不能升级为运行中连续峰值证明。

## 源码、ELF 与工件绑定

原 verifier 的 `checked_artifacts` 有 38 条：6 current product ELF、6 current client ELF、1 legacy helper ELF、6 current raw reports、6 current summaries、6 current manifests、6 legacy raw reports、1 final report。各 ELF 原件被 verifier 重哈；以下列出统一 SHA 和一个代表路径，路径相对于实际 run root：

| ELF | verifier 重哈份数 | bytes/份 | SHA-256 | 代表路径 |
| --- | ---: | ---: | --- | --- |
| current product | 6 | 48136885 | `5a661e57809d48890049ed16f3ad00d70439de4f2a5be91245b31d9f2f44fad3` | `rounds/r1/current-n1000/bin/compactfs` |
| current SDK client | 6 | 24010219 | `11cc6f8ec4dd7f6970e20376ed70eced66c481af4b82cd6c3e661d9ce1ad88d3` | `rounds/r1/current-n1000/bin/compactfs-multiwriter-client` |
| legacy helper | 1 | 33001226 | `a8bd54580fef45500876437f15744d5702670fb0d2f596b129e4ae11ee4cb7a2` | `bin/compactfs-legacy-singlewriter` |

这是 clean source/tracked runner 与 retained ELF SHA 的身份链；legacy 另核 linker-injected commit/tree/harness provenance。current product 代表 ELF 的 build info 为 `vcs.revision=8cd3639…`、`vcs.modified=false`、`CGO_ENABLED=0`，六份 ELF 字节相同。源码/harness 的本次 SHA：

| source（相对于 current clone） | SHA-256 |
| --- | --- |
| `scripts/compare-old-singlewriter.py` | `893e6993b858cf26adbe97ce909d822d6abc16a53f884aa90f56a45bb3367ac0` |
| `scripts/benchmark-multiwriter.py` | `f8b13b043a0688a477b0e5acd8ff5a3d2f5f1c8c69a125e20fc4c26c05424473` |
| `scripts/benchmark-multiwriter-client.go` | `3fc6f11524f2591aec35f53b152d36d6bff647e1465446336e017e6fd17297b7` |
| `scripts/benchmark-singlewriter.go` | `adf8b7a50b3be71cb82e0d06835a264808699d1be742b270e0d436a724a652e6` |
| `scripts/verify-old-singlewriter-formal.py` | `658a58b0e9e77d7ca287a389f1bb760b27c16f5dae3f3f2bd9136403e8ea2299` |

主要工件 SHA-256 如下，均只读计算；ELF 表中为原 verifier 的重哈证据，本报告编写没有重新运行产品或 verifier：

| artifact（相对于上述隔离工件根） | bytes | SHA-256 |
| --- | ---: | --- |
| `declared-plan.json` | 3374 | `1e93cfe25dd082c5806fa7f6d4b96d59df20fc8be2d9eb156f1facea7df9d9db` |
| `plan/dry.json` | 6838 | `d81bd9138255dad7dd287c50fb9b1b3cf772ad6b29f96e3847d18fbe5cb3a8ec` |
| `run-formal.py` | 1617 | `c31fb81355ebef6d1cc1b33ad8e7315ee588d2545b8982ffde7f4c3883b6da60` |
| `coordinator-identity.json` | 1057 | `ca3123fe72a19e5da8429deadc7ede1abface26e80f188912a7978d23aa8129e` |
| `coordinator.log` | 1041 | `514d31e7c7283ae0ac048e50fdcf47b8bb23bb5eeaea178e58c9a5ec6a659f88` |
| `execute-result.json` | 190 | `f58c504e36ac994dddef79d308133397199c42b3d0691dff84aed7abc3040d09` |
| `report.json` | 426470 | `b46663f3cc8a3672c40e7f52ae1347ac85976ed84d0e7ef54edc0c56fb593939` |
| `verify-result.json` | 697 | `f48667c5bfaf8a1ae70d351d32cdd96293b6c5d1021fd52e8e78b2dd1beb8d9f` |
| `verification.json` | 74149 | `ac61d38f8faa3f0cf4f6b7a616360c790026e862cdb1b53b3b9550da9a872c6b` |
| `verify.log` | 74149 | `ac61d38f8faa3f0cf4f6b7a616360c790026e862cdb1b53b3b9550da9a872c6b` |
| `report-draft.md` | 11425 | `e400d62b34a9a4a7b5158dcf58adc6227c46dbd583aafd8c64c72b08fb8f371f` |

所有 per-round raw/summary/manifest 的精确路径与 SHA 见 `verification.json.checked_artifacts` 和 `report.json.rounds`；不手工复制选择性子集取代完整 manifest。

## 实际 producer/verifier 命令

完整预声明 argv 见 `declared-plan.json`，实际 producer 身份/argv 见 `coordinator-identity.json` 和 final report provenance。环境为 `CGO_ENABLED=0 GOWORK=off GOMAXPROCS=2 GOGC=200 TMPDIR=/srv/compactfs-xfs/disk4/tv32 PYTHONDONTWRITEBYTECODE=1`，driver 另外设置 `PYTHONINTMAXSTRDIGITS=0`；cwd 为 `/srv/compactfs-xfs/disk4/cpfs-oldcmp-8cd3639-5kyysuxo/current`。执行命令：

```bash
python3 -B \
  /srv/compactfs-xfs/disk4/cpfs-oldcmp-8cd3639-5kyysuxo/current/scripts/compare-old-singlewriter.py \
  --legacy-source /srv/compactfs-xfs/disk4/cpfs-oldcmp-8cd3639-5kyysuxo/legacy \
  --current-source /srv/compactfs-xfs/disk4/cpfs-oldcmp-8cd3639-5kyysuxo/current \
  --work-root /srv/compactfs-xfs/disk4/cpfs-oldcmp-8cd3639-5kyysuxo/work \
  --rounds 3 \
  --scales 1000,10000 \
  --payload-bytes 4096 \
  --append-bytes 1024 \
  --verify-every 64 \
  --gomaxprocs 2 \
  --gogc 200 \
  --keep-current-work \
  --output /srv/compactfs-xfs/disk4/cpfs-oldcmp-8cd3639-5kyysuxo/report.json \
  --execute
```

producer exit=0 后，从 final report 取得实际 run root 执行如下原 verifier；argv 原件在 `verify-result.json`，exit=0：

```bash
python3 -B \
  /srv/compactfs-xfs/disk4/cpfs-oldcmp-8cd3639-5kyysuxo/current/scripts/verify-old-singlewriter-formal.py \
  --report /srv/compactfs-xfs/disk4/cpfs-oldcmp-8cd3639-5kyysuxo/report.json \
  --expected-current-commit 8cd36397b142b8cd9f0e59afe3792671e703044a \
  --expected-current-tree d948f3ac73e55fae0820b86fe9758f455849a077 \
  --run-root /srv/compactfs-xfs/disk4/cpfs-oldcmp-8cd3639-5kyysuxo/work/cpfs-oldcmp-ti2334vu \
  --keep-current-work \
  --json-output /srv/compactfs-xfs/disk4/cpfs-oldcmp-8cd3639-5kyysuxo/verification.json
```

没有修改声明矩阵、门禁源码、raw/report 字段或失败判据来获得 PASS。本次后续额外工作不改原 producer/verifier 原件。

## 资格范围与仍未完成项

此次资格仅绑定上文精确 source、同宿主 loopback、一个 Writer 和三轮 1k/10k。它不追认后续 HEAD、历史百万级（1M）资格、多 Writer 扩展性、跨物理机、物理掉电、网络分区/多数派丢失、RAID/EC 在线故障重建、分布式 GC、HashiCorp WAL/native 转换或 operator fencing。历史百万级和历史正式对比保留各自原范围；本次没有重授它们资格。

Sync、quorum、ordered Apply、RF3 和 Lease/Fencing 均保持本次真实产品路径；它们的延迟没有被单独隔离。不得通过关闭 Sync、减少 quorum、跳过 Apply/RF3 或本机缓存/TTL 替代分布式确认来追求吞吐。

- 本次 producer + 原独立 verifier 矩阵/证据资格：**PASS**。
- 实际性能差距及剩余分布式工程验收：**OPEN**。
- 额外独立轻量审计：**5,385/5,385 PASS**；范围和限制如下。
- 本步纯 Go affected/full/vet/build 与格式检查：**PASS**；Go/module 字节保持不变。

## 补充审计与提交验证

`independent-light-audit-v2.json` 独立重开实际配置、argv/discovery、源码/ELF、原始报告和 162 份 sidecar，复算 1,458 条进程记录。六份 product ELF 均 CGO=0、trimpath、VCS revision=8cd3639 且 modified=false；它们与 SDK ELF 的实际字节绑定通过。记录的三 Meta 权重为 1/1/1、选举优先级 100/80/60，三 Data、Auth、Gateway 均与启动参数和注册信息对应。

补审覆盖 210 个 distinct current owned 身份（每 case 8 服务 + 27 SDK worker）；较晚 `/proc` 观察没有匹配身份或 PGID 残留，48 个记录端口无 listener，工件根下无 descendant mount。这是当前可见 PID/network/mount namespace 内的观察，不是其他 namespace 或所有历史时刻的证明。legacy raw 未保留 PID/PGID/starttime，不能从其 exit 0 补造历史 descendant ownership。

1,458 条记录中 1,296 条 server 行标记为 observed，162 条 writer 行因结束后 stat_unavailable 而 partial；其中 53 条 writer 只有 single_sample。无 counter regression 或 IO unavailable，不给缺失尾采补零，也不把单样本说成完整 stage。全部 27 stage × 6 case 的 sampled sum 中 Meta 占 CPU 秒 77.1934%、write_bytes 95.4352%；它们既不是 wall 占比，也不是物理盘流量或具体 DB 归因。

本批没有新增独立 runtime rawstat/exec transcript、物理文件 recount 或三副本内容全 hash。对象数复核的是保留的 producer checkpoint/counter：每 case 文件 high-water 为 3k/30k、单 stage 最大操作记录 1k/10k、RF3 checkpoint 24,768/240,768，完整 work checkpoint 29,029/245,029；均不能外推瞬态峰值。

补审首版为 5,367/5,385 FAIL：审计自身错误地要求 compact summary 保留两个刻意省略的大字段，并将 list worker 的 page operations 等同于归一后的 entries。原脚本、FAIL JSON 和 log 全部保留；v2 据实际 producer 源码修正这两个审计假设，`audit_revision` 记录变更。本次产品/矩阵没有为审计重新运行，原 report/verification 没有覆盖。

| 提交前检查 | 结果 | wall 秒 |
| --- | --- | ---: |
| gofmt -l（空输出） | PASS | 0.004 |
| go test -count=1 ./cmd/server ./fs/cluster/files | PASS | 29.581 |
| go test ./... | PASS | 37.697 |
| go vet ./... | PASS | 0.485 |
| go build -trimpath -o bin/compactfs . | PASS | 1.351 |

以上 Go 命令使用 CGO_ENABLED=0、GOWORK=off、disk4 短 TMPDIR。全部 1,411 个 Go/module 输入在前后逐字节匹配已验证候选清单，SHA `4a98078a6b49438c6620bdff74cd96d1c09dc7b565533e75649080a4d2b34a71`。本步仅文档变化；并发/race 与实际产品 netns 证据仍按 [8cd 优化报告](meta-files-gate-cohort-screen-20261128.md) 的原范围解释。

补充工件绑定：

| 工件 | SHA-256 |
| --- | --- |
| `independent-light-audit-v2.json` | `3ab6ee7faffde7d77d708f5695eb20115d8f02059039b9245270e2924c91fc3f` |
| `independent-light-audit-binding.json` | `dfba572d21252d6541e73c5877b9c2e8a0f4317613dc889c9ce880ea260b42a3` |
| `qa.json` | `ebc6e775516d8e52be15fe6577a525dfab91d8bcc1575710ce767fa1b4b94020` |

源码热点和既有修复索引见 [具体 Meta DB/Sync 诊断](multiwriter-meta-fd-20261128.md)、[Files Gate 并发优化](meta-files-gate-cohort-screen-20261128.md)。当前写入差距仍需继续减少实际串行工作；既有诊断和这里的角色计数不能替代下一项实现的受控验证。
