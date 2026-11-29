# Multi-Writer 官方 CPU profile 诊断（2026-11-30）

唯一预声明case成功，producer/四个CPU采集/离线reader全部退出0并join，原RF3、全payload读回、完整journal/native marker、最终空lease和owned端口关闭审计 **36/36**。诊断没有重采、替补、runtime trace 或 Go 构建；冻结 ART 与旧证据未改。主树本步仅增加报告及维护记录。实际产品仍为冻结 **6a020de39cb4bcf16ffb54660f2d1dcce2e49a76**，不能标为当前be96fc30；新kernel尚无默认Files消费者也不改变这个ELF归属。

三weighted Meta+三RF3 Data+Auth/Gateway，同宿主loopback，官方--pprof，仅采实际leader Meta1与Data1。RF3 原审计是两个 stage 新增对象路径与三副本 SHA 的抽样内容相关性（`dataset_coverage_complete=false`、`durability_receipt_correlation_supported=false`），不是逐成功写 API receipt→object 的独立持久证明；完整客户端 payload 读回另行验证。warm64、c1/c8各128写并各128完整读回，4KiB raw/1MiB chunk，原CreateData→WriteAt→Sync(true)→Close；logical586=320写+256全读+10抽样全读。每写stage之前启动两个官方HTTP三秒CPU采集，写后全部join才执行对应fullread；无固定sleep充当覆盖证明。

## 原始 profile 与覆盖

| 写stage / 目标 | TimeNanos | Duration ns | events / sample entries | CPU ms | 保守观测记录 |
|---|---:|---:|---:|---:|---:|
| write-c1 / data-1 | 1795981188421943931 | 3000953353 | 7 / 7 | 70 | 1377 |
| write-c1 / meta-1 | 1795981188421932359 | 3001069117 | 65 / 59 | 650 | 6942 |
| write-c8 / data-1 | 1795981192525874966 | 3000721831 | 7 / 6 | 70 | 1267 |
| write-c8 / meta-1 | 1795981192526056851 | 3001063247 | 63 / 62 | 630 | 7209 |

四个实际protobuf TimeNanos/Duration均覆盖原SDK精确全局worker窗口。c1写窗 **1.057001735s**，两profile额外含写前约0.454s、写后约1.490s；c8写窗 **0.766805630s**，额外含写前约0.788s、写后约1.446s。这些额外时间可能含idle、连接准备和异步cleanup，profile不混入之后的fullread或下一写阶段。pprof聚合样本不能按单样本时间裁出仅ACK窗口。

## 能支持的热点结论

- c1 Meta1：650ms采样CPU、65 events。flat syscall150ms（23.08%）；累计writeFrame130ms（20%）、Raft replicatePeer130ms。JSON compact/校验/解码、分配为零散flat热点。
- c8 Meta1：630ms采样CPU、63 events。累计bbolt.DB.Update160ms（25.40%）、Raft applyCommitted130ms、replicatePeer130ms；flat syscall100ms，JSON校验/base64编码/unquote和分配各若干30ms。
- Data1每stage仅7 events、70msCPU；大部分样本落在HTTP/Data处理、syscall和校验路径，样本过少，不据此排除Data瓶颈。

累计热点彼此嵌套，不能相加，也不是ACK wall或因果份额。仅采leader和Data1，未覆盖两个follower、Auth、Gateway或完整网络等待；CPU profile不是off-CPU profile。该结果支持继续检查Meta的Raft/Apply/bbolt/RPC/JSON链路，但不证明某个优化可安全提速，更不授A/B、正式old/current、百万级、跨机或掉电资格。

## 原件与累计预算

原ART：`/srv/compactfs-xfs/disk4/cpfs-cpu-diagnostic-20261130.3hezf4r4`（已冻结）。最终累计 **820,180** = prior **786,144** +**2,085** regular files +**14,321**物理bbolt leaf KV +**586**逻辑记录 +**17,044**观测记录。观测数包含profile16,795（wire字段、表/消息/重复标量及weighted sample events）+identity/capture/resource/阶段249，有意保守重计；每profile≤15,000、其它≤4,096。原预约120,000，未按压缩bytes少算，未超1M。

- final-ledger.json SHA：`968730e00f21b02134237e95f5e74395aade932cd3da1026c42a7e714c5103a9`。
- diagnostic-audit.json SHA：`304ce9ee90330bdd01fc993e9cc824972b36b1afc2c25f7fdef241c52bf3cd72`。
- plan.json SHA：`492b04f9567119d8bfaecb38789f072969aa80e05e562bbbf5ea30b40ba4c6a5`。
- commands.json SHA：`59dda90cce890b9c5bac99df0ddf575bb516d8bbc79551f1e727a78b92050088`。
- CPU parser SHA：`299745bbccf2d84dd38a12d225895fffae8ed5c3bb95c5e835dbdcb359348d7b`；10项纯Python synthetic测试原log SHA `805a9ca372f4b75efc761699b7753d4a959ab359444204f030827b43e8cc2440`。
- baseline产品 SHA：`ffc9c9163e657f2c743e978b4ff4b73bd9d097797ebbb0011ea413a836ebf903`；共用SDK SHA：`99563ac93c2f43bd5253cecf190a4a47651df44b67dbc99f217a9173136eafdc`。

| 原始 CPU gzip | 字节 | SHA256 |
|---|---:|---|
| write-c1/data-1 | 2913 | `4a35f7649c25525622883f87b73736834cee37b464d915adfd4a06ab60edb69b` |
| write-c1/meta-1 | 13162 | `8ddfe4d73ff4a87f35cdb869a6ac7fd08d9b007246f45fd9478d5d6bc7dc5e76` |
| write-c8/data-1 | 2670 | `d85f5a8fe7a0393ff9e9fa2339b10798c80dbfd815115a234715ad047e785f26` |
| write-c8/meta-1 | 13443 | `f4e0e1b103b5ad30da81baa2d1841d2bf843ebdb5aa5df0be92e3a26c9aa959d` |

全部raw profile、目标真实PID/PGID/starttime/ELF、HTTP开始/结束、protobuf解码和精确覆盖间隙均留原件。独立原草稿与机器证据位于 `/srv/compactfs-xfs/disk4/cpfs-cpu-report-20261130.h3frnk9a/`；本报告不向冻结 ART 增加文件，不改原 ledger 或结果。

## 主树维护与验证

本步基于 `be96fc304c8bed3d2a6fbed20cd257610b8de7d7`，只更新报告、分层指南、地图与交接记录，无 Go、依赖、协议、配置、卷格式或持久化语义变更。保留历史约 20.5397 倍差距 OPEN；显式 `Authority.TransactBatch` 尚无默认 Files 消费者。下一次任何诊断使用新的累计 prior **820180**，不得新目录清零。本步主树实测：`CGO_ENABLED=0 GOWORK=off go test ./fs/cluster -count=1` 2.543s、`go test ./...` 69.523s、`go vet ./...` 1.383s、`go build -trimpath -o bin/compactfs .` 1.397s，四项真实退出0。所有 Go 输入与 be96fc30 相同，上一步七份 Go 文件的 `gofmt -l` 无输出；本步不新增并发语义，原 mixed-batch affected normal/race 九项 QA 保留原范围。`TMPDIR` 为短 disk4 隔离目录，主树检查不与诊断重叠。原始 argv/env/日志/退出码：`/srv/compactfs-xfs/disk4/cq.18jo3om4/qa-results.json`（SHA256 `5d9e730e998e2afd8c96e9964b1a16e720064373ec25604157006d3e18205089`）。

独立只读补审用另写的 protobuf wire decoder 重算四份 gzip 的时间、样本、CPU、top40 与保守观察数；用独立 bbolt page reader 重算 21 个 DB 的 14321 leaf KV、meta FNV、1448 Authority/1449 Raft 原命令序列、逐域 cut 与最终空 lease。冻结 ART 的 2085 个文件路径/尺寸/SHA 前后相同，未重跑产品或原 audit。原 XXH3 hash/Entry 校验继承 SHA 绑定的离线 reader 输出，独立 Python 补审不自行重算 XXH3，也不重新执行产品；result 原标签为 `INDEPENDENT_RETAINED_EVIDENCE_MATCH`。原始补审：`/srv/compactfs-xfs/disk4/cpfs-cpu-evidence-audit-20261130.isvq95_5/independent-evidence.json`（SHA256 `683506248075d42826d9393d41ab25bbd912a269891a408bbe8bef83afbd07e7`）；完整客户端 payload 读回和 RF3 抽样路径/SHA 相关性保留上述各自范围。
