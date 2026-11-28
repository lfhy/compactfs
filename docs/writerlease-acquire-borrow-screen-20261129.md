# scalar Acquire 借用规划筛选：NOT_ADOPTED

本步是同宿主、固定三对 c1/c8 的性能筛选，结论为 **NOT_ADOPTED**。原冻结 screen 最终 **FAIL/exit 1**，没有生成 `e2e-results-v1.json`；虽然 12 个 case 各自 exit 0、报告操作零失败并有完整读回/RF3 检查，整体验证未通过。按原公式另行读取原始 SDK 时间窗口，c1 中位改善为 **−0.5002864706287635%**，仅 **1/3** 对为正，也未达原“至少 5% 且至少两对为正”的性能门槛。

RAM 借用规划候选已经撤回；生产 scalar Acquire 恢复原 `cloneState` procedure，只保留 330 行有效新测试。没有新增分布式 API、协议或持久格式，没有生产提速结论。[历史正式对比](old-singlewriter-qualification-8cd3639.md)的 **20.5397 倍写差距仍 OPEN**；正式当前/百万级复验、迁移、在线重建写、跨物理机和掉电资格均未由本步授予。首轮 acdf 恢复树完整测试失败；独立 RPC 修复提交并合入 `f9e0b7a` 后，新 1417/fde430… 来源的六项恢复 QA 全部通过。两轮源码与结果分别保留。

## 基线、候选与原失败的隔离

本轮 artifact：`/srv/compactfs-xfs/disk4/cpfs-acquire-borrow-screen-20261129.kzbzi0tr`。新基线是包含独立 [Files 夹具顺序修复](read-unlink-fixture-order-20261129.md)的 clean `bf2b2d62b44e8d30c899609c327d1fb5972fd2b4`。本步待最终审阅与提交，不预填新的 commit 哈希，也不声称当前主树 clean。

| 范围 | Go/module 输入数 | canonical SHA-256 |
| --- | ---: | --- |
| 新 clean bf2 基线 | 1415 | `45d741960edd32c5b37c8338cdb884bf863a057cd5b1b469f25ffd742ee8f74c` |
| 候选实测冻结 | 1416 | `9631dc18257941db6391a3446daff6dd83ad5e6cbac6797d4129dd1c43efc2e3` |
| 首轮撤回生产、保留测试（full FAIL） | 1416 | `acdf6ff85dac1149f37ff8f2a95ea4e4870deec1743aacd0b9240201340614bb` |
| 独立 RPC 修复 clean f9 | 1416 | `465bc754f7cd51846fa7e9964eaf01f5eb6cca496295d6525196e480a6d79e8d` |
| 最终 f9 生产 + 保留的 Acquire 测试 | 1417 | `fde430a9ea62cf1d9fbdf1ca6ac0e9386d2dd43819aa90e121cd1a5d1715689b` |

输入清单只包括 `.go`、`go.mod`、`go.sum`，不包括后补 Markdown。候选独立产品 ELF 为 `899f07ac0059b036f3f489cb3557428dda1f551d34514f6a64a43da93c2cf7c1`，基线为 `6b0b96911ea3fdf1fb98d5644ed9c1cc319e474382c5c365ccbfc91f04c72fec`；全部 case 使用相应冻结 ELF 与共同冻结 SDK/producer。

更早的 490 基线尝试位于 `cpfs-acquire-borrow-plan-20261128.onwbq0k2`：候选 1416/`d1a8e7…` 的九包 race QA 因原 Files waiting 测试断言失败而最终 FAIL，未执行 E2E。该失败先由独立 fixture 提交修复，随后才重建本轮 bf2 clean 基线；没有把早期候选 QA 改成 PASS，也没有拿早期或历史吞吐充当本轮对照。

本轮准备阶段也保留两次错误：先缺少 historical budget reference，继而 `screen.py freeze --execute` 缺少 driver-inputs；均在候选 archive/build/E2E 创建前失败。`preparation-errors-v1.json` 是 root 对工具输出的观察摘要，并非另存的原 subprocess log；补齐原样历史引用与新绝对路径后才首次冻结候选，没有重测已完成的原 micro/focused 或追加性能样本。

## 候选机制与保留测试

候选仅把 [Manager.Acquire](../fs/cluster/writerlease/manager.go) prepare 中的“读锁复制完整 lease map，再锁外规划”改为短暂借用 `Manager.RLock` 调用原只读 `planAcquisition`。返回 event 自持 Remove slice 与 Record 值，读锁在 JSON 编码、Authority proposal 和 Stage 之前释放；原 now cut、owner/range、fence/epoch、取消后的零 Record、无自动重试语义不变。AcquireBatch 与 batch Stage 继续 clone 私有状态。候选只读源码审查无 must-fix，10 项/20 引用；这是静态审查，不是运行资格。原 candidate review 为 `candidate-source-review-v1.json`，SHA `7e116d3dd735a2fab7dfdf99229745a455d3da020ffda6493c9575eb68b45e7f`。

新 [acquire_planning_test.go](../fs/cluster/writerlease/acquire_planning_test.go) 保留于当前源码，SHA-256 为 `c74a30c9773a499147e8a681aa76b22c89c29d1b5a45e01d99bef9367ae63d53`，共 330 行：

- 独立冻结旧 clone procedure 和 owner/conflict 谓词，14 个子例覆盖范围、容量、过期边界、ID/namespace、epoch 极值及输入/返回值所有权。
- 真实单 voter weighted Authority 的八个并发 scalar Acquire、提前取消零追加、冲突不改状态、Renew/Release 与 Close 重开重放。
- 首次真实注册处暂停 Stage，确认 Raft commit 后取消 public Acquire，要求 Canceled/Indeterminate 与零 Record；随后允许晚 Apply 完成，验证 Renew、旧 exact cleanup 不撤销新 owner及重开重放。

这些测试不依赖候选 helper，生产撤回后继续有效。它们不新增多 voter 丢多数、跨机或掉电证明，也不直接测完整 public Acquire 分配或 durable ACK 成本。候选 focused normal/race 各执行 20 次，共各 **340 个 Test PASS 事件**，包含父测试及子测试；不是 340 个独立产品 case。

## 组件 micro 与完整候选 QA

micro 使用冻结旧 scalar procedure 对候选实际 `planAcquire`，三对 B/C、C/B、B/C，size 0/8/1000/32000；两次构建与六次测量命令共八条。固定迭代 10000/256/4/1、warmup 1，计时期间禁用 GC 后恢复，读取真实 TotalAlloc/Mallocs/elapsed。以下是三对每次调用分配的中位观察：

| lease map size | baseline bytes/call | candidate bytes/call | baseline allocs/call | candidate allocs/call |
| ---: | ---: | ---: | ---: | ---: |
| 0 | 0 | 0 | 0 | 0 |
| 8 | 1280 | 0 | 8 | 0 |
| 1000 | 214608 | 4 | 1005 | 0.25 |
| 32000 | 6867456 | 0 | 32129 | 0 |

非空 map 的复制分配机制下降，三对规划时间未观察到回退，显式 micro mechanism clearance 通过；这只支持组件机制，不换算为完整 Acquire 或文件吞吐。组件独立审计 `component-evidence-audit-v2.json` 为 **65 项/41 引用**，SHA-256 `7b6cf195e5a464aced2037b717d60efe50c63e5838b111cddf67b026e5aa096d`；早期 validator 因局部变量遮蔽路径而异常，v1 原脚本/错误摘要保留；v2 只修审计器，没有重跑 Go 或测量。

候选 1416/`9631dc…` 完整 **17 项 QA 全部 exit 0**：gofmt、受影响包、full、race、vet、普通/race 产品 build、普通/race Auth helper build，以及 Meta/Auth × weighted/HashiCorp × normal/race 的八项实际网络门禁。独立 `qa-completion-audit-v3.json` 为 **50 项/64 引用**，累计 QA wall `343.134947204s`，SHA-256 `71177b184e88d6b77f9c228b41319a8bf8bfd376cb038289fad3c374687da5eb`；绑定源码、argv/env、日志、四个保留 ELF 与八项显式网络 PASS。

网络资源仅按离散切点陈述：原 before 为 7 个 link，原 after 为 13 个，均无命名 netns；独立 later 切点恢复 7 个 link，所记录的 QA owned 资源/实际 ELF 进程未见残留。不能把 later 改写为原 after 立即清零或连续所有权证明。v1/v2/v3 审计修订原件保持：分别修正 readelf 非 UTF-8 解码和 root 无测试时合法 `?` 输出识别，未修改产品结果；最终引用 v3 的实际范围。

## 固定 12 case 与未舍入原始观察

矩阵、阈值和预算没有改动：三对 c1/c8，B/C、C/B、B/C，每 case 新建独立集群，64 文件 warmup、1000 次 4 KiB raw 写、1 MiB chunk、backend `Sync(true)`、三等权 weighted Meta（priority 100/80/60）、三 RF3 Local Data、独立 Auth/Gateway、`GOMAXPROCS=2`/`GOGC=200`，不 drop 宿主缓存。每 case 1000 次完整字节读回，写阶段另有 16 个抽样检查；保留原确定性 payload/salt、RF3 checkpoint、资源与 cleanup 检查。

原门槛：c1 配对吞吐改善未舍入中位数至少 5%，且至少 2/3 对为正；c8 中位回退不得超过 5%；全部验证通过。下表是原日志的只读观察，按冻结 screen 原公式 `1000e9/(max SDK finish_ns - min SDK start_ns)` 计算；不是原失败 screen 曾成功生成的结果。ops/s 为显示舍入，配对改善保留观察 JSON 的原 float 数值，门槛判断使用原数：

| 并发 | pair | baseline ops/s | candidate ops/s | 配对改善 |
| --- | ---: | ---: | ---: | ---: |
| c1 | 1 | 118.123168959 | 118.565542660 | +0.3745020597124782% |
| c1 | 2 | 110.954394280 | 110.399304456 | −0.5002864706287635% |
| c1 | 3 | 112.569832096 | 109.752325121 | −2.502897022099504% |
| c8 | 1 | 158.571355785 | 154.082425069 | −2.830858507235723% |
| c8 | 2 | 161.504441653 | 156.405300615 | −3.157276038796808% |
| c8 | 3 | 160.216048958 | 159.578489327 | −0.39793743193994313% |

c1 中位 **−0.5002864706287635%**、1/3 正向，主门槛不满足；c8 中位 **−2.830858507235723%**、0/3 正向，在原回退 guard 内。没有选样、追加轮次或调整阈值；无论下面事务模型限制如何解释，本候选都不达到采纳条件。

## 原最终 verifier 为何 FAIL

`e2e-execution-v1.log` 保留原 traceback：`screen.py:272 database_check` 要求 Authority `tx_id == scalar_expected_tx_id` 且 savings 为 0，实际失败后进程 exit 1，没有 `e2e-results-v1.json`。12 个 producer case 和离线 reader 各自 exit 0，不能据此称原完整 screen PASS。

36 个 Meta 副本观测均为 5455 条应用 Entry，组成 namespace 2197、placement 1129、writer-lease 2129（1064 acquire、1064 release、1 fence）。原 reader 的条件公式是 `2 + 2*(E-L) + L = 8783`。全部 18 个 baseline 和 17 个 candidate 副本均为 8783；仅 **pair 2/c8/candidate/meta-3 为 8782**，savings 为 1。各 case 三份完整 journal hash/head 相同，Authority/Raft 应用清单匹配，Last=Committed=Applied，无 Pending。

源码检查发现该公式不能当成所有副本的恒等式：当前生产早已有 [weighted committed-range Apply](authority-wal-range-apply-20261128.md)。`weightedRaftConfig` 接入 `ApplyBatch`；follower 出现 commit backlog 时，Authority 可以把同 WAL-only domain、seq/hash 连续的多个原 Entry 放入一个同步 journal 事务，再整体 Publish。它不要求客户端使用 AcquireBatch；scalar proposal 不保证每个 follower 逐条 Apply。两个合法 lease 事件分开 Apply 为两 Tx、同一 fresh range 为一 Tx，但最终 Entry 与水位可完全相同。

`authority-tx-model-review-v1.json` 固化 36 个观测及该源码反例，43 引用，SHA-256 `76cd9e466e3b45b2ac0303003671b792a6ccbbfdf11c6f8ade508124eef4c4f1`。本次净少 1 Tx 与现存 range 路径相容，**没有记录实际 Apply 分组，不能指认哪两条、不能证明本次发生了某个 range，更不能归因于借用规划提速**。本轮 baseline 未偏离公式；相同基线源码也存在该可达路径。未据此发现产品数据或持久性 bug。

没有修改冻结 reader、driver、plan 或 raw，没有修公式找 PASS，也没有重测性能。后补 `e2e-rejection-observations-v1.json` 的结论为 **REJECTED_NOT_QUALIFIED**，24 组证据检查通过、451 引用；原 TxExact 条件仍明确有 **1 个 false**，c1 原性能条件也为 false。其 SHA256 为 `5c370c3f1d41f08899a9c2d718d8cb38f77b030cf7b98a797c4809d04e3b13a8`。这是保留拒绝结果的只读观察，不将原失败 screen 改成 PASS。

实际逻辑 Authority 应用序号按每 case 的 Last 只计一次，共 65,460；36 副本的 Authority journal physical copies 为 196,380，Raft committed command physical copies 另为 196,380，副本不重复充当逻辑操作。SDK 写/full_read/warmup/sample 动作为 24,960，E2E 逻辑操作保守上界为 90,420，仍低于原 100,000 子预算；raw syscall log 行不作为 file operation。

计入前后两轮 micro 各259,638、两阶段功能预算上界40,000、12,768 个保留 regular files 与实际 E2E 上界，累计逻辑 files/operations 上界为 **662,464**；只将 Authority 序号替换为其 physical copies 的替代口径为 **793,384**，均低于原1M cap，预声明累计上界672,044未更改。12k measured files+768 warmup files、768 directories及 backend object files checkpoint 总和76,608另报，checkpoint 不是瞬态峰值证明；功能40k是声明的保守预算，并非每条内部 RPC 的实计。

独立观察另于 UTC `2026-11-28T16:48:36.506169+00:00` 未见精确 owned 身份、literal E2E ELF 进程及记录端口监听，仅限单次切点。RF3证据核对冻结 producer 的 path-set/hash 实现、实际 checkpoint 和完整数据读回；未另外保留独立 per-path digest 清单或每 API durable ACK receipt transcript，也未再遍历 payload。资源计数是 sampled /proc，不能解释为设备I/O或完整阶段寿命。

## 两轮生产恢复与独立 RPC 修复

首轮 root 把 manager.go 恢复为 bf2 原字节，生产/module 与该轮 clean baseline 相同，仅新增保留测试；`restored-to-baseline-v1.json` 绑定1416/acdf6f…，它记录当时准备状态，不能当作最终 QA PASS。该轮 session77398 实际只完成以下三行便终止，后续 race/vet/build **未执行**：

| 首轮恢复 gate | wall seconds | exit |
| --- | ---: | ---: |
| gofmt | 0.034613822 | 0 |
| writerlease affected | 12.827440691 | 0 |
| root full | 69.512406925 | 1 |

`restored-qa-v1/full.log` SHA `94ea5100aea054c38bea250b7feb2a0df22708b98bf6c4622e9d711b4dbb1368` 保留原 `TestEventualMetaRuntimeOfflinePeerCatchupAndRestart/native` line285 失败：target17、Ack15、`resource_exhausted: RPC inflight limit reached`。`post-rejection-restored-qa-failure-cut-v1.json` 记录该三行与原失败，不能称“六项恢复已通过”。候选9631的17QA也不覆盖此 acdf cut。

随后独立 [RPC 完成交接修复](rpc-response-retirement-20261129.md)在独立 worktree/commit完成，已提交并FF主为 `f9e0b7ae8be426d5ab3c900925ef7fdaa383ce9d`，1416/465bc 与所测输入一致。旧 handler 可先发布终端 response，再由 defer 退休 active 的静态交错与原症状相容，但原 full 运行未直接跟踪该内部调度；独立旧 observer-only 真实断言失败才给出受控实证。该步修复、17QA/八网络门禁及独立审核都保留自己的来源，不把原 acdf 失败改写为 PASS。

最终 main 基于 clean f9，所有 production Go/module 与该提交逐字节相同；唯一新增 Go 为330行 `acquire_planning_test.go`，共1417输入 canonical `fde430a9ea62cf1d9fbdf1ca6ac0e9386d2dd43819aa90e121cd1a5d1715689b`。`final-restored-ready-v1.json` 和 source-before/after绑定此来源。当前 [Acquire](../fs/cluster/writerlease/manager.go) 继续 scalar Transact 内 cloneState 后规划；没有生产 planAcquire helper。本步待提交内容仅为该测试和18MD，没有任何生产优化修改；不预填本次提交号或声称主树 clean。

新来源的六项恢复 QA session4184已全部 terminal exit0，逐行源码冻结稳定：

| 最终恢复 gate | wall seconds | exit |
| --- | ---: | ---: |
| gofmt | 0.034656364 | 0 |
| writerlease affected | 13.895542243 | 0 |
| root full | 72.569554661 | 0 |
| writerlease race | 16.734560331 | 0 |
| root vet | 1.996525738 | 0 |
| pure Go build | 1.257321715 | 0 |

环境为 GOWORK=off/GOMAXPROCS=4，normal CGO0、writerlease race CGO1；TMPDIR仍为disk4/tv32，GOCACHE为原disk4路径。`final-restored-qa-v1/results.json`保存实际argv/env/exit、source及log SHA；该次产品构建 ELF SHA `98d1d3ec288e5dcab4bb672dad4bc4cff5187096ac36633f1710486e4eb10f36`，只执行必要 build，未作为产品/网络/性能运行。最终六项独立审核已完成，不能扩大成新1417来源的17项网络资格。

`final-restored-completion-audit-v1.json` 为17/17检查、38引用、零失败，SHA256 `397b8c78d15816e12dde87563af066115901080cae81c9db90a404925e23e78e`；六项wall合计106.488161052s。独立审核逐Git blob证明f9全部1416个Go/module输入与主树原字节相同，唯一额外文件为原330行测试，source-before/after/main均1417/fde430…。真实主ELF经readelf核验Go1.26.0、CGO_ENABLED=0、-trimpath=true，`vcs.revision=f9e0b7ae8be426d5ab3c900925ef7fdaa383ce9d`、`vcs.modified=true`；只为必要构建留证，未运行产品。它与隔离RPC步骤四份无VCS字段的QA ELF是不同构建，不能混写。

候选源码 tar、独立 ELF、micro、候选17QA、全部12case、原 verifier FAIL、首轮 acdf full FAIL 和独立 RPC 修复来源均留存。后续性能工作优先实际同步事务路径及可测成本，并先为未来合法 committed-range Apply 建立正确的验证模型；本步没有新优化或提速资格。条件 checkpoint仅为静态方向，尚未实施或验证；不降低Sync/quorum/RF3，不复活已拒的借用规划、R/U候选，不把组件分配下降替代新的真实门槛。验收边界见[总表](multiwriter-acceptance-matrix.md)、[环境](multiwriter-environment.md)和[最终报告](multiwriter-final-report-20261124.md)。
