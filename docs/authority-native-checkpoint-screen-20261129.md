# weighted native Applied checkpoint：NOT_ADOPTED（2026-11-29）

本候选未采纳。固定三对 A/B 的 c1 中位改善 2.6747598814%，未达到预声明的至少 5%；c8 中位改善 2.4210270531%。12 case 的正确性校验和候选 17 项 QA 通过，不能覆盖主性能门槛。全部生产改动及仅用于候选的三份新测试已完整归档后撤回；主树没有新增 RegisterDurableNative API。历史正式旧/新写入约 20.5397 倍差距仍 OPEN。

隔离证据根为 `/srv/compactfs-xfs/disk4/cpfs-native-checkpoint-screen-20261129.35c2opfi`（下称 N）。所有运行数据使用 disk4 隔离目录；没有写入或清理 `/data1`，没有停止用户服务、drop host cache 或进行跨物理机、掉电试验。

## 来源与声明

| 输入 | 当前绑定 |
| --- | --- |
| 已提交基线 | `dc2205610cd9f5d39a1dbca3b603a55bca81522f` |
| 基线 canonical Go/module 输入 | 1417 项，`fde430a9ea62cf1d9fbdf1ca6ac0e9386d2dd43819aa90e121cd1a5d1715689b` |
| 基线已构建产品 ELF | `e06f0a8b1d47746dd0076020a8f0b2155ae0aeb9b224abd7ce0d3fc087377f25` |
| 候选定向测试源码 | 1421 项，`92571d243596456a088c666941ec5d86221aedf4b5eb314670096a42a5538a9f` |
| 声明 | `N/plan-v1.json`，任何本轮 E2E 样本之前冻结 |

基线 canonical 口径见 `baseline-source-canonical-v1.json`、`baseline-source-final-v1.json`，产品见 `baseline-build-binding-v1.json`。`baseline-source-v1.json` 的旧 `canonical_sha256` 使用 JSON manifest 摘要口径；`baseline-source-canonical-v1.json` 同时保留该摘要与按路径、NUL、文件 SHA 计算的源码摘要，不能把两种值当作源码变化。

以下实现描述仅指归档候选，不是当前主树。七份生产文件是 `cmd/server/ha.go`、`fs/replica/engine.go`，以及 Authority 的 `authority.go`、`weighted_authority.go`、`native_checkpoint.go`、`snapshot.go`、`local_snapshot.go`。新增三份边界测试没有删除或放宽原有测试；这十份候选文件现位于 N/withdrawn-source，完整 1421 项输入还保存在 screen-candidate-Go-module-inputs-v1.tar.gz，SHA-256 为 26d42566dfd38e4bda91160e076b8b034f23238edf68308cf0385bb7d1e2cf91。归档逐项核 SHA 后才恢复主树，见 withdrawal-v1.json。

## 实现与确认边界

原 native Apply 路径在 quorum 已持久提交后，先用一笔默认同步 Authority bbolt 事务写入原 Entry、commit decision、Last/Committed/Pending；域 Apply 完成后，再用第二笔 Authority 事务推进 Applied/DomainApplied。

候选只延后第二笔 header checkpoint：

1. 真实 expected-term weighted proposal、quorum 和 WAL Sync 保持。
2. 原 committed journal Entry 及 decision 仍先同步落盘。
3. 显式注册的 native Apply 仍把 edits 与序号 marker 放在同一目标事务，并完成真实 native Sync。
4. 只有 native Apply 成功，才发布 Authority RAM 的 Applied、DomainApplied 和 Pending=false；不能因 proposer 已取消而丢弃这个成功结果。
5. 下一笔 journal 事务写入完整当前状态时，一并持久保存前一条已完成的 Applied；新一条 command 的 native Apply 仍须单独完成。

正常成功返回时，journal/native 已耐久；磁盘 Authority header 可暂留原格式的 `Last=Committed=N, Applied=N-1, Pending=true`，而 RAM 为已完成的 N。这里的 pending 是可按 committed journal 幂等重放的水位差，不是未提交 decision，也不是允许提前确认 native 写入。没有关闭 Sync、减少 quorum、绕过 RF3、Lease/Fencing、校验或后续公开 Sync 的错误检查。

归档候选曾新增本地注册 API `Authority.RegisterDurableNative(domain, ApplyFunc)`，现已撤回。它要求成功回调已经完成真实 native Sync，且对经过外层 hash/sequence 验证的旧序号幂等。注册只在原 pre-start 位置发生，不修改持久格式或远端协议。

归档候选的 `replica.NewEngine` 仅在 `meta.HasDurableSync(base)` 为真时使用新注册；Scope 穿透到实际 base，无 Syncer 的兼容引擎仍走普通 Register。ApplyReplication 保留 edits+marker 同事务及每次成功调用的 base.Sync，包括重复回放。候选的 `registerPlacement` 接入 `Store.Apply`，其 marker 事务和 `syncIndex=db.Sync` 保持。Auth 仍使用普通 Register，未接入本候选。

延期还要求 weighted runtime 已完成启动重放与 watermark 验证、fresh contiguous commit、`Sequence>1`，且原 RAM cut 完整稳定。默认 Register、startup、第一条 seed/bootstrap、旧 journal replay、duplicate、pending、abort、WAL-only 原路径、HashiCorp 和 paired 行为保持原事务逻辑；不从生命周期 Ready 推断 quorum 或 native durability。

## 最后一条 checkpoint 的收敛

候选的 `flushNativeCheckpoint` 不维护 TTL、缓存证明或新的持久 flag。它只能在既有稳定 FSM/snapshot 边界，或 runtime 已停止并 join 后调用。读事务释放后才开启同步写事务，不递归取得 Authority gate。

它允许的唯一差额是当前 durable-native committed head 对应的一条 Applied 落后：先核对完整当前 cut、head/hash/decision 与注册能力，再从既有 journal 确认该域的前一个 committed marker。修正 Applied/Pending/该域水位之后，磁盘完整状态必须与 RAM 的持久投影一致。identity、Last/Committed、HeadHash、ahead、两条 lag、该域或其他域的 watermark 差异均拒绝，不能用 RAM 覆盖不明分叉。

| 边界 | 候选处理 |
| --- | --- |
| Export | 调用方继续持有已有 barrier；先完成 checkpoint，再输出 bbolt image，失败不得输出旧 cut |
| Quiesce | 在已有 ViewBarrier 内完成 checkpoint，再调用用户 callback |
| 本地 Raft snapshot | 在 engine 的 serialized snapshot 边界，生成并发布 payload 前完成 checkpoint |
| Close | 先停止并 join consensus/FSM，再完成 checkpoint，随后关闭 Authority DB；checkpoint 错误真实返回，DB 仍关闭 |

普通 View/Check 保留 fresh read barrier，不为每次读额外强制 checkpoint。其他完整状态事务可顺带持久已有 Applied；失败不得将未完成 native Apply 发布为成功。

Entry、hash 输入、commit/abort decision、bucket schema、Authority Version、weighted WAL 和快照 wire bytes保持原格式。进程突然退出时，旧 weighted `Node.Start` 会从保留 snapshot 之后重放全部 committed tail，native marker 幂等重试并完成 Sync，随后才验证域水位与激活；不依赖新注册能力识别一种新磁盘格式。正式旧 ELF 重开证据范围见下文。

## 已取得的机制证据

`N/focused-v2/results.json` 保留普通及实际 race test ELF 的构建、运行 argv/env、源码与日志 SHA。普通使用 `CGO_ENABLED=0 GOWORK=off`；race 使用 `CGO_ENABLED=1 GOWORK=off`。两种模式各运行 10 次重复，没有以测试 harness 的 race 标记代替 child ELF 的实际绑定。

- `N/withdrawn-source/fs/cluster/authority/native_checkpoint_test.go` 使用真实单投票者 weighted Raft 和独立 bbolt native edits/marker/Sync，核对 seq1 两笔 Authority 事务、seq2/3 各一笔、原 canonical Entry bytes、磁盘落后一条与 RAM/native 最新值。覆盖 native 早失败、Update 后 Sync 前受控错误、取消 caller 的 late Apply、默认 Register、duplicate Sync、abort，以及 Export/Quiesce/Close。
- `N/withdrawn-source/fs/cluster/authority/native_checkpoint_boundary_test.go` 对错误 cut 和域 map 拒绝覆盖；checkpoint transaction rollback 时 Export/Quiesce 不发布、Close 返回错误且关闭 DB，精确同 cut 可在原对象上重试。
- `N/withdrawn-source/fs/cluster/authority/native_checkpoint_recovery_test.go` 覆盖真实本地 snapshot、关闭重开与 tail。每种模式 10 次实际 SIGKILL 后，使用对应普通/race 的旧源码 ELF 以普通 Register 重开并重放；旧 reader 不是带新 API 的当前 ELF。该证据不等于物理掉电或跨机恢复。

`checkpoint-mechanism-clearance-v1.json` 记录 root 对上述机制结果的核查；它不是完整 QA 或吞吐资格。原生 Update 后、实际 DB.Sync 前的 sentinel 只是受控错误传播，不能称为 fdatasync syscall 注入故障。

五个 production-only overlay 负控保留在 `N/negative-controls/`，真实运行及断言失败见 `focused-v2/negative-*.log`：

| 负控 | 实际被保护的边界 |
| --- | --- |
| disable-defer | seq2 仍两笔 Authority 事务，不能冒充一笔机制已接入 |
| remove-snapshot-flush | CreateLocalSnapshot 返回后原磁盘水位仍落后；这是返回后的磁盘断言，不是直接跟踪发布前瞬间 |
| remove-export-flush | 实际输出 image 的 Applied/Pending 仍旧，不能当作稳定镜像 |
| remove-quiesce-flush | callback 看到磁盘 checkpoint 与稳定 RAM cut 不同 |
| bypass-native-apply | native Sync/marker 未推进，且受控 Sync 错误被隐藏；不能只发布 RAM 就返回成功 |

这些负控是特定机制被削弱后的预期断言失败，编译失败、SKIP 或超时不能替代它们。

## 首次失败与未完成项

`focused-initial-v1/normal.log` 原始 SHA 为 `03034a658fccd031eb25d81dd313c248875a1616a4d50643b35757c861de3c4e`。两份新 failure case 初版要求公开 proposal error 必须保留 `errors.Is(err, sentinel)`，与已有 Raft 契约不符：fatal 会取消 runtime，proposal 可能先看到 ErrClosed；公开结果保证 Indeterminate，Status 保留准确 cause。

`original-failure-assertions-v1/old-semantics.log`（SHA `0aa94d726c123482e0f9b5b8d4d1e548da1c3ae8d358334f7ffcb6cc96a52a2a`）保留 disable-defer 原事务语义下同样两例失败。修订只针对新测试：要求 Indeterminate、真实 RaftStatus.Error 含哨兵原因、Ready/Active 关闭，原 RAM/disk/native/Sync 断言全部保留；未改生产 Raft 错误映射。最终新测试 SHA 为 `879175a9b4adc7a14a04c686a9bb2100a40e8f0f2165eed66554dde593de3b1c`。

## 完整候选门禁与固定实跑

`N/qa-v1/results.json` 中 17 项全部 exit0，合计 391.786129193 秒；每步前后 1421 项输入/92571d… 不变。含 gofmt、13 包 affected/race、全量测试、vet、纯 Go/race 产品构建，以及 Meta/Auth × weighted/HashiCorp × normal/实际 race 的八次同宿主网络门禁。四个实际 QA ELF 独立保留；候选产品 ELF 为 `b0b2ac1df89c2d6a87f08a144efc91ae7108813827194fbceff817a9df6019ef`，embedded revision 为 dc22056、modified=true。五个 focused test ELF 实际均无 VCS 字段，旧 reader 的来源由 git archive/源码 SHA 和实际 API 缺席绑定，不能称 ELF 嵌入了旧 commit。

focused 独立审计 v2 为 56 checks/55 refs；v1 曾有四个审计器自身误判（nested module 输入范围与 -fm wrapper symbol），原件保留，v2 只修审计器，没有重跑或改写原测试。QA 独立审计 55 checks/86 refs。QA network before 为 7 links，原 after 为 10 links，named netns 均空；后来 UTC 18:03:27.016026 单 cut 的自有 namespace/link/四 QA ELF 进程为空，不是原 after 或连续无残留证明。原件不改。

E2E 在冻结 `plan-v1.json`、`driver-inputs-v1.json` 和最终 reader 后执行一次：三对 × c1/c8 × baseline/candidate，共 12 个 fresh case，顺序 B/C、C/B、B/C。每 case 1000 次计时写 +64 warmup，4 KiB/raw、1 MiB chunk、backend Sync(true)，三个等权 weighted Meta（priority 100/80/60）、三个 RF3 Data、独立 Auth/Gateway，GOMAXPROCS=2/GOGC=200；盐、union 计时和缓存条件不变。共同 SDK 是已冻结的旧 bf2 源码 ELF，不称为 dc22056 新 SDK。

| 并发 | 三对改善（%） | 配对中位（%） | 正向对 | 原条件 |
| --- | --- | ---: | ---: | --- |
| c1 | 3.5340966621 / −2.6406069853 / 2.6747598814 | 2.6747598814 | 2/3 | **FAIL**：须中位至少 5% 且至少两对正向 |
| c8 | 2.6512642899 / 2.4210270531 / −0.3044637640 | 2.4210270531 | 2/3 | guard 通过：中位不低于 −5% |

实际完成 12,000 写、12,000 全量读回、768 warmup 和 192 sample，所有 stage failures=0；144 DB 的前后完整 SHA、完整 Authority Entry hash/Previous/DomainApplied、Raft hard state/record checksum 与 committed command 摘要、三个 Meta 相同 journal 和 native marker 全部核对。RF3 范围是 frozen producer 的逐路径/逐对象 digest checkpoint 与 SDK 全读；独立 E2E 审计没有再次扫描 backend payload，也不提供逐 API ACK 持久回执关联。Tx.ID 只记录观察，不作整 case 固定 scalar 公式或实际分组证明；上一轮 Acquire 原 TxExact FAIL 保持。

`e2e-terminal-v1.json` 的 exit0 只代表矩阵执行完成；`e2e-results-v1.json` 原值是 success=false、NOT_ADOPTED_FIXED_SCREEN。终端 wall 222.65717656 秒，不是 write throughput 分母。E2E 独立审计 40 checks/630 refs/0 fail 的状态为 REJECTED_NOT_QUALIFIED，复算未舍入配对改善并核对实际 SDK、144 DB、proc sidecar、实际 ELF 和来源；root 再次重哈希全部 630 引用零差异，见 root-review-reference-rehash-v1.json。UTC 18:12:27.901061 单 cut 自有进程/记录端口为空；不扩大为持续或跨宿主清理证明。

原预声明预算 252768，不是实际计数。E2E Authority 逻辑序号 65460 + SDK actions 24960 =90420；加功能验证保守额度 40000 和 namespace 文件 12768，共 143188，低于声明及 1000000。Authority 物理副本 196380 与逻辑数分列，替代口径合计 274108 仍低于 1000000；dirs、backend checkpoint 路径不冒充 namespace 文件数。没有新 CPU micro 或选择性追加 case。

## 撤回与恢复验证

`withdrawal-v1.json` 记录候选完整归档和主树 Go/module 逐字恢复到 dc22056 的 1417/fde430… 输入；原有测试未删。首轮 `restored-qa-v1` gofmt/affected exit0，full exit1：`fs/core/TestCreateFilePublishesHandleBeforeTopologyMutation/unlink` 在 Engine.Update 通知后查不到 RAM dentry。race/vet/build 未执行，不能称这轮六 QA 通过。

该失败的独立诊断确认通知早于 Namespace RAM publication；既有 publication 测试允许此窗口。独立最小夹具修复 `0e27357` 已提交并合入；原断言/缺锁负控、隔离六 QA 见 [core 夹具修复](core-create-publication-fixture-20261129.md)。随后主树以 1417 项输入/`0a7465381bcd505491af90cbc10103333d609c6acd1c5f0b82b0bbf2bdf3c402` 新做 `restored-qa-v2` 六门禁，全部 exit0、前后源码不变，总 wall 220.456598970 秒：

| 最终主树恢复门禁 | wall 秒 |
| --- | ---: |
| gofmt（七份相关文件，输出为空） | 0.039176505 |
| affected（core/Authority/replica/placement/cmd/server） | 55.484658620 |
| `go test -count=1 ./...` | 66.527428394 |
| 五个受影响包实际 `-race` | 96.411628802 |
| `go vet ./...` | 0.681029540 |
| `go build -trimpath -o bin/compactfs .` | 1.312677109 |

普通 CGO0、race CGO1，均 GOWORK=off、GOMAXPROCS=4、TMPDIR disk4/tv32。最终产品 ELF SHA-256 `eda130a5ef49ddc67a3708fd75731e43e7c3033f60468a2cfd0a330984e67ec7`，实际 embedded revision 是 0e27357、modified=true（本步 Markdown 未提交）；仅构建，没有运行新产品网络或性能负载。`restored-source-before/after-v2.json`、`restored-build-binding-v2.json` 及六份原日志保留。本轮新 PASS 不覆盖 restored-v1 原 FAIL，也不把候选 17QA 当作恢复门禁。

候选源码、初版断言失败、五负控、完整 QA、12 case 原结果及被拒结论均保留。不提交半成品 API、不放宽 5% 门槛、不重跑选择性样本。下一步用受限私有 SDK 记录真实 API/RPC/PUT 阶段区间，定位一次写入的时间去向；当前仅准备，尚无结果。当前 HEAD/百万级复验、HashiCorp WAL/native conversion、operator drain/fence、RAID/EC 在线重建写、跨物理机与物理掉电继续 OPEN。
