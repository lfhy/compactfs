2026-12-04 state8 初始化转换的 ConfigDigest v2 现在绑定恢复/回滚所用静态路径与 per-member maps；旧无版本 state8 在读写前 fail closed，旧 state1..7 不变。见 [记录](../docs/hashicorp-transition-path-binding-20261204.md)。

2026-12-04 Auth checkpoint preflight只读核对source capture、停止源和checkpoint的sequence/ReplicationDigest，真实normal/race三进程回归通过；不扩展为分布式fence或serving权限。见[记录](../docs/auth-checkpoint-stopped-source-preflight-20261204.md)。

2026-12-04 `alignRaftNodeRegistration` reuses validated aligned-heartbeat bytes, while register and epoch/incarnation drift still install the gate and re-encode. Package normal/race tests passed; no end-to-end throughput claim. See [record](../docs/meta-registration-heartbeat-reuse-20261204.md).

2026-12-04 weighted Auth live-stale veth 窗口 normal/race 已真实验证；记录为同宿主网络门禁，不提升跨机、掉电或正式性能。见[记录](../docs/auth-weighted-live-stale-netns-20261204.md)。

2026-12-04 保留当前 Meta iptables/netns 多数派实测 normal/race 原始日志和资源边界；不把该门禁写成跨机/掉电/正式性能。见[记录](../docs/meta-iptables-network-isolation-20261204.md)。

2026-12-04 old/current coordinator 现在在任何 legacy/current 启动前执行严格 disk2/disk4 root admission；保留原 floor/实际矩阵边界，不把 harness 修复写成性能通过。见[记录](../docs/old-singlewriter-root-guard-20261204.md)。

2026-12-04 交接更新Auth captured source/raw checkpoint/真实native ID及停止源executor链路与1739输入最终门禁；保留外部drain/目标启动/started rollback及性能物理OPEN，不重复实现已参数化verifier。 见[实现与实测](../docs/auth-authority-source-checkpoint-20261204.md)。

2026-12-04 交接分别记录旧gate deadline、raw Apply受控负例、实际native Verify及串行产品范围；保留冻结源码/ELF/所有失败，不把未覆盖的远端FSM/换主列为闭合。 见[修复与实测](../docs/authority-migration-quiesce-lock-order-20261204.md)。

2026-12-04 source capture与membership v2已进入主树集成/真实产品验证；原CLI TOML及新bounds夹具失败保留。交接按最终冻结输入和完整门禁记录，不能提升为全源operator或性能/物理完成。 见[实现与实测](../docs/weighted-source-capture-20261204.md)。

2026-12-04 记录 Files proof 真实排队写锁死锁、原源码负控与 callback 范围修复；source capture 草稿保持未集成/未执行，不冒充完整源切换。见[记录](../docs/files-quiesce-proof-writer-lock-20261204.md)。

2026-12-04 本步证据根cpfs-coordinator-kill-20261204-0cedkrmw；root唯一Go/gofmt/product执行者，代理仅私有草稿及审计。边界kill与publication/Sync/物理故障严格区分，保留每版失败源码、ELF、日志。 见[进程恢复与验证](../docs/hashicorp-coordinator-process-recovery-20261204.md)。

2026-12-04 本步根 cpfs-rollout-transition-20261204-ij9keppa；root唯一执行Go并冻结每版源码/ELF/日志，子agent只交私有草稿/审查。保留源夹具范围，不用state8局部接线提升完整源生命周期/物理或性能资格。 见[实现与验证范围](../docs/hashicorp-rollout-initialization-transition-20261204.md)。

2026-12-04 本步证据根cpfs-activation-intent-20261204-85oz7846；固定激活intent作为原coordinator恢复缺口的必要独立实现，未接state8。保留focused编译失败、各版源码/ELF/日志与最终门禁，不把局部恢复写成整体转换完成。 见[实现与实测记录](../docs/hashicorp-activation-transition-intent-20261204.md)。

2026-12-04 root唯一执行Go，本步1698输入冻结；保留focused-v1/v2追赶FAIL、v3夹具误报与v4及主门禁独立记录。新whole proof不冒充coordinator授权，/data1与engine2不修改，每独立性能矩阵上限1M。 见[实现与实测记录](../docs/hashicorp-whole-initialization-transition-20261204.md)。

2026-12-04 本步只 root 执行 Go；1693 输入冻结，首轮真实 Meta/Auth seed-tree framing FAIL 与源码/ELF保留。修复保持原库存和产品断言，不能用新期望覆盖原证据；整体切换/性能/物理目标继续 active。 见[实现与真实验证](../docs/hashicorp-initialization-transition-capture-20261204.md)。

2026-12-04 交接本地seed-history严格lane及首轮fixture FAIL；原seed或日志压缩缺失必须记Unavailable，不刷新原source，不用最新恢复snapshot补历史。完整转换仍需authenticated全员联合consumer及fenced rollback。 见[实现与真实回归](../docs/hashicorp-seed-history-verification-20261204.md)。

2026-12-04 本步证据根 cpfs-registration-cohort-20261204-jdwg_8un；screen固定四run/12cells/2880测量+576预热，原policy与verifier/source/ELF/log留存。主树只采用同字节候选；不覆盖已执行输入，不扩大为文件/物理资格。 见[实现与固定A/B记录](../docs/meta-registration-cohort-20261204.md)。

2026-12-04 本步证据根 cpfs-serving-history-root-20261204-91dow81b，原首轮真实 FAIL、源码、完整输入、ELF 和日志保留；新版本必须重新验证，不能以静态审查或合成 codec 夹具代替真实产品资格。 见[实现与实测记录](../docs/hashicorp-serving-authorization-history-20261204.md)。

2026-12-04 本步证据根cpfs-follower-proof-root-20261204-xcywq5st；所有执行版本及失败原件保留，最终源码绑定attempt-v6和1677整仓输入。只root运行Go；无性能矩阵，/data1与engine2只读约束保持。 见[接口与实测记录](../docs/hashicorp-member-state-capture-20261204.md)。

2026-12-04 release intent 与固定字节 partial retry 作为独立功能维护；原始 proof/带身份日志留 disk2 隔离目录，交接保留完整源/ELF/命令绑定。外部 proof 验证、全员 consumer、原 coordinator 和 fenced rollback 不因局部机制闭合而标完成。 见[执行与验收记录](../docs/hashicorp-serving-release-plan-20261204.md)。

2026-12-04 交接保留两次实际失败和独立 fixture commit，最终 1,663 输入完整门禁通过；下一步仍需全员转换消费者和 durable release 计划。 见[实测记录](../docs/hashicorp-initialization-application-effects-20261204.md)。

2026-12-04 Auth native snapshot fixture releases final parent listener copies after all runtime 3→5→6/revocation/digest assertions and before original 8s serial stop/join. Original integrated race join FAIL is retained; logs/source support a backlog path without a failure-time stack. Isolated parent plus 8 test lines normal/race/full/vet/purebuild pass on 1650 frozen inputs; production unchanged, pending effects feature excluded and needs requalification. See [record](../docs/auth-native-final-listener-release-20261204.md).

2026-12-04 Actual Meta/Auth initialization capture v1 now binds immutable product owner milestones to one complete Authority durable/native/barrier window and exposes exact authenticated admin RPC/CLI. Same-host actual product normal/race and all five main gates pass on 1,650 frozen inputs after independent Gateway fixture repair a0c828d7. Historical local observation only; transition proof for every member, initialization effect classification, durable release plan and fenced rollback and performance/physical qualifications remain OPEN. See [record](../docs/hashicorp-product-initialization-capture-20261204.md).

2026-12-04 Gateway follower test now retains its replica endpoint before Gateway/Run startup using the existing listener owner; original bind-conflict race FAIL is retained, production unchanged. Isolated parent+one-test affected normal/race/full/vet/pure build pass on1639 frozen inputs. Pending initialization capture was archived and excluded, then must be restored/requalified. See [record](../docs/metadata-replica-gateway-listener-20261204.md).

2026-12-03 Weighted Authority now preserves definite no-index preappend refusal without retiring activation; nonzero proposals and either existing unknown cause retain original ErrIndeterminate/retirement. Real old4FAIL+1positive, fixed Authority/Lease normal/race and all main gates pass on1639 frozen inputs. No API/format/Sync/quorum or throughput claim. See [record](../docs/authority-weighted-preappend-refusal-20261203.md).

2026-12-03 Weighted replication now treats a validated higher snapshot floor as a probe hint only, bounded by durable Commit/last and an owner-local search floor. Real lost-ACK old16-response loop and fixed2-response exact anchor/new two-voter quorum/full FSM/cold reopen pass normal/race; bad-hint controls retain quorum state. Main affected/race/full/vet/pure build pass, all1638 inputs frozen. ACK/Sync/format/default/API unchanged; no throughput or physical qualification. See [record](../docs/raft-snapshot-forward-floor-20261203.md).

2026-12-03 Weighted follower term-conflict scanning now stops at the first log index S+1 above committed snapshot S. Real old16HTTP fixed-loop FAIL and fixed normal/race6-response convergence/cold-reopen PASS retained, plus original fixture failures. Full affected/race/repository/vet/pure build pass; no ACK/quorum/Sync/format/API or throughput claim. Other below-snapshot forward-hint recovery and full production/physical/performance acceptance remain OPEN. See [record](../docs/raft-snapshot-conflict-floor-20261203.md).

2026-12-03 Current clean3989 SDK264 runtime diagnostic retained full reads/RF3,2complete parsed Meta/Data traces,11joined processes/14rebound ports and102artifact audit. External root preflight FAILED then shell continued: no quiet-window or overall/performance PASS, no rerun. Aggregate syscall/sched waits are diagnostic only, not ACK fractions; original Sync/quorum/RF3/fencing/Close and formats unchanged. See [record](../docs/multiwriter-runtime-trace-20261203.md).

2026-12-03 Linked File Close now retires local references under the existing topology read lock after original successful sync/opMu ownership; orphan observation stays inside that lock, and orphan fallback preserves the original write-lock recheck/reap/retry path. Actual old Create-gate timeout and predicate-outside-lock orphan negative retained; fresh affected normal/race and full test/vet/pure build all pass. No new API/format/durability or throughput qualification. See [record](../docs/core-linked-close-topology-20261203.md).

2026-12-03 Preserve frozen fused screen source/ELFs and unique audit; no additional rounds after NOT_ADOPTED. All1634baseline inputs restored to a1b527ef. Each independent matrix≤1M; historical ledgers unchanged. See [record](../docs/files-create-prepare-gate-screen-20261203.md).

2026-12-03 Handoff the weighted read peer-retirement repair with its actual old timeout/new focused normal-race evidence. Keep the clean-parent SDK216 diagnostic and source-derived independent budget separate from performance improvement; full production transition remains open. See [record](../docs/raft-read-peer-retirement-20261203.md).

2026-12-03 Handoff durable verification with actual malformed-name failure/fix and frozen source/ELF validation. Keep original fixture errors and interrupted review distinct from final gates, and leave product init/transition/coordinator/release/performance/physical acceptance OPEN. See [record](../docs/hashicorp-durable-state-verification-20261203.md).

2026-12-03 Handoff the online native verification function with exact frozen inputs, full native equality and legacy/abort compatibility failures/fixes. Keep the interrupted validation distinct from semantic failures and final successful gates; preserve all physical/operator/performance acceptance gaps. See [online verification](../docs/hashicorp-online-native-verification-20261203.md).

2026-12-03 Handoff the actual Meta process fixture with original38b6/v6 native-ahead and v10 EOF failures retained, final6ff typed cleanup/liveness correction, exact core28 parent and all1617 source bindings. Preserve fixture-only external proof and source checkpoint-copy boundaries; no complete operator rollout, physical or performance claim. See [Meta process record](../docs/meta-hashicorp-first-start-serving-process-20261203.md).

2026-12-03 Handoff native cold replay as an independent recovery fix, preserving old failures, earlier candidate evidence and exact final source/ELF bindings. Keep actual Meta process qualification separate from kernel evidence and leave full activation transition, coordinator proof consumer, fenced rollback, physical and performance gates explicit. See [cold replay record](../docs/hashicorp-native-cold-replay-20261203.md).

2026-12-03 Handoff actual Auth v2 process mechanism separately from unimplemented external transition consumer and Meta qualification. Preserve initial fixture FAIL, frozen two-test-file transfer, full1597 source equality, normal/race and main gate results; do not commit credentials/raw process configs. See [record](../docs/auth-hashicorp-first-start-serving-process-20261203.md).

2026-12-03 User clarified the cap: at most 1,000,000 file objects/operation records **per independent benchmark matrix**. This supersedes the historical cumulative-budget requirement below. Keep each historical ledger unchanged; freeze and account for every new matrix, including setup/warmup/reads and native/Raft observations, before execution. Never reinterpret this as a byte limit.


2026-11-30 Handoff notes include the Files FastCDC publication consumer and its disk4-only validation. Keep the 820180 cumulative performance budget and record the CDC screen's fail-closed over-cap result; do not call mechanism tests a throughput or cross-host result.

2026-11-30 Publication kernel evidence separates local planner tests, real1voter cold-reopen prefixes and real authenticated3voter single-process transactions. Seven final QA roles complete; root1463 Go/module map matches tested source, target PGID audits joined and root commands exited0. No throughput claim; future performance prior remains820180. See [publication batch](../docs/placement-publication-batch-20261130.md).

2026-11-30 CPU evidence is frozen under3hezf4r4 with36/36 checks; actual product6a020de3 remains distinct from current mixed-batch kernel. Carry cumulative820180 including all profile observations; do not substitute CPU sample shares for ACK-wall causes. See [CPU evidence](../docs/multiwriter-cpu-diagnostic-20261130.md).

2026-11-30 Authority adds weighted-only explicit TransactBatch: one caller/prepare, independent original domain entries, term-bound durable Raft range and ordered native Apply/Sync. No automatic Files consumer, per-file command reduction or throughput qualification. New syscall evidence carries conservative786144 including trace/identity observations. See [implementation/evidence](../docs/authority-mixed-transact-batch-20261130.md).

2026-11-30 RPC exact-JSON writer candidate NOT_ADOPTED: fixed three-pair c1 median +3.6764% <5%, c8 +2.9146%, 712/712 integrity checks; original production codec retained. Carry cumulative747284 (including prior599310) into the next diagnostic budget. See [record](../docs/rpc-frame-encoder-screen-20261130.md).

2026-11-30 Preserve external single-check NOT_ADOPTED screen, exact old/candidate patches, original full QA and all six cases. Integrity success does not satisfy c1 throughput gate; do not re-adopt or append cases. Carry599310 into subsequent diagnostic budget.

2026-11-30 Handoff Auth native snapshot complete local combination after independent policy/sparse-WAL/producer fixes. Keep prior failures and native-ahead/public-manifest/runtime evidence; operator/migration/performance/physical remain open.

2026-11-30 Handoff producer-map repair with full runtime/cold-reopen evidence after d04a8222, retaining all partial/failed attempts and original source bindings; native Auth and performance remain separate steps.

2026-11-30 Handoff snapshot-covered WAL-gap startup fix with original old failure and independent same-host scope; producer-map/native full integration remains subsequent work.

2026-11-30 Handoff bounded Meta activation audit reason separately from Auth native snapshot/performance; keep old failure and exact long journal identity evidence.

2026-11-30 Handoff Auth first-namespace admission fix separately from native snapshot work; preserve old-code failures and exact non-header compatibility evidence, without performance claims.

2026-11-30 handoff must distinguish the new cumulative floor from old per-stage/per-domain qualification. Current 3×(1k,10k) cannot run within1M; no new benchmark was started. See [budget](../docs/old-singlewriter-cumulative-budget-20261130.md).

2026-11-29 T 私有阶段诊断已完成首次两组；v1 omitempty verifier 错误保留，v2 仅兼容省略的零值字段后复用 small 并首次执行 large。不得把 diagnostic terminal0 当性能 PASS。见 [报告](../docs/multiwriter-meta-phase-diagnostic-20261129.md)。

2026-11-29 交接记录 piggyback NOT_ADOPTED、原失败与 pending-only 覆盖闭合；主树始终原路径。后续以真实 RPC 服务端/同步事务诊断推进，原矩阵阈值、Sync/quorum/RF3及20.5397倍OPEN保持。 见[拒绝记录](../docs/raft-commit-piggyback-screen-20261129.md)。

2026-11-29 D两例私有阶段诊断交接必须保留v1 glob附件误计FAIL、v2仅重验原c1/首次c8、clean产品与patched SDK的不同源/ELF及无VCS字段事实。38k spans全ok、61项摘要审核、67966预算仅诊断；本步主树六QA已实测全部退出0，20.5397倍差距OPEN，见[报告](../docs/multiwriter-writepath-phase-diagnostic-20261129.md)。

2026-11-29 离线journal工具交接保留旧A原FAIL与独立12DB/14输入不变观察；集成仅两份build-ignore原字节，显式normal/race和六QA另绑1419输入，见[报告](../docs/multiwriter-offline-journal-verifier-20261129.md)。

2026-11-29 weighted native Applied checkpoint screen NOT_ADOPTED：固定三对 c1 中位 +2.6747598814% 未达原 5%，c8 +2.4210270531%；12k写/全读及候选17QA通过不授提速。七份生产及三份候选专用测试完整归档后撤回，当前无 RegisterDurableNative API；恢复首轮full FAIL与独立core夹具修复0e27357分开留证，最终1417/0a746538恢复六QA全部通过。历史20.5397倍差距及其余验收仍OPEN。 见[拒绝记录](../docs/authority-native-checkpoint-screen-20261129.md)。

2026-11-29 core 创建夹具交接区分原恢复 full FAIL、强制 RAM 窗口旧断言 FAIL 与独立隔离树六QA PASS；来源/ELF按实际绑定，无VCS字段不预填父hash，见[报告](../docs/core-create-publication-fixture-20261129.md)。

2026-11-29 Acquire筛选NOT_ADOPTED，本步仅保留测试及18MD；原screen/首次restore full FAIL、新f9生产来源六QA分别交接，不以新QA覆盖旧失败。原门槛/矩阵/预算保持，见[报告](../docs/writerlease-acquire-borrow-screen-20261129.md)。

2026-11-29 RPC 独立修复以 bf2 为父；定向证据已完成、完整17QA与独立审核已完成，原 Acquire screen/恢复 full 失败保持各自范围。交接仅引用源冻结和原件，不预写提交号，见[报告](../docs/rpc-response-retirement-20261129.md)。

2026-11-29 交接保留 Files 原 race 七次失败与独立夹具修复证据；Acquire候选仍未提交，原完整QA FAIL、E2E零case，修复提交后再重绑干净性能基线。勿预填本步哈希或主树clean状态，见[报告](../docs/read-unlink-fixture-order-20261129.md)。

2026-11-28 HashiCorp Bootstrap 改等真实 ReadBarrier/FSM future并在等待后复核ctx/poison，普通写仍VerifyLeader，原term/quorum/native Sync/格式保持。旧四失败叶由离线WAL两条不同seq1证实；五case×20 normal/race各100叶PASS、三overlay负控真实FAIL，完整17QA/四实际ELF/八normal-race网络门禁通过。1415输入110d4d38…冻结，无文件吞吐A/B，不修已有poison WAL，20.5397倍写差距与迁移/在线重建/跨机掉电继续OPEN。 见[实现与证据](../docs/authority-hashicorp-bootstrap-prefix-20261128.md)。

2026-11-28 parent0a51faf上的weighted Bootstrap三case静态计划已推进为真实三反例与独立correctness修复，保留activation-before-Active正控；1414输入67ed2386…，normal/race各80PASS及三机制弱化FAIL。old-v1 fixture/解析首错不覆盖，完整17QA/八项真实网络门禁通过，四实际ELF绑定，18项/47引用独立审计完成，资源仅按later单cut陈述；不扩展为poison WAL修复、普遍quorum证明或提速。 见[记录](../docs/authority-bootstrap-cut-20261128.md)。

2026-11-28 交接weighted decoder筛选NOT_ADOPTED，候选f0db…完整封存，生产回b188且5兼容tests+Fuzz保留为7f605838…；15候选QA与6恢复QA独立绑定，首编译/负控解析FAIL和三轮fuzz限制保留。真实c1−0.2922779556%/1正不授提速；下一Bootstrap仅静态三case计划。 见[记录](../docs/weighted-entry-decode-screen-20261128.md)。

2026-11-28 HashiCorp读准入交接绑定parent43d25de、1412输入6c7c7983…、完整QA/真实普通及actual-race Meta/Auth与两负控；保留首个baseline和overlay编译错误，不能把engine-only Barrier晚commit说成无WAL副作用。weighted20.5397倍差距仍OPEN。 见[实现与真实验证](../docs/hashicorp-read-admission-20261128.md)。

2026-11-28 交接新增8cd3639正式3×(1k/10k)，保留12raw/6summary和18检查原件、固定source/ELF及sidecar采样限制；10k写差距20.5397倍仍OPEN，不将证据完整性PASS说成性能已修复。 见[正式对比记录](../docs/old-singlewriter-qualification-8cd3639.md)。

2026-11-28 交接区分已采纳fresh Gate cohort与未采纳旧Acquire collector：前者三对c8+10.3548865741%/c1−0.2645906961%、772/1653项通过、实际race产品netns通过；保留真实负控和fixture失败，不追授正式/物理资格。 见[实现与实测](../docs/meta-files-gate-cohort-screen-20261128.md)。

2026-11-28 交接记录Files range screen NOT_ADOPTED、QA-v1失败/fixture修复、740/1611项受限核验及全部候选封存；新测试移隔离归档，现有仓库测试未删。不要从少事务或4.9902600961%推导达到5%。 见[筛选记录](../docs/files-acquire-range-screen-20261128.md)。

2026-11-28 WAL-only range Apply 已实现显式命令组的应用事务合并；交接保留 Files 未接线、原格式/Sync/未知 cleanup 与真实门禁范围，不能把事务计数称吞吐资格。见 [报告](../docs/authority-wal-range-apply-20261128.md)。

2026-11-28 当前工作已提交至 `67555c2`：bounded apply prefetch、migration destination flock、inventory parent-path guard、当前 netns 与 target rehearsal 证据均已更新；所有结论仍限定本机/同宿主边界，不能写成默认 HashiCorp 生产切换。

2026-11-28 HashiCorp SecureTransport 证书 pin 唯一性已修复：本地 leaf fingerprint 纳入全成员重复检查，复用本地证书的远端成员配置拒绝；见 `docs/hashicorp-transport-cert-pin-uniqueness-20261128.md`。

2026-11-28 当前 `c347b72` weighted/HashiCorp veth/netns normal/race 四门禁已实测通过并清理为空；仅同宿主 Linux 证据，不能写成跨机、掉电或默认 engine 切换。见[记录](../docs/meta-auth-hashicorp-netns-current-c347b72.md)。

2026-11-28 `fc29951` 的 disk4 smoke 回归成功（write c1/c2 99.430/121.689 ops/s，0 failures），只作同宿主方向性证据；报告和 SHA 见 `../docs/core-create-durable-generation-current-smoke-20261128.md`。

2026-11-28 修复 durable Create 暴露的 external pre-drain 回归：`commitExternal` 只 invalidate durable 标记再执行原 Sync，恢复 post-publication failure、retry 和 History read rounds；与 Hashi snapshot 优化分开提交。见[记录](../docs/core-external-pre-drain-after-durable-create-20261128.md)。

2026-11-28 HashiCorp admission 的 Node.Status 预检重复读已删，VerifyLeader/ReadBarrier 后的快照复用仅减本地状态锁读；完整 authority normal/race 待提交前门禁完成，不能写成默认 weighted 或整体吞吐收益。见[记录](../docs/hashicorp-status-snapshot-reuse-20261128.md)。

2026-11-27 `243277f` 严格 CreateFile durable-generation 优化已提交并通过完整门禁；disk4 A/B 的 `write-c1/c2` 观察值改善但仅一对成功运行，候选首跑 Data 503 原件保留，不写成正式性能资格。见 `../docs/core-create-durable-generation-ab-20261127.md`。

2026-11-27 direct.prepare 同 RPC 读证明候选筛选未采纳：主树保持原 fresh Gate/fresh RF3 与1384/e5a，私有候选仅留disk4；局部轮数变化不作吞吐、事务或生产API结论。见报告 `docs/direct-prepare-read-proof-screen-20261127.md`。

2026-11-27 Acquire cohort候选未采纳：三对c1/c8中位观察−0.579312%/+0.518242%，未达预声明5%；36DB无可观察整轮事务减少/多请求合批证明，完整QA/产品/首审PASS不能称提速。候选6prod+5newtests仅留disk4，当前Authority/Acquire生产仍single。 见[未采纳筛选](../docs/writerlease-acquire-cohort-screen-20261127.md)。

2026-11-27 V独立修复eventual重启测试EADDRINUSE：原U full失败和所有原件保留，V定向/负控/root完整门禁已完成；不以测试端口修复声明写性能改善。U仍待新HEAD/source-v2与完整重测。 见[端口所有权修复](../docs/metadata-replica-listener-ownership-20261127.md)。

2026-11-27 交接区分 R 被拒绝的性能候选与 S 独立正确性修复：R1380/AB1377输入与S1377输入分别绑定；三对c8+3.80%未达5%不改门槛。新真实重入 FAIL 推翻原静态无block的总体覆盖，原件、scope retraction和所有失败保留；数据只在disk4。 见[准入修复](../docs/authority-admission-cut-20261127.md)与[拒绝筛选](../docs/placement-native-atomic-screen-20261127.md)。

2026-11-27 [publish_commit筛选](../docs/direct-publish-commit-lock-screen-20261127.md)NOT_ADOPTED；候选55c map/原首审/两轮产品与325索引保留，主树恢复1376基线输入。交接不能将确定性namespace进展用例或1553检查PASS说成提速，所有数据仅disk4。

2026-11-27 [Files状态锁筛选](../docs/files-state-wakeup-screen-20261127.md)未采纳，所有候选/负控/产品/三对A-B及W等待诊断留disk4；主树恢复原Go/module1376输入。交接必须记录qualification PASS与screen未过，不以局部解锁即唤醒宣称提速。

# .agents：研发交接

继承[根开发约定](../AGENTS.md)。当前进度、恢复步骤和未解决问题保存在 [note](note/CURRENT.md)。提交记录只引用父提交或上一已完成提交，当前笔记提交使用 `git log -1 -- .agents/note` 确认，避免在提交内容中自引用 Git 哈希。不要复制隔离测试目录中的凭据或完整配置。
2026-11-28 `utils/raft.applyCommitted` 已加入有界 raw WAL range prefetch：一次 bbolt View 后仍逐条 decode/checksum/Apply，保留 applyMu、snapshot frontier 和 fail-closed 语义；只记录本地读事务优化，未宣称端到端吞吐。见 `../docs/raft-apply-range-prefetch-20261128.md`。
2026-11-28 Authority migration Execute 已补 destination-existing 路径的 engine flock，修复重复验证绕过本机 ownership-check 的竞态；锁只覆盖检查，不是运行时 fencing。见 `../docs/authority-migration-destination-lock-20261128.md`。
2026-11-28 当前 `b9e5a74` weighted/HashiCorp veth/netns normal/race 四门禁已重新实测通过并清理为空；weighted 22.874/36.336s，HashiCorp 1.306/2.300s。仅同宿主 Linux，不能写成跨机、掉电、默认 engine 或 migration rollout 证据。见 `../docs/meta-auth-hashicorp-netns-current-b9e5a74.md`。
2026-11-28 `b9e5a74` HashiCorp target-state rehearsal normal/race 在 disk4 通过（1.181/2.239s），覆盖三成员 materialize、重启/替代选主、inventory 与 rollback quarantine；只属同宿主 lifecycle，WAL/native conversion、operator drain/fence、跨机、掉电和默认 engine 仍 OPEN。见 `../docs/authority-hashicorp-target-rehearsal-current-b9e5a74.md`。
2026-11-28 HashiCorp target inventory path now rejects final/ancestor symlinks before read/publish/transfer preflight; redirected parent regression passes and outside tree stays untouched. This is local input hardening, not runtime fencing. See `../docs/hashicorp-inventory-parent-path-guard-20261128.md`.
2026-12-04 Files batch close reuses the already sorted inode lock order for reverse unlock; focused/full normal and race pass, no new throughput qualification. See [record](../docs/files-publish-close-lock-order-reuse-20261204.md).

2026-12-04 HashiCorp mTLS `verifyPeer` now rejects a non-matching peer incarnation before Raft payload delivery; same-host socket and three-process evidence is recorded in [transport incarnation binding](../docs/hashicorp-transport-incarnation-binding-20261204.md).

2026-12-04 首启 transition leader hint 增加 `Consensus=hashicorp-raft` 预检，错误 weighted/paired endpoint 在 proof/capture 前拒绝；见 [记录](../docs/hashicorp-transition-leader-consensus-gate-20261204.md)。

2026-12-04 HashiCorp offline target-state transfer now rejects source/destination inventory paths inside either member-state tree before writes; see [record](../docs/hashicorp-state-transfer-inventory-isolation-20261204.md).

2026-12-04 state8 pre-start rollback now fails closed on per-member activation release/Complete artifacts in destination or quarantine maps; see [record](../docs/hashicorp-transition-partial-activation-rollback-20261204.md).

2026-12-04 Current HEAD `1b728f7a` real same-host Authority netns/veth gates passed normal/race; see [record](../docs/authority-hashicorp-netns-current-1b728f7a.md).

2026-12-04 Current HEAD product Meta HashiCorp netns/veth gate passed with real ELF and three Meta/three Data; see [record](../docs/meta-hashicorp-netns-product-current-1b728f7a.md).
2026-12-04 state8 orphan activation-attempt rollback guard is recorded as local fail-closed evidence; no started fenced/operator/cross-host/power-loss qualification. 见[记录](../docs/hashicorp-transition-orphan-activation-attempt-20261204.md)。
2026-12-04 MigrationRollout current source-fence reread is recorded as a local stale-evidence guard; operator drain, cross-host, power-loss and formal performance remain open. 见[记录](../docs/migration-rollout-current-source-fence-20261204.md)。
2026-12-04 legacy weighted source fence ID reuse is recorded as rollout identity wiring; no operator or physical qualification. 见[记录](../docs/migration-rollout-source-fence-id-20261204.md)。
2026-12-04 whole-transition leader-window history/tree binding recorded; cross-member local logs remain scoped, no serving or physical qualification. 见[记录](../docs/hashicorp-whole-leader-window-history-20261204.md)。
