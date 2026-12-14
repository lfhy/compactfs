2026-12-11 Current-HEAD group-commit screening handoff must preserve clean `615aa1fc`, identical product/client/harness SHAs, separate fresh clusters, off→on order, exact 10k/c8 workload, wall/percentile/throughput deltas, zero-failure/full-readback/RF3/cleanup gates, 1M-per-matrix scope, shared-domain explanation, default-off decision and all non-formal/non-cross-host boundaries. See [record](../../docs/writepath-group-commit-current-head-615aa1fc-20261211.md).

2026-12-11 RPC read-buffer handoff must preserve the two clean commits/trees, runner-built ELF hashes, rejected no-build preflight, eight-cell order and per-arm four-cell median, all correctness/readback/`durable_closed`/lane-overlap/RF3/cleanup gates, load drift, the small 1.5–1.6% wall/throughput effect, and the same-host/non-formal boundary. See [record](../../docs/writepath-rpc-reader-buffer-ab-20261211.md).

2026-12-11 Mixed auto profile handoff must preserve that the wrapper only forwards the existing default-off scheduler switch for `--profile mixed`, records the actual offset in the plan, and does not imply a product default or measured result.

2026-12-11 Mixed c32 A/B handoff must preserve the clean source and single ELF, four-cell order, exact matrix, per-cell full-readback/durable-closed/lane-overlap/RF3/cleanup gates, per-lane percentiles, paired medians, load windows, evidence hashes, default-off decision and the non-randomized/non-cross-host boundary. See [record](../../docs/writepath-mixed-c32-current-head-b1faa1e3-20261211.md).

2026-12-11 Started-rollback failover handoff must preserve the exact `quarantine_partial` checkpoint state, old/replacement leader and term, five-voter transition, same-root restart, exact six-member applied-cut convergence gate, full lifecycle/reverse continuation, three-round and race outcomes, log/record SHAs, and same-host-only boundary. See [record](../../docs/started-rollback-control-leader-failover-20261211.md).

2026-12-11 Exact-ELF soak handoff must preserve source/ELF SHA, PASS/FAIL counts, elapsed wall, cleanup and the explicit non-current-HEAD boundary. See [record](../../docs/direct-session-3000-soak-exact-elf-1f76fdbb-20261211.md).

2026-12-11 Current-HEAD HashiCorp/started-rollback evidence must bind exact product/test SHAs, current leader/term/applied values, six-member control and reverse cuts, and all residual distributed OPEN items. See [record](../../docs/hashicorp-started-rollback-current-head-3679f31d-20261211.md).

2026-12-04 网络交接区分 Meta iptables 与 Auth weighted live-stale veth 两个真实多进程门禁；均不替代跨机/掉电。见[记录](../../docs/auth-weighted-live-stale-netns-20261204.md)。

2026-12-04 网络证据须区分真实 Meta iptables/netns 与 weighted Auth 尚缺的 live-stale veth 窗口，均不替代跨机/掉电。见[记录](../../docs/meta-iptables-network-isolation-20261204.md)。

2026-12-04 本步是独立 coordinator 证据完整性修复：宽根/allow-any/symlink 在 build/workload 前拒绝；脚本回归不启动产品。性能矩阵上限仍按每独立矩阵100万完整预算。见[记录](../../docs/old-singlewriter-root-guard-20261204.md)。

2026-12-04 本步区分72叶单测、另行focused产品与最终normal/race两实际源流程；提交前冻结ELF/source不标成clean HEAD性能资格。100万按每独立矩阵，完整上界未证明不跑性能。 见[实现与实测](../../docs/auth-authority-source-checkpoint-20261204.md)。

2026-12-04 迁移quiesce争用修复必须绑定旧新同字节测试、原native Verify、typed-zero proof、独立exact-cut及同canonical重试；所有未覆盖远端FSM/换主/完整source operator保持OPEN。 见[修复与实测](../../docs/authority-migration-quiesce-lock-order-20261204.md)。

2026-12-04 source capture交接必须记录真实3Meta/RF3与3Auth、production CLI私有工件/StopWait/AtSource，以及Auth并发quiesce锁序尚未资格；不再沿用“仅未编译草稿”作为当前状态。 见[实现与实测](../../docs/weighted-source-capture-20261204.md)。

2026-12-04 交接须区分实际旧源死锁与最终门禁；新 callback scope 仅本地生命周期，source capture/membership v2 仍为独立未验证草稿。见[记录](../../docs/files-quiesce-proof-writer-lock-20261204.md)。

2026-12-04 协调器phase-boundary OS SIGKILL记录须含PID/phase/exactsignal/Wait/pipe reader回收，恢复继续原四工件/plan/time/completion；不能从此推导中途grant、完整source operator或物理资格。 见[进程恢复与验证](../../docs/hashicorp-coordinator-process-recovery-20261204.md)。

2026-12-04 state8恢复必须保留原intent/inventory/whole proof/plan/AuthorizedAt/completion；release_pending有业务可能，缺grant不可作零写判断。独立性能矩阵上限1M，不沿用累计账本阻断后续新矩阵。 见[实现与验证范围](../../docs/hashicorp-rollout-initialization-transition-20261204.md)。

2026-12-04 交接应先恢复原activation intent/raw inventory/time，已存在intent不能重新Inspect；之后仍需原authenticated whole proof、fixed AuthorizedAt/serving plan与release_pending。部分释放错误不能推断零mutation；独立基准矩阵上限1M，本步未跑性能矩阵。 见[实现与实测记录](../../docs/hashicorp-activation-transition-intent-20261204.md)。

2026-12-04 交接须区分新whole认证采集/语义验证与尚未接线的activation intent/state8/release_pending；partial/business后只能恢复原proof/time/plan。原失败/源/ELF保留，不能用整轮重采或刷新inventory凑通过。 见[实现与实测记录](../../docs/hashicorp-whole-initialization-transition-20261204.md)。

2026-12-04 交接区分本地联合 producer 与 authenticated whole-target consumer：首轮漏 snapshots/ framing 的实际 FAIL、修复后完整门禁和资源范围分别保留；后续原 proof/time/plan 的 partial resume 不能在业务后重采样。 见[实现与真实验证](../../docs/hashicorp-initialization-transition-capture-20261204.md)。

2026-12-04 seed-history交接保留首轮普通5.267306s FAIL与fixture-only namespaceCommit修正，最终实值绑定源/ELF/log。该API无性能矩阵；每独立矩阵上限1M对象/操作，整体目标保持active。 见[实现与真实回归](../../docs/hashicorp-seed-history-verification-20261204.md)。

2026-12-04 交接须保留bootstrap screen的C1首轮+12.156532%及两轮并发收益，不能仅摘C16当全局性能。每独立矩阵≤1M对象/记录，当前3456 RPC；完整old/current文件矩阵与整体生产转换仍分开验收。 见[实现与固定A/B记录](../../docs/meta-registration-cohort-20261204.md)。

2026-12-04 交接区分本地 authorization-attempt history 与完整 held/control/whole-target proof；记录实际失败和最终源码/门禁绑定。每独立基准矩阵上限1M对象/记录；本步未运行性能矩阵。 见[实现与实测记录](../../docs/hashicorp-serving-authorization-history-20261204.md)。

2026-12-04 交接须保留首次两FAIL与v3/v4 busy拒绝、v5静止窗口局部0、v6最终五门禁实值，不能把新报告当full转换证明；每独立基准矩阵上限1M对象/记录，历史累计账本不再作该上限。 见[接口与实测记录](../../docs/hashicorp-member-state-capture-20261204.md)。

2026-12-04 恢复 release 只能用原 plan 和完整 root map，不能因错误或 release_pending 假定零业务/删除部分授权。保留原 completion、静态链和新 plan/.complete；独立性能矩阵上限为用户确认的 100 万对象/操作记录，不沿用历史累计数阻断新矩阵。 见[执行与验收记录](../../docs/hashicorp-serving-release-plan-20261204.md)。

2026-12-04 只将初始化应用效应局部项闭合；完整控制/held 历史、全员证明、原 coordinator 读回、release_pending/部分授权恢复与 fenced rollback 继续 OPEN。 见[实测记录](../../docs/hashicorp-initialization-application-effects-20261204.md)。

2026-12-04 Auth native snapshot fixture releases final parent listener copies after all runtime 3→5→6/revocation/digest assertions and before original 8s serial stop/join. Original integrated race join FAIL is retained; logs/source support a backlog path without a failure-time stack. Isolated parent plus 8 test lines normal/race/full/vet/purebuild pass on 1650 frozen inputs; production unchanged, pending effects feature excluded and needs requalification. See [record](../../docs/auth-native-final-listener-release-20261204.md).

2026-12-04 Actual Meta/Auth initialization capture v1 now binds immutable product owner milestones to one complete Authority durable/native/barrier window and exposes exact authenticated admin RPC/CLI. Same-host actual product normal/race and all five main gates pass on 1,650 frozen inputs after independent Gateway fixture repair a0c828d7. Historical local observation only; transition proof for every member, initialization effect classification, durable release plan and fenced rollback and performance/physical qualifications remain OPEN. See [record](../../docs/hashicorp-product-initialization-capture-20261204.md).

2026-12-04 Gateway follower test now retains its replica endpoint before Gateway/Run startup using the existing listener owner; original bind-conflict race FAIL is retained, production unchanged. Isolated parent+one-test affected normal/race/full/vet/pure build pass on1639 frozen inputs. Pending initialization capture was archived and excluded, then must be restored/requalified. See [record](../../docs/metadata-replica-gateway-listener-20261204.md).

2026-12-03 Weighted Authority now preserves definite no-index preappend refusal without retiring activation; nonzero proposals and either existing unknown cause retain original ErrIndeterminate/retirement. Real old4FAIL+1positive, fixed Authority/Lease normal/race and all main gates pass on1639 frozen inputs. No API/format/Sync/quorum or throughput claim. See [record](../../docs/authority-weighted-preappend-refusal-20261203.md).

2026-12-03 Weighted replication now treats a validated higher snapshot floor as a probe hint only, bounded by durable Commit/last and an owner-local search floor. Real lost-ACK old16-response loop and fixed2-response exact anchor/new two-voter quorum/full FSM/cold reopen pass normal/race; bad-hint controls retain quorum state. Main affected/race/full/vet/pure build pass, all1638 inputs frozen. ACK/Sync/format/default/API unchanged; no throughput or physical qualification. See [record](../../docs/raft-snapshot-forward-floor-20261203.md).

2026-12-03 Weighted follower term-conflict scanning now stops at the first log index S+1 above committed snapshot S. Real old16HTTP fixed-loop FAIL and fixed normal/race6-response convergence/cold-reopen PASS retained, plus original fixture failures. Full affected/race/repository/vet/pure build pass; no ACK/quorum/Sync/format/API or throughput claim. Other below-snapshot forward-hint recovery and full production/physical/performance acceptance remain OPEN. See [record](../../docs/raft-snapshot-conflict-floor-20261203.md).

2026-12-03 Current clean3989 SDK264 runtime diagnostic retained full reads/RF3,2complete parsed Meta/Data traces,11joined processes/14rebound ports and102artifact audit. External root preflight FAILED then shell continued: no quiet-window or overall/performance PASS, no rerun. Aggregate syscall/sched waits are diagnostic only, not ACK fractions; original Sync/quorum/RF3/fencing/Close and formats unchanged. See [record](../../docs/multiwriter-runtime-trace-20261203.md).

2026-12-03 Linked File Close now retires local references under the existing topology read lock after original successful sync/opMu ownership; orphan observation stays inside that lock, and orphan fallback preserves the original write-lock recheck/reap/retry path. Actual old Create-gate timeout and predicate-outside-lock orphan negative retained; fresh affected normal/race and full test/vet/pure build all pass. No new API/format/durability or throughput qualification. See [record](../../docs/core-linked-close-topology-20261203.md).

2026-12-03 Handoff fused Gate fold as withdrawn:1584files/0failures, median+2.985007% below5%, exact archive and all1634baseline inputs restored. Preserve fixture/audit mistakes and scope. See [record](../../docs/files-create-prepare-gate-screen-20261203.md).

2026-12-03 Preserve old-source lost-wake failure, exact fixed sources/ELFs and original ordinary-failure backoff. Small current SDK profiling/full readback/RF3 and stopped DB accounting are diagnostic evidence only; do not convert their throughput into a causal speedup. See [record](../../docs/raft-read-peer-retirement-20261203.md).

2026-12-03 Carry forward local durable verification, strict snapshot/native proof scope and its conservative availability limits. No new performance matrix; the user cap is per independent matrix, not historical cumulative. See [record](../../docs/hashicorp-durable-state-verification-20261203.md).

2026-12-03 Keep SourceLast global and native Applied domain-local in online replay records. Explicit DTOs cannot mint startup capabilities or authorize serving. Preserve original focused/legacy/abort sources and all actual FAIL/interruption evidence, final source binding and remaining whole-target transition/release-intent blockers. See [online verification](../../docs/hashicorp-online-native-verification-20261203.md).

2026-12-03 Keep actual Meta normal/race evidence separate from prior core overlay and original test38b6: new6ff permits only typed minority cleanup EOF, explicitly leaves remote close unconfirmed, and retains healthy Close/cut/readback/auth/child-join assertions. Main affected gates must enable the opt-in test and independently verify actual logs/ports. See [Meta process record](../../docs/meta-hashicorp-first-start-serving-process-20261203.md).

2026-12-03 Preserve the actual seed/native-ahead Meta failure, old-source bbolt/native failures, precise retained-cut SIGKILL and real unsafe-rewind negative control. Only final frozen-source gates can establish completion; original fixture/harness failures remain recorded. See [cold replay record](../../docs/hashicorp-native-cold-replay-20261203.md).

2026-12-03 Auth v2 actual-product handoff preserves real weighted/native source-helper and verified checkpoint-copy scope, fixture-only external proof digest, first failed target identity configuration, subsequent actual-parent normal/race and main five gates. This does not repair the coordinator readback counterexample or qualify actual v2 Meta/physical/performance. See [record](../../docs/auth-hashicorp-first-start-serving-process-20261203.md).

2026-12-03 Final live first-start re-election main gates all exit0: Authority normal/race, full repository test, vet and pure trimpath build. Exact1596 inputs frozen (1592 parent unchanged/four modified); final v2 real3process missing/future-term negatives and same-PID new-term write pass normal/race, with old actual FAIL and prior invocation errors preserved. No complete production rollout/performance/physical claim. See [record](../../docs/hashicorp-first-start-live-reelection-20261203.md).

2026-12-03 HashiCorp first-start live re-election now validates and reuses its historical Complete after the original fresh activation path, rejects future-term evidence and missing Complete after this process has successfully activated, and preserves original canonical bytes/no-replace publisher semantics. Real old-source three-process same-PID term3→4 fails; final normal/race and main gates are recorded separately. All volume/marker formats and public APIs stay unchanged. Coordinator activation/readback, verified whole-target transition and actual product qualification remain OPEN. See [record](../../docs/hashicorp-first-start-live-reelection-20261203.md).

2026-12-03 Final first-start serving-hold main gates all exit0: affected normal/race (Authority, Files, cluster/server/Auth commands), repository test, vet and pure trimpath build. Exact1596 Go/module inputs remain frozen (1577 baseline unchanged,10 modified,9 new); complete source/log/binary hashes and fixture/failure scopes are recorded. Original activation/readback and verified whole-target consumer remain OPEN. See [record](../../docs/hashicorp-first-start-serving-hold-20261203.md).

2026-12-03 Handoff first-start serving quarantine as an independently scoped implementation, not complete rollout repair. Preserve old v1 bytes/defaults, explicit v2/state-v6 compatibility, trusted-operator proof responsibility, fixture versus real-wire/native-test scope and first failed session fixture log. Next real startup/whole-target transition consumer must retain original inventory/tamper/quorum/fencing and release-intent-before-grant ordering. See [record](../../docs/hashicorp-first-start-serving-hold-20261203.md).

2026-12-03 Authority.ObserveHashiCorp now joins a real quorum/FSM barrier, validates same-term leader and owned immutable identity, reads one persisted application/FSM/head cut, requires every registered native watermark, and consumes Node.ObserveStore under existing lifetime/apply guards. Mandatory shared bounds, owned result/digest and zero-on-error semantics are covered by real runtime tests and full normal/race/repository/vet/pure-build gates. This is a local observation only: snapshot/native-content/authorized-transition/service-ready proof remain excluded; actual coordinator activation/readback conflict stays OPEN. See [record](../../docs/authority-hashicorp-runtime-observation-20261203.md).

2026-12-03 Handoff Store/Node consistent local observation as an independent utility step, not an activation fix. Preserve exact4newGo/final1585 inputs and initial/final focused evidence, zero-error/owned/MVCC/bounds/null/layout/lifecycle tests and full main gates. Snapshot/FSM/quorum/serving remain excluded; next integrate versioned authorized transition. See [record](../../docs/raftstore-consistent-observation-20261203.md).

2026-12-03 Activation inventory seam is now REPRODUCED, superseding earlier NOT_REPRODUCED entries. Preserve v1 native-head early failure and one v2 runtime FAIL separately; normal pidfd-owned cleanup joins all resources. No production fix exists; keep exact full inventory/rollback gates and require consistent observation+versioned authorized transition. See [record](../../docs/migration-rollout-real-activation-readback-20261203.md).

2026-12-03 Preserve prepared-turnover NOT_ADOPTED exact three-pair screen and sole audit. Candidate/API stays isolated despite correctness PASS; scalar median+2.688042% fails frozen+5% threshold, no rerun. Do not relabel its4f+sole4prod B as main6867 ELF or add it to31b accepted percentages. See [record](../../docs/files-prepared-turnover-screen-20261203.md).

2026-12-03 Preserve native HeadHash old-source FAIL and fixed real weighted/public planner/executor/readback normal/race/full main evidence. Accept existing32/legacy64 heads only; no SHA256/cut relaxation. Activation inventory conflict is still only source inference: first runtime attempt stopped earlier at native planning; rebind after this independent fix. See [record](../../docs/native-migration-headhash-20261203.md).

2026-12-03 Handoff scalar create panic cleanup as an independent correctness fix, preserving old three-leaf FAIL and exact planned-token/permit ownership tests. Unified early defer leaves successful createLease handoff and consensus/Sync/format boundaries unchanged. Keep any prepared-cleanup performance candidate isolated and rebind its base before new tests/screen. See [record](../../docs/files-scalar-create-panic-ownership-20261203.md).

2026-12-03 Handoff the native/WAL suffix path with its exact prefix contracts and native Sync unchanged. Whole-file screen scalar median +5.69246% and K8 secondary +0.93210% are separate; bind source/ELF and never generalize to separated export calls or formal old/current. Preserve the superseded pre-load page-count PLAN and the explicit user-operation versus internal-page accounting decision.

2026-12-03 Preserve begin/prepare parallel NOT_ADOPTED evidence (median -0.93936%, 1/3 positive) and keep its production/test patch isolated. The next create native-prefix/WAL-suffix candidate is separate: predict Authority journal 3→2 only; retain native Apply/Sync and original prefix-failure/replay semantics. No throughput claim until independently measured.

2026-12-03 Handoff must distinguish the explicit per-Authority service scope (state v5/proof v4) from legacy state v1-v4/proof v2-v3. Retain independent real Meta/Auth evidence and the old red regression; no invented shared source cut. User clarified the 1M cap applies per independent benchmark matrix, superseding historical cumulative guards for new matrices while preserving old evidence.


2026-12-02 Handoff: optional Files batch create+writerlease is K=1..8; namespace batch at weighted Authority `seq`, leases at `seq+1..seq+K`. Preserve strict wire/capability, pre-proposal bounded cleanup/session/`pendingHandles`/`pendingFiles` reservation, Publish outside `s.mu`, close-ticket install serialization, and two-admission Gate fold only with configured `CreateLeaseAdmission`. Only clean capacity/conflict fallback; panic/unknown never replay. Tests are same-host three-voter; ownerless durable names need recovery/restart, not online rollback. Cross-host, power-loss and throughput remain OPEN. See [batch](../../docs/files-create-writerlease-batch-20261202.md).
2026-12-01 Handoff: fixed completed-runtime cold restart false rejection by deriving `verifyCut` from initializing first-start sidecar state in `hashicorpSnapshotPeersIfPresent`; static receipt/inventory still fail closed, and real three-process append/reopen/failover passes. Do not extend this to weighted WAL/native conversion, operator fencing, cross-host or power-loss.

2026-11-30 Handoff: conversion receipt startup now performs one live Authority cut readback before first activation and latches it after success; do not compare later terms to the historical receipt. Preserve explicit limits: no weighted WAL conversion, operator fence, cross-host or power-loss qualification. See `docs/hashicorp-conversion-cut-readback-20261130.md`.

2026-11-30 Handoff: MigrationRollout v4 first-start sidecar/seed binding and the Authority durable hold/release gate are implemented and tested. Keep weighted WAL/native conversion, operator fence, cross-host and power-loss claims separate.

2026-11-30 Notes for the Files CDC batch step must retain failed and corrected QA records, exact CGO/race arguments, source hashes, and the budget rejection. Never replace an invalid race invocation with a PASS.

2026-11-30 Handoff publication batch preserves original API-missing FAIL, pre-execution cmd fixture correction, final source timing and1461→1463 nested-module supplement. No callback fallback or unconfirmed records; consumer/A-B remain separate. See [publication batch](../../docs/placement-publication-batch-20261130.md).

2026-11-30 Handoff CPU diagnostic distinguishes actual6a020de3 ELF, four full-coverage profiles, small sample counts and pre/post-write activity; cumulative820180 supersedes786144 for future additive budgets. No new throughput or physical qualification. See [CPU evidence](../../docs/multiwriter-cpu-diagnostic-20261130.md).

2026-11-30 Authority adds weighted-only explicit TransactBatch: one caller/prepare, independent original domain entries, term-bound durable Raft range and ordered native Apply/Sync. No automatic Files consumer, per-file command reduction or throughput qualification. New syscall evidence carries conservative786144 including trace/identity observations. See [implementation/evidence](../../docs/authority-mixed-transact-batch-20261130.md).

2026-11-30 RPC exact-JSON writer candidate NOT_ADOPTED: fixed three-pair c1 median +3.6764% <5%, c8 +2.9146%, 712/712 integrity checks; original production codec retained. Carry cumulative747284 (including prior599310) into the next diagnostic budget. See [record](../../docs/rpc-frame-encoder-screen-20261130.md).

2026-11-30 Preserve external single-check NOT_ADOPTED screen, exact old/candidate patches, original full QA and all six cases. Integrity success does not satisfy c1 throughput gate; do not re-adopt or append cases. Carry599310 into subsequent diagnostic budget.

2026-11-30 Record native Auth image version/raw-record compatibility, gate/lock/transaction ownership and actual same-host process recovery; do not generalize validation rollback to injected Sync-I/O success.

2026-11-30 Record producer static mapping provenance, old failures and complete local process recovery; no physical or throughput claim.

2026-11-30 Record first-usable verified snapshot selection, actual-record VisitLogs and uncovered/corrupt WAL refusal; no performance/cross-host qualification.

2026-11-30 Record valid long-generation Meta activation failure/fix and actual same-process service scope; no throughput or cross-host claim.

2026-11-30 Record first-namespace Auth origin-policy regression/fix and legacy header-only repair; native snapshot and formal performance remain separate open steps.

2026-11-30 record current formal requalification budget blocker: fixed3×(1k,10k) floor1,031,097, new execute pre-build refusal, old PASS unchanged in original scope. Low floor is not qualification; performance gap remains OPEN.

2026-11-29 Auth live stale rejoin handoff records the real veth negative control and keeps cross-host, power-loss, operator fence and WAL/native conversion explicitly open.

2026-11-29 交接笔记记录 Auth HashiCorp live stale leader 的同宿主 netns/veth 负控：旧进程保持存活，重连后的第一笔 CreateNamespace 被拒绝且水位不越 replacement cut；normal/race disk4 通过。跨机、掉电、operator fence 与 WAL/native 仍 OPEN。见 `docs/auth-hashicorp-live-stale-netns-20261129.md`。
2026-11-29 Current Authority netns evidence was rerun and rebound to `21c41a95`; only owned disk4 test roots were used and cleaned.

2026-11-29 交接记录 live weighted source→HashiCorp 三成员 seed/readback/failover 的真实 normal/race 结果与同宿主边界；不把它写成 WAL/native 转换、operator fence、跨机/掉电或性能资格。

2026-11-29 交接记录 current `5a264c05` old/current 3×(1k,10k) raw 与显式 commit/tree verifier PASS；10k write 仍约 20× gap，性能优化须新 matched server-phase A/B。

2026-11-29 交接记录真实 weighted rollout bundle 的 missing/tampered/valid sidecar Step 回归；外部 Stop/Fence 未在 gate 前执行，证据限同宿主。

2026-11-29 交接记录 seed CLI 公开路径的真实 planner/reopen/membership/fence/artifact 正向与缺 sidecar 负向回归；normal/race 仅同宿主证据。

2026-11-29 本步交接记录 weighted source `raft/` planner 误拒绝的修复与验证边界；只解除 manifest 规划阻塞，不覆盖 WAL/native conversion、operator fence、跨机或掉电证据。

2026-11-29 交接记录新增 T Meta phase diagnostic：结果只在 disk4，所有 source/product/helper/reader/audit SHA 绑定；主树无生产插桩。

2026-11-29 三件套分别记录 piggyback 固定拒绝、后续实际服务端诊断与未闭合性能/资格；不把候选17QA或独立审计当采纳，不覆盖任何旧失败。 见[拒绝记录](../../docs/raft-commit-piggyback-screen-20261129.md)。

2026-11-29 D交接逐worker保存API/RPC/PUT并集与WriteAt独占；c8只列各worker min/max，不将累计作wall。原v1 FAIL、v2无c1重跑、38k全ok、停止态reader与单cut资源观察各保范围，本步六QA已实测全部退出0，见[报告](../../docs/multiwriter-writepath-phase-diagnostic-20261129.md)。

2026-11-29 journal工具记录真实bbolt格式反例/活writer锁、旧停止案例及主树六QA的不同范围；不将Tx差值当分组/提速，不把cleanup声明当运行态fence，见[报告](../../docs/multiwriter-offline-journal-verifier-20261129.md)。

2026-11-29 weighted native Applied checkpoint screen NOT_ADOPTED：固定三对 c1 中位 +2.6747598814% 未达原 5%，c8 +2.4210270531%；12k写/全读及候选17QA通过不授提速。七份生产及三份候选专用测试完整归档后撤回，当前无 RegisterDurableNative API；恢复首轮full FAIL与独立core夹具修复0e27357分开留证，最终1417/0a746538恢复六QA全部通过。历史20.5397倍差距及其余验收仍OPEN。 见[拒绝记录](../../docs/authority-native-checkpoint-screen-20261129.md)。

2026-11-29 core fixture 仅 +8/-1，730生产输入不变；交接保留原 FAIL、两类 overlay 的实际断言位置、normal/race叶计数和六QA，不扩大为产品网络/吞吐资格，见[报告](../../docs/core-create-publication-fixture-20261129.md)。

2026-11-29 交接区分候选9631、首轮恢复acdf FAIL与RPCfix后fde430六QA；只读观察判REJECTED_NOT_QUALIFIED，原screen仍FAIL。当前无借用规划生产优化或新资格，见[报告](../../docs/writerlease-acquire-borrow-screen-20261129.md)。

2026-11-29 交接须区分 RPC 新定向验证、本步17QA与独立审核、旧 acdf full FAIL 与 Acquire NOT_ADOPTED；不得相互覆盖或追授性能资格。见[报告](../../docs/rpc-response-retirement-20261129.md)。

2026-11-29 本步交接区分旧193/7失败、新两例normal/race各400 PASS与六QA；ELF无VCS字段，44项审计不授生产或性能资格。保留候选QA FAIL及E2E未执行状态，见[报告](../../docs/read-unlink-fixture-order-20261129.md)。

2026-11-28 HashiCorp Bootstrap 改等真实 ReadBarrier/FSM future并在等待后复核ctx/poison，普通写仍VerifyLeader，原term/quorum/native Sync/格式保持。旧四失败叶由离线WAL两条不同seq1证实；五case×20 normal/race各100叶PASS、三overlay负控真实FAIL，完整17QA/四实际ELF/八normal-race网络门禁通过。1415输入110d4d38…冻结，无文件吞吐A/B，不修已有poison WAL，20.5397倍写差距与迁移/在线重建/跨机掉电继续OPEN。 见[实现与证据](../../docs/authority-hashicorp-bootstrap-prefix-20261128.md)。

2026-11-28 weighted Bootstrap交接须区分三旧源码实际追加失败、activation-before-Active正控、修复normal/race各80PASS、三个overlay机制FAIL与已完成17QA/四实际ELF/八项网络门禁；18项/47引用独立审计完成，资源仅按later单cut陈述。offline Open仅证明Last/Commit，Applied在Start前为0；old-v1缺Apply配置/首JSONchunk解析错误原件保留。无新吞吐/格式或poison WAL恢复保证。 见[报告](../../docs/authority-bootstrap-cut-20261128.md)。

2026-11-28 decoder筛选交接区分micro PASS与真实c1 FAIL/NOT_ADOPTED、候选1413 f0db…与生产恢复且保留测试1413 7f605838…、15候选与6恢复QA。保留fuzzv1非全disk4/v2非coverage/v3真插桩、负控解析首FAIL及network不同cut；2499/4279审计不追授RF3全payload独立重算或物理资格。 见[报告](../../docs/weighted-entry-decode-screen-20261128.md)。

2026-11-28 本步交接必须区分候选normal-v2与编译前baseline-v1、firstinstall与clear、正常activation额外Barrier与被测读、真实closed-resource错误与fdatasync故障。1412输入完整门禁、actual-race产品和两机制负控分别留证；没有A/B吞吐资格或weighted差距修复。 见[实现与真实验证](../../docs/hashicorp-read-admission-20261128.md)。

2026-11-28 8cd3639正式对比交接必须区分12rawround、6current summary和18顶层检查；当前输入1411/4a98078a…不变，sidecar非额外独立rawstat、RF3内容全hash本批未运行，verifier旧18raw文案已记录待修。 见[正式对比记录](../../docs/old-singlewriter-qualification-8cd3639.md)。

2026-11-28 fresh Gate cohort交接必须保留seal-before-new-round证据、迟到RPC拒绝和去join负控、Close超时owner重试、1411输入SHA/ELF、3对原ns与同机scope；不能把本地attempt计数称全部Raft消息减少，Authority Tx未减少。 见[实现与实测](../../docs/meta-files-gate-cohort-screen-20261128.md)。

2026-11-28 Files collector三对screen未达原门槛，Go/module已恢复8986159的1407输入；完整候选1410输入及两个新tests留disk4。交接须保留原race FAIL、独立原ns复算、事务whole-case范围及未闭合性能/物理项。 见[筛选记录](../../docs/files-acquire-range-screen-20261128.md)。

2026-11-28 range Apply 交接须区分已实现的显式 Raft/Authority/Lease 合批与未接线的 Files collector；原日志逐项兼容、pending/取消/精确 cleanup 所有权和当前性能差距保持明确。见[报告](../../docs/authority-wal-range-apply-20261128.md)。

2026-11-28 FD交接保留raw未配对/边界/时间精度口径与v1/v2独立冻结；69/21/12/35项审核不扩展为性能或物理资格。公开Sync新I/O错误检查保留，下一步实际命令合批仍需完整门禁。见[记录](../../docs/multiwriter-meta-fd-20261128.md)。

2026-11-28 进程证据交接必须保留完整sidecar、report/summary引用及独立验算；Meta约94%只属本轮采样计数，不外推物理盘/旧raw/具体DB。首轮SDK超时与nonroot祖先权限FAIL保留，后续实现优化仍需新A/B。见[记录](../../docs/multiwriter-process-io-20261128.md)。

2026-11-27 `243277f` strict CreateFile durable generation 已完成并有 disk4 A/B：成功 pair 的 write c1/c2 wall 观察 -4.84%/-4.04%，但只是一对同宿主 smoke；候选首跑 Data 503 保留，不能称正式性能资格。见 `../../docs/core-create-durable-generation-ab-20261127.md`。

2026-11-27 direct.prepare 同 RPC 读证明候选筛选未采纳：主树保持原 fresh Gate/fresh RF3 与1384/e5a，私有候选仅留disk4；局部轮数变化不作吞吐、事务或生产API结论。见报告 `docs/direct-prepare-read-proof-screen-20261127.md`。

2026-11-27 验收措辞澄清：709218d历史百万级与dcdfbae历史旧/新PASS保持各自原范围；OPEN仅指尚未绑定当前HEAD的复验及原未闭合项，不撤销历史证据，不为本次短screen重授资格。 见[范围澄清](../../docs/writerlease-acquire-cohort-screen-20261127.md)。

2026-11-27 Acquire cohort候选未采纳：三对c1/c8中位观察−0.579312%/+0.518242%，未达预声明5%；36DB无可观察整轮事务减少/多请求合批证明，完整QA/产品/首审PASS不能称提速。候选6prod+5newtests仅留disk4，当前Authority/Acquire生产仍single。 见[未采纳筛选](../../docs/writerlease-acquire-cohort-screen-20261127.md)。

2026-11-27 [Dwait](../../docs/multiwriter-sync-wait-diagnostic-20261127.md)交接保留首FAIL、两行修复/新run路径、actual SDK窗口和source/ELF不同stamp；PASS仅诊断范围，禁以全8000作20s调用分母或猜测partial。

2026-11-27 same-cut ACK 局部去重证据与三对无收益分别交接，首次撤回曾恢复 H 1379 输入（后续独立 TLS fixture 修复增加两测试文件）；新增 K 测试移私有备份，不删除负控/原样本、不重跑首审，见[记录](../../docs/raft-samecut-ack-screen-20261127.md)。

2026-11-27 TLS fixture交接保留原恢复full双FAIL与所有负控原件；原指纹和endpoint owner未记录，只有可达缺陷及确定性测试证据。K文档park待独立修复后恢复，见[记录](../../docs/hashicorp-tls-rejection-fixtures-20261127.md)。

2026-11-27 Raft交接回归的park-run仅隔离周期救援，不能把原lostkick称永久不可用。真实CPU采样、完整测试和成本诊断各保范围，不以CPU份额充当wall等待归因，见[报告](../../docs/raft-replication-handoff-20261127.md)。

2026-11-27 namespace单Tx筛选未采纳：真实事务减少与吞吐结果分开记录，v1FAIL和v2PASS各留原件；当前生产接口及确认边界未改，见[记录](../../docs/namespace-native-atomic-screen-20261127.md)。

2026-11-27 每次失败与对应源码冻结分开保留：U旧full因eventual重启EADDRINUSE为INCOMPLETE，V独立修复通过，不倒改U原报告；恢复U须新worktree/基线/QA/product/AB绑定。 见[端口所有权修复](../../docs/metadata-replica-listener-ownership-20261127.md)。

2026-11-27 记录 clean17c 原 journal Tx→RAM/取消/同term重新激活的真实 FAIL、原native门禁有限PASS、guard-onlyFAIL及修复后0prepare/0append/fresh成功。R筛选NOT_ADOPTED与S全门禁分开；普通weighted修复不外推Bootstrap、既有diverged WAL修复或提速。 见[准入修复](../../docs/authority-admission-cut-20261127.md)与[拒绝筛选](../../docs/placement-native-atomic-screen-20261127.md)。

2026-11-27 P交接记录NOT_ADOPTED、c1−0.317%/c8−4.550%与c8 0/3正向；v2仅旧取消test同步适配，原失败/首审不改。候选655old不改+1适配+2new、main1379与AB1377三test差异及回退1376必须分开，见[报告](../../docs/direct-publish-commit-lock-screen-20261127.md)。

2026-11-27 交接须写明F通知锁候选已撤回、c1−2.157%/c8−1.124%、预声明screen未满足及两个精确负控。W新4trace strict包络与36,281项补核不能覆盖旧Q/T缺口；root所有probe/prep错误保留。下一步P长publish owner独立实现，见[报告](../../docs/files-state-wakeup-screen-20261127.md)。

2026-11-27 direct.begin交接记录6Go（3prod/2新tests/1旧调度适配）、所有失败及修订、服务端取消观测与384B完整预期；pending不作distributed lease，移交不作durable Release。后续以[最终报告](../../docs/direct-begin-lock-boundary-20261127.md)绑定root/产品/AB，不沿用旧数值。

2026-11-27 RPC交接须记录526基线重绑、v1产品/AB0build0timed、最终1373/719源码、普通及实际race三Meta三RF3产品与1540checks/928artifacts；c1 +2.10%、c8 −1.71%不得称整体提速。根补核大小写断言错误与原EADDRINUSE保留，profile严格窗口INCOMPLETE；见[报告](../../docs/rpc-frame-authenticator-20261127.md)。

2026-11-27 listener handoff 交接保留 RPC 五文件完整 park、原七包 race 端口失败与独立负控；新 fixture 父 socket 跨 kill 保留不能称 endpoint 消失，RPC AB v1仍0build/0timed，后续双方须重绑独立修复。见[记录](../../docs/hashicorp-listener-handoff-20261127.md)。

2026-11-27 proof交接必须记录5027580后的最终root/产品与AB v3来源，1368/718递归输入和1366/716 canonical计数分开；v1/v2零build/零timed保留，实际producer guard增强不改变workload。1024/624审计通过但c1 −1.85%、c8 +3.78%，不可称整体提速。见[报告](../../docs/postcommit-quorum-proof-20261127.md)。

2026-11-26 Hashi dispatch交接记录原file.sync EOF、baseline诊断create EOF和单voter129barriers机制负控三类证据；诊断patch只在隔离副本，不混production。proof14文件逐SHA完整park，独立fix先commit后恢复并双方重绑，见[记录](../../docs/hashicorp-dispatch-readiness-20261126.md)。

2026-11-26 709百万补审交接保留108输入原SHA与旧MD正文，仅顶部warning+独立sidecar；原20PASS与本轮62check的范围不同，不能当原auditor已验证权重。原worktree换HEAD及/tmp历史命令需显式提示，禁止为勘误重跑大数据。

2026-11-26 WAL-only交接保留原Apply幂等fix与nodefix前置独立commit，最终source/ELF与fac94af候选补丁绑定。Tx.ID和单条Apply优化不能叫group commit或writer ACK持久资格；六local FSM SIGKILL、真实Close、三节点产品、四case无整体收益分别记录，不隐藏c8观察回退。

2026-11-26 节点退避交接必须保留旧1s代码的确定性403/unavailable负控、短TMPDIR前后门禁和先failed再取expiry的时序；原E2E缺AuthCode事件仍未归因。独立node修复先commit，WAL-only A/B双方都重绑它，未计时计划保留。

2026-11-26 writerlease 普通 Apply 幂等与 WAL-only staged 性能改动必须分 commit；恢复修复用原 Register/Apply 的真实 Hashi 单 voter 负控验证，后续 A/B baseline 两端都包含修复。记录 seq0、forged hook、注入 Apply error 与真实 I/O 故障的区别。

2026-11-26 benchmark 权重交接必须引用逐 startup 配置绑定的历史审计：14 current raw/14 summary 均误报，42 Meta 实际等权。保留旧 PASS 事实并撤回元数据完整资格，不能把修脚本/200次 smoke 当正式旧新对比重验。

2026-11-26 pending 交接区分candidate稳定路径1笔本地事务、旧API/未applied前缀2笔与Authority两原事务；6656全stage记录中只有3200 measured write、3456 setup-only cleanup。raw voter_weights错误必须记录真实config hash，不能把诊断算术通过当全部元数据资格PASS。

2026-11-26 generation 交接记录同一旧 RPC、仍有效的 durable lease、未 FenceAll 的实际 term/activation 前进、精确 skip-callback 负控与源码恢复；不得把入口 Gate 或前台 mapping guard 当成所有后台/关闭写回的分布式 fencing。

2026-11-26 publish_commit 交接必须区分控制 RPC 数减少与 原有应用命令边界未主动合并（释放保留既有合批）；保留初次 race EOF、独立 inventory/native readiness 修复和重绑基线。A/B 先声明四 case、同配置，所有计数/清理/来源核对后才能记录观察值。

2026-11-26 HashiCorp Pending 生命周期修复交接必须区分确定性 paused-Apply 回归、旧表达式负控与触发用 race EOF；没有 retirement 事件日志不能精确归因该次 EOF，也不能把状态 Active 说成已应用或可提前确认。

2026-11-26 inventory retry 回归使用固定不同秒的 observation，禁止依靠 clock sleep/重跑掩盖；记录 full-suite 原始失败并区分源码修复与待恢复的其他功能。

2026-11-26 正式旧/current对比笔记必须区分声明3×2资格PASS、历史3×3 INCOMPLETE与仍严重落后的吞吐；不得把c=1、共享宿主和不同确认路径扩展为多Writer或跨机资格。

# note：研发记忆

继承[研发交接约定](../AGENTS.md)。每个独立提交更新阶段、验证范围和剩余边界。环境和可复现实验放在 docs，未通过和未执行分开记录。
2026-11-29 交接记录 Authority live stale rejoin 的真实 veth 负控与当前 source tree normal/race 时间；不把同宿主网络证据写成跨机/掉电/生产切换或性能结论。
2026-11-29 current-head netns evidence rebinding records both normal/race Authority-only gates and preserves the same-host-only scope; do not promote it to cross-host, power-loss, operator fence, WAL/native or performance qualification.
2026-12-04 state8 初始化转换的 ConfigDigest v2 绑定恢复/回滚静态路径与 per-member maps；旧无版本 state8 在读写前 fail closed，旧 state1..7 不变。见 `../../docs/hashicorp-transition-path-binding-20261204.md`。
2026-12-14 Handoff: the local GPU RAID0 export path now has an explicit default-off `ConcurrentWrites` capability. It only overlaps compatibility HTTP bodies through the local core raw writeback queue; no placement/direct service enables it and no same-host test is a cross-host/formal performance result. Keep the 100 MB/s GPU write target open until one post-deployment measurement is recorded.
