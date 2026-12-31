2026-12-08 RAID/EC 在线重建 flow: operator supplies an external state directory → `Array.RunRebuild` unions commit-record keys from reachable members (raid0 refuses a missing member) → each key goes through the original per-object `Repair`/owner marker while serving writes keep their existing fail-closed/independent-stripe behavior → progress sidecar v1 is atomically fsynced after each key → cancel/failure resumes after the last success, completion is terminal unless `--restart`. The CLI `array rebuild` opens only array members (no metadata DB or metadata writer lock) and rejects a state directory overlapping a local member. Same-host backend/CLI evidence only; physical hot-swap, rebuild SIGKILL, degraded writes, cross-host and power loss stay OPEN. See [record](../docs/array-background-rebuild-20261208.md).
2026-12-11 Production migration rollout flow: static target runtime/address/TLS checks and a live source `status_quorum` read must all pass before the first durable rollout state and again before the prepared→stopping transition. The source read probes every Meta seed, identifies one candidate leader, confirms it through a fresh quorum barrier, pins the migration manifest source identity/engine, and mutates nothing. After Stop is durable, retries rely on fencing evidence and the checkpoint, not a live source quorum read. See [record](../docs/migration-rollout-source-quorum-preflight-20261211.md).


2026-12-07 Started-rollback retained target-proof flow: load existing target proof → reload manifest-bound completion/intent files → require each inventory digest equals durable intent → rebuild canonical proof and compare digest → advance target_stopped without target helpers → retain active Authority hold.

2026-12-07 Started-rollback closed checkpoint: validate local state and checkpoint binding → if stage is `closed`, return success without an Authority RPC → otherwise observe End and continue recovery.

2026-12-07 Started-rollback End crash resume: load `hold_ended` checkpoint → validate exact durable operation and token-absent End observation → validate checkpoint binding → persist `closed`; no End RPC, target action or token reopening is performed.

2026-12-07 Started-rollback End flow: require complete quarantine_partial → re-enter exact-token owner barrier → authenticated End → token-absent status recovery on lost response → persist hold_ended then closed. A different or active token fails closed.

2026-12-07 Started-rollback quarantine flow: verify active exact-token hold and target_stopped proof → reload manifests/inventory/maps → quarantine pending members idempotently → persist sorted quarantine_partial. Authority End remains a separate finalization stage.

2026-12-07 Started-rollback target-proof flow: verify active operation and owner_drained proof/checkpoint → re-enter exact-token owner barrier → run all target Stop/Wait boundaries → require stopped markers → read one manifest-bound inventory → retain target proof → persist target_stopped. Quarantine and End remain explicit later stages.

2026-12-07 Started-rollback owner-proof flow: load canonical operation/runtime and target identity → authenticated Status → exact-token Begin replay for an active hold → authenticated Proof → retain callback evidence and owner envelope byte-identically → persist prepared→owner_drained checkpoint. No target stop, quarantine, or End is performed by this action.

2026-12-07 Started rollback preparation flow: load durable rollout state → authenticated Authority status/fence → validate target manifest and rollback inventory → publish/reload operation token → Begin → persist HoldStarted intent. Target stop, owner proof, quarantine and End follow separately.

2026-12-07 Owner re-entry flow: started rollback calls authenticated `/v1/control` or `/v1/auth/control` Status; an exact active operation is validated and Begin is replayed to rebuild the service-local owner barrier, while an absent operation proceeds to executor-owned Begin or ended recovery.

2026-12-07 Started-rollback owner flow: explicit Authority endpoint/credentials + operation → authenticated `operation.proof` → exact fence-source identity check → callback evidence no-replace retention → canonical owner envelope no-replace retention → owner executor. No status/exit inference or serving/fence grant occurs; complete lifecycle remains open.

2026-12-07 Started-rollback helper flow: load explicit argv → resolve canonical executable → hash at descriptor load → re-hash before each Cancel/Wait exec → fail closed on replacement. This narrows a same-host TOCTOU window; it does not imply exec-FD pinning or distributed fencing.

2026-12-07 Started-rollback artifact flow: validate durable source/target inputs → create or reload no-replace operation token → authenticated Authority Begin → bind live result to durable intent/HoldStarted → hand off to owner/target executor. Response-loss retry reuses the retained token.

2026-12-07 Started-rollback intent flow: authenticated Authority Begin result → validate exact operation/fence identity → durable target/release_pending/serving state lock → publish rollback intent → later owner/target executor. No offline bbolt reopen is needed for the live binding step.

2026-12-07 Started-rollback quarantine flow: collect pending stopped proofs → reload target/Authority manifests and rollback inventory once → preflight and move all roots → persist all pending IDs; failed attempts repeat the full validation and idempotent helper. Per-member fallback remains for partial-progress callers.

2026-12-07 Current network flow evidence: owned netns/veth partitions Meta/Auth Raft peers, verifies majority-loss rejection, replacement election, stale fencing, restart/catch-up and target-stop inventory; current HEAD normal/race results are recorded separately and remain same-host only.

2026-12-07 Full started-rollback flow remains pending real artifact production: durable intent/operation hold → owner proof → target authenticated stop/helper readback → quarantine → Authority End/EndStatus. Existing fixtures stop at target markers/inventory and cannot be promoted.

2026-12-07 Started rollback target flow: explicit per-member Stop callbacks may overlap (max four), all stopped markers are joined, one aggregate inventory is read, then completion markers may overlap (max four) with deterministic manifest-order errors. The server CLI opts in; default library behavior is serial.

2026-12-07 Backup restore flow probes Data health and Meta leader stability, then uses a 5s fixture lease margin for 30ms heartbeats before the single first mutation; no mutation replay is added.

2026-12-07 Backup/restore test flow: start three Meta + three Data → Data `/healthz` all live → Meta `/replicaz` Leader/Ready/Active/VotingReady with stable LeaderID/Term 50ms → Meta `/healthz` → one-shot CreateData/write/Sync/read. No mutation retry; same-host stability evidence only. See [record](../docs/raft-backup-readiness-20261207.md).

2026-12-07 Node registration flow retains seed rotation and immediate retry; only repeated stderr diagnostics pass through a one-second suppression window and aggregate count. A successful register/heartbeat clears that diagnostic state before the next failure window. See [`../docs/node-registration-retry-log-throttle-20261207.md`](../docs/node-registration-retry-log-throttle-20261207.md).

2026-12-04 Auth checkpoint flow: canonical authenticated source capture → exact-generation read-only source DB → exact-generation checkpoint DB → sequence+ReplicationDigest equality → target-side caller may continue. No fence/serving authority is inferred.

2026-12-04 Meta registration flow: RPC decode/identity validation → current gate? return original heartbeat bytes : authenticated gate ACK + canonical marshal → Registry. This does not alter lease or authority semantics.

2026-12-04 Auth weighted flow 增加旧 leader 保活→veth隔离→多数派 replacement→恢复后首个 stale mutation 拒绝→水位不越 cut→重启追赶；不替代跨机/掉电。见[记录](../docs/auth-weighted-live-stale-netns-20261204.md)。

2026-12-04 Meta HashiCorp flow 增加真实 Raft-port DROP→少数派拒写→替代 leader→恢复追赶→旧 writer fail-closed 的同宿主证据；不外推跨机/掉电。见[记录](../docs/meta-iptables-network-isolation-20261204.md)。

2026-12-04 old/current compare flow 先校验 resolved work-root→file-record floor→mkdtemp/build→legacy/current，宽根和 symlink escape 在首个 workload 前拒绝；不改变产品确认边界。见[记录](../docs/old-singlewriter-root-guard-20261204.md)。

2026-12-04 认证source capture原cut→离线CPFSANS四表原字节checkpoint→原PlanNativeMigration真实ID→同cut RPC fence→全三源Stop/Wait→Inspect/AtSource→原ExecuteNativeMigration与bundle preflight。中间源有新业务则原cut拒绝，须独立重新捕获/重新规划；不自动授serving。 见[实现与实测](../docs/auth-authority-source-checkpoint-20261204.md)。

2026-12-04 迁移callback：原native quiesce→try Authority gate→原fresh quorum→try Apply→原cut/native检查；fence再走原capability/持久化。争用无proof返回并释放native；独立请求重试原canonical fence，不刷新原cut/ID/time，不在native-held窗口循环等待。 见[修复与实测](../docs/authority-migration-quiesce-lock-order-20261204.md)。

2026-12-04 source流程：固定request/service/time→adminRPC→实际local quiesce→fresh weighted/native窗口→首末原cut/term/activation/config复验→新0600文件Sync+no-replace+parentSync。中间业务推进使原cut fence拒绝；不得自动刷新原尝试。已发布工件在后续错误时保留。 见[实现与实测](../docs/weighted-source-capture-20261204.md)。

2026-12-04 Quiesce flow: pin namespace set → original child/root barriers and flush → publish callback scope → proof state checks and scope recheck → defer clear scope → release barriers and namespace RLock → queued AddNamespace/Close continues. See [record](../docs/files-quiesce-proof-writer-lock-20261204.md).

2026-12-04 Test recovery flow: bounded stdin config → actual public Step/Status → typed PID/phase checkpoint → disk phase check → pending/first-serving SIGKILL + exact Wait → new coordinator PID consumes original state/intent/inventory/proof/plan. Ordinary steps exit via typed handshake. 见[record](../docs/hashicorp-coordinator-process-recovery-20261204.md)。

2026-12-04 scoped fresh-root state8: durable source evidence → original activation intent/inventory/time → genuine Complete → authenticated whole proof → original plan/time/member → durable release_pending → next Step exact grants → proof5/serving. Existing original files precede RPC; business/failover recovery never replaces evidence. 见[record](../docs/hashicorp-rollout-initialization-transition-20261204.md)。

2026-12-04 显式activation流程为首次completed Inspect→固定source/static/member/raw inventory/hold time→durable no-replace intent；Resume先重Sync intent→外部inventory→全员receipt/inventory/target→逐员release，每份file+parent Sync。partial错误保留原intent/已发release，恢复不重扫liveRaft、不生成Complete或serving grant。 见[实现与实测记录](../docs/hashicorp-activation-transition-intent-20261204.md)。

2026-12-04 whole初始化证据流：固定原source+八份common工件+每员工件→认证首leader fresh barrier/raw SHA→固定request逐员LocalOnly采集（仅Unavailable原请求32次内重试）→同leader fresh复验→seal+外部source完整验证。raw/最终JSON合计≤32MiB；当前输出proof而无plan/grant，两个持久intent的coordinator流程仍OPEN。 见[实现与实测记录](../docs/hashicorp-whole-initialization-transition-20261204.md)。

2026-12-04 新联合采集流：exact admin/当前产品身份 → 原 gate/native-durable window（仅 leader fresh barrier）→ 同读原 seed tree+完整历史 → native effects → 双读 protocol2 no-attempt/static binding → strict DTO/no-replace 证据发布；没有自动 grant，whole-target collector/release_pending 仍 OPEN。 见[实现与真实验证](../docs/hashicorp-initialization-transition-capture-20261204.md)。

2026-12-04 显式seed-history流程先完成所有native/已发布snapshot/recovery校验，再要求index1精确seed与日志2..当前完整endpoint；source/terminal/postseed migrationcontrol拒绝，缺失返回Unavailable，最后原fresh leader/window复核。 见[实现与真实回归](../docs/hashicorp-seed-history-verification-20261204.md)。

2026-12-04 HashiCorp注册：入64有界队列→封本轮→一次新 LeaderBarrier等待quorum/FSM/native完成→每caller重验ctx→原alignRaftNodeRegistration及Data持久gate ACK→namespaceRegistry/Registry。late排下一轮；全取消/Run关闭取消worker，完整join后才释放Authority/native，不缓存成功或失败。 见[实现与固定A/B记录](../docs/meta-registration-cohort-20261204.md)。

2026-12-04 显式 hold(protocol2)→leaf→initializing origin file/parent Sync→全员 gate 检查→原 Start；trusted proof→Prepare 原 plan(无成员 intent)→Resume 全员冲突预检/plan重Sync→origin重Sync→exact intent file/parent Sync→grant→原 complete。丢 grant 后 attempted 不清零，presence intent 阻止旧离线 rollback。 见[实现与实测记录](../docs/hashicorp-serving-authorization-history-20261204.md)。

2026-12-04 capture-member先有界读metadata、原v1 leader文件并匹配raw SHA/cut/static binding，再读source原像、调用指定成员exact RPC、严格校验结果并no-replace file/parent Sync。member在解释durable日志前拒绝真实漂移，不完整frontier在原生重建前早拒绝；需要静止窗口，繁忙时可保守失败。 见[接口与实测记录](../docs/hashicorp-member-state-capture-20261204.md)。

2026-12-04 trusted operator proof → Prepare 全员静态链/授权缺失检查 → canonical immutable plan file+parent Sync → Resume 精确全员预检/plan 重 Sync → 每份原 grant file+parent Sync → 全员复核 → .complete file+parent Sync。部分失败后使用原 intent，已授权成员可能已有业务；不 recapture/不更换 proof、时间或 Complete。 见[执行与验收记录](../docs/hashicorp-serving-release-plan-20261204.md)。

2026-12-04 本地原 image/request → exact effects RPC → full durable/native + 两次 owner + 每条 tail 分类 → 严格 nested/outer SHA → 可选 no-replace Sync 证据；业务 tail 拒绝，未知方法不 fallback。 见[实测记录](../docs/hashicorp-initialization-application-effects-20261204.md)。

2026-12-04 Auth native snapshot fixture releases final parent listener copies after all runtime 3→5→6/revocation/digest assertions and before original 8s serial stop/join. Original integrated race join FAIL is retained; logs/source support a backlog path without a failure-time stack. Isolated parent plus 8 test lines normal/race/full/vet/purebuild pass on 1650 frozen inputs; production unchanged, pending effects feature excluded and needs requalification. See [record](../docs/auth-native-final-listener-release-20261204.md).

2026-12-04 capture-init reads local metadata + original image → bounded authenticated RPC → exact current owner + full historical source/current tail/native and owned Raft/snapshot verification +nine canonical records twice → canonical sanitized digest result → optional0600 no-replace fsync evidence. ReadBarrier may persist Raft; observer/native comparison do not repair. Grants/business tails are allowed, so no init-only/all-member/release proof follows. See [record](../docs/hashicorp-product-initialization-capture-20261204.md).

2026-12-03 Weighted Authority now preserves definite no-index preappend refusal without retiring activation; nonzero proposals and either existing unknown cause retain original ErrIndeterminate/retirement. Real old4FAIL+1positive, fixed Authority/Lease normal/race and all main gates pass on1639 frozen inputs. No API/format/Sync/quorum or throughput claim. See [record](../docs/authority-weighted-preappend-refusal-20261203.md).

2026-12-03 Weighted replication now treats a validated higher snapshot floor as a probe hint only, bounded by durable Commit/last and an owner-local search floor. Real lost-ACK old16-response loop and fixed2-response exact anchor/new two-voter quorum/full FSM/cold reopen pass normal/race; bad-hint controls retain quorum state. Main affected/race/full/vet/pure build pass, all1638 inputs frozen. ACK/Sync/format/default/API unchanged; no throughput or physical qualification. See [record](../docs/raft-snapshot-forward-floor-20261203.md).

2026-12-03 Weighted follower term-conflict scanning now stops at the first log index S+1 above committed snapshot S. Real old16HTTP fixed-loop FAIL and fixed normal/race6-response convergence/cold-reopen PASS retained, plus original fixture failures. Full affected/race/repository/vet/pure build pass; no ACK/quorum/Sync/format/API or throughput claim. Other below-snapshot forward-hint recovery and full production/physical/performance acceptance remain OPEN. See [record](../docs/raft-snapshot-conflict-floor-20261203.md).

2026-12-03 Linked File Close now retires local references under the existing topology read lock after original successful sync/opMu ownership; orphan observation stays inside that lock, and orphan fallback preserves the original write-lock recheck/reap/retry path. Actual old Create-gate timeout and predicate-outside-lock orphan negative retained; fresh affected normal/race and full test/vet/pure build all pass. No new API/format/durability or throughput qualification. See [record](../docs/core-linked-close-topology-20261203.md).

2026-12-03 Weighted failed read round → inspect only this round’s skipped readInflight peers under Node.mu → free slot: new nonce/quorum round; occupied slots: capture changed under the same mutex and keep heartbeat/cancellation wait. Retirement is a retry opportunity, never an ACK or admission proof. See [record](../docs/raft-read-peer-retirement-20261203.md).

2026-12-03 Durable verification first checks original source/current native equality, then reads the owned logical Raft store and strict snapshot inventory. Every published image prefix/native reconstruction must match; only the upstream highest term/index base supplies continuous recovery logs/control. Retained contradictions always reject, including records below the selected checkpoint. No Restore/repair or serving publication occurs. See [record](../docs/hashicorp-durable-state-verification-20261203.md).

2026-12-03 The online path charges and owns the supplied neutral image, validates the complete persisted prefix/current journal, builds per-domain committed tails strictly above source global Last, reconstructs every native owner, compares full current contents and rechecks watermarks/term/cancel/fence. Empty domain tails still compare all state. Legacy raw and explicit abort command hashes retain their actual encodings; no active identity pin, RAM publication or DB repair occurs. See [record](../docs/hashicorp-online-native-verification-20261203.md).

2026-12-03 The real first-start Meta process fixture runs native checkpoint+verified-copy fence→all-member root/seed/hold→real Complete while held→Meta FenceAll/Bind/services ready→explicit fixture-proof grants→backend RF3 readback→graceful higher-term replacement→minority rejection→same-root cold recovery. Connection retirement may make minority remote session.close return typed EOF; local join, survivor health/cut checks and all recovery assertions remain mandatory. See [record](../docs/meta-hashicorp-first-start-serving-process-20261203.md).

2026-12-03 Cold HashiCorp startup never rewinds only Authority beneath native state. Validate the original snapshot prefix, full durable application/FSM/control cut and retained Raft tail before SnapshotParticipant.Restore; reconstruct old image+domain tail privately and compare full native contents, then retain the durable cut and consume exact older callbacks. SIGKILL before catch-up must leave the original proof history. New snapshots wait for completed FSM progress; failed startup cancels and joins before clearing owned replay state. See [cold replay](../docs/hashicorp-native-cold-replay-20261203.md).

2026-12-03 Actual Auth v2 process flow: source seq2 checkpoint→verified native executor copy for same-cut fence-only reopen→real manifest/receipt/root-set/seed/restore→three AuthServer.Run voters held→conversion evidence/release→actual leader Active+Complete but business held→explicit fixture-digest operator grants→token/native-revocation/catalog/write checks→graceful leader stop/new-term seq4→minority rejects→cold recovery/exact catalog/unchanged grants→join children/rebind ports. Full external proof consumer/operator lifecycle and actual Meta flow remain OPEN. See [record](../docs/auth-hashicorp-first-start-serving-process-20261203.md).

2026-12-03 Same-live-process first-start recovery: actual quorum loss→fresh admission rejects→peer recovery→actual higher-term election→original activation checks/callback/barriers→validate historical Complete chain/term→preserve bytes (publish only legitimate first completion)→final cancellation/fence/poison/role/term/Ready check→publish current activeTerm. Completed-history deletion in an already activated process fails closed; it is not repaired by rewriting the marker. See [record](../docs/hashicorp-first-start-live-reelection-20261203.md).

2026-12-03 Explicit v6 flow: bind scoped fresh roots/receipt→persist policy→publish all activation v2 anchors→publish/verify all member leaves→persist StartAttempted→start and initialize under held product admission. Activation completion alone cannot release serving; only a separately verified trusted-operator grant passes policy, followed by original quorum/generation checks. Existing coordinator does not emit that grant; started v6 rollback refuses before commands/moves. See [record](../docs/hashicorp-first-start-serving-hold-20261203.md).

2026-12-03 Authority.ObserveHashiCorp now joins a real quorum/FSM barrier, validates same-term leader and owned immutable identity, reads one persisted application/FSM/head cut, requires every registered native watermark, and consumes Node.ObserveStore under existing lifetime/apply guards. Mandatory shared bounds, owned result/digest and zero-on-error semantics are covered by real runtime tests and full normal/race/repository/vet/pure-build gates. This is a local observation only: snapshot/native-content/authorized-transition/service-ready proof remain excluded; actual coordinator activation/readback conflict stays OPEN. See [record](../docs/authority-hashicorp-runtime-observation-20261203.md).

2026-12-03 Local observation: validatectx+mandatorylimits→retain owner lifecycle→one bbolt View→strict3bucket check→charge each raw record before decode/copy→validate keys/schema→owned records+canonical logical digest→Node all-present-config/identity binding→return. Any error yields zero; readTx releases before return. Concurrent writer may commit while View keeps its old generation. This flow grants no snapshot/quorum/activation authorization. See [record](../docs/raftstore-consistent-observation-20261203.md).

2026-12-03 Observed failing flow: public Step→real3member Node.Start held state→full inventory proof→coordinator release→real activation ReadBarrier/callback/ReadBarrier→genuine completion+active leader→post-release old digest mismatch→target_confirming error. Application/test-domain/static cut and term remain exact; no repair is adopted. See [FAIL](../docs/migration-rollout-real-activation-readback-20261203.md).

2026-12-03 Scalar cleanup flow remains unchanged after a NOT_ADOPTED turnover experiment: returned handles keep original lease ownership; cleanup runs through the existing worker. Exact Remove/release/revoke counters observed in isolated B do not establish completed provenance (UNKNOWN), per-file saved ranges or main behavior. See [record](../docs/files-prepared-turnover-screen-20261203.md).

2026-12-03 Nonempty native migration flow: real weighted commit/native Sync → close source → canonical Authority planner → native planner accepts exact 32/legacy64 head → complete source-cut binding → original executor/hash/readback. Empty-cut and SHA256 checks remain strict. The real regression uses a synced test-native file, not product Meta conversion or full activation. See [record](../docs/native-migration-headhash-20261203.md).

2026-12-03 Scalar create flow: register cleanup guard → reserve permit → original namespace+writerlease range → publish/install f.createLease → hand off guard ownership. Definite pre-proposal failure refunds permit only; panic/unknown/invalid result or publication failure queues the exact planned token asynchronously before namespace reservation teardown. Namespace/service fail-stop remains and unknown work is never replayed. See [record](../docs/files-scalar-create-panic-ownership-20261203.md).

2026-12-03 Create completion flow: validate full fresh bounded native/WAL slice → journal native committed/Pending (Tx1) → original native Apply+Sync → Stage original lease suffix → one synchronous Authority completion (Tx2) → infallible lease RAM Publish → Authority RAM → original Raft/caller confirmation. Native failure returns prefix0; Stage/cancel failure durably preserves native Applied and suffix Pending (prefix1); completion rollback discards Stage then preserves native Applied only (prefix1). Cold replay remains per original command. Success saves one journal Tx, never native Sync. See [record](../docs/authority-native-wal-suffix-screen-20261203.md).

2026-12-03 Begin/prepare server flow remains the original per-item sequence. The candidate worker-pool/join/aggregate-cleanup flow passed isolated correctness gates but failed its fixed throughput screen and is not in product code. Preserve the three-pair NOT_ADOPTED result and original failures; do not infer candidate gain from older aggregate K8/scalar results. See [record](../docs/files-begin-prepare-parallel-screen-20261203.md).

2026-12-03 Scoped rollout: explicit Meta/Auth config + one Authority/native bundle → v5 durable scope → exact resume binding → owned command scope environment → migration-fence route check before dial/RPC → original full selected-service source-cut/quiesce/fence validation → proof v4 selected/native digests → original target inventory/activation/readback or rollback. Unused service evidence is forbidden; legacy scope remains strict two-service. Real opt-in regression flows Meta producer → Auth foreign-cut refusal/own-cut producer → coordinator consumer over unchanged artifacts. See [record](../docs/migration-rollout-authority-service-20261203.md).

2026-12-03 Completed fresh-root rollback: external stopped/not-serving/zero-accepted proof + evidence → select exactly one destination/quarantine per member → static runtime root and full nested inventory checks → bind proof/durable rollback inventory → revalidate all → no-replace whole-root rename + both-parent Sync → native quarantine → closed. Already-quarantined roots are revalidated and parent Sync retried. Partial initialization/historical detached state refuses without further moves.

2026-12-03 Auth fence retry: admin role → local mutationMu → ordinary Gate (exact ErrMigrationFenced allowed only here) → applyMu → callback-scoped Auth proof → canonical fence equality → existing Authority InstallMigrationFence fresh quorum/cut/native admission → response. Locks/flag unwind on error and normal requests remain fenced. Offline MigrationRollout source inputs still require stopped source; source DB contention outside that contract is not a confirmed defect. See [record](../docs/auth-migration-fence-retry-20261203.md).

2026-12-03 First-start target confirmation now flows through proof shape/readback → source/native bundle → disk-bound Meta/Auth/native evidence → opened-root/inventory finalize → promotion/release/completion/readback → evidence recheck → serving. The earlier evidence-after-release risk is closed for invalid proof digests; this is not atomic evidence-file immutability or full operator/cross-host qualification. See [record](../docs/migration-rollout-evidence-before-release-20261203.md).

2026-12-03 Fresh first-start: receipt/native/seed/bundle + root sidecars → manifest-only root preflight → external Start → opened root static identity/completed bootstrap → existing full target inventory/proof → conversion promotion → activation release/completion → readback. Offline staging continues to reject authority.db/engine marker. The existing target proof evidence-file check currently follows finalize; moving that gate before release is a separate unresolved safety repair. See [record](../docs/migration-rollout-opened-roots-20261203.md).

2026-12-03 Receipt-backed rollout flow: source membership/fence/native identity preflight → load one canonical receipt for binding → reuse `SourceFenceID` in the first durable rollout state → recheck the same identity before forward external phases. Historical state mismatch fails closed for Step while Status/Rollback remain available; conversion and opened-root evidence stay separate.

2026-12-03 First-start operator flow: parse bundle/seed/receipt plus canonical per-member destination/quarantine maps → allow empty legacy primary paths only for the complete fresh-root set → construct `MigrationRollout` → existing source/root/sidecar preflight and durable Stop/Fence/Start/confirm/rollback phases. The CLI still does not perform weighted-WAL/native conversion or external fencing.

2026-12-03 Auth native snapshot process flow now runs source planner/fence → canonical root-set staging/validation for normal and negative-control roots → per-member HashiCorp seed → real mTLS child restore/tail/reopen checks. The root-set step is manifest-only and does not represent WAL/native conversion or operator rollout.

2026-12-02 Whole-file control flow: mutation-classified fused create/prepare request → recovery/role checks and outer dispatcher Gate → existing namespace-create + writerlease-Acquire range → installed handle/create plan → existing durable-lease begin/prepare and RF3 grant → client validates both plans → three RF3 PUTs → one final placement+namespace range with exact proof → original Close. Only clean pre-mutation fallback re-enters separate create and begin/prepare; post-create fallback/busy/error keeps the returned handle, unexpected object/plan data fails closed, and transport/malformed ambiguity never replays. A committed lost ACK exposes no invented handle; session Close drains the installed handle/lease. See [record](../docs/files-create-prepare-fusion-20261202.md).
2026-12-02 Durable-create direct-snapshot flow: replicated namespace create + first lease Apply/Sync -> creator registers a fresh Handle and records generation-0 proof only if still unmodified -> first `direct.begin_prepare` takes `opMu`, checks ctx/durability and consumes generation+1 -> exact generation still matches -> Files returns the create-bound snapshot version without duplicate `SyncMetadata` -> original RF3/publication/Close. Concurrent open/write, non-fresh Handle, local/eventual engine, mutation, stale/consumed proof or error falls back to the full direct snapshot. See [record](../docs/files-created-direct-snapshot-20261202.md).


2026-12-02 Whole-file proof flow: Verify RF3 receipts -> prepare namespace mapping and placement reservation -> propose one ordered `placement,namespace` range -> both native domains Apply+Sync -> Authority mints exact one-use range proof -> placement publishes dependent RAM -> scoped namespace engine confirms proof tail and stable full cut under Authority gate/apply lock -> core marks the exact generation durable without a second fresh barrier/native Sync. Missing/stale/foreign/revoked proof, scalar/ordinary final, unsupported engines, errors or pending orphan cleanup take the original post-Publish `SyncMetadata`. No range, RF3, Lease/Fencing/CAS or quorum step is skipped. See [record](../docs/files-whole-file-postcommit-proof-20261202.md).

2026-12-02 Combined begin/prepare admission flow: dispatcher entry Gate -> begin snapshot + durable writerlease Acquire + placement reservation -> generation-bound batch issuer checks captured term/activation and signs RF3 credentials in one fresh Authority view -> final separately gated publication. The middle Gate is omitted only for generation-bound issuers; canonical hits take a post-prepare Gate and plain/nil issuers retain the old Gate. Lease/Fencing/CAS/expiry, RF3 receipts, ordered ranges, native Apply/Sync and quorum are unchanged. See [record](../docs/direct-begin-prepare-gate-reuse-20261202.md).

2026-12-01 Combined fixed/raw window publication: begin→prepare→RF3 PUT/join→verify receipts→prepare window plan under the file gate and namespace reservation→one `TransactBatch` carrying `placement` and `namespace`→ordered native Apply/Sync per domain→RAM publish plus handle durability mark→drop lease. Failure before allocation publishes nothing; unknown outcomes never replay; append/CDC/history/old peers still use publish+commit.

2026-12-01 External-command preflight flow: `ready`, resumed `stopping` and resumed `fencing` all call `validateExternalCommandPreflight` before any Stop/Fence command. It revalidates the static source target/membership and, for first-start, the conversion receipt, native manifest, seed inventory, every member restore sidecar and the restore bundle; later drift fails closed before the outage command. See [resume preflight](../docs/migration-rollout-resume-preflight-20261201.md).

2026-12-01 First-start hold flow: materialization publishes target manifests and then reuses any existing canonical per-member activation hold (or builds one only when none exists); retries require byte-identical rollout/Authority/target/bundle/seed binding and complete a partial member set without minting a new timestamp. Finalization loads that hold and releases it with the hold's stable `CreatedAt`; a missing or drifted hold fails closed. See [hold reuse](../docs/migration-rollout-first-start-hold-reuse-20261201.md).

2026-12-01 Migration fence flow: after the fresh quorum and native-watermark checks, weighted Authority probes every positive-weight voter for the exact engine/migration-fence capability set. Any old, unavailable or partitioned voter fails closed before local activation retirement or control proposal; HashiCorp still lacks this explicit all-member capability flow.

2026-12-01 Snapshot flow: a durable migration fence is read with its canonical control marker during capture; the source cut and destination engine are checked, and the versioned CPFSAIM/CPFSAUS payload carries both. HashiCorp restore writes the marker with the application cut/FSM watermark transaction; weighted restore persists it after native participant restore and remains suspended until consensus clear.

2026-12-01 Snapshot flow checks the replicated migration fence immediately after acquiring the Authority gate, returning `ErrMigrationFenced` before inactive-leader classification; fenced capture then emits the versioned fence/control metadata and restore remains suspended until consensus clear. See [record](../docs/authority-migration-fence-snapshot-gate-20261201.md).

2026-12-01 Public rollback flow: durable rollback intent → rollback proof/evidence → first-start receipt/bundle/seed validation → initializing seed member quarantine → Authority/native quarantine → `closed`. It is a local coordinator rehearsal and does not imply external fencing, weighted WAL conversion, cross-host or power-loss semantics. See [record](../docs/migration-rollout-public-first-start-rollback-20261201.md).

2026-12-01 Authority netns recovery flow declares a subset converged only after exact `Last/Committed/Applied/HeadHash` and equal `DomainApplied` maps are observed for every member. This strengthens same-host test evidence without changing the Raft or native confirmation path. See [record](../docs/authority-hashicorp-netns-applied-cut-20261201.md).

2026-12-01 CDC page assembly reuses the exact fixed request-envelope size while each leaf is admitted, refreshing on Lease/Session/Handle identity changes; flush still performs the complete canonical marshal before `direct.publish_batch`. This only removes local preflight encoding work and does not alter RF3, Lease/Fencing, mapping, Sync/quorum or unknown-outcome handling. See [record](../docs/files-publication-batch-envelope-cache-20261201.md).

2026-12-01 Authority network flow evidence at `520495a0`: form isolated veth partition → observe no-majority rejection and stale-leader fence → restore/re-elect → verify replacement writes and follower convergence. This is a same-host gate, not a physical-host or power-loss result. See [record](../docs/authority-hashicorp-netns-current-520495a0.md).

2026-12-01 HashiCorp first-start rollout flow: validate all-member offline target inventory → publish conversion evidence → publish holds/releases → start runtimes → scan all completion markers → wait for at least one leader completion (followers may remain pending) → validate target proof/evidence → persist `serving`; missing completion times out and drift fails closed.


2026-12-01 First-start crash flow: sidecar+hold → release → local leader barrier → optional attempt marker → source-cut/prefix proof → callback → final barrier → completion marker. A crash before completion remains pending; followers beyond the source cut require an applied prefix anchor before static rejoin. This flow is same-host lifecycle evidence only. See [record](../docs/hashicorp-first-start-activation-complete-20261201.md).

2026-12-01 Cold rejoin flow: completed bootstrap marker → static receipt/inventory validation → Node.Start/replay later entries → leader admission; only initializing sidecar state takes the historical-cut readback. This closes a false restart rejection without weakening first activation or fencing.

2026-11-30 Conversion activation flow: receipt/target/inventory gate → Node.Start snapshot restore → one live Authority journal/head/native-watermark readback → activation callback → latch → later terms recheck static evidence while allowing new committed entries.

2026-11-30 Fresh HashiCorp rollout flow: validate canonical sidecar bundle against every initializing member → persist v4 evidence digests → stop/fence → publish target manifests + durable holds → Start → require all members' completed markers → publish completed inventory/receipt → publish matching activation releases. A missing/tampered member remains inactive; weighted WAL/native conversion and physical qualification stay open. See [rollout preflight](../docs/migration-rollout-first-start-preflight-20261130.md).

2026-11-30 CDC flow: assemble FastCDC window → lookup → RF3 PUT all leaves → renew if needed → bounded publish_batch pages → validate ordered canonical refs → build manifest → existing final renew/direct.commit. Unknown publish outcomes stop the window and never replay through scalar publish.

2026-11-30 Explicit publication range: caller joins PUTs→Store operation admission→unique sorted key stripes→allocation→one Authority prepare validates private canonical/CAS/volume state→original v1 entries form one Raft range→original per-entry native Apply/Sync→return owned records only on full confirmation→caller later mapping admission. Unknown/prefix failure returns no confirmed records and cannot be retried implicitly; original Data/descriptor protection persists. See [publication batch](../docs/placement-publication-batch-20261130.md).

2026-11-29 Auth HashiCorp product network flow: isolate the old leader veth, elect and commit on the remaining two voters, restore the live old process, reject its first direct namespace mutation without advancing the replacement cut, then catch up and restart/read back the catalog. This remains same-host veth evidence only.
2026-11-29 Meta HashiCorp product network flow: isolate the old leader's veth, elect and commit on the remaining two voters, restore the live old process, reject its first direct stale write without advancing the replacement cut, then catch up and perform restart/readback. This remains same-host veth evidence only; no cross-host or power-loss inference.

2026-11-29 Meta product netns flow allocates unique per-run bridge/namespace/veth names before starting the three Meta and three Data processes; the existing partition/fence/restart assertions then run without PID-name reuse.

2026-11-29 real Linux netns/veth flow now allocates per-run kernel object names for both Authority and Auth product fixtures, preventing interrupted-run collisions before the existing majority-loss and stale-leader assertions. No serving or wire path changed. See [record](../docs/netns-harness-unique-names-20261129.md).

2026-11-29 old/current qualification flow：clean detached legacy/current → alternating fresh rounds at 1k/10k → raw/summary/manifest publication → explicit current commit/tree verifier → median ratio report；它只测同宿主 durability path，不绕过 Sync/quorum/RF3。

2026-11-29 weighted rollout test flow：weighted start/close → public planner → reopen/capture membership → install fence → execute Authority/native destinations → MigrationRollout.Step；missing/tampered sidecar stops before state/Stop/Fence，valid sidecar persists prepared。
2026-11-29 seed CLI regression flow：weighted commit/apply → close → public migration planner → reopen/capture membership → durable fence → publish CPFSAIM1/target → CLI prepare；valid sidecar publishes fresh seed inventory，missing sidecar fails before destination creation。

2026-11-29 weighted→HashiCorp planner flow：锁定 source directory → inspect Authority DB → 读取并验证 source engine identity → 仅允许 source-owned weighted `raft/`、拒绝 HashiCorp/paired foreign state → 计算并发布 canonical migration manifest；该流程不执行 WAL/native conversion、fence、serving 或跨机复制。

2026-11-29 rollout weighted source flow：Load bundle → load/validate source membership sidecar at source → persist prepared/stopping/fencing intent → external Stop/Fence → revalidate before Start/target transfer；任一 sidecar/fence/ConfigHash drift 都不进入外部生命周期命令。

2026-11-29 CLI seed flow：`migration-authority-seed prepare` → source manifest/target manifest/map 读取 → `PrepareHashiCorpAuthoritySeed` 的 fence、membership、CPFSAIM1 和路径 gate → 每成员 fresh staging/no-replace/quarantine → initializing seed inventory；CLI 不负责 start、fence、WAL 转换或 serving。

2026-11-29 离线 HashiCorp fresh seed 流程为：读取并校验 source durable MigrationFence/quorum barrier → 校验 Authority/target manifest 与 CPFSAIM1 artifact → 校验 source、成员目录和 quarantine 不重叠 → 每成员 staging 写 identity、static configuration、fresh snapshot → Linux 用 `renameat2(RENAME_NOREPLACE)` 逐目录发布并 fsync → 记录 initializing seed inventory；任何阶段失败都保留到 quarantine。真实 Node.Start 仍负责 Restore、完成 marker 和 serving 激活，流程不转换 weighted WAL。

2026-11-29 scalar Acquire继续now cut→RLock/clone/RUnlock→规划/编码→原proposal/Stage/Sync；借用候选已撤回。保留真实commit后取消、晚Apply、exact cleanup与重放测试；原E2E verifier FAIL及两轮恢复QA分开，见[报告](../docs/writerlease-acquire-borrow-screen-20261129.md)。

2026-11-29 RPC 完成顺序：handler/序列化→等待有界 out（仍占 active）→成功入队移交→writer 校验/签名→retire→writeFrame。未入队由 defer 回收，取消只 stop，连接关闭 cancel/join；真实串行与复用 ID 负控见[报告](../docs/rpc-response-retirement-20261129.md)。

2026-11-29 Files 夹具新增两种受控顺序：GetAttr门等待unlink成功后放行→ENOENT；Unlink门停在CloseLocal/缓存移除后、namespace删除前→重叠getattr成功，放行后再读ENOENT。cleanup释放门/锁并cancel、join自有worker，生产流程未改，见[报告](../docs/read-unlink-fixture-order-20261129.md)。

2026-11-28 HashiCorp Bootstrap 改等真实 ReadBarrier/FSM future并在等待后复核ctx/poison，普通写仍VerifyLeader，原term/quorum/native Sync/格式保持。旧四失败叶由离线WAL两条不同seq1证实；五case×20 normal/race各100叶PASS、三overlay负控真实FAIL，完整17QA/四实际ELF/八normal-race网络门禁通过。1415输入110d4d38…冻结，无文件吞吐A/B，不修已有poison WAL，20.5397倍写差距与迁移/在线重建/跨机掉电继续OPEN。 Bootstrap顺序为actual Barrier→ctx/poison→fresh状态/完整prefix→历史no-op或prepare/propose；upstream AppliedIndex仅dispatch，不作完成证明。 见[实现与证据](../docs/authority-hashicorp-bootstrap-prefix-20261128.md)。

2026-11-28 weighted Bootstrap fresh-zero：capture journal cut→单份engine Status/decorate→原role/Ready→重验七项cut→Authority及engine完整/selfLeader→prepare→原term-bound quorum提案/Apply/native Sync。Active前activation seed保持；captured Last>0走原no-op，不能当fresh read证明。不跨quorum等候持apply锁，完整17QA及八项真实normal/race网络门禁通过。 见[报告](../docs/authority-bootstrap-cut-20261128.md)。

2026-11-28 HashiCorp read：gate/fence/runtime→新LogBarrier经真实多数派commit与FSM future→View在raftApplyMu内同leader/term/Active→callback。内部LeaderBarrier只提供quorum/FSM；fence clear直接Node。取消可留下晚commit的空日志，不增加application seq；完整QA/实际race产品已验证。 见[实现与真实验证](../docs/hashicorp-read-admission-20261128.md)。

2026-11-28 显式 AcquireBatch：锁外 caller contexts 绑定 → Authority cut/term gate → clone/虚拟规划原事件 → 释放 Manager 锁 → 原 Raft quorum batch → FSM 一次 StageBatch → 同步写全部原 journal Entry+final applied → 一次 Publish → 全 Apply 后成功。取消/Stage失败保留原已决定命令，unknown 仅允许 exact cleanup；Files collector 未接入。见[实现](../docs/authority-wal-range-apply-20261128.md)。

2026-11-28 begin+prepare同RPC实验已撤回，生产写流程继续begin→prepare→RF3 PUT全部join→publish_commit或Existing commit；不因14新回归/887项审计PASS授予性能采纳。见[记录](../docs/direct-begin-prepare-screen-20261128.md)。

2026-11-28 当前 netns 流程在 `b9e5a74` 重新执行：weighted 三 Meta/三 RF3 与 HashiCorp 三 Authority 在 disk4 自有 netns 中验证多数派拒写、替代选主和追赶，normal/race 均通过并清理资源；仍是同宿主证据。见[门禁记录](../docs/meta-auth-hashicorp-netns-current-b9e5a74.md)。

2026-11-28 `fc29951` current smoke 已按三 Meta/三 RF3 loopback 重新执行并成功清理；`write-c1/c2` 观察 99.430/121.689 ops/s，不作为跨机、掉电或正式性能资格。原 external pre-drain 与普通 Create snapshot 两条边界均保留。见[证据](../docs/core-create-durable-generation-current-smoke-20261128.md)。

2026-11-28 `CommitExternal` 流程在 size 校验后先 invalidate 当前 handle durable 标记→pre-drain `sync(ctx,true)`→immutable publish→markDirty→post-publication `SyncMetadata`；invalidate 不推进 generation，Sync 失败和 History 的原 read/Sync rounds 保持。普通 Create 后 `ExternalSnapshot` 不走该 external mutation 分支。见[记录](../docs/core-external-pre-drain-after-durable-create-20261128.md)。

2026-11-28 HashiCorp Transact 流程为 gate→VerifyLeader→单次 Node.Status 快照→Authority 投影→prepare→expected-term proposal；View 为 gate→VerifyLeader→ReadBarrier→复用同一快照→Apply lock 下 fresh Authority.Status。投影快照只减少本地状态读，不能替代最终 leadership/cut、Apply 或 native Sync 校验。见[记录](../docs/hashicorp-status-snapshot-reuse-20261128.md)。

2026-11-27 strict CreateFile 流程在 `CreateSizedAdmitted`→replicated quota commit→register 后检查 `DurableReplicatedCommitter`：成功的 replicated Update/native Sync 复用当前 generation 的 durable 标记；后续 WriteAt/属性变更照常使其 dirty，unknown/local/eventual 保持原 markDirty。这个优化不缩短 Authority quorum、Data RF3 或 backend confirmation 边界，disk4 A/B 仅作方向性观察。见 [记录](../docs/core-create-durable-generation-ab-20261127.md)。

2026-11-27 `faf8138` 配置门禁后的 Auth/Meta HashiCorp netns/veth normal/race 重新验证通过；它只绑定同宿主真实进程 quorum/隔离与追赶，不替代跨物理机、掉电或生产 rollout。见[当前门禁](../docs/meta-auth-hashicorp-netns-current-faf8138.md)。

2026-11-27 配置加载先在 `cluster.Config.Validate` 对显式 HashiCorp static voter 做等正权、正 priority、ID/pin 集合和本地 Advertise 映射校验；失败不会创建 Authority marker 或 Raft 状态。HashiCorp static address 与 HTTP consensus endpoint 不互相比较。见[配置门禁](../docs/hashicorp-consensus-membership-gate-20261127.md)。

2026-11-27 HashiCorp 当前门禁验证真实进程网络分区下的 quorum reject、替代选主和 restart/catch-up；它不改变启动或迁移流程，也不替代跨机/掉电证据。见[门禁](../docs/meta-auth-hashicorp-netns-current-98b3b9a.md)。

2026-11-27 RPC Call/handler response 的本地 JSON 在入 writer 前带私有已验证标记，省略重复 payload 预检；标准 writeFrame 仍是最终编码与确认边界。见[记录](../docs/rpc-payload-validation-fastpath-20261127.md)。

2026-11-27 direct.prepare proof 候选未采纳；当前流程仍为 begin→prepare→RF3 PUT/join→publish/commit→Sync，未改变确认边界。候选屏幕和同 RPC 可行性边界见[筛选](../docs/direct-prepare-read-proof-screen-20261127.md)与[审查](../docs/direct-prepare-read-proof-next-step-audit-20261127.md)。

2026-11-27 Acquire cohort候选未采纳：三对c1/c8中位观察−0.579312%/+0.518242%，未达预声明5%；36DB无可观察整轮事务减少/多请求合批证明，完整QA/产品/首审PASS不能称提速。候选6prod+5newtests仅留disk4，当前Authority/Acquire生产仍single。 见[未采纳筛选](../docs/writerlease-acquire-cohort-screen-20261127.md)。

2026-11-27 显式raft batch流：term/stable-cut/size准入→owned pending→落后peer追prefix→whole-group exact ACK→同步单Tx entries+hardCommit→self/水位发布→ordered Apply→成功；错误保留indices/unknown不自动重放。Authority当前仍single。 见[实现](../docs/weighted-durable-batch-20261127.md)。

2026-11-27 weighted复制流程：broadcast遇busy→记录peer wanted→旧worker锁内捕获请求时消费，或退出时清inflight并交同peer新worker→真实远端持久ACK→原quorum/commit/Apply。角色变化/关闭拒绝接班，错误无新kick不自行重试；无全局唤醒回环，见[交接修复](../docs/raft-replication-handoff-20261127.md)。

2026-11-27 eventual测试端口流程为父TCPsocket先bind→分配Home→每Run复制FD并关临时File→真实Serve/RPC→stop/join并关child/native→最后关parent。父不Accept/应用ACK，TCP仍可排队，不能称网络隔离。 见[端口所有权修复](../docs/metadata-replica-listener-ownership-20261127.md)。

2026-11-27 取消调用可先释放Authority gate，已committed FSM继续 journal Tx→RAM/native发布；同term重新激活不取此gate。普通weighted第二请求在prepare前复核cut/Activation，防止旧序号与新Active拼接后提交同序不同payload。变化请求不prepare、不append；后续新显式请求取fresh cut。 见[准入修复](../docs/authority-admission-cut-20261127.md)与[拒绝筛选](../docs/placement-native-atomic-screen-20261127.md)。

2026-11-27 当前direct.publish_commit长状态锁流程保持；候选锁外Publish/native commit、retired/cleanup移交和HTTP重验只留私有证据，三对screen失败后已撤回。[结果](../docs/direct-publish-commit-lock-screen-20261127.md)不关闭namespace convoy或吞吐差距，也不减少Sync/quorum/RF3。

2026-11-27 direct.begin/prepare已有锁外阶段；current direct.publish_commit仍在state/file锁内串行placement Publish与native mapping。通知式stateMutex筛选未采纳，不能把已完成局部唤醒测试画为缩短此长路径；[三对实跑](../docs/files-state-wakeup-screen-20261127.md)c1/c8无收益，下一步独立拆该长锁并保留两原事务与所有权。

2026-11-27 direct.begin：短锁验证/预占pending+cleanup+mutation→释放state，仅持file做snapshot→释放file→持久Acquire/resolve/read grants→按state→TryLock重验原owners与期限→安装lease/推进writeEpoch并原子结束pending→归还mutation。失败/取消/panic清pending并移交精确durable cleanup；客户端取消先返回不等于服务端已取消。其余旧direct/未执行HTTP等待pending时释放state（append冲突仍EAGAIN），HTTP唤醒再Gate/计划校验；已done ACK沿原路径重放。原native Sync/quorum/RF3边界见[报告](../docs/direct-begin-lock-boundary-20261127.md)。

2026-11-27 external commit在pre-drain后：无自动History时开始本地post-commit scope→mapping Modify成功weighted proposal/Apply并mint exact-cut proof→原post-publication Sync消费一次proof或fresh barrier→真实base.Sync→原durable/dirty处理→defer finish撤销。第三native Sync失败继续返回原错误并保留新dirty generation；History完整4读quorum/6native Sync不变。Revoke不取消/等待已准入callback，低层调用方必须维护真实操作寿命。见[报告](../docs/postcommit-quorum-proof-20261127.md)。

2026-11-26 Meta100ms生命周期轮询不应因同代Hashi commit→FSM dispatch backlog关闭Files RPC；严格保活只改变Authority.decorate，实际请求的quorum/Apply锁/native确认路径保持，见[真实负控及产品验证](../docs/hashicorp-dispatch-readiness-20261126.md)。

2026-11-26 Writer Lease fresh Apply：核stable prefix/hash/limit→序列化owned Entry→Stage借只读payload与域锁/有界delta→同步单Tx(entry+Applied/DomainApplied+Hashi marker)→Publish domain RAM并unlock→Authority RAM。提交后取消仍publish；Tx失败只Discard，Stage失败/提前取消保留原committed Pending，旧路径幂等恢复。其他native域仍原两阶段；见 [WAL-only Apply](../docs/writerlease-wal-atomic-apply-20261126.md)。

2026-11-26 节点注册恢复流：认证register/heartbeat→合法ACK校验→原子写expiry→按heartbeat续期；完整seed扫描失败→min(heartbeat,1s)退避→新连接register。没有ACK不能延长expiry，Data在过期时仍拒绝；不包装文件写重放。见 [回归](../docs/node-registration-backoff-20261126.md)。

Hashi 启动 reconciliation 可先重建 committed Pending 的 Lease 状态、推进 Authority applied，再收到旧 FSM index 的相同命令；普通 Lease Apply 用已验证序号幂等完成后，FSM watermark 才继续推进。不同正文仍由 Authority hash 检查拒绝。见[实际失败与修复](../docs/writerlease-replay-idempotence-20261126.md)。

2026-11-26 weighted可用写路径：owned pending → 远端精确durable ACK → 远端权重+潜在self足够 → 同步原子entry+hardCommit → 发布真实self/remote match、Last/Commit → 原Authority/native Apply → 成功Proof。ReadBarrier同proposal gate覆盖取消保留的尾部；已有快照、backoff、compaction仍只信durable prefix，见 [记录](../docs/weighted-pending-atomic-commit-20261126.md)。

2026-11-26 direct mapping commit 的 native prepare 顺序为：已捕获的服务 generation 纯 Status 比较 → 原 durable lease Validate → 原元数据 batch/CAS/proposal/native Sync。该 callback 不取递归 barrier；default/dynamic child 与 health 使用同一代，Other replication/admin 路径保持可达。RAM/lease/Ref owner 在拒绝后保留供 abort/Close；dirty/background 退役不属于本步保证，见 [报告](../docs/meta-files-generation-20261126.md)。

2026-11-26 fixed/raw 新对象的 direct window：begin→prepare→RF3 PUT/join→按阈值 renew→publish_commit。服务端保留 publication 与 namespace 的两个原提交边界，并在中间核对准备 hash/size 的 canonical Ref；publication 后拒绝可能保留对象而映射不变。dedup prepare 命中仍普通 commit；旧 peer/压缩/CDC/append 继续 publish→renew→commit。prepared buffers/receipts 归同步调用，成功映射才排入原 lease cleanup，错误/丢 ACK 无 replay。见 [流程与测试](../docs/direct-publish-commit-20261126.md)。

2026-12-02 Bounded prepared create batch flow: hold one namespace mutation reservation and parent directory lock → validate all names/modes/sizes and reject in-group duplicates or existing names → run per-file admission in request order with reverse rollback on failure → reserve a contiguous prospective inode range → encode all creates and one parent update as one native namespace command → bind the command's one exact Authority sequence → only that sequence publishes dentry/inode/parent RAM. Any admission failure aborts the whole reservation; sequence mismatch or unknown outcome conserves admissions, skips the full range and requires the existing recovery/restart barrier. Files create+lease integration remains planned. See [record](../docs/files-create-batch-namespace-20261202.md).

2026-12-02 Core batch create flow: 1..8 sizes validate → topology read barrier → quota barrier → Meta same-parent prepared-create reservation → per-inode `quota.BeginCreate` admissions → one native namespace payload → bind/publish one exact sequence → on definite preparation failure roll every admission back; on mismatch/unknown conserve every admission → success commits each quota and registers all Handles before releasing topology/quota. Files integration remains planned. See [record](../docs/core-create-batch-20261202.md).

# 核心流程

本页描述运行时数据和确认顺序。包导入方向见[架构](architecture.md)，参数操作见
[README](../README.md)、[writeback](../docs/writeback.md)与[worker](../docs/worker.md)。

## 启动与组装

`main.go`→`cmd.Main`→`conf.PrepareGateway`→各`cmd/<命令>`的真实Init/Run。全局解析接收storage实际flags schema，不让配置包回导命令包；mount/blk共用`storage.Flags`、`Profile.Validate`和`storage.Open`：

1. `github.com/lfhy/flag` 统一解析 TOML 和参数，默认配置为 `~/.compactfs/config.toml`。

   `-c/--config` 可省略：setup/new/mkfs 在默认位置创建配置，mount/blk/history/quota 等读取该默认配置；显式配置覆盖默认路径，CLI 参数覆盖 TOML。`config path` 可查看实际位置；显式指定的配置不存在时拒绝回退到另一个卷。
2. 锁定元数据状态，按 backend_type 打开 Local、S3、Array 或测试用 Memory，再打开本地 BoltEngine 并装载命名空间；S3 bucket 需预先存在。
3. 按配置创建编码 SSD cache 与 raw writer；raw 目录绑定同一元数据实例。
4. 选择进程内、自动子进程或外部算法 worker，构造 chunk Store 与 core；core 初始化并同步卷格式标记。
5. 从 staged 引用恢复脏 raw pin 和后台任务，启动 FUSE 或 NBD 导出及控制接口。

已有卷的 `chunk_size`、哈希、volume/codec registry 版本必须与 `format/volume` 完全一致；
未知格式或带 chunk 却缺少标记的旧卷在服务开始前失败。`--codec` 只改变新写入，历史 chunk
继续按各自 `Ref.Codec` 解码，未知 codec 在挂载扫描引用时失败。

初始化失败按逆序关闭已有组件。自动 worker 有独立调度参数、存活监督与设备租借，
不改变宿主 FUSE 进程的 GOMAXPROCS。

命名空间热路径通过 `AsyncUpdater` 写入容量 512 的队列。单个 writer 收集 100 µs 内的
并发修改，每次最多合并 256 条到一个 bbolt 事务；队列接收后立即发布内存索引。后台每
50 ms 执行一次元数据同步，显式 `Sync` 在队列尾部插入屏障，等待此前事务并调用
`db.Sync`。异步事务失败会记录首个错误并毒化引擎，后续写和同步都返回该错误。

bbolt/native 的同步 `Update` 在入队前及队列容量等待阶段可以取消拒绝；入队后等待 writer 的
最终事务结果。writer 执行前取消或回调拒绝可以回滚并返回取消；回调在取消后成功提交则返回
成功，让 Namespace 发布相同 RAM 状态。不得仅因请求取消提前返回而留下后台未知提交结果；
这一等待只确认事务提交，不把 `SyncInterval` 改成逐次 fsync。

单 chunk 更新、条件替换、属性更新、Update/Modify，以及 Link/Unlink/Rename/Exchange、
ReapOrphan/RestoreEntry 和 ClearChunks，持 `mutationMu` 保持准备/接收/发布的顺序；
等待引擎接收或同步事务期间释放 RAM 索引 `mu`，让 Lookup/GetChunk 继续读取完整旧状态。
RestoreEntry 的来源查询含 Barrier/View，也不持 `mu` 等待；成功接受后才在 `mu` 独占下
一起发布属性、名字、父链、orphan、分配器和时间顺序，或修改 chunk slice。接受前取消/
拒绝或原生事务回滚不发布 RAM；ClearChunks 仍等待同步事务完成才返回 retired refs。
ReadDirPage 从有序 RAM 名字索引读取，不等待修改门禁或 Barrier；显式 Sync 的确认边界不变。
锁进展及读写争用取舍见[拓扑修改验证](../docs/metadata-topology-progress-20261112.md)。

mount 与 quota 读取 storage/backend_type 和 storage.s3/array，blk 读取
block.storage/backend_type 和 block.storage.s3/array；命令参数覆盖对应配置。
S3 支持显式 AK/SK/token 或 SDK 默认凭据链；位置可用 s3://bucket/prefix 或独立字段，
寻址可选 auto/path/virtual，配置展示隐藏凭据。切换对象后端不迁移元数据、缓存或历史对象。

显式未知 backend 类型在打开前拒绝，不回退其他存储。Runtime 先排空并关闭 core，再逆序释放
自己打开的资源；注入 backend 由外层 owner 释放。setup config-only 只发布配置，普通 setup
在 writer 锁内初始化空卷；未识别的成员位置 scheme 在发布配置前拒绝，不创建存储目录。

## 启用 raw 写回时的前台写入

```mermaid
sequenceDiagram
    participant A as 应用/FUSE或NBD
    participant C as fs/core
    participant Q as 本地raw任务池
    participant W as cache/writer
    participant M as fs/meta
    participant U as 后台上传队列
    A->>C: Write(offset, bytes)
    C->>C: 配额与范围检查，合并可变chunk
    C->>Q: 已封块任务，有界入队
    Note over A,Q: 普通Write可在入队后返回
    Q->>W: 原始哈希，文件持久化并pin
    W-->>Q: 可恢复raw文件
    Q->>M: 更新staged引用
    Q->>U: 排队磁盘任务描述
    A->>C: fsync(local)
    C->>Q: 封尾块并等待本地任务
    C->>M: Sync元数据
    C-->>A: 本地可恢复
```

原始 chunk 由完整覆盖、尾块封口、队列阈值或空闲检查点触发提交。不同 hash 可并行落盘，
相同 hash 合并 IO；脏数据容量用尽时等待，支持取消。队列与活跃/空闲缓冲均有约束，
但后台队列仍占用任务描述内存，不能称为“完全不占内存”。

raw 入队仍受本次请求取消和超时约束。任务尚未被 pool 接管时取消，
core 在 inode 锁内把仍有效的 raw buffer 转交新 pending 记录，结束旧 job.done；
更晚 pending 已复制旧有效前缀，更晚 active 或截断也优先保留，因此仅释放被替代的旧 buffer。
转交不改变 buffer 总数、只恢复 mutable 计数；取消保留在旧 job.err 而不成为 inode sticky 错误。
已快照旧 job 的同步等待者检查 done 后的 job.err，必须失败；后续新写入或同步可以重新封口重试。
实际后台失败继续保留 raw 并报告 I/O 错误。Handle 及 FUSE 数据/元数据回调用
`core.RequestErrno(ctx, err)` 只把当前请求的取消映射为 EINTR，健康请求遇到内部 sticky
cancellation 或远端 errno-only EINTR 返回 EIO，避免内核无进展重放；
无请求上下文的通用 `Errno(err)` 映射不变。

## 后台压缩与对象发布

入口为 `fs/core/staging_queue.go` 的 `uploadStaged`：

1. 读取最新引用；任务已经被覆盖、截断或删除时不再用旧结果覆盖新状态。
2. 打开被 pin 的不可变 raw 文件，检查长度，由 `PutFileWithHash` 重新核验内容哈希。
3. fixed 查询同内容对象；FastCDC 在 raw 窗口内按内容切出子块，逐个查询/复用其实际表示。
4. 新对象进入预测/编码：预测不值得压缩则返回 raw；否则由 CPU 或 FPGA 编码，硬件失败按策略回退 CPU。
5. 编码结果不小于输入则保存 raw；通过不可变发布或可选文件导入提交 backend。
6. CDC 把有序叶子引用编码进顶层 manifest；单子块窗口直接使用叶子引用。`ReplaceChunk(expected, replacement)` 条件替换元数据引用，避免覆盖更新的 chunk。
7. 替换持久化后解除旧 raw pin；正常保留 clean 文件作为热缓存，需要空间时再淘汰。

chunk 提交有界重试；一次提交最终失败后，后台队列保留脏数据并退避重试。
上传成功不等于已经可以删 raw，元数据同步同样属于确认边界。

同盘 Local 可用独立硬链接接收不可变 raw 或编码结果，省去再次写数据；跨盘或不支持该能力时
回退流式提交。源 inode 不可再修改，关闭 FD 或删除源路径不会删除 backend 的独立链接。

Afero 在其独占写入实例内串行发布同目录临时文件，并同步文件与目录。
启用 AferoOptions 对象缓存时，持锁先失效旧缓存再修改源 Fs；失效失败中止修改。
Get 命中返回独立缓存 FD，未命中先流式填充完整对象，失败/超容量回退源 Fs，取消关闭源 FD。
填充与发布互斥，避免旧读回填覆盖失效；每次构造使用独立命名空间，重开不误用残留缓存。
S3 复用可 seek 的输入，其他输入以有界内存复制到临时文件，验证长度和 Content-MD5 后
执行条件 PUT；412 后读取已存在对象的实际表示，其他失败保持 staged 引用与 pin。
请求及重试结束才关闭、删除上传临时文件；元数据数据库与 raw 缓存继续在本地恢复。

## 未启用 raw 写回

若 backend 是 Array：先压缩与去重，再流式生成镜像/EC 分片；所有分片成功后，主成员条件发布二进制提交记录，再复制到组内全部成员。
中断上传不发布逻辑对象，中断记录复制由 Stat 补齐后才能作为去重命中。读取校验分片、按需读取 parity 并重建；Repair 重写缺失/损坏片，Delete 先复制 tombstone 防止旧副本复活。所有可达 live record 必须字节一致；tombstone 只有与它们同一 representation 时才可优先，多个 tombstone 之间也必须一致，否则 Get/Stat/Repair 与全部变更返回 `ErrArrayRecordDivergence` 并保留各成员 record 原字节。
Put/PutImmutable/Delete/Repair 在旧记录读取前，以主成员 `cpfs-array/v1/parts/<layout>/locks/<key-hash>` 的 `ImmutableOwnerStore` 条件创建短生命周期 per-object owner marker；独立进程并发修改同一 key 返回 ErrArrayBusy，避免 Repair 复活 Delete 或未完成恢复被去重确认。释放携带 acquisition lease：Linux Local 在对象目录 flock 内比较 token，Memory 在同一锁内核对代次，S3 使用 PutObject 返回 ETag + DeleteObject.IfMatch；旧 owner 迟到释放返回 ErrOwnerLost 且不删除替代者，Afero/非 Linux Local/缺少能力的叶 fail closed。锁不进入逻辑 List，不改变 superblock/CPFSAO01/卷格式；同实例不同对象仍并行。崩溃或释放失败时锁保持 fail-closed，须停机确认无 writer 后离线清理；旧二进制与 Afero 叶的跨进程保证不在该锁覆盖范围内。

`ImmutableOwnerMaintenance` 与 lease 分离：inspect 只接受 32-byte marker 并返回 SHA-256/size；
remove 接受 opaque marker，在 acquire/release 同一线性化边界核对 key、fingerprint 和 provider
generation，变化返回 `ErrOwnerChanged` 并保留替代者。`cpfs array lock inspect/remove` 先取得
metadata writer lock，要求已存在且匹配的卷/阵列身份，使用 `ArrayConfig.OpenExisting` 避免创建
成员、spool 或 superblock；身份读取走不初始化、不修复、不创建 LOCK 的 `meta.OpenReadOnly`，
remove 另需公开 fingerprint 与 `--yes`。Linux marker 先用 O_PATH 验证普通文件再非阻塞重开，
FIFO/设备/目录/替换均拒绝。命令只支持停写后的精确残留锁恢复，不判断活性、不 fence 旧 writer，
也不是跨机器 barrier。

`OwnerCleanupProber` 是独立显式 preflight：`array lock probe --yes` 在各支持成员的唯一临时
marker 上验证 `If-None-Match:*` 排他、错误 ETag 的 `DeleteObject.IfMatch` 被拒并保留对象、
正确 ETag 条件清理成功。服务端静默忽略条件或异常结果 fail closed（能力不符为
`ErrOwnerConditionUnsupported`），成功后无临时对象残留；命令复用 metadata writer lock、卷
格式和阵列身份校验，只输出成员 ID/index，不输出 key/token/ETag。普通启动、inspect 和 mount
不会触发该写入探测；真实云 bucket 与 IAM 仍需目标环境实测。

cache 为空或 `writeback=false` 时，`writeback.go` 使用有界编码提交队列：
可变块 → 编码/去重 → backend → 元数据。此时 fsync 等待该路径的后端提交，
无法提供依赖原始 NVMe 层的“先本地确认、稍后压缩”边界。
单个任务经 `Namespace.UpdateFileChunk` 提交 inode 的 size/mtime 和自己的 chunk 键，
不复制或 diff 整份 manifest，不重写名字、权限和其他块。每 inode 的提交锁及
namespace I/O 前后的 active 任务身份检查保持旧任务与覆盖写入的发布顺序。
`SetAttr` 不改大小时只经 `Namespace.UpdateAttributes` 写一条 inode metadata，
不遍历 chunk/dentry；有 raw 状态时合并未提交的 size/mtime，显式 mtime 只在
更新被接受后写回该状态。原有 flush、history、引用退休与 fsync 边界继续生效。

无history/staging、无Size且共享Handle完全缺席时，SetAttr在固定inode门禁内直接
UpdateAttributes，不创建临时数据Handle。Open在原topology锁之前取得同门禁，
仅覆盖注册；已有Handle（含refs0后台任务）必须释放门禁后走原Open/flush。
全局openMu/topology不跨事务，分片碰撞仍可阻塞其他Open；确认边界和三导出可达性
见[关闭文件属性](../docs/metadata-closed-setattr.md)。

干净6c1ecaa与741的同卷三轮实机、开关控制、Open代价及独立daemon CPU采样见
[关闭文件属性验证](../docs/metadata-fastgate-validation-20261113.md)；不以内部448B分配下降替代端到端测量，整体仍未达到XFS。

属性事务改取共享全局锁并复用创建分片的候选已实测回退并撤回；当前属性路径仍取
mutationMu独占侧。独立最小RAM FUSE参照只用于定位请求成本，不是现有存储模式，
见[属性锁与FUSE成本验证](../docs/metadata-fuse-cost-validation-20261113.md)。

## 读取与回填

```mermaid
flowchart LR
    A[读取请求] --> B[当前可变/待提交内容]
    B -->|未命中| R[raw SSD范围读取]
    R -->|已提交块未命中| D[解码内存缓存与同块加载合并]
    D -->|未命中| E[编码SSD缓存]
    E -->|未命中| O[backend对象]
    E --> X[按Ref.Codec解码]
    O --> X
    X --> D
    D --> A
    X -.空间允许时异步回填.-> R
```

- staged 引用尚无后端对象，必须有匹配的 raw 缓存；缺失不能当作普通 cache miss 忽略。
- raw路径Read（含EOF、跨窗口）只查已有stagedFile，不为未写inode留下常驻写状态；无state时持stagedMu.RLock完成临时规划，使首次writer的状态发布与规划排序。已有state仍持state.mu规划，backend读取/解码在锁外；单范围raw FD交给ReadResult.Done关闭，跨窗口FD在范围读取完成或出错时关闭。
- raw 单范围读可用 FD/splice，raw backend 也有文件范围能力；图中展示的是一般缓存查找顺序。
- 共享解码缓存合并重复加载并限制并发，顺序读有界预取；随机读不应无限触发整文件预取。
- FUSE 使用 core 的可选 `ReadBorrowed`：本地 FD 优先，单个已提交的缓存窗口覆盖整次回复时持有不可变切片，向量回复成功或失败后归还。逐回复按整块容量计费，上限跟随解码缓存；淘汰不影响在途回复，预算不足时复制。普通 `Read` / `ReadAt`、跨窗口和可变数据继续使用原路径。
- 输入是可用本地文件时可通过 FD 和 mmap 减少复制，协议回复完成前保持 FD/切片所有权。
- 无编码缓存的非文件raw流若目标为容量足够的bytes.Buffer且RawSize=StoredSize，直接借用目标尾部读取；完整长度与终结错误/EOF检查成功后才发布Len。错误不改变原前缀、Len和容量。core原有预分配窗口得以复用，避免先ReadAll整对象再复制；未符合条件的路径保留原实现，后端仍读取完整对象。
- 编码缓存损坏可在未向目标写入任何字节时重试 backend；已经写出部分内容则返回错误，避免重复输出。
- raw 回填是低优先级 clean 写，不应阻塞前台脏写或突破容量预算。

## 嵌入式文件操作

本地应用先创建 namespace、chunk.Store、可选缓存等资源，将公共 fs/option 传入 core.New。
选项从左到右覆盖基础 Config，core 填默认值、核对卷格式并启动任务，然后选择 Afero/FUSE/blk 导出。
CLI mount/blk 也把解析后的参数转换成同一组选项；换导出不需要复制一套存储配置和管线。

应用可以用 `export/afero.New(core)` 取得 afero.Fs：路径解析 → 元数据定位 inode →
适配器内共享 core.File → chunk/cache/codec/backend。每个句柄独立保存偏移与目录游标，
追加写在 inode 锁内选择最新末尾位置并写入；普通定位 IO 不持有全局命名空间锁。
raw 写回、编码磁盘、解码内存缓存分别由 option.WithStaging、WithCache、WithRead 注入，
也可使用对应 Config 字段；core 的原配置类型是公共类型别名。导出 Options 只控制协议参数、context 与额外同步要求，不改变已创建引擎的配置。

远端应用经 `files.Open(ctx, option.Config{}, option.WithRemote(...))` 取得 core.Access，再交给同一 `export/afero.New`；显式提供 Gateway 地址或凭据内 MetaServer，不读取 CLI 全局 -gw/TOML。Afero 的文件 API 不变，DataVolume/canonical 去重和节点路由由共享 files/chunk 处理，客户端不打开本地元数据库或 raw 缓存。同 namespace 的多客户端通过 Meta 共享文件，不受本地数据库单 writer 组装约束；完整示例见[Afero 集群接入](../export/afero/README.md#连接分布式集群)。

条件命名发布走可选 `core.VersionedAccess`：应用先 backend-sync 唯一临时 inode，再读取源和目标 token，一次 CAS 在同一 metadata topology 事务内比较两者并替换/删除目标。Afero 具体 FS 通过 `VersionedPathAccess` 采集实际 root-to-parent 目录 token 并在采样后重解析源/目标，files 以 `entry_versioning`、`entry_path_versioning` capability 和单次不可重放 RPC 同时核对祖先与最终 dentry，FUSE/NBD 保持原 POSIX 接口。冲突映射 ESTALE；成功只表示 namespace 接受，正文同步和 `SyncMetadata` 仍需调用方明确完成。见[条件命名发布](../docs/entry-version-cas.md)。

`core.File` 可以在应用内直接读写。未启用 raw 缓存时，同一 inode 的使用者应共享
一个 File，避免各自维护可变 manifest。`File.Stat` 包含未落盘的大小且不复制完整引用表；
`File.SetAttr`/`Truncate` 与该文件的写入排序，先处理旧 manifest，再修改属性并重载。
截断后的扩展区间读零，文件访问偏移由具体适配器持有。

无 raw staging 的截短按已存 ref 的 RawSize 判断是否需要重写尾对象；EOF 落在隐式空洞时保留短 ref/缺失 ref，manifest 仅裁掉后续引用。只有截入已存原文才读取并完整校验、提交短对象，不扩写共享解码缓存，也不为纯空洞物化零块。验证见[稀疏截短回归](../docs/xfstests-sparse-truncate-20261112.md)。

删除：namespace 最终删除 inode 成功 → 立即移除该 inode 的 logical quota → 清理写状态并退休raw引用，按需同步。无chunk refs或压力同步分支的早退、后续退休同步失败均不保留已删除inode的额度；namespace删除失败则不释放。无refs删除仍走普通异步元数据路径，不增加per-unlink fsync；raw pin仍须等待持久屏障才能解除。

替换式重命名由 `core.Rename` 调用 `meta.RenameReplace`，在同一个事务中移动源并删除目标，
成功后释放目标额度，并在元数据同步后退休其 raw 引用。调用方负责刷新源的可变 manifest，
以及阻止替换仍打开且没有独立生命周期的目标。事务失败时源与目标均保留；目录不能移入自身子树。

本地 afero 默认 File.Sync/Close、O_SYNC 和 FS.Close 在有 raw 缓存时只确认本地持久化，
可通过 Options.SyncBackend 等待 backend。FS.Sync(ctx) 总是排空至后端，也支持没有 raw 缓存的引擎。
共享 option.WithSyncBackend(true) 使这些操作至少等待 backend，并同样约束 blk FLUSH/FUA 和 FUSE Fsync；局部 false 不能降低该要求。
FS.Close 使适配句柄失效但不关闭调用方的 core；本地关闭后后台上传继续由 core 管理。
停止写入并完成所需同步后，依次关闭 view、core、raw、metadata 和算法资源。

远端 direct/proxy 对每个成功写入窗口确认 RF3 与 Meta 提交，view.Sync 不额外等待 eventual namespace 副本全部 ACK；停止请求/关闭句柄后依次 view.Close、storage.Close，ctx 最后取消。view 不拥有远端连接，也不停止服务端。

## 同步边界与恢复

| 操作 | 成功所确认的边界 |
| --- | --- |
| 普通 Write | 按当前路径接收/入队成功，不等于 crash-safe |
| 普通 unlink/rmdir | 元数据进入合并写队列；chunk pin 的退休由维护、压力或显式同步建立持久化屏障后执行 |
| 有 raw 层的 local fsync | 本地 raw 与元数据可恢复，不等待压缩排空 |
| backend fsync | 当前文件相应后台提交及元数据持久化完成 |
| `compactfs sync` | 有 raw 写回层时封口并等待全部后台任务；无该层时此控制操作不支持 |
| NBD FLUSH/FUA | 映射到卷配置的 local/backend 同步边界，并传播失败 |
| `core.File.Close` | 等待该文件 backend 持久化，失败可重试 |
| `core.File.CloseLocal` | 关闭文件句柄，有 raw 层时确认本地，无 raw 层时等待 backend |

FUSE 正常卸载会处理本地尾块并同步元数据，允许保留未上传任务，后续挂载从 staged 引用恢复。
不要将这一行为与显式 sync 或 `core.File.Close` 等待后端的语义混为一谈。
raw路径的Flush/Close不为无state的inode创建stagedFile；flushStaged仍按durable/backend标志同步元数据、等待该inode恢复上传队列，不能因没有RAM写状态跳过原确认边界。

bbolt 只发布完整且校验通过的事务；恢复 raw pin 后重建上传任务。
core 的 `diagnostics.go` 只收集统计快照和有界日志 ring；`fs/stat` 显式提供
Unix HTTP 的 `/stats`、`/logs`、`/sync`、goroutines 和 CPU/heap/allocs profile，借用 Source 而不关闭引擎。
内存剖面使用显式注册的标准 handler，不修改运行时采样率；heap 的 `gc=1` 只额外执行一次 GC，
累计分配须在同进程前后取样并选择 alloc 指标做差，profile 不调用存储 Sync。
stat/log/sync 命令通过相同 SocketPath 定位服务。Server.Close 先停准入和listener、取消请求，
HTTP宽限结束后关闭连接，并join全部handler，再允许调用方关闭引擎。SDK自行Listen/Close，
FUSE Mount和Afero/NBD适配器不隐式监听。性能诊断同时观察前台、本地任务、后台积压与设备 IO。

`server meta|data` 可显式设置 `--pprof-listen` 或 `[meta|data].pprof_listen` 启动进程级 pprof；
它与 `fs/stat` 的卷诊断 socket 和业务 HTTP mux 相互独立，默认不监听。参数只接受字面
回环 IP。`--pprof-block`/`--pprof-mutex`（TOML `pprof_block`/`pprof_mutex`）默认关闭，
只能与监听同用；它们在诊断生命周期内分别启用全部 block 事件与全部 mutex 竞争采样，
关闭时撤销/恢复，避免把高开销采样带入常规运行。
`127.0.0.0/8` 或 `::1`，bind 前拒绝其他地址，取得 listener 后再核对实际地址。
启动顺序为参数解析/回环校验 → 独立 listener → 角色服务；`Command.Run` defer 在服务返回后请求
Shutdown，等待 listener 与全部已准入 handler 退出，`errors.Join` 保留主服务结果和关闭错误。
端口 0 将实际地址写到 stderr；路由只允许 `/debug/pprof/`、cmdline、profile、symbol、trace
和 heap/allocs/goroutine/block/mutex/threadcreate，其他路径 404，不并入 health 或对外端口。

`scripts/profile-multiwriter.py` 只包装现有 multiwriter benchmark，不进入产品调用路径。
它默认以 `--profile smoke --pprof` 启动子 benchmark，逐行复制 stdout/stderr，只从 aggregate
stderr 解析六个 listener 端口和 `cluster ready` 的启动 leader，再用字面 `127.0.0.1` 直连
leader Meta 与选定 Data；不读取子进程日志中的角色行，也不接受外部 host。就绪时并发请求
heap、allocs、goroutine、mutex、block；CPU 的默认 `--cpu-trigger ready` 也在这里开始，
显式 `first-data-write` 则等待 benchmark 在 start barrier 后发出的严格 stage-start JSON。
marker 只允许固定 key/action/boolean data_io/UTC，并按 `seed_data`、`write`、
`random_write`、`append`、`chunk_write`、`sync` 分类；非 Data stage 不能提供 URL 或释放
CPU。无 marker、触发前取消、空 body、非法 protobuf、非200 或不完整响应都令 capture/overall
非成功。manifest v2 的 `pprof.cpu_schedule` 保存 marker 与首个 Data stage；benchmark
report success 不改写。采样会扰动延迟且不改变 mutex/block runtime sampling rate，零样本只
如实记录。触发仅证明请求发生在 stage 开始后，不保证20秒窗口覆盖完整短 stage，也不是
Data 热点归因或性能资格；`f97823c` readiness 窗口的局限仍由
[诊断边界](../docs/multiwriter-pprof-diagnostic-f97823c.md)保留。

## 元数据远端恢复点

core.Snapshot → 所选引擎同步与一致二进制镜像 → 在退休锁内给快照 staged 数据增加独立 pin → 释放锁 → 上传 raw 依赖并改写镜像引用 → 页面/文件树校验 → SHA-256 → backend 备份 → 按卷保留。取消和失败释放独立 pin；不修改活动 manifest。备份异步周期运行，退出先封口 raw 后生成最终快照。

compact/rebuild 必须停止挂载并取得存储锁：写同目录临时库、校验并同步、硬链接保留旧文件、原子 rename、同步目录。rebuild 从已列出的备份选卷并检查所有 fixed chunk 或 CDC 叶子对象存在；未知格式、缺对象或校验失败不安装。命令和恢复点限制见[维护文档](../docs/metadata.md)。

FastCDC 元数据引用内联叶子列表，backend 只保存叶子对象。顶层仍按 raw 窗口索引；读取按叶子实际长度重组并核对逐子块及整窗 hash。quota 和 rebuild 展开叶子，避免把无 backend 对象的顶层 hash 当成对象或重复统计共享子块。模式与参数写入 v2 格式，旧卷不自动迁移。

元数据读取：OpenNamespace 单次装载；路径 LookupAttr 不复制 Chunks；core.Attr 只合并已有写状态。FUSE 使用可由内核 FORGET 回收的动态 inode，持久编号仍来自 Namespace。Stats.memory 区分 Go 堆/GC/写状态数量，RSS 由系统测量。实测见 [元数据调查](../docs/metadata-performance.md)。

FUSE默认目录携带属性，显式ReadDirPlusAuto/--readdirplus-auto才按READDIRPLUS_AUTO选择名字或属性。本地两格式经可选core.DirectoryNamesProvider取得紧凑inode/name/Kind页；PLUS逐emit交bridge.Lookup取新属性/登记引用，首次请求可按当前 DirectoryEntryCount 提示 bridge 预留 child index，提示只改善分配且不改变失败回退、登记引用或一致性，未实现者回退ReadDirectory。权威当前属性确认普通文件 `Nlink==1` 时，compactfs bridge 新 child 首次登记可跳过 stable-attribute map 查找/写入；若同一父目录已经链接相同 stable inode/type，则选择 existing-dentry 引用路径；父子检查、NodeID、lookup引用和FORGET仍由bridge负责，Nlink未知/硬链接/目录/特殊文件回退完整路径，见[单链接验证](../docs/metadata-readdirplus-single-link-validation-20261115.md)和[已有 child 选择验证](../docs/metadata-readdir-existing-child-registration-fastpath-validation-20261115.md)。格式切换以最后已消费名字重新取页，错误不前移，seek/release清理对应表示；每句柄只保留一页。Lookup复用同稳定inode/type的已有child，但回复取新属性；同一父子 dentry 仍链接且 stable identity 未替换时 bridge 只增加 lookup 引用，其他情况完整登记；桥接仍由FORGET回收真实引用，见[已有 child 验证](../docs/metadata-existing-child-registration-validation-20261115.md)。go-fuse 对同一 identity/父子关系的重复登记还跳过稳定属性和 parent map 写入，见[登记验证](../docs/metadata-gofuse-registration-validation-20261115.md)与[RAM目录](../docs/metadata-ram.md)。属性页提示候选筛选及未采用原因见[验证记录](../docs/metadata-readdirplus-hint-validation-20261115.md)。

可选 Namespace change journal：成功引擎接受 → 同一短 RAM 写锁发布完整 inode/dentry/父属性 → 追加一笔固定容量 invalidation batch；写者不等读者或 ACK。属性/名字和分页 snapshot 在同一 RAM 读锁携带 cursor，分页从有序 RAM 索引取页，不跨持久 Barrier。覆盖/Load/超长事件名字/新 incarnation 令读者 RESET；Namespace 默认关闭，Meta服务为每空间开启1024笔。cursor 不含完整 core pending 属性；见 [变更游标](../docs/metadata-changes.md)。

eventual Meta 复制：Home writer 在同一 Engine 事务写入 namespace edits 与 `MutationEvent` outbox → 本地 WAL/RAM 完成后返回 local-commit → cmd/server 后台 EventualSender 按 domain sequence 通过 HMAC WS RPC 向各副本逐事件投递 → 复制专用 EventualReceiver 校验 XXH3、按序幂等 Apply/Sync 并返回精确事件 ACK → 源独立持久 ACK cursor。status 不推进 ACK，空闲也检测对端回退。一次 ACK 不删除共享事件；只有完整配置副本集合均追平后才由后台有界 Prune 回收；超出 Home backlog 字节预算时事务回滚反压，落后回收水位要求快照。副本以独立目标 ID 注册 Gateway follower，Home 可经跨网关固定服务路径投递；默认文件入口只选 Home。change journal 仍只做 FUSE cache invalidation，不替代 durable outbox；同代数缺基线/丢盘经在线快照恢复，follower RAM 文件服务仍待接入。

副本从 seq0 即持久绑定 Home 身份，首次事件也不能换代。新 Home 或 replica 遇到已有无流标记的 Namespace 时要求快照引导，不能让缺少初始基线的事件覆盖旧卷。事件 payload 至多32MiB，分页总payload至多64MiB；outbox 页优先按 domain+BE64 sequence 直接 Range 定位，不重复扫描保留前缀，自定义引擎无 Range 时回退 ForEach。完整耗尽但未到持久 Head 为日志缺口，不能静默空闲；返回 payload 独立拥有。读取 position 不包含 Sync 或 RAM 发布。

eventual 离线快照库原语：停止导出/协调排空并独占 writer → 源 Sync → 同一 View 的 Home marker+sequence+完整 catalog/scopes/业务 KV → 有界确定二进制 stream+XXH3 → 私有 staging 完整校验，剥离复制账本，写入 cursor=S+snapshot receipt → Sync/Close/重开验证 → NOREPLACE 发布新目标+目录 Sync → InitMutationReplica 后仅从 S+1 正常续传。HomeEngine 提供一次准入锁包装，网络传输在捕获后进行。发布后的目录 Sync 错误保留 Published=true/Durable=false 目标；reader/writer 为借用。镜像不含 placement/Auth/Data；在线组装通过精确签发/receipt确认后推进 source ACK 和更换 ReplicaStore，不自动切主。
首次绑定的基线检查与 marker 提交同事务，覆盖默认空间及 catalog 的全部命名 scope；默认空间尚未初始化也不能跳过已有命名空间。

显式远端客户端缓存：查询本地LRU → 未命中走原Gate/RPC → 以查询开始时间及失效epoch限制填充；后台metadata.changes长轮询按scope/卷/实例/authority epoch/cursor失效依赖。等待释放守卫、交付重新校验；断连/RESET/feed过期清空回源，写者不等ACK。默认TTL=0严格，显式TTL允许有界陈旧；远端内核TTL仍0、数据仍DIRECT_IO。完整pending事件、服务端活跃过滤及跨导出/远端内核通知尚未实现，见[缓存契约](../docs/metadata-client-cache.md)。

Access.Lookup 在一次调用中返回所请求 dentry 的名字与当前 inode 属性（含已存在的 pending 写状态，不含 Chunks）；FUSE Lookup 直接形成回复，远端不再追加 GetAttr RPC。SDK/Afero 也取得相同属性，不为 lookup 新建可变写状态。

本地Lookup将LookupAttr结果交给与Attr共用的currentAttr，无loaded写状态直接返回已有属性；有state/Handle时保持原锁和AttrWithWrite重新读取，分别比较mtime/ctime写顺序，最后还原实际dentry的parent/name。stagedFiles只读查找使用RLock，不创建写状态或第二份缓存。纯RAM基准见[Lookup重复查询优化](../docs/lookup-ram-performance-20261112.md)，不代表FUSE往返或磁盘吞吐。

FUSE Mount 固定数据缓存策略并复制到全部子 Node：本地默认 Open/Create flags=0，使用 kernel cached/write-through，普通 write 等待共享 core 接受；同挂载的 mmap 和普通读写共用内核页视图，msync/fsync 保持原确认边界。显式 Options.DirectIO / --direct-io / fuse.direct_io 或远端令两条路径均 DIRECT_IO，仅 direct+staging 追加 PARALLEL_DIRECT_WRITES。所有模式禁用 WRITEBACK_CACHE 和 DIRECT_IO_ALLOW_MMAP，数据句柄不设置 KEEP_CACHE；direct/remote 不支持共享 mmap。

独占元数据缓存：CLI打开真实本地core并持writer锁 → 校验无history/staging/direct且kernel_metadata_cache未关闭 → Options.ExclusiveMetadataCache → 属性/正负目录项1h。拓扑/xattr/mmap写回/应用O_DIRECT：标记active/epoch → 相关真实node ID属性专用prefence（失败不修改）→ 原core操作 → 结束epoch。直接具体*core.FileSystem的SetAttr省通知（成功由Linux推进版本、失败不发布新stat字段），unknown/custom/wrapper仍prefence；普通cached write成功/失败由Linux推进版本。全部保留全局active/epoch，Lookup/PLUS继续按全局重叠校验；GETATTR按下述统一clock检查相关域，已有inode的Link/Setattr回复属性TTL0，旧long回复由内核版本拒绝。目录OPENDIR在协议7.28起设置CACHE_DIR/KEEP_CACHE，Linux以mtime/i_version检查页；这些flag只用于目录，不改变数据Open/Create。无外部修改入口，不消费异步Namespace ring，也不声称完整core pending事件流，见[契约](../docs/metadata-kernel-cache.md)。

GETATTR 统一时钟：开始取 8B 全局 clock → 原 bridge 属性查询 → 检查 generic/目标协议 NodeID stripe 均 inactive 且最近 begin/end 时钟<=stamp → 保留或清零 AttrTTL。具体 core CREATE 使用 parent stripe：标记共享全局区间及 stripe → 原负 offset parent prefence → 原 core/bridge → 对应 end；下述 RENAME 单独证明 parent/source 集合。unknown/wrapper CREATE、未通过证明的 RENAME 与其他修改仍 generic（含 WRITE/Writev 空 ids）。相关在途修改的 end 同样推进时钟，碰撞保守失效；clock 饱和后再次需推进则永久拒绝 GETATTR/Lookup/PLUS 属性租约，EntryTTL 不改。固定 4KiB/256 槽不持 inode 引用，两次原短锁不跨 I/O，不动 FORGET 或同步确认；[采用与同轮验证](../docs/metadata-getattr-clock-validation-20261114.md)及[JSON](../docs/metadata-getattr-clock-validation-20261114.json)不代表整体 XFS 目标已达。

RENAME 属性域：只有 Mount 本身组装的具体 `*core.FileSystem` + 标准 `NewNodeFS` 显式交接；未知 Access 或 raw wrapper 不靠嵌入接口取得资格。raw 先开始全局 epoch/active → Node 捕获 source/target → 只读核对 flags=0、同父、普通文件 Nlink=1、source 的实际 wire/stable/core/cache 身份、无缓存 target 且 core Lookup 确认目标缺失 → 选择 parent/source stripe，否则 generic → 在通知前建立属性域 → 保留原 parent/source `InodeNotify(-1,0)` → 原 core 提交/完整 RAM 发布 → Node 结束属性域 → bridge `MvChild`/`ExchangeChild` → raw 结束全局区间。父/source 通知失败在 core 前返回并精确平衡；ENOENT、槽碰撞、generic 并发 owner 和 clock 耗尽继续原保守规则。

证明窗口依赖原独占 writer 契约和 Linux 同父 rename 已持有的父/source 排他 VFS 锁；直接 SDK 或其他导出写入不在契约内。Node 成功返回后按 inode 查询可读最终属性，Lookup/PLUS 仍因外层 active 降 TTL，不能将全局 end 提前至 Node 返回。协议号取 fork 初始化后不变的 `Inode.NodeID()`，不等于持久 inode，getter 不保留 lookup/identity 引用。新流程不增 core/CLI/TOML 配置，不改 Afero/blk、持久确认、默认 FUSE 或可选 cpfs transport；实际范围与正负控证据见[RENAME 属性域验证](../docs/metadata-rename-getattr-scope-validation-20261117.md)。

目录属性的传输延迟另由 [parent late-wire 回归](../export/fuse/metadata_parent_wire_linux_test.go) 覆盖：raw 层已通过 epoch 并授长 TTL → 暂停回复 → mkdir/rmdir 完成 → 发送旧回复 → 普通 fstat 检查租约。本机 6.12 仅屏蔽 parent 通知而保留 epoch 的负控会缓存旧 Nlink；目录页的 i_version 不能替代属性回复版本 fence。探针不要求未来内核保留此行为，正例始终要求属性正确。

cached 模式要求 FUSE 拥有数据修改路径。同 core 的外部 SDK/Afero/NBD 或另一挂载修改时须使用 direct，当前未实现这些外部修改的内核页失效协议；元数据仍按各自 TTL 管理。远端保持强制 direct、零属性/目录项 TTL 和权威 Gate，不因配置 false 改变。Afero/NBD 的公共存储选项和同步语义保持原状。策略、错误拒绝、同页混写及重开回归见[数据缓存策略](../docs/cache-policy.md)；[创建句柄历史](../docs/fuse-create-coherence-20261112.md)与[direct-mmap 历史](../docs/fuse-mmap-validation-20261112.md)保留旧源码结果。

SDK OpenFile 通过 LookupAttr 只取 kind/inode，再进入 Open 的共享 Handle 引用管理；打开不复制完整 manifest。数据读写按原路径加载引用，FUSE OpenData 的 inode 入口保持不变。

目录读取：fh 名字游标 → Namespace 短 RAM 读锁 → 每目录 AVL seek(name) → 有限当前属性页，不等待引擎队列或数据库事务；属性页用 AVL 节点 inode 直接取共享的有界属性视图，省掉每项的 children 和完整属性 map 查询。Open/Load 从完整持久 dentry 重建，成功拓扑、属性、哈希与有序树同时发布；属性视图不含 chunks/xattrs，生产修改统一维护。FUSE cookie 记录序号，Afero 同样分页；rename/unlink 的持久记录仍与 inode 同事务，显式 Sync 排空边界不变。CLI 的 directory-page-size 经 fs/option 作用到同一个 core；见[RAM 目录](../docs/metadata-ram.md)及[目录属性指针缓存验证](../docs/metadata-directory-attr-pointer-validation-20261115.md)。

目录的 READDIR/PLUS 由 `export/fuse/raw.go` 写协议回复，以名字游标处理部分消费和模式切换。本地 READDIRPLUS 的已有 child 以 24 项窗口交给 go-fuse bridge 批量复核 parent dentry、stable identity 并增加 lookup 引用，批内 miss 回退原有 child/Lookup 路径。远端每个新 wire 请求丢弃尚未消费的旧页并从最后消费的名字重取；READDIRPLUS 仅发名字/cookie 等目录项，EntryOut/NodeId 为零，不将可能在 RPC 后过期的 inode/属性注册进内核，路径访问使用普通 Lookup。EOF 和已消费名字之前的并发插入不是跨客户端目录快照。每次请求仅保留一页与一条有限回复，完整目录不进句柄缓存。

FUSE unlink/rmdir → Access.Unlink 的 NonDirectory/Directory 参数，不发外层 Lookup；远端一个 unlink RPC 携带同一约束。core 在 history/drain 前检查，server 在 lease/CloseLocal 前检查，Namespace 解析当前 dentry 后原子重验再进入原拓扑事务/owner/orphan流程。最终无保留的普通文件在一次 mu 内移除名字索引和 inode，不再发布随即删除的中间 inode 属性与时间顺序；retained、多链接和目录仍用完整发布 hook，父目录时间、change journal、引擎接收及 Sync 边界保持。Afero通用Remove用Any，blk无路径删除；files13/14拒绝忽略约束的旧端。具体语义见[删除类型](../docs/metadata-typed-unlink.md)及[UNLINK 发布验证](../docs/metadata-unlink-publication-validation-20261117.md)，查询次数与实际吞吐分别验证。

扩展属性沿 raw→go-fuse inode bridge→Node→core.Access→Namespace 的路径处理。Set/Remove 在同一事务修改独立 xattrs 键与 inode ctime，发布不可变 RAM map 并通知属性失效；普通 stat/目录回复省略属性 payload。history 模式先 checkpoint 和校验，再记录完整 preimage；备份、迁移、恢复与复制包含属性。远端读写沿认证 namespace/Gate，活动 direct 租约拒绝属性修改。FUSE 按调用者过滤名单；system.* ACL 与 security.capability 的未支持边界见[扩展属性](../docs/xattrs.md)，不返回会令整个挂载永久禁用 xattr 的 ENOSYS。

FUSE 在页前生成 `.`/`..`，cookie 分别为 1/2，真实 dentry 从 3 开始；虚拟项不进入持久索引、名字游标或 Lookup 引用计数。`..` 按当前 inode 属性取得父目录，跨父 rename 后不沿用打开时的旧 Parent；根返回自身。过小回复按前一 cookie 回退，seek/rewind 重新定位虚拟项，READDIRPLUS 为两项写零 EntryOut。

FUSE raw 适配器在独立 Lookup/GetAttr/Opendir/ReadDir/ReadDirPlus/GetXAttr 回调入口记录原子计数，core Stats 与 cmd stat 输出。PLUS 内部注册 inode 直接调用上游 Lookup，不重复计数。GetXAttr 委托持久属性查询，缺失返回 ENODATA；不能再按未实现能力返回 ENOSYS。

元数据交换：source.Sync → 一致快照 → 校验 volume/format/引用 → 新目标盘私有库批量复制（~8 MiB 临时记录）→ 校验/同步/关闭 → 原子发布。Export/Import/Migrate 不覆盖已有目标；Restore 校验 checksum/对象后 exchange，保留旧库。数据对象留在 backend，raw 依赖必须先消除。交换流只写 active bbolt HWM，不带预分配尾页。`InstallFreshNamespace` 进一步以可选精确字节长度/SHA-256 和有界 reader 安装完整多空间镜像：mmap 前验证 bbolt 页面结构并拒绝尾随页，随后在 `EngineStore.Load` 前限制全局稀疏 manifest 槽位，校验全 catalog/scope/marker/format/VolumeID/history/ref，在私有 native/bbolt/Pebble stage 重开验证后 NOREPLACE 发布；Published/Durable 分离，发布后错误保留现场，不注册 Authority participant。Authority `CPFSAUS1` 的 `InstallSnapshotBase` 先验证不同 NodeID 的 destination 身份、完整 v2 journal/watermark 与 Raft cut，再比对已有 committed prefix；ahead/分叉拒绝。旧 DB 先硬链唯一 backup 并 Sync 目录，fsync 后的候选原子 rename 为 authority.db 并再 Sync，exact cut 只补目录屏障。`MetaServer.Run` 在 durable pending cut 通过 Raft anchor/hard state 与 `InspectSnapshotForConfig` 独立验证、但保留 Authority journal 不可验证时，关闭临时 Authority，执行 base install，重开并核对完整静态 cut 后才安装 fresh native；跨 NodeID 也只允许沿该重写路径，未验证身份/cut fail closed。placement `InstallSnapshot` 同样支持可选源流摘要，并分别绑定源持久 identity 与目标 local identity：源 identity 不同时只在私有 staging 完整验证后替换 `format/storage-identity`，canonical 重建并再次校验同一逻辑 fingerprint，最终硬链接 NOREPLACE 发布；bbolt v2 schema 和已有卷不变。启动事务从 payload 的只读 `CheckSnapshot` 取得 source identity，从现有目标或 Open 将初始化的最终路径独立取得 local identity，发布前由 `VerifySnapshotRebase` 重跑完整逻辑/identity/applied/physical SHA 复核；journal v2 分开保存 source payload 与 local candidate 的 Bytes/SHA256，旧 v1 journal 拒绝。运行中 InstallSnapshot 命中本地 journal 不覆盖 base 时，只有独立 payload 校验与安全前缀分类成功才返回 sentinel；weighted Meta supervisor 关闭 listener/Raft/native/DB 后重跑同一启动流程，最多三次无进展。所有 owner close 成功才返回 sentinel；任一 close 失败保持普通 fatal error，不使用旧 listener/DB 可能仍持有的资源重开。该自动恢复是受控进程内 `Run` 重启，不是活动 Store 热替换；WAL compaction 不会随启动、恢复或 snapshot 创建自动触发，只能经默认关闭的 admin-only `server raft compact-wal` 显式调用既有 Authority gate。

公共 WithMetadata 在 options 应用与参数校验后打开并加载所选引擎；初始化失败即关闭。成功后 core 拥有数据库，幂等 Close 先结束 worker/备份再关闭数据库。WithNamespace 则保持外部资源所有权。

CLI 迁移：停止写入并 Sync backend → 卸载/停止 blk → 校验源/目标路径 → 取得两把进程锁 → source 一致快照 → 校验镜像 → 目标盘私有 native 库 → 同步/校验 → 原子 NOREPLACE 发布；源库保留。配置和新的 raw 缓存 owner 由操作者在确认后切换。export 可由 core pin/上传快照内 staged 数据；migrate 裸引擎拒绝 staged。

阵列 CLI 配置：lfhy/flag 合并 storage.array（块模式 block.storage.array）与标量参数 → 解析成员数组/展开路径 → 校验不重叠命名空间与几何 → 创建叶 backend → 校验阵列 superblock → core 将 StorageIdentity 绑定到 metadata format bucket → 启动 workers。元数据导出/备份保留布局指纹，错阵列在缓存读取之前拒绝。

阵列成员：ArrayConfig 构造 Local/S3/Memory 叶 → NewArray 核对 superblock → 统一 spool、SHA-256 和提交路径。不可达成员按既有降级语义处理，不视作空命名空间；介质恢复后重新打开配置再修复。SDK NewArray 不接管调用方成员。

创建/挂载：setup/new/mkfs → 交互或 --yes 收集计划 → 校验布局/路径 → 0600 配置原子 NOREPLACE 发布 → 在存储所有权锁内确认 metadata 不存在 → 初始化格式/阵列/空卷及备份 → 关闭。--config-only 在发布配置后返回。mount -c 合并全部原有参数，后台父进程 re-exec 独立会话子进程 → 子进程创建 core/worker → 本地Export.StartDiagnostics显式启动服务 → fuse.Mount等待就绪 → readiness FD 确认 → 父进程返回 PID/日志。诊断启动失败不进入挂载，FUSE失败由Export.Close清诊断；退出由Export.Close先stop/join诊断再关引擎。远程Export不建本地诊断socket。失败与超时返回非零且回收子进程。--foreground 保留直接前台执行。

开机挂载：service enable 解析已有配置、不打开 writer → 当前用户专用锁 → crontab -l → 仅替换该绝对配置路径的标记行 → crontab - 安装 @reboot。记录程序/配置绝对路径、cwd 和 mount 显式参数，开机强制 daemon，关闭 auto-mount/new-volume，启动日志独立追加；不复制临时 shell 环境，不负责系统依赖排序。service disable 仅移除该任务；--auto-mount 在新卷创建或挂载就绪后复用注册，daemon 子进程不重复注册。

同步卸载：umount 从配置或位置参数确定目标 → Linux mountinfo 核对 compactfs 身份 → /sync 等待 backend → 再核对 mount ID → fusermount3 -u → 等待同程序的挂载进程退出。同步失败保留挂载；不自动禁用开机任务，不改变 Afero/NBD 生命周期。

FUSE 权限：cmd/storage/fuse.go 合并 CLI 与 fuse 配置 → 校验 UID/GID 和八进制掩码 → export/fuse.Mount 复制不可变策略、启用 default_permissions 和 NullPermissions → Lookup/Getattr 及本地 READDIRPLUS 返回有效属性，由内核检查 DAC/补充组/sticky；远端 READDIRPLUS 不预取 inode/属性，后续路径访问通过 Lookup 取得。Create/Mkdir 使用实际 Caller 或显式身份覆盖，并读取实时父目录继承 setgid；创建/chmod 的有效模式持久化，挂载本身不批量改写原属主或模式。新卷根属主由初始化进程有效身份产生；该 FUSE 策略不进入共享 core/Afero/NBD 的数据路径。

CLI allow-other 在读取配置前按有效 UID 选择默认值（root=true，普通用户=false），显式 TOML/参数继续覆盖，default_permissions 始终独立。new/setup/mkfs 保存解析后的布尔值；后台和开机挂载沿用配置与显式参数，不根据文件属主猜挂载进程身份。

阵列离线恢复：卸载并取得 metadata writer 锁 → 打开相同 ID/布局 → 若本地 metadata 存在则核对身份 → List 逻辑对象 → 校验并解码有效数据片 → 为每个对象重建全部数据/校验片 → 补齐提交记录。单对象修复不代表其他对象已完整；Stat/去重会逐片检查存在与长度。缺失 superblock 的非空成员只能认领同布局的物理片/有效记录，外来文件拒绝接管。

阵列 List 先检查成员 superblock，再把成功的对象目录计入组可用性；新空替换盘不计为有效目录。丢失整个条带组时返回错误，不允许把部分对象集合当成完整枚举。

历史底层契约：旧内容已在 backend → RecordHistory 二进制记录/双索引/保留事务 → 显式 Sync → 允许修改。记录失败停止修改；操作失败可留下 preimage。恢复时先校验历史与对象，再原子发布新 inode；不能让活动导出继续使用旧页缓存。

WithHistory backend 写入：同 inode gate → 排空既有 raw → 同步操作前版本 → Write → 排空编码/backend → metadata Sync → 返回。截断/删除/重命名/TRIM 同样先保护旧状态。恢复：停止导出及句柄 → 读取版本/检查对象/记录被替换目标 → 原子新 inode + origin → 配额重算及 Sync → 重新打开导出。

硬链接：Link(inode,parent,name) → 同事务追加 dentry → 派生 Nlink，不复制 chunk。Unlink/RenameEntry 指定实际源名字；其他链接继续使用同一 inode，最后链接消失且没有 owner 才释放逻辑 quota 并退休引用；已有打开者保留 Nlink=0 的持久 orphan。一个 core 内各次 Open 共享 Handle 的可变 I/O 状态，File 的关闭状态各自独立；Release 后仍有任务时保留 Handle 到完成。完整元数据备份保存全部 Dentries，不能从 canonical Parent/Name 推导别名。远端 inode-only `remove` 在短锁内保留 retiring/属性/lease 探测，仅对 refs=0 单链接 cache entry 标记 retiring 后在锁外 CloseLocal，失败保留 cache，再在锁外删除提交时 canonical link；结果不可自动重放。远端 `unlink` 同样在短锁内完成 dentry 查询、typed kind 校验、lease 探测和条件版本预检，只对 refs=0 最后链接 cache entry 设 retiring 并在锁外 CloseLocal，随后在锁外执行普通删除或最终 CAS；普通删除的线性化点是 core 提交时的当前名字，预检不是身份证明，CAS 冲突保留新 entry。远端 `rename_entry` 在短锁内完成源/目标查询、flag/capability、typed/CAS 预检和不同 inode 目标的 retiring 标记，锁外先 CloseLocal 目标、再 Sync 源并把源 `f.mu` 保持到 core rename/CAS 提交结束；`rename` 与 `rename_entry` 的线性化点都是 core 事务重新解析的 dentry，准入预检不是身份证明。inode 路径的 `rename` 同样在短锁内完成源/目标 retiring 与 lease 探测、只对 refs=0 单链接目标标记 retiring，锁外先关闭目标 cache、再 Sync 源并在 `core.Rename` 返回前保持源 `f.mu`，尾部 flush 不会复活旧名字。

最后链接删除/覆盖：topologyMu 内查目标及文件/目录 owner → 有 owner 时同事务移除 dentry 并写 orphan marker（inode→最后历史绝对路径），保留 inode/chunks/quota；旧 FD 按同一 inode 继续工作。最后 Close 成功归还 owner 后最终 ReapOrphan；异步 Release 的 jobs 完成后由按需单 reaper 回收。零引用的既有在途任务仍在拓扑/registry 锁外排空并重查，排空失败保留名字。Reap 不操作旧 dentry，防止破坏复用名字；raw pin 仍须原 metadata 屏障后解除。启动先恢复 journal，再清理上个进程的无主 orphan；备份/引用扫描包含 orphan 数据。Open 注册使用同一拓扑门禁；CreateFile 从 dentry 提交前持有该读门禁到首个 Handle 可见，拓扑写者不能把 create+open 拆分；Close 仍扫描异步错误。

renameat2：Access.RenameEntryFlags → 按已认证 namespace 的 rename_entry（远端）→ core 门禁/可选历史 → meta 单条拓扑事务。NoReplace 检查已有目标并返回 EEXIST；Exchange 同时交换两个 dentry 与所选 canonical 属性，不动数据引用、orphan 或配额，双方向目录环返回 EINVAL。两侧在途 direct lease 阻止远端交换，FUSE 仅在成功后更新内核 dentry 缓存。Afero 标准 Rename 仍使用 flags=0，blk 不提供路径重命名。远端 rename_entry 的短锁准入只做形状/typed/CAS 预检与不同 inode 目标的 retiring 标记；目标 CloseLocal、源 backend Sync 和 core 提交都在 Server.mu 之外，源 `f.mu` 保持到提交结束。同 inode 的 Exchange 或纯移动不重复加锁/关闭 cache。

硬链接历史：按 inode 自动写前记录使用 canonical 路径，Unlink/RenameEntry 使用所选路径，CheckpointTree 按实际遍历名字记录。文件恢复只替换一个名字并发布新 inode，其他别名保留旧 inode；逐项配额只在原 inode 的最后链接被替换时扣除，不把按路径版本当作完整链接拓扑快照。

历史 CLI：setup/new 的 --history → storage.history（块模式 block.storage.history）→ mount/blk 统一 WithHistory。离线 history list 用索引分页，show --version 查看详情；rollback/restore --version 共用实现，用保存路径或 --to 解析目标，--parents 可建目录，--replace 才允许替换，成功 Sync 后重新挂载。

路径历史：history list/versions /dir（或 --path）→ HistoryQuery.Recursive → 持久 ancestor hash + ID 索引 → 有界 ID 升序页。目录无需仍在命名空间，包含已删除后代；根目录用主表，--recursive=false 用原精确路径索引。show/rollback /file --version 必须核对历史路径；tree_index 标记阻止旧开发历史库返回不完整结果。

时间恢复：rollback/restore /dir --at RFC3339 → 原缓存 journal checkpoint → 分页挑各路径 Time<=at 的最新镜像 → 有界摘要排序（父目录先）→ 全组目标/配额检查 → --dry-run 返回；执行时先校验对象并将镜像暂存私有文件 → 逐条回读/校验 → 创建缺失树内父目录 → 目录属性原地恢复或文件新 inode 发布 → 增量 quota → Sync → 计入 completed。替换前保存目标镜像；retention 可以删库中源记录，但临时镜像保护本次恢复。错误清临时文件并返回部分确认进度，不删除未选中项或移动改名后的路径。

历史 clean-preimage 快路径先检查共享 raw pending/jobs/active 与 staged refs；全为不可变 backend 引用时跳过重复 flush，记录事务本身仍 Sync。bbolt Sync 空队列跳过空更新事务，保留实际文件同步和写失败检查。

历史分页同时受记录条数和 8 MiB 编码字节限制，大记录独占一页；以最后 ID 继续直到空页，避免大文件完整 manifest 导致一次查询的内存乘上 4096。

增量版本恢复：验证 base 与 packed delta 引用 → 按窗口合并有序范围（允许稀疏、交叠和跨窗口）→ 核对 packed 原文 hash → 生成最终窗口 → 原子发布新 inode。history journal epoch 与整组版本同事务同步提交，重复消费幂等，最近标记不无限增长；journal 前台产生此类日志。

journal 写入：同 inode gate → 首次 base/backend + metadata active epoch 提交 → 容量预留 → 普通 raw 写聚合 → 可选 MinLZ 缩小后 CRC 追加范围数据及写前属性 → 返回（未 fsync 不承诺断电持久）。local fsync 同步日志/metadata/raw；backend sync/idle/容量/备份/关闭持 topology 独占 → raw 最终窗口提交 → 增量按窗口打包/去重 → versions+committed epoch+清 active 一事务 Sync → 原子 Reset。启动发现 active 必须同 mode/原 cache，恢复 base 后 redo，再幂等 checkpoint。

小日志帧合并一次 WriteAt；预留和 epoch 工作预算按原文计算，压缩不增加回放工作上限。元数据同步 Update/Barrier 提前结束异步 batch 收集，历史 group 按 inode 去重保留扫描；事务和显式 fsync 顺序不变。

checkpoint 两遍校验 epoch，整个 inode 纯追加时从最终 manifest 借用窗口引用（优先从保留 raw 读取，校验 hash 和日志内容），跨 epoch 不对齐也不另造对象；一次仅缓存一个校验窗口。包含覆盖的 inode 继续打包日志。生成各 preimage 时合并同对象连续范围，冻结独立 patch 切片后才生成下一版本。

第一遍只读记录头确定追加资格，第二遍验证解码内容；raw 窗口优先通过共享 utils.FileBytes 借用只读 mmap，失败时复制，换窗口/出错/退出均释放；不把 view 保存到历史对象中，不修改共享 backend decoded cache。只有覆盖增量实际打包时才分配 pack 缓冲。epoch 版本估算上限 16 MiB，同时受保留容量限制。stat.history 记录成功 checkpoint 各阶段墙钟累计值；benchmark 在读回前保存这些差值和堆分配/GC。

三种导出统一依赖 core.Access/DataFile：Lookup/Create/ReadDirectory、GetAttr/SetAttr、打开与数据 I/O、块几何和同步均由存储实现负责。当前本地实现仍调用同一个 Namespace；协议层不再打开元数据 KV 事务。FUSE 远端实现使用零属性/目录项 TTL，Open/Create 都请求 DIRECT_IO；Flush/Release 的异步边界与 Fsync 分开。

独立模式启动：server init一次生成角色0600凭据 → Gateway建立对等成员 → Auth打开账号DB/内存快照（HA先同步auth WAL与digest）→ Meta开放注册WS/503 health → Data持久storage incarnation后注册并续租 → 至少3节点后打开RF3位置索引和本地core → 启用files文件服务；active leader 的 `/healthz` 还会按当前 Registry 重算三个 distinct、健康、非 draining 且可容纳最大对象的数据节点，租约瞬断时返回503而不是把旧 ready 当成永久许可；兼容内置Auth与固定upstream网关仍可独立验证。远端mount/blk或files.Open(WithRemote)只建立连接，不打开本地Namespace。

集群备份：admin RPC → 文件服务quiesce活动句柄并drain backend → 持久登记保护根与生命周期 → 统一authority gate内捕获namespace/placement/authority同seq镜像 → 释放门禁后上传独立Local/S3 backend → 最后发布含不可变对象根和XXH3-128的manifest。恢复只写全新目录，校验三镜像与Data副本身份/内容，生成新incarnation/epoch和Meta配置；Data gate ACK前不Ready、不Active。

文件传输：控制RPC获取精确短期STS计划 → HTTP body完整长度/XXH3校验 → 同inode共享DataFile下排序写入/读取 → backend sync压缩并把同一opaque表示并行上传3 Data → 校验签名持久receipt → 同步位置索引 → 核心替换引用并同步namespace。普通Write ACK只表示Meta接收；启用staging的local fsync只确认Meta本机恢复边界。未完成PUT在实际WriteAt前重新检查会话/句柄/计划门禁；Close先撤销计划，失败保留文件状态供重试。网络错误不自动重放修改。

Data/Compute的请求Guard持有到完整response Flush；Data默认两分钟处理期限，兼容Meta stream受STS/计划较早期限限制。取消时设置连接读写deadline打断阻塞，再join回调并清除deadline。DATA PUT在body完整校验后先持久descriptor，再提交首条inventory intent，最后发布payload；payload成功后的第二次inventory同步提交仅在首条`ProtectedUntil`不足`min(ProtectionTTL, RequestTimeout)`时执行，否则默认10m/2m配置跳过重复提交并保留首次`DurableAt`。短TTL、慢发布和续保护仍走第二次提交；两种路径都必须全持久后才返回receipt。Data/Compute停机：在同一admission锁内置closing → 取消BaseContext与请求 → 停止并等待注册 → 十秒Shutdown，超时Close连接 → join全部已进入handler → 关闭inventory/codec/设备/状态锁；连接关闭不替代handler退出。

直连文件写入：取得单 inode 版本租约 → fixed/CDC rawhash 批量查询命名空间内容索引 → 命中复用 canonical Ref，miss 才编码并分配逻辑卷 → 选择同节点可达入口（双入口先签名 HEAD 探测）→ RF3 持久签名回执 → Meta 校验原规划并发布 placement → 比较原 inode 版本、保留 history 前镜像并同步新引用。失败不修改原引用，完整覆盖不需要下载旧窗口。读取逐副本/入口回退，编码和原文都验证后交付。

元数据复制组装：replica.NewEngine注册namespace Apply及watermark → Update在Authority提交gate内用meta.PrepareReplication捕获确定edits → 多数提交后meta.ApplyReplication将edits和marker同事务落盘并Sync → Authority确认后才发布Namespace RAM。外部 chunk 发布后仍调用独立 `SyncMetadata`，不可仅凭此前 durable Update 与读取 Barrier 省掉后续健康/队列/新发 I/O 错误检查；后续 Sync 失败不代表已发布 mapping 回滚。快照直接使用已持统一屏障的base；单空间替换继续生成同一批次格式，不改持久wire。

Raft启动/切换：安装并持久消费一次性投票材料 → 注册确定Apply域 → 重放已commit全WAL并核对native水位 → PreVote/持久单term单票与加权多数选举 → 当前term提交/读屏障 → 接收节点注册并确认持久门禁 → RF3 Data就绪 → 激活并从已应用状态创建core。Gateway即时更新role/term，仅路由当前leader。失主或不确定提交使旧会话退休；只读可重连，修改不重放。空盘不投票，排除自身取得存活多数证据、追齐commit/apply并绑定该term投票后才恢复权重。weighted 写入由 `ProposeInTerm` 自身完成当前 term 的加权多数 append 与本机 Apply，Authority gate 串行化已应用前缀，读 `Check/ViewBarrier` 仍先做 ReadBarrier。显式 `EngineHashiCorpRaft` 走 `StartHashiCorpRaft`：同一 Authority FSM 通过 HashiCorp adapter 的静态成员与 mTLS transport 启动，激活前执行 VerifyLeader/ReadBarrier 和 native watermark 校验；写事务只做 VerifyLeader quorum heartbeat（不再追加本地 ReadBarrier），读屏障提交新的 quorum LogBarrier 并等真实 FSM future，再复核同 term/Active；写入仍使用 term-bound proposal；Meta/Auth 从 cluster JSON 加载静态成员、证书 pin 和 TLS 文件后选择该路径，默认仍 weighted。`migration-rollout` 的离线 HashiCorp bundle 现在额外要求 canonical target manifest/inventory 和逐成员 state digest，并把 target identity 绑定 durable rollout state；它仍不做 WAL/native 导入或生产切换。

外置认证：Meta 接收客户端握手 → Auth从已提交内存快照查询当前AK/namespace/revision并校验调用Meta权限 → Meta 本地批准文件计划 → Auth 以相同 epoch/incarnation 签精确 STS → Data 本地验票。Auth 更新代数需要显式配置重启，旧配置拒绝回退；文件提交仍由 Meta 统一 WAL 决定。

网关 Join：A 请求 B → 双方持久 peers → 后台交换完整有界成员/服务集合 → C 加入任一节点后逐步互通。服务只由注册进程续租；gossip 保留 origin/version/Expires，不让下线租约永久存活。入口按 Auth/Meta/Data/compute 服务类型选择 owner，再透明代理控制与流式数据。

多用户：init生成固定NamespaceID与每空间多组AK/SK → Auth Lookup返回AK归属 → Meta按认证Principal选择独立文件服务 → 签名卷响应核对期望NamespaceID → scoped metadata/placement及Data对象授权。签发带原始AK，Auth再次核对权限/归属；空间不匹配不回退默认。管理员备份按固定顺序quiesce所有文件服务后进入一次authority barrier，v2清单逐空间验证并整库恢复。

凭据撤销基础：用户票据v3签入原始AK/revision → 节点以本地内存revision表拒绝disabled/旧revision → 签名控制更新先提交bbolt、再发布内存并ACK cursor。默认/服务票据继续兼容v1/v2，维护票据不冒用用户AK。撤销同步的调用方必须协调完整节点集合后才确认集群边界。

Auth管理CLI通过admin身份调用namespace/key事务 → bbolt持久化 → atomic不可变快照；create/rotate只将新SK写入0600新凭据文件。管理自轮换先保存新admin再撤销旧AK，失败保留旧入口。--wait让Meta排空在途用户操作、应用资源策略，再确认所有配置Data及在线Compute的持久撤销ACK；失败明确Auth已提交，不回滚为旧AK可用。

Data/Compute的撤销feed游标与authority代数在同一持久header中绑定；gate推进后先把游标持久重置到0再ACK，旧AK的revision floor和禁用墓碑继续保留。恢复Auth的低序号新撤销不得被历史高游标跳过；安装记录和新游标同事务提交，节点重启按header恢复游标。

控制连接断开后，files客户端仅对volume/getattr/lookup/readdir/heartbeat/compute.members等只读调用重认证重试一次，核对cluster、namespace与VolumeID并建立新session。旧句柄generation失配返回ESTALE；未知结果的修改与上传/发布计划不重放。

服务配置的短-c别名在各FlagSet创建时只注册一次，ConfigFiles多层路径绑定不得重复追加别名；Data/Compress与其他服务保持同一config入口。

单namespace备份v3只导出选中scope的逻辑bucket与placement，不携带其他租户WAL。恢复先复制已停服务的当前完整三库到新目录，仅替换目标scope，并以更高代数向保留的统一WAL追加确定恢复批次；其他租户当前逻辑镜像保持，fresh standby可完整重放。运营backup protection取当前/备份并集，避免回滚丢失较新备份保护；对象校验/预算失败不发布目标目录。

Compute Guard从Authorize贯穿有界队列、body读取、codec、响应签名与Flush，将代数/撤销安装与执行确认排序。慢body/慢response受请求超时与ctx取消deadline约束，关闭等待取消回调退出后再回收资源；更新门禁不得先ACK仍排队的旧权限任务。

Auth严格灾备：独占离线快照 → 新目标校验同集群/更高epoch/新incarnation → 按AK排序永久退休所有client/reader、擦SK并追加disabled feed → native marker归0并保存来源审计 → 原子发布新DB。全部成员使用同备份和同signing generation、全新 Raft 组与 WAL，旧Auth全部隔离；管理/服务后续撤销另做可信对账。用户只能创建新AK，不轮换退休AK。

Auth HA：独立物理成员身份 → 固定成员加权 Raft 复制确定 auth mutation → 多数权重持久化及本机 native Apply → 仅 leader 通过新 quorum 屏障后开放 Lookup/Issue/管理。Gateway 传播成员 Role/Term，发现不授予领导；选举 term 不改变 Meta/Data 签票代数。

跨区域转发：服务注册稳定ID/Region/私网Endpoint到owner GW → 对等网关传播有界租约 → 客户端或Raft使用ServiceEndpoint前缀 → ingress按owner转发并签有界hop头 → owner剥前缀连接私网服务 → 端到端HMAC RPC/原始HTTP流完整验签校验。网关数量不贡献投票；region不进入对象ID或认证。region默认空且可省略，不阻止启动、注册或RF3，同样不要求三个不同区域。

全局资源：Auth catalog策略 → 显式缓存预留扣除 → 全catalog（含禁用/未打开）按weight分剩余 → quiesce统一更新各core上限；后台任务共用进程worker许可、控制请求共用64许可。raw缩容保留pin与临时超量、反压新增，直到原确认链排空。

副本维护：全namespace有界扫描 → 解析 region、健康容量/weight与draining → 完整读/校验旧表示 → 新Data持久receipt验签 → CAS旧placement并统一WAL发布。Raft runtime 拒绝在线物理 GC，尚未实现跨 leader 删除 fencing。backup reconcile按backend/key/digest确认manifest保留或已删除后调整持久保护，未知发布不释放。

直连读计划协商：新客户端请求grant_format=2 → Meta按node/incarnation对最多256精确Objects分组 → Auth逐组签票 → 响应临时凭据字典+对象索引；旧客户端缺省inline每对象票，新客户端兼容旧服务。HTTP对象请求仍以单个精确descriptor验证授权，入口代理需容纳有界批量token header。

Auth恢复：严格离线Restore退休用户AK并归零native marker → raft-init在新目录生成独立GroupID/更高Consensus.Generation及一次性材料 → 各节点相同可信seed启动 → 首条共识日志记录完整typed状态 → 后续变更多数提交后native与内存原子发布。节点丢盘从首条seed+全WAL重建，不从旧JSON复活已退休账号。

Meta灾备：隔离全部旧voters → 协调备份验证三镜像与RF3对象 → 新epoch/incarnation及确定placement清理suffix；单空间恢复以当前全库为基础保留其他租户 → server raft-init --journal冻结完整稳定应用日志 → 有界生成新组各成员term1 committed genesis → 空namespace/placement重放 → 新quorum屏障与Data门禁持久ACK → 开放客户端。省略journal仅创建空卷组，不恢复旧卷。


- history开启时，rename flags的history.topology门禁覆盖source/target preflight、checkpoint、preimage和命名事务；并发Link先发布的同inode别名或其他目标均让NoReplace返回EEXIST，不作为普通rename的同inodeno-op，也不追加失败操作的版本。

- symlink创建：协议调用Access.Symlink → meta同事务保存inode/target/dentry及父目录时间 → 返回属性；不创建DataFile或chunk。readlink直接返回持久target，普通读取保持noatime。FUSE由客户端内核跟随；Afero/core.ResolvePath逐组件Lookup/Readlink，保留link/..顺序、相对父目录和40次上限，最终创建使用解析后的parent/name。

- mknod：CLI默认nodev（allow_dev显式dev）→ FUSE Caller/mask/setgid → Access.CreateDevice → meta同事务保存类型/rdev/dentry/父目录时间；远程files.mknod沿writer/namespace/Gate门禁。stat回复Rdev；打开设备由客户端内核dev/nodev及权限处理，不创建DataFile、chunk或HTTP数据计划。

- xfstests 普通重挂：上游 mount -t fuse → 仅私有 namespace 可见的 adapter → 核对当前 namespace、owned registry、volume.json 与 helper SHA → 拒绝已挂载 target → 继承 check PGID 启动 `--reuse` helper → 等待上一代 mount.lock（unmount/server.Wait/core.Close 后释放）→ 重开原 backend/metadata → syscall.Mount 实施选项 → 只读 Statfs 核验 flags（仅 EINTR 最多尝试 8 次，mount_statfs_attempts 分代记录；其他错误/耗尽失败，不重放 mount/写入）→ 原子发布逐代 ready → 核对实际 source/type/target 后返回。卸载后 helper 正常 drain 并保存该代最终报告；adapter ready 成功不替代最终完成，runner 还须逐代核对 PID/start_ticks 与完成状态。此工具不改变产品 mount 或元数据格式。

- xfstests `--scratch`：每 attempt 新 TEST 卷 + 独立新 scratch 卷/第二 source → scratch 初挂核验 → 外部普通 umount、等待 core.Close 和成功最终报告 → check 使用真实 SCRATCH_DEV tag/SCRATCH_MNT → 上游 FUSE `_scratch_mkfs` 自行 mount/清空/umount，adapter 复用该 scratch 卷 → 停 check 组/两边初挂和复挂 helper → 扫描整个 attempt 无残留进程/子挂载 → 两套挂载报告分别留证后才可 explicit discard。任何初始化失败不启动 check；scratch 模式随 run 持久化并约束 resume。没有原始块设备或伪造的 mkfs 确认。

- xfstests 的 MOUNT_OPTIONS 以 `-o dev,nosuid,noatime` / `-o nodev,nosuid,noatime` 记录 helper 实际策略 → 上游按配置判断 atime 等前置条件 → mount 实际接收 `-o` 与完整 CSV 两参数。默认 noatime 不能只在 syscall flags 中生效而从配置中遗漏；更新工具不改写旧运行记录。

FUSE Create 成功发布名字后，首个 DataFile 的打开使用保留 Caller 的独立 completion context；本地脱离原取消，远端另限30秒。此阶段不因原请求随后中断返回可重试EINTR，真实完成错误按completion context转换。Create准入及普通Open保留原取消语义；不回滚已发布名字或重试整个Create。

FUSE 的 Create/Mkdir/Mknod/Symlink 返回 child，go-fuse bridge 仅在回调成功后安装 child、分配协议 NodeID/lookup 引用并登记 FH；Node 不提前 AddChild。Unlink/Rmdir 返回权威删除状态，bridge 成功后统一 RmChild。Create 已发布名字而首个 OpenData 失败时不回滚 Namespace，也不预装没有成功内核回复的 child；后续 Lookup 正常登记，最后 FORGET 可回收。精确引用计数由真实 raw bridge 测试覆盖，内核挂载回归检查实际操作与关闭，不以自然 FORGET 时机代替计数证明；见[所有权与验证](../docs/fuse-child-ownership.md)。

连续 READDIRPLUS 页在本地 FUSE 句柄上可通过 `DirectoryPageReuseProvider` 复用上一页的 `[]meta.Entry` backing；`currentMeta`、wire reply 和重放名字在下一页之前已复制，复用不改变游标、属性租约、child 注册或 FORGET。Afero、远端 Access 和普通 `ReadDirectory` 不接入该借用接口，验证见[目录属性页复用](../docs/metadata-directory-page-reuse-validation-20261115.md)。

## 小写 create 的持久轮次

create 使用 `Namespace.CreateSizedAdmitted`：在 name/`topologyMu` 门禁内先做 quota reservation，再把 inode、dentry、父目录属性和初始 size 放进同一次 `applyCreate`；事务失败必须 abort reservation，不能留下可见名字。成功后 core 发布首个 Handle 并提交 reservation。全局 `Reconcile` 与 create admission/publication 由 `quotaSync` 互斥。这样删除了 create 之后单独的 size `Modify`，不改变 RF3 数据 receipt、metadata durable 边界或稀疏空洞语义；profile 和 A/B 见[小写写路径](../docs/multiwriter-smallwrite-write-profile.md)。

## 可选原生元数据引擎

`meta.Open` 按 `EngineNative` 或既有 native 格式目录选择自研引擎；取得目录内稳定 owner 锁，校验并重放完整事务，截断物理不完整末尾。回放从空根以局部私有 owner 连续构建检查点与 WAL 帧，完整校验/解码后才应用；尚无读者，跨帧复用节点，文件/目录同步完成后才构造并发布 Engine，后续 writer 不继承回放代数。Namespace 普通修改先进入 512 有界队列并发布其 RAM；writer 在 100µs/最多256回调内准备私有修改集（本 attempt 复用一个 callback-scoped Tx，逐回调重置上下文/计数；ops先复制到独立frame后才清暂存引用，仅保留容量<=64，超限舍弃；首次触及复制路径、后续复用本轮节点，遍历换代冻结）→ 按回调边界合并追加完整 WAL → 短 RAM 锁原子发布最终 AVL 树根，显式 Engine.Update 等待提交；RAM 读者不跨日志 I/O 等待。Barrier 等待此前队列可见不 fsync；默认周期 fsync，显式 Sync 与集群 Apply 后 Sync 追平队列并保留原确认边界。Compact 先封闭准入并排空已接受更新，再写私有临时检查点 → fsync → 原子 rename → 同步目录，写者串行等待；Close 停止并等待周期任务、封闭准入并排空队列，最终同步并释放文件与 owner 锁，失败须报告。

快照确认原语：源捕获完整镜像 → IssueSnapshot 持久保存 peer+精确 Info（不移动 ACK）→ 传输方核对认证目标的持久安装 receipt → AckSnapshot 原子写入该 peer ACK 与 confirmed 并 Sync。confirmed 保留支持相同 ACK 重试；PendingSnapshot 采样后再 Sync，避免广告未持久签发。相同 S 的不同镜像拒绝，旧代数/未来/早于回收水位的镜像拒绝；同一精确镜像可重新签发恢复丢盘目标。在线传输方必须使用该账本验证精确持久 receipt。

复制专用库更换原语：持外层稳定 writer 锁 → 启动先处理相邻 snapshot-install intent → 稳定 ReplicaStore 准入内检查 Home/游标/receipt → 持久 intent → 私有 job/database 完整安装候选 → 声明 Info 与实际镜像全等 → 关闭旧引擎（Close 失败也不复用指针）→ 一次 EXCHANGE → 同步 job 与活动库父目录 → 重开新库验证并 Sync → 清除 intent。交换后的 job/database 保留旧库；重启按活动 receipt 判别已交换则向前完成，交换前可取消自有候选，无法识别时保留现场拒启。该层无网络、无自动提升。

在线恢复：sender 空闲也检查 peer 回退/待确认快照，先probe receipt再读旧outbox → 缺基线则 cmd 单份 spool owner 取 serial→全部 Files.Quiesce→Home capture(S) → 释放门禁 → 持久 offer → HMAC WS begin/≤1MiB chunks/commit → ReplicaStore 校验/交换/Sync/重开 → 精确 ACK → 源 AckSnapshot → S+1 增量。传输失败关闭reader并重新捕获，lost commit ACK可凭durable pending offer恢复。关闭 capture准入/join→files/core→sender/retention/status join→spool close→Home；临时spool非重启恢复依赖，crash residue不自动扫删。

逻辑卷写入：单inode lease → 分块并计算rawhash → 每页256个内容探测 → 命中跳过编码/上传，miss的同内容pending共享卷/RF3 → 三份持久回执 → canonical完整引用 → inode版本CAS。读：已批准leaf Ref → RAM DataVolume→RF3 → 健康注册成员/本region优先 → 精确批量STS → HTTP数据完整校验。整卷维护：预算覆盖完整卷 → seal+epoch fence → 验证/复制全对象集 → CAS发布新路由；失败沿用原布局。协调快照同事务读取对象与卷，单空间恢复保留其他租户。描述符GC保守保留活对象所有实体，不承诺迁移残留立即回收。
2026-11-27 Raft append/pending/init 的连续 suffix 在一次同步 bbolt Update 写入后直接发布尾项水位；hard-state 和无法由参数确定尾项的路径在同一 Update 内校验 WAL，坏尾项整体回滚。该优化不跳过 Sync、quorum 或 native Apply。
2026-11-27 follower Handle append：入口响应先执行 committed term lookup；持久追加后若 commit 未变则复用该 lookup 结果，若 commit 推进则重读 WAL，再返回动态 leader/term 状态。
2026-11-27 follower Handle append：当 previous index 正好是 committed index 时复用入口 term lookup；索引不同或 lookup 出错仍执行独立 `termAtLocked`。
2026-11-27 HashiCorp 启动流：`configuredConsensusEngine` → `HashicorpConfig.validate` → `ValidateOptions`（纯校验）→ `ensureConsensusEngineOwnership`；只有地址/member/TLS/raft timer 合法才允许发布 Authority engine marker，之后 `StartHashiCorpRaft` 才打开 store/transport。
2026-11-27 follower replication：leader 在持有 Raft mutex 时确定 next→durableLast，单次 bbolt View 读取连续 durable entries，再按原 byte/entry 上限拼 Append；durable tail 后的 pending group 仍独立完整发送。
2026-11-27 weighted netns gate 流程：server init → 三 Meta/三 Data product 进程 → down 一个 follower 后多数派文件提交 → down 两个 follower 后 mutation 拒绝 → 恢复选主 → SIGKILL 旧 leader → replacement 提交 → 旧节点重启并追赶。网络隔离为同宿主 bridge/veth。
2026-11-27 offline target rehearsal：停止 source 三成员 → canonical inventory → per-member staged copy/validation → target start/选主 → leader SIGKILL/replacement → post-run inventory → per-member quarantine。rollback 不宣称跨目录原子事务。
2026-11-27 严格复制 create 流程为 namespace durable Update/native Sync→Handle durable generation；首次 external snapshot 仅在同代且无新 mutation 时跳过重复 Sync，失败/写入/未知引擎回到原确认边界。详见 `docs/core-create-durable-generation-20261127.md`。
2026-11-28 weighted committed replay：`applyCommitted` 先按 `MaxBatchEntries`/`MaxBatchBytes` 在一个 bbolt View 复制连续 raw WAL，再逐条 decode/checksum/Apply；callback 顺序、applyMu、snapshot frontier 和 fail-closed 保持，局部减少 read transaction 不等于 quorum/Sync 或端到端吞吐变化。见[流程记录](../docs/raft-apply-range-prefetch-20261128.md)。
2026-11-28 migration Execute：校验 source cut 后，若 destination 已存在则先取 destination engine flock，再验证迁移 marker、manifest、stamp 和 bbolt cut；释放后返回幂等结果。该流程仍要求外部停服/排空，不扩大为跨机或掉电保障。见[流程记录](../docs/authority-migration-destination-lock-20261128.md)。
2026-11-28 当前 netns 流程在 `b9e5a74` 重新执行：weighted 三 Meta/三 RF3 与 HashiCorp 三 Authority 在 disk4 自有 netns 中验证多数派拒写、替代选主和追赶，normal/race 均通过并清理资源；仍是同宿主证据。见[门禁记录](../docs/meta-auth-hashicorp-netns-current-b9e5a74.md)。
2026-11-28 HashiCorp target rollout rehearsal：source 停止→逐成员 materialize→target restart/选主→leader SIGKILL/高任期替代→inventory→quarantine rollback；normal/race 当前 HEAD 均通过。该流程仍由 operator 负责 stop/fence，copy-only 不转换 WAL/native。见[流程记录](../docs/authority-hashicorp-target-rehearsal-current-b9e5a74.md)。
2026-11-28 target inventory flow：normalize/reject final+ancestor symlinks→bounded read or temp/fsync/no-replace publish→member-state transfer; redirected inventory parents fail before materialization. External stop/fence and cross-host/power-loss boundaries remain unchanged. See[flow record](../docs/hashicorp-inventory-parent-path-guard-20261128.md).
2026-11-28 rollout 文件边界：MigrationRollout 对 state、Meta/Auth/native evidence 和 HashiCorp rollback inventory 逐级拒绝 final/ancestor symlink，在构造及 Status/Step/Rollback、state/evidence 读写前复核；只收紧本机路径，不改变迁移 ID、卷格式或跨机/掉电边界。详见 docs/migration-rollout-path-guards-20261128.md。
2026-11-28 server migration-target-state/rollout 的 NodeID→state-directory map loader 在 bounded stable-FD 前逐级拒绝 final/ancestor symlink；这是本机 CLI 输入保护，不改变 canonical JSON、HashiCorp state transfer 或 operator fence/跨机/掉电边界。详见 `docs/server-migration-target-state-path-guards-20261128.md`。
2026-11-28 `b461404` netns 流程证据：weighted Meta/RF3 与 HashiCorp Authority normal/race 均通过并清理自有 namespace/process；流程范围限同宿主 Linux，不替代跨机、掉电或生产 engine rollout。
2026-11-28 rollout/failover command flow now checks resolved existing executable identity before accepting argv; direct and symlink aliases of blocked shells/no-ops fail closed, while missing program paths remain deferred to execution. See `docs/process-command-shell-identity-20261128.md`。
2026-11-28 rollout `starting` flow now rejects a durable HashiCorp source-transfer digest when resumed config omits source inputs, and rejects configured transfer without the digest; target materialization cannot be silently skipped on resume. See `docs/migration-rollout-source-transfer-intent-20261128.md`。
2026-11-28 target-state flow at `48a04af`: canonical materialize → restart → leader SIGKILL/higher-term replacement → inventory check → quarantine rollback passed normal/race in disk4-only roots; no cross-host/power-loss claim。
2026-11-29 source membership evidence 流程为：调用方提供明确固定 weighted Members/ConfigHash → canonical sidecar no-replace 发布 → 离线读取 manifest/fence 与 source weighted hard state → 校验 source digest/fence id/成员排序权重/hash；只读 inspector 不启动 Node，fence 安装时已有 fresh quorum barrier，sidecar 不扩展为全体在线、WAL conversion、operator drain、跨机或掉电证明。
2026-11-29 seed 流程回归为：synthetic source fence + CPFSAIM1 artifact → 三成员 fresh state → 三个 mTLS 子进程 Start/restore → leader/readback → leader SIGKILL → higher-term append/reconverge；它不替代跨机网络、掉电、operator fence 或 WAL 转换证据。
2026-11-29 capture 流程为：caller 持有 quiesce → `weightedView` fresh quorum/native barrier → `Node.Members`/ConfigHash capture → canonical sidecar publish → caller 顺序 InstallMigrationFence；capture 与 fence 不共享事务，仍需独立 operator/跨机证据。
2026-11-29 netns flow at `0bc996bf` is: private bridge/veth → isolate follower or old leader → require majority/fresh barrier rejection → replacement election and catch-up → owned namespace cleanup; the flow remains same-host Linux evidence.
2026-11-29 seed 流程在 CPFSAIM1 读取前先校验 weighted `SourceMembershipPath`、source fence 与 `weighted-raft.db` ConfigHash；任一缺失/漂移都在 target staging 前拒绝，sidecar 仍不替代 live fence 或 WAL conversion。
2026-11-29 rollout weighted-source regression flow: live weighted Authority
start/close → public migration planner → reopen/capture membership → durable
source fence → Authority/native target materialization → MigrationRollout first
Step. Missing or tampered sidecar stops before state persistence and external
commands; valid sidecar persists `prepared`.
2026-12-01 First-start rollout flow is now confirm target → release holds → wait for leader completion → re-read every target inventory/static field → persist `serving`; drift remains `target_confirming`. See [record](../docs/migration-rollout-first-start-readback-recheck-20261201.md).
2026-12-01 First-start rollback flow: absent completed target inventory plus present seed inventory → validate every initializing member against the seed record → rename destinations to per-member quarantine → sync and allow exact retries; any digest or marker drift fails closed. A completed target inventory or rollback inventory keeps the ordinary target-state path.
2026-12-01 First-start readback flow: load sidecar/hold → if `hashicorp/bootstrap-state.json` is initializing, inspect identity/raft store/bootstrap/snapshot and compare the combined digest → continue receipt binding; after bootstrap is complete, skip the historical seed digest and use static evidence only. Drift fails before runtime activation.
2026-12-01 Real first-start flow at HEAD `849b8c44`: fresh seed → initializing hold → all-member start/readback → leader activation completion → release/promotion → post-cut append → member reopen/failover. Normal 0.690s and CGO1 race 1.914s pass on disk4; same-host only.
2026-12-01 Migration fence retry flow: load the canonical durable fence, perform a fresh quorum read barrier, require leader and exact source-cut equality, validate native watermarks, recheck leader/cut, then acknowledge; isolated/changed/closed runtimes fail closed.
2026-12-01 HashiCorp snapshot producer flow rejects duplicate `NodeID→PeerNodeID` assignments in `ValidateOptions` before `EnsureIdentity`/store open; valid maps continue to bind FSM producer provenance and existing mTLS transport.
2026-12-01 Operator fence flow: authenticated fence RPC → complete rollout proof gate → atomic evidence publication; missing quiesce proof fails before replacing evidence, while standalone raw fence output remains supported.
2026-12-01 Authority network flow evidence: isolate veth majority → reject writes/reads without quorum → elect replacement → reject stale leader → restore and converge exact cuts. The current rerun is same-host only.
2026-12-01 Fence flow: `InstallMigrationFence`/`ClearMigrationFence` acquire the Authority gate, establish a fresh leader/quorum and stable native cut, then propose `compactfs-authority-migration-fence-command` (weighted `ProposeInTermProof`, HashiCorp `ProposeInTerm`). Every FSM atomically records fence state plus a control marker; only the committed apply retires or releases runtime activation. Same-fence retries are marker-idempotent. Snapshot capture returns `ErrMigrationFenced` while the control tail must remain retained.
2026-12-01 Install pre-retires the proposing activation term before submitting the fence control record because activation callbacks do not take `Authority.gate`; an indeterminate proposal stays retired until an explicit retry. Consensus apply then persists the fence and marker on every member.
2026-12-01 The replicated-fence evidence flow is now explicit: three netns/veth HashiCorp members install the control fence, wait for both followers, SIGKILL the leader, elect a replacement, reject `Check`/`Transact` on every surviving member, clear via quorum, and commit again only after the replacement leader reactivates. This flow is same-host only.
2026-12-01 HashiCorp fence flow: `InstallMigrationFence` → fresh `ReadBarrier`/leader/cut/native-watermark checks → authenticated `AllVoterCapabilityBarrier` over every static voter → source-term retirement and control proposal. A capability connection starts with mTLS + canonical `CPFS-RFT1`; the additive marker/`CPFS-CAP1` probe is demultiplexed on first read and ordinary Raft traffic is prefixed back. Any missing/old/malformed/partitioned voter or term change fails closed before proposal.
2026-12-01 Rollout resume/rollback flow now begins HashiCorp state validation with `load configured target manifest → compare migration ID and canonical digest with durable state → continue status/quarantine only on exact match`; missing or replacement manifests fail before filesystem mutation. Other engines retain their existing path.
2026-12-02 Batch create flow: client strict request → capability/Gate/eligibility precheck → bounded pending handle/file/quota/cleanup reservation → one ordered `namespace create K names` + `writerlease Acquire K` range → exact prefix validation → initial unclaimed handles share the K leases with the scalar first-window path. Old peers or clean pre-proposal capacity/conflict fall back to scalar `CreateDataWithLease`; `EEXIST` and other namespace admission refusals advance, while post-create errnos, ESTALE, cancellation and unknown transport stop. Publication panic releases all barriers and enters sticky namespace recovery. See [record](../docs/files-create-writerlease-batch-20261202.md).
2026-12-02 Batched whole-file final flow: K create leases -> per-file begin/prepare + three RF3 PUTs -> verify every receipt/canonical -> prepare K mapping images under one Meta reservation and sorted core file gates -> one ordered `placement×K, namespace` range -> native Apply/Sync per command -> publish all K RAM images and perform one metadata Sync -> original per-handle Close. Fallback-only requests skip the final RPC; mixed fallback preserves scalar results; stale generation and invalid session/handle/lease fail deterministically. See [record](../docs/files-wholefile-close-batch-20261202.md).
2026-12-02 Batched whole-file preparation now overlaps the K independent begin/prepare and three-RF3-PUT chains; a failure cancels siblings, waits, aborts prepared plans and sends no final range. Same-host c=1 diagnostic: 143.318 scalar vs 309.463 K=8 files/s, p50 6.716 vs 3.102 ms/file, 0 failures and 4,000-file readback. See [A/B](../docs/wholefile-batch-concurrency-ab-20261202.md).
2026-12-02 Native range flow: Raft quorum commits original commands -> `applyWeightedBatch` recognizes a fresh contiguous placement prefix -> one Authority journal transaction records the committed cut -> `Store.ApplyBatch` validates every payload and the persistent marker plus same-domain predecessor -> one native bbolt transaction applies the whole range -> one explicit Sync -> only then publish volume/identity routes and advance per-command `DomainApplied`. Native failure keeps the range committed/Pending and fails routing closed; cold scalar replay converges without repeated volume accounting. See [record](../docs/placement-native-batch-20261202.md).
2026-12-05 Auth netns flow: three real product processes → isolate follower/old leader veths → reject minority mutation → elect replacement and commit → restore links/restart and catch up → reject stale writer; before/after application watermarks and head hashes are compared. Same-host only.

2026-12-05 State8 release flow: load immutable plan → validate each member → caller-owned source-fence check → publish that member's history intent/grant → durable sync; a changed fence stops the sequence and leaves prior grants for explicit rollback. Atomic source hold remains a future Authority operation-token step.

2026-12-05 HashiCorp whole-transition flow: fixed leader product capture → explicit unavailable retry on the same request → per-member evidence → same-leader recapture; the final window permits only a barrier-only Raft suffix and rejects application/history drift. This improves recovery-window correctness without changing activation, release or serving authorization.

2026-12-04 state8 recovery flow: validate ConfigDigestVersion=2 and canonical digest over all static input/output paths and per-member maps before source reads, RPC, artifact publication or activation intent; path drift fails closed and old state8 is not silently rebound. See [`hashicorp-transition-path-binding-20261204.md`](../docs/hashicorp-transition-path-binding-20261204.md).
2026-12-04 whole-file batch close 复用按 inode 排序的 shared-file lockOrder 做逆序解锁，去掉成功路径重复 copy/sort；Lease/Fencing/CAS/Authority/native Sync/Close 确认边界保持。
# 2026-12-07 owner-proof flow

Authenticated admin `authority.migration.operation.proof` -> Meta/Auth
owner-drain registry/session -> local Files/Auth `QuiesceProof` callback while
the exact Begin operation remains held -> response with exact Fence/Operation
and versioned evidence. Proof requests after detach/end fail closed.
The materializer verifies that tuple, retains canonical evidence no-replace,
and emits the owner envelope with its evidence digest; target stop, quarantine
and End remain separate stages.

2026-12-10 Reverse operator flow: `server migration-authority-reverse prepare` reads a bounded stopped `authority.db` and full `id:weight:priority` members → stable-cut/journal/control inspection → deterministic journal-bound staging → weighted identity/journal/Raft genesis → v2 manifest → prepared validation (weighted marker, cut/domain/journal, durable config hash) → publish. `rollback` revalidates the stopped destination and performs one no-replace quarantine rename. A blind retry after crash collides on deterministic staging; native replay, Data readback and serving are separate gates. `server migration-authority-reverse replay-native` copies the validated genesis to a fresh serving Authority, refuses existing native paths, registers namespace/placement/writerlease as Meta does, replays to the manifest cut and reopens the natives to prove persistence; the prepared source is never opened. A retained control-copy cut 57 then served on real three-Meta/three-Data processes: Data gates advance once through the product endpoint, pre-cut and post-closed files are read back byte-for-byte, and two leader SIGKILL/restart rounds re-read them.

2026-12-10 HashiCorp→weighted reverse genesis flow: stopped target `authority.db` export → inspect stable HashiCorp cut and journal/hash/domain maxima → reject pending/serving/foreign engine/active deletion fence or serving drain → copy journal into a new directory, rewrite identity/epoch to weighted and retire target control buckets → weighted engine marker → `InitializeWeightedRaftFromAuthority` → publish v2 reverse manifest → caller opens empty native DBs and lets weighted replay rebuild the same cut. No serving, Data copy, fence owner migration or production default switch.
2026-12-11 Production rollout preflight chain: `cmd/server/migration_rollout_preflight_production_chain_test.go` exercises parsed CLI production flags, source quorum, canonical target runtime config map, and `MigrationRollout.Preflight` in-process. A loopback target fails before state creation or external lifecycle commands. Cross-host/built-binary operator rollout remains OPEN.
2026-12-15 Raw foreground scheduling now refreshes the staged quiet-window timestamp for every non-empty partial write, keeping asynchronous upload behind the existing bounded local delay during a burst. Pressure bypass and all durability/namespace boundaries remain unchanged. See [record](../docs/writepath-raw-quiet-window-20261215.md).
2026-12-15 RAID0 upload flow: staged raw file → `chunk.Store.PutFileWithHash` → `Array.ImportFile` size/SHA-256 pass → same-filesystem FileImporter hard link or direct immutable member stream → CPFSAO01 record publish; parity/mirror/EC continue through spool/encode. ErrExists validates the existing part before record handling.
2026-12-15 Compatibility HTTP write flow: `write.plan` → body read bracketed by optional core foreground hint → hash check → `DataFile.WriteAt` → signed ACK → idempotent hint release; raw/compact scheduling observes the full foreground interval.
2026-12-15 Local-export remote write flow: Files handshake advertises `FastLocalWrite` only for the static-identity local core → client computes the bounded body hash → one HTTP POST carries the session/handle/offset scope and body → server verifies the static MAC, principal/admission/Gate, live handle/session and write epoch, then reuses the existing mutation pin, raw `DataFile.WriteAt` and receipt ACK. A per-session bounded request-ID fence rejects duplicate body application; absent capability keeps `write.plan` + HTTP PUT.
2026-12-15 Current deployment evidence: the `412d8f95` owner/GPU pair uses the one-POST local-export lane over GPU `eno1` 1GbE; one retained 8s direct 1MiB/iodepth16 diagnostic reached 112.561 MB/s with exact readback and cleanup. The number is a single storage-host↔GPU diagnostic near the link ceiling, not a formal or cross-host qualification; do not infer a need for JSON-RPC from the earlier short-window average.

### 本地对象首次发布

[Local](../fs/backend/local.go) 在首次使用分片时，在临时文件写完且同步后确认完整目录链。完成确认才可发布最终名字。目标目录同步完成才可向调用者确认。已缓存路径、缓存失效时的重建重试、文件导入和 owner 标记仍有各自的持久化边界。见[验证记录](../fs/backend/README.md#本地对象首次发布与同步顺序)。

### 本地固定块的后台回收

[本地维护任务](../fs/core/local_reclaim.go) 从旧引用提示取得候选，经操作代次切换、[排除活引用](../fs/meta/live_chunks.go)、元数据同步以及第二次代次切换后，按键排除去重发布冲突，移除不再使用的块并同步父目录。范围和剩余风险见[独占卷操作说明](../docs/private-local-reclaim.md)。

### 已发布尾块的顺序追加

[写入任务](../fs/core/writeback.go) 完成实际对象发布和元数据引用替换，确认自己仍为该位置的活动写后，可以把部分尾块的堆缓冲交给[追加槽位](../fs/core/append_tail.go)。每卷一个槽位，上限 256 KiB。要求本地 Local、开启后端同步且配置了解码缓存。历史、staging 和编码对象缓存路径继续使用原有机制。普通读取和文件同步照常执行，槽位不持有映射或文件描述符。

同一打开句柄下次从准确的 EOF 追加时，锁内比对块序号和完整引用，原子取走缓冲，校验内容地址并清零后缀后才允许修改。另一个文件可以抢占槽位。任何条件不满足时从原有途径读取。最后一个句柄退休时释放它的引用。文件重开仍从持久化介质读取。

验证采用 Go 1.26.1、Linux amd64、Hygon C86、ext4、GOMAXPROCS=4、单顺序写者、bbolt 和 256 KiB 固定块。每次追加 4 KiB 并同步后端，每轮 384 次，六轮交替，最后重开逐段核对。两种编码下每轮后端读取从 378 次降到 6 次。原始块每次耗时中位数从 2.480 降到 2.293 毫秒，Zstd 级别 1 从 4.325 降到 4.105 毫秒，均在六轮中有五轮缩短。这些数值只适用于测试形状。使用 `CGO_ENABLED=0 GOWORK=off GOMAXPROCS=4 go test ./fs/core -run '^$' -bench '^BenchmarkPrivateLogAppend$' -benchtime=384x -count=1` 复核。

私有卷的正常关闭顺序为停止写入池、处理已入队的退休提示、等待目录同步、关闭元数据引擎。写入池失败则取消维护。回收等待超过协作期限须报告错误并等待在途同步安全结束。

Linux 本地不可变发布在[无名暂存](../fs/backend/local_stage_linux.go)中保留只读句柄，写入与同步关闭成功后由[本地后端](../fs/backend/local.go)按描述符发布。发布前强停、命名回退、取消和目录同步检查见[后端指南](../fs/backend/README.md#linux-不可变对象的无名暂存)。

[私有回收](../fs/core/local_reclaim.go)在[启动恢复](../fs/core/filesystem.go)清除无名 inode 前检查保留根，清除并同步元数据后从启动快照提交这些 inode 的退休提示，最后才启用工作协程。相同内容被复用时仍由正常的引用与读写屏障保护。

[异步发布](../fs/core/writeback.go)完成对象写入后复核活动槽位。如果新任务已经接管，旧任务只交回未进入元数据的固定块提示。验证覆盖共享地址、写入相同内容和关闭维护，见[独占卷维护](../docs/private-local-reclaim.md)。

[启动复查](../fs/core/local_reclaim.go)由嵌入者在完整盘点、应用恢复及独占检查完成后显式提交一次，单独保留最多 4,096 个内容地址。正常队列和启动候选共用每批 1,024 项的限额，压力并存时为各自保留半批。详见[启动候选的复查](../docs/private-local-reclaim.md#经盘点的启动候选)。

[空分片维护](../fs/core/local_shards.go)须由已盘点的独占卷显式启用。后台先处理退休引用，空闲时按首字节短暂保护新发布，再由[本地后端](../fs/backend/local_shard_unix.go)借助父目录句柄删除空叶目录，清除相应的持久化状态并同步父目录。参见[预算与验证](../docs/private-local-reclaim.md#空分片目录)。
