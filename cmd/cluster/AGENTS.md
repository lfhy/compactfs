2026-12-08 End 侧控制绑定：新增 `ValidateStartedRollbackControlManifestForEnd`，离线要求 control manifest 与 target proof（重算 canonical 摘要）、held operation、target manifest 的 migration identity、target digest、post-stop inventory digest、成员集摘要一致，且目标已 stopped/非 serving。真实三进程 control-only 测试用产品 leader 解析选出 `meta-2`（term=3，PASS 3.87s）。真实 target-stop 产品全链与 `closed`、跨机、掉电仍 OPEN。见 [记录](../../docs/started-rollback-control-end-binding-20261208.md)。
2026-12-08 Started-rollback 控制复制根：`migration-rollout started-rollback-control` 在 `target_stopped` 之后、quarantine 之前，把每个停止的 Authority 根逐字节复制到显式控制根，并发布 canonical/no-replace manifest。它要求 checkpoint/proof/intent/completion 的 identity、token、fence 与聚合 post-stop inventory 全部一致；源/控制 map 按 target 成员精确校验、拒绝 symlink 与父子和跨 map 重叠；目标已存在只接受逐字节相同，树摘要用相对路径+权限+内容，语义等价仍由 HashiCorp state inventory digest 证明。命令不联系 Authority、不启动 Raft、不停止 target、不释放 operation。真实三成员 fixture normal/race 与源漂移/错误 inventory/重叠/不同目标拒绝通过。真实 target-stop 产品全链、control cluster 联合 End、跨机与掉电仍 OPEN。见 [记录](../../docs/started-rollback-control-copies-20261208.md)。
2026-12-08 Owner-drain session 的 `BeginFence` 回调现在接收 barrier 内 canonical evidence，并要求 fence-begin 响应返回同一条 durable proof；缺失即 fail closed。已安装 fence 的 legacy `Begin` 路径保留原内存 evidence 语义，不声称具备 v3 持久化。Meta/Auth 的 fence-begin 回调把 evidence 交给 `FenceAndBeginMigrationOperationWithEvidence` 并从 durable record 读回。见 [记录](../../docs/migration-fence-owner-evidence-durability-20261208.md)。

2026-12-08 Started-rollback 的 `BeginFence` 路径现在在同一 `Files.Quiesce` barrier 内采样 owner evidence、安装 fence、Begin 精确 token，并把规范化后的 evidence 放回 `MigrationAdminResult`；`PrepareStartedRollbackArtifacts` 依次发布 operation artifact、owner proof 与 `owner_drained` checkpoint，`RecoverStartedRollbackOwnerProof` 离线校验同一 evidence。evidence 必须先 canonical 化（key 排序、`UseNumber`、拒绝重复 key/非对象/超限），否则 Meta/Auth 的 struct 字段序 JSON 会被 retention 拒绝。真实产品 ELF prepare PASS 9.24s；fence 与 Begin 之间的 SIGKILL 窗口、完整 target stop→quarantine→End、跨机与掉电仍 OPEN。见 [记录](../../docs/migration-rollout-started-rollback-fenced-begin-20261208.md)。

2026-12-08 The Meta owner-drain session now scopes its `Quiesce` context to the exact migration id, allowing the Authority read barrier to linearize an inactive fenced leader cut while writes remain fenced. The real product started-rollback probe passes the former `conflict: authority migration fence is active` boundary and now stops because the fence retired the serving Meta generation before Begin could register. See [record](../../docs/authority-fenced-owner-drain-read-20261208.md).

2026-12-08 Initialization-transition config rejections now name the offending field, path or member instead of returning the bare sentinel, and endpoint/root-map mismatches report counts and missing ids. Diagnostics only: acceptance is unchanged and `cmd/cluster` tests pass. The message exposed a missing `--hashicorp-source-membership` input in the product-ELF started-rollback probe. See [record](../../docs/migration-rollout-init-transition-diagnostics-20261208.md).

2026-12-08 Started-rollback preparation now falls back to the completed pre-start target inventory when no `.rollback` snapshot exists, preferring the rollback snapshot when present. Both are loaded through the manifest-bound inventory loader and hashed with the CreatedAt-excluding canonical digest, so an unchanged member set yields the same intent digest the later stopped-target completion computes. Unit coverage proves both fallback and precedence. Same-host only; complete lifecycle, cross-host and power loss remain OPEN. See [record](../../docs/migration-rollout-started-rollback-target-baseline-20261208.md).

2026-12-07 The started-rollback owner regression now drives `PersistStartedRollbackEndCheckpoint` directly from `quarantine_partial` with a token-absent exact End result, proving one-step durable recovery to `closed`, persisted `HoldEnded`, and closed retry idempotence without replaying End. A durable operation-token mutation then proves closed retries still fail on local state drift, and an empty-member closed checkpoint proves the helper rejects a structurally valid but incomplete terminal set. This is test coverage for the local checkpoint helper; cross-host and power-loss remain OPEN. See [record](../../docs/migration-rollout-end-crash-recovery-20261207.md).
2026-12-08 Public state-8 activation readback now accepts a real business advance after an exact partial serving grant without rewriting the historical activation proof. Before any grant the target must match the stored readback exactly; after a grant only a coherent monotonic continuation with unchanged identity/bootstrap and no pending/regressed application/domain watermarks is accepted. Real three-process Auth and Meta rollout tests pass on disk4; cross-host, power-loss, complete operator drain, production conversion and formal performance remain OPEN. See [record](../../docs/migration-rollout-activation-readback-continuation-20261208.md).


2026-12-07 Started-rollback owner and target checkpoint helpers now treat stages at or after `target_stopped` as local terminal retries: proof shape/durable-intent binding and the retained canonical digest are checked without a live Authority Begin response. `owner_drained` target retries still require live validation. See [owner record](../../docs/migration-rollout-owner-terminal-retry-20261207.md) and [target record](../../docs/migration-rollout-target-terminal-retry-20261207.md).

2026-12-07 `AdvanceStartedRollbackRetainedTargetProofCheckpoint` resumes the crash window after no-replace target-proof retention. It rebuilds from completion evidence, checks each inventory digest against durable intent, compares canonical proof digests, and advances without target callbacks. See [record](../../docs/migration-rollout-target-proof-retained-resume-20261207.md).

2026-12-07 Started-rollback End helpers now validate durable state/checkpoint binding before observing Authority. A validated `closed` checkpoint is terminal and needs no live End result; missing or mismatched local evidence still fails closed. See [record](../../docs/migration-rollout-end-hold-retry-20261207.md).

2026-12-07 `PersistStartedRollbackEndCheckpoint` now resumes the durable crash path from `hold_ended` to `closed` when the exact token-absent End response and checkpoint binding validate. It never repeats target/quarantine actions or reopens the token. Same-host regression; full CLI, cross-host and power-loss remain open. See [record](../../docs/migration-rollout-end-hold-retry-20261207.md).

2026-12-07 Added staged target-proof, quarantine and End checkpoint helpers. Target proof binds every completion inventory digest to durable intent and advances target_stopped; quarantine advances sorted quarantine_partial under the active hold; End accepts only complete quarantine and token-absent recovery before hold_ended/closed. No cross-host, power-loss or formal performance claim. See [records](../../docs/migration-rollout-started-rollback-target-proof-20261207.md), [quarantine](../../docs/migration-rollout-started-rollback-quarantine-20261207.md), and [End](../../docs/migration-rollout-started-rollback-end-20261207.md).

2026-12-07 `MigrationRollout.PrepareStartedRollbackArtifactsFromAuthority` is the product-owned preparation seam: live Authority status/fence plus rollback inventory digest feed canonical operation publication and authenticated Begin; response-loss retry reuses the token and later target/owner/End stages stay explicit. See [record](../../docs/migration-rollout-started-rollback-prepare-20261207.md).

2026-12-07 `MigrationAuthorityOperationRPC.OwnerDrainCallback` now reads authenticated status before each started-rollback attempt and replays exact-token Begin when a durable operation is active, rebuilding a Meta/Auth owner barrier after coordinator restart; absent/ended status remains executor-owned Begin/End recovery and token-without-operation fails closed. Focused normal/race tests pass. Full product artifact lifecycle, cross-host, power-loss and formal performance remain OPEN. See [record](../../docs/migration-authority-owner-reentry-20261207.md).

2026-12-07 Started-rollback HashiCorp quarantine now has a batch callback: one executor attempt reloads/hashes target and Authority manifests plus rollback inventory once, invokes the existing all-member quarantine helper once, then checkpoints every pending member only after success. Per-member fallback and retry drift checks remain. The server CLI uses the batch path; this is local I/O reduction only, not cross-directory atomicity, cross-host, power-loss or formal performance evidence. See [record](../../docs/migration-rollout-quarantine-batch-20261207.md).

2026-12-07 `PrepareStartedRollbackArtifacts` creates/reloads a canonical no-replace operation artifact, calls an explicit authenticated Begin callback, and binds the response into durable started-rollback intent with `HoldStarted`; response-loss retries reuse the same token. It never infers owner/target lifecycle or calls End. See [record](../../docs/migration-rollout-artifact-generator-20261207.md).

2026-12-07 `MigrationRollout.PrepareStartedRollbackIntentResult` binds an authenticated live Authority Begin response directly into durable `rollback_in_progress` state, checking exact token/fence digest/IDs/destination without reopening bbolt. This is the preparation seam for a product-owned artifact generator; owner/target proof, helper lifecycle, quarantine/End, cross-host and power-loss remain open. See [record](../../docs/migration-rollout-live-intent-prepare-20261207.md).

2026-12-07 The typed runtime boundary is tested, but a full CLI rehearsal still needs real durable owner/Authority/target artifacts; existing same-host target-stop fixtures cannot supply those without synthetic proof. See [record](../../docs/started-rollback-cli-live-blocker-20261207.md).

2026-12-07 The server started-rollback runtime now explicitly opts the typed HashiCorp target stop set into four-worker parallel Stop and completion callbacks; the all-stopped inventory barrier, manifest-order errors and path-overlap checks remain. Library callers default to serial. This is same-host orchestration evidence only; no formal performance, cross-host or power-loss qualification. See [record](../../docs/migration-rollout-target-parallel-runtime-20261207.md).

2026-12-07 The server started-rollback runtime now explicitly opts the typed HashiCorp target stop set into four-worker parallel Stop and completion callbacks; the all-stopped inventory barrier, manifest-order errors and path-overlap checks remain. Library callers default to serial. This is same-host orchestration evidence only; no formal performance, cross-host or power-loss qualification. See [record](../../docs/migration-rollout-target-parallel-runtime-20261207.md).

2026-12-07 HashiCorp target-stop lifecycle callbacks prefer the authenticated RPC's local response-written boundary before cancelling `Run`; this closes the listener-after-queued-response EOF race while retaining the non-RPC queued fallback. See [record](../../docs/rpc-response-written-20261207.md).

2026-12-07 Runtime CLI identity hardening now checks Authority and target credential cluster IDs against the target manifest before constructing authenticated clients; endpoint and hook validation remains explicit.

2026-12-07 The runtime builder is now consumable by the explicit server `started-rollback` action: caller-provided Authority/member origins, admin RPC configs, operation, target identity/frontier and lifecycle hooks are passed through without path inference. The command reloads owner proof and uses the manifest-bound quarantine set; no legacy step/rollback path is changed. CLI product execution and physical/cross-host qualification remain open. See [record](../../docs/migration-rollout-started-rollback-cli-20261207.md).

2026-12-07 `NewHashiCorpStartedRollbackQuarantineSet` binds the immutable target/Authority manifests, durable rollback inventory digest and explicit destination/quarantine/state maps to the started-rollback per-member callback. It validates stopped zero-write non-serving proof on every retry and delegates complete-member preflight/idempotent whole-root rename to Authority; `End` remains executor-owned. The callback may move all roots on its first call because the filesystem operation is per-directory, not a cross-directory transaction. This is same-host assembly evidence only; product CLI, cross-host, power-loss and formal performance remain open. See [record](../../docs/migration-rollout-hashicorp-quarantine-adapter-20261207.md).

2026-12-07 The explicit runtime builder now has a three-member authenticated HTTP regression for request→cancel→wait→stopped marker→shared inventory→completion ordering; every member marker is reloaded. This is same-host callback evidence only and does not qualify product CLI lifecycle, quarantine, cross-host, power-loss or formal performance. See [record](../../docs/migration-rollout-hashicorp-runtime-live-boundary-20261207.md).

2026-12-07 `NewHashiCorpStartedRollbackRuntimeExecutor` validates explicit Authority and per-member target origins, RPC credentials, exact member maps, stop requests, completion/state paths and cancel/wait hooks before dialing; it binds the authenticated operation callbacks to the strict stop/inventory set. OwnerProof, quarantine and CLI lifecycle remain caller-owned; no cross-host or power-loss qualification. See [record](../../docs/migration-rollout-hashicorp-runtime-builder-20261207.md).

2026-12-07 `HashiCorpStartedRollbackExecutorConfig.OwnerDrainSource` binds the owner-drain and Authority End callbacks to one Begin/End source through the strict operation adapter. Explicit OwnerDrain/End mixing fails closed; Begin remains explicit because the executor callback has no operation argument and no mutable-state inference is allowed. Target lifecycle, CLI assembly, cross-host, power-loss and formal performance remain open. See [record](../../docs/migration-rollout-owner-source-factory-20261207.md).

2026-12-07 `PrepareStartedRollbackOwnerProof` now requires the authenticated Authority fence source NodeID/incarnation to equal the explicit owner identity, and `RetainStartedRollbackOwnerProof` publishes the canonical envelope with exact-byte no-replace retries. This is an owner-proof materialization boundary; it does not grant serving, fence targets or qualify a complete rollback lifecycle. See [record](../../docs/migration-rollout-cli-owner-proof-live-20261207.md).

2026-12-07 `MigrationAuthorityOperationRPC.OwnerDrainCallback` validates the exact durable operation before invoking a started-rollback attempt; its remote Begin/End callbacks are documented as the Meta generation registry/Auth owner session barrier, with nil/context/endpoint/run rejection. Focused normal/race ordering tests prove begin→target→end on authenticated RPC. Production CLI assembly, target readback/quarantine, cross-directory, cross-host and power-loss remain OPEN. See [record](../../docs/migration-authority-operation-rpc-owner-drain-20261207.md).

2026-12-07 `HashiCorpTargetStopInventorySet.ParallelComplete` optionally overlaps independent completion callbacks behind a four-worker cap, joins all callbacks, and selects errors in manifest order. Exact and parent/child completion-directory overlaps fail closed; default remains serial and production CLI is unchanged. See [record](../../docs/hashicorp-target-completion-parallel-20261207.md).

2026-12-07 `TestMigrationInitializationTransitionConfigRefusalsBeforeState` reuses one real weighted Authority fixture and deep-copies per-case maps, preserving distinct source paths and no-state/no-command assertions while removing repeated startup from the refusal matrix. See [record](../../docs/migration-transition-boundary-test-reuse-20261207.md).

2026-12-06 `HashiCorpTargetStopInventorySet.ParallelStop` is an explicit opt-in for independent member Stop callbacks, capped at four workers. All callbacks join before a manifest-order error is returned; batch inventory still waits for every stopped marker. Default serial behavior and target/proof formats remain unchanged; production CLI is not enabled. See [record](../../docs/hashicorp-target-stop-parallel-20261206.md).

2026-12-06 `NewHashiCorpTargetStopInventorySetWithStateDirectories` explicitly binds a complete target manifest, supervisors and state-directory map to the deferred batch reader, providing the later Meta/Auth assembly seam without deriving paths or owning lifecycle callbacks. See [record](../../docs/hashicorp-target-stop-batch-inventory-20261206.md).

2026-12-06 `HashiCorpTargetStopInventorySet` accepts an optional batch inventory reader and calls it once after every member's stopped marker; `HashiCorpTargetStateInventoryReader` defers strict local state inspection until that boundary. This removes repeated full-tree scans while preserving per-member completion binding. It remains caller-owned same-host evidence; product CLI, End/quarantine, cross-host and power-loss remain open. See [record](../../docs/hashicorp-target-stop-batch-inventory-20261206.md).

2026-12-06 `NewHashiCorpStartedRollbackExecutor` now routes its typed `HashiCorpTargetStopInventorySet` through `RunAllStoppedThenInventory`; completion files cannot bypass the per-member target-owned stopped marker. The untyped callback remains caller-owned and unchanged. This is assembly ordering evidence only; production CLI lifecycle, Authority End/quarantine, cross-host and power-loss remain open. See [record](../../docs/migration-rollout-hashicorp-executor-two-phase-20261206.md).

2026-12-06 `HashiCorpTargetStopSupervisor.Stop`/`Complete` and `HashiCorpTargetStopInventorySet.RunAllStoppedThenInventory` now provide an additive stop-all-then-inventory boundary. Target-owned stopped markers permit safe retries without redial; accepted-only/malformed/mismatch fail closed. Authority End/quarantine, serving, cross-host and power-loss remain open. See [record](../../docs/hashicorp-target-stop-two-phase-20261206.md).

2026-12-06 Stopped-marker recovery now checks the target-owned marker before requiring Cancel/Wait callbacks, so a gone target can be inventoried without redial; first-time requests still require both callbacks and accepted-only remains fail-closed. See [record](../../docs/hashicorp-target-stop-stopped-recovery-20261206.md).

2026-12-06 `RunWithHashiCorpTargetStopResponseAndStopped` publishes target-owned stopped evidence only after an accepted request, clean target Run return and watcher join; `HashiCorpTargetStopSupervisor` recovers only from a strictly bound stopped marker and rejects accepted-only redial. Inventory/completion remain caller-owned and no End/serving/cross-host/power-loss claim is made. See [record](../../docs/hashicorp-target-stop-stopped-marker-20261206.md).

2026-12-06 `HashiCorpTargetStopInventorySet` validates an exact manifest-member set of strict per-member supervisors, runs them in canonical member order, and rechecks each returned completion against its stop intent/member/caller/inventory before adapting proof. Persisted completions remain idempotent; no CLI/default or cross-host claim. See [record](../../docs/hashicorp-target-stop-inventory-set-20261206.md).

2026-12-06 `NewHashiCorpStartedRollbackExecutor` is an explicit strict
assembly boundary requiring caller-owned owner/Authority/target-stop-and-
inventory/quarantine callbacks plus exact manifest-bound completion and intent
maps. It does not create lifecycle callbacks or change the legacy server CLI;
target freshness and cross-host/power-loss claims remain external. See
[record](../../docs/migration-rollout-hashicorp-executor-factory-20261206.md).

2026-12-06 `StartedRollbackExecutor` accepts exactly one target evidence source, including manifest-bound `TargetCompletionDirectories` plus `TargetIntentDirectories`. It reloads the configured HashiCorp target manifest, requires exact member maps, and reuses the canonical completion-to-proof adapter; weighted destinations, missing/extra/swapped members and partial map configuration fail closed. This remains offline caller-owned evidence and does not implement target stop/readback, quarantine, Authority End, cross-directory, cross-host or power-loss semantics. See [record](../../docs/migration-rollout-started-rollback-manifest-completion-executor-20261206.md).

2026-12-06 `LoadMigrationStartedRollbackTargetCompletions` now requires the caller's exact canonical stop-intent path, loads that immutable intent through Authority, hashes it, and requires its NodeID/incarnation/digest plus the completion `intent_path` to match the descriptor. Completion directories may remain separate supervisor output paths; path-only, digest-only or foreign-incarnation evidence is rejected before proof adaptation. See [record](../../docs/migration-rollout-target-completion-file-loader-20261206.md).

2026-12-06 `StartedRollbackExecutor` now reloads the canonical HashiCorp target manifest before target checkpoints, compares its migration/target digest with durable rollout state, and rejects any completion-derived proof whose member-set digest omits or adds a target member. This closes only manifest membership binding; target identity/readback, owner drain, quarantine effects, cross-directory, cross-host and power-loss semantics remain caller-owned/open. See [record](../../docs/migration-rollout-started-rollback-manifest-binding-20261206.md).

2026-12-06 `LoadMigrationStartedRollbackTargetCompletions` now reads fixed per-member completion markers through the Authority canonical loader after rejecting symlinked directory components; `BuildMigrationStartedRollbackTargetProofFromCompletionFiles` then reuses the strict completion adapter. This is a read-only evidence loader and does not prove target lifecycle or production rollback. See [record](../../docs/migration-rollout-target-completion-file-loader-20261206.md).

2026-12-06 `StartedRollbackExecutor` now accepts exactly one target evidence source: the legacy strict proof callback or a completion-marker callback that is canonicalized through `BuildMigrationStartedRollbackTargetProofFromCompletions` before live-operation validation and checkpointing. The callback remains caller-owned and must provide real inventory/frontier digests; it does not perform target lifecycle or production Meta/Auth assembly. See [record](../../docs/migration-rollout-started-rollback-completion-consumer-20261206.md).

2026-12-06 `BuildMigrationStartedRollbackTargetProofFromCompletions` now assembles a strict target proof from complete per-member HashiCorp stop-completion markers. It sorts and deduplicates members, binds member stop-intent digests, requires accepted path/time plus caller-supplied post-stop inventory SHA-256, and hashes canonical ordered evidence. It only adapts caller-owned evidence; target stop/wait/readback, Authority End, quarantine, production owner/target assembly, cross-directory, cross-host and power-loss semantics remain open. See [record](../../docs/migration-rollout-target-proof-completion-adapter-20261206.md).

2026-12-06 `StartedRollbackExecutor` now has a real ended-hold recovery regression: a durable `hold_ended` intent plus `quarantine_partial` sidecar is finalized through authenticated `EndStatus` and a closed retry does not reacquire owner scope. This is local same-host executor evidence only; target lifecycle and cross-directory/physical guarantees remain open. See [executor record](../../docs/migration-rollout-started-rollback-executor-20261206.md).

2026-12-06 `MigrationOwnerDrainAdapter` binds an exact durable operation to a caller-owned local Quiesce callback and keeps the whole executor attempt inside that scope. It validates migration ID/token/fence digest and rejects mismatches before entering the barrier. This is only a reusable local adapter; production Meta/Auth assembly, target Stop/readback, quarantine and distributed lease semantics remain open. See [record](../../docs/migration-owner-drain-adapter-20261206.md).

2026-12-05 HashiCorp receipt/first-start runtime maps now reject parent/child path overlap across member destinations, quarantine roots, and destination↔quarantine pairs before any external lifecycle command or per-member publication. Exact aliases were already rejected; the new guard prevents one member's rename/publish from enclosing another member's root. See [runtime map overlap](../../docs/migration-rollout-runtime-map-overlap-20261205.md).

2026-12-04 Target confirmation now rereads the durable weighted/HashiCorp source fence before legacy Confirm or state8 transition; release_pending resumes use the same gate. The weighted negative regression proves a cleared fence leaves state and Confirm log unchanged. See [target source-fence recheck](../../docs/migration-rollout-target-source-fence-20261204.md).

2026-12-04 state8/proof5 明确 opt-in；原 source/fence/evidence→固定activation intent→直接认证whole proof→固定plan→release_pending→下次Step grant/serving。已有原件优先恢复，禁止live inventory重扫/Confirm stdout认证；Status检查静态链与完成，started旧rollback拒绝。 见[实现与验证范围](../../docs/hashicorp-rollout-initialization-transition-20261204.md)。

2026-12-04 HashiCorpFirstStartServingHistory 必须搭配 serving hold、scoped fresh roots 与 receipt；state7 必须在 StartAttempted 前完成全员 origin/gate 检查，不能从旧 proof 进入 serving。dest/quarantine 任一 intent 存在即拒绝旧离线 rollback，不能从缺 grant 推断零业务。 见[实现与实测记录](../../docs/hashicorp-serving-authorization-history-20261204.md)。

2026-12-03 `HashiCorpFirstStartServingHold` opts a scoped fresh-root/receipt rollout into state v6. All activation v2 anchors and serving leaves are published/verified before StartAttempted; retries preserve original bytes. Status/resume bind the policy, v6 cannot enter serving from legacy proof, and started or unexpectedly authorized roots reject offline rollback before state/argv/moves. The real activation/readback failure stays OPEN; no authorization publisher is called by this coordinator. See [record](../../docs/hashicorp-first-start-serving-hold-20261203.md).

2026-12-03 OPEN actual first-start coordinator readback defect: one public-Step/three real mTLS Authority child counterexample reaches genuine completion+active leader, unchanged application/native-test/static cut and term, but activation barriers change raft.db and the exact post-release inventory digest rejects target_confirming. Do not drop raft.db or refresh expectedDigest. Full pre-release/offline/rollback gates remain required; a consistent owner observation and versioned authorized transition are needed. Envelopes/native source/callback remain fixtures. See [FAIL](../../docs/migration-rollout-real-activation-readback-20261203.md).

2026-12-03 Native migration accepts the actual Authority XXH3-128 32-lowercase-hex HeadHash and retains legacy64. SHA256 digests stay strict64, empty-cut rules/stable watermarks/exact source-cut comparison remain; no format or confirmation-boundary change. The real weighted singleton commit→public planners/native executor/readback regression fails on old code and passes fixed normal/race; its native callback is a test-owned synced file, not a full product migration. See [record](../../docs/native-migration-headhash-20261203.md).

2026-12-03 `MigrationRolloutConfig.AuthorityService` explicitly selects `meta` or `auth` for one Authority/native bundle. State v5 and proof v4 bind the same service; legacy state v1-v4 keeps the original two-service/proof v2-v3 contract. Selected service + native evidence are mandatory; unused service paths/digests must be empty. Resume cannot add/remove/switch scope. HashiCorp inventory/activation/rollback requirements remain, including scoped proof v4 in completed opened-root rollback. The opt-in real consumer uses unchanged production-adapter evidence from cmd/server then cmd/auth. See [record](../../docs/migration-rollout-authority-service-20261203.md).

2026-12-03 Completed fresh opened-root rollback uses proof-bound whole-root isolation before native quarantine. It never detaches root/hashicorp first. Full root/state validation precedes every rename; v3 digest, v2 unchanged-Members and persisted rollback inventory checks remain. Partial whole-root retries revalidate quarantined state. Half-open seeds and historical detached roots fail closed. See [record](../../docs/migration-rollout-opened-root-rollback-20261203.md).

2026-12-03 First-start target confirmation validates disk-bound Meta/Auth/native proof evidence before finalize can publish completed inventory, conversion receipts or activation releases. The existing post-finalize validation remains before serving state. Invalid evidence cannot open the hold gate; nonfirst-start paths retain their prior check count. Public-Step/external-helper regression uses explicit synthetic runtime/activation fixtures; it is not conversion or operator lifecycle qualification. See [evidence ordering](../../docs/migration-rollout-evidence-before-release-20261203.md).

2026-12-03 First-start preflight and finalize share immutable receipt/native/seed/bundle validation, then use distinct fresh/opened root gates. Fresh-root sidecars are read at Authority runtime roots and state paths must equal root/hashicorp; the nonfresh legacy evidence lane is unchanged. Finalize no longer rejects files created by Node.Start, and retains completed-inventory/proof, hold/release and activation-completion gates. Proof-evidence validation still follows finalize and is the next independent safety repair; do not qualify the full lifecycle yet. See [opened roots](../../docs/migration-rollout-opened-roots-20261203.md).

2026-12-03 Receipt-backed first-start/HashiCorp rollout initialization now reuses the durable source fence ID after binding the canonical fence, weighted membership, native manifest ID, destination and source cut. A mismatched persisted ID blocks only forward Step before external commands; Status/Rollback retain compatibility. The focused source-binding fixture uses a real weighted source fence/membership/native manifest identity but synthetic conversion payload fields and is not a full WAL/native conversion claim. See [source fence binding](../../docs/migration-rollout-source-fence-id-20261203.md).

2026-12-03 New rollout IDs use 16 crypto/rand bytes encoded as 32 lowercase hex characters, matching the real MigrationFence and first-start activation-hold gates. Do not tighten legacy state readers or silently rewrite existing IDs; receipt-backed states now reuse the validated source-fence ID through the separate binding gate. See [fence ID compatibility](../../docs/migration-rollout-fence-id-20261203.md).

2026-12-03 `NewMigrationRollout` allows empty legacy Authority destination/quarantine paths only for a HashiCorp first-start rollout with both explicit per-member root maps and bundle/seed evidence. Legacy prepared single-root and target-transfer lanes retain their required primary paths; fresh roots continue through manifest-only validation and per-member rollback. See [first-start CLI inputs](../../docs/migration-rollout-first-start-cli-20261203.md).

2026-12-01 Stop/Fence resume now re-runs the complete first-start sidecar preflight through `validateExternalCommandPreflight`: source target state, fixed source membership, and (when configured) conversion receipt, native manifest, seed inventory, per-member restore sidecars and restore bundle. `ready`, resumed `stopping` and resumed `fencing` share the gate, so evidence removed or changed after the first state write fails closed before any external command. No format or command-contract change. See [resume preflight](../../docs/migration-rollout-resume-preflight-20261201.md).

2026-12-01 Fresh first-start rollout now reuses the published activation hold instead of rebuilding it from mutable `state.UpdatedAt`. `loadHashiCorpFirstStartHoldSet` requires regular per-member holds, exact rollout/Authority/target/bundle/seed binding and byte-identical canonical bytes; materialization completes partially published sets with the existing hold, and finalization releases that hold with its stable `CreatedAt`. A retry after a durable state write, or after some members published a hold, can no longer deadlock on `ErrMigrationMismatch`. Disk format unchanged; local coordinator evidence only. See [hold reuse](../../docs/migration-rollout-first-start-hold-reuse-20261201.md).

2026-12-01 The public `MigrationRollout.Rollback` path now has a first-start seed rehearsal: canonical receipt/sidecars/bundle plus an initializing inventory are passed through durable state validation, rollback proof/evidence and seed-specific quarantine, reaching `closed` with every member isolated. The receipt is synthetic test evidence; weighted WAL/native conversion, external operator fencing, cross-host and power-loss qualification remain open. See [public rollback rehearsal](../../docs/migration-rollout-public-first-start-rollback-20261201.md).

2026-12-01 `MigrationRollout` keeps HashiCorp first-start state in `target_confirming` after releasing activation holds until at least one leader callback has durably published completion after its final `ReadBarrier`; all existing markers are validated. If no valid leader marker arrives, missing markers wait then fail closed, and `serving` is not written on failure. The offline target inventory still requires every member complete. Followers may remain pending. See [`first-start completion gate`](../../docs/migration-rollout-first-start-completion-gate-20261201.md).

2026-11-30 `MigrationRollout` state v4 optionally binds a HashiCorp fresh seed to the canonical first-start sidecar bundle and initializing seed inventory. Pre-start/resume validates every disk-bound sidecar before Stop/Fence/Start; starting publishes only per-runtime target manifests, and target confirmation requires all members complete before no-replace conversion evidence and activation-release promotion. Weighted WAL/native conversion, operator drain/fence, cross-host and power-loss evidence remain open. See [first-start preflight](../../docs/migration-rollout-first-start-preflight-20261130.md).

2026-11-29 The temporary multi-member HashiCorp PeerNodeID guard was removed after the Auth product netns regression showed that ordinary materialized runtimes intentionally use shared `raft:<GroupID>` application identity while static member `NodeID` remains unique. Published target manifests still override and bind exact per-member identity. See [`fallback compatibility fix`](../../docs/hashicorp-peer-node-id-fallback-regression-20261129.md).

2026-11-29 `MigrationRollout` state v3 persists `start_attempted` immediately before `StartCommand`; a crash or ambiguous result resumes at `target_confirming` without rerunning Start. State validation now rejects markers in `prepared`/`stopping`/`fencing` and missing markers in `target_confirming`/`serving`; v1/v2 target or serving states infer the marker before validation and upgrade on the next write. Existing target proof/readback/rollback gates remain authoritative; this does not add operator drain/fence, WAL/native conversion, cross-host or power-loss evidence. See [`start attempt marker`](../../docs/migration-rollout-start-attempt-marker-20261129.md).
2026-11-29 `MigrationRollout` now decodes concrete `files.QuiesceProof` and `auth.QuiesceProof` payloads inside the canonical Meta/Auth fence envelope. It requires source-cluster binding, drained namespace mutation counts, service identity/metadata instance, Auth epoch/incarnation, exact `DomainApplied["auth"]` sequence and strict canonical JSON; opaque, stale or replayed proof payloads fail closed before leaving `fencing`. Authority's callback remains package-independent. This is local rollout evidence only and does not add operator drain/fence, WAL/native conversion, cross-host or power-loss qualification. See [`docs/migration-rollout-quiesce-proof-binding-20261129.md`](../../docs/migration-rollout-quiesce-proof-binding-20261129.md).

2026-11-29 `MigrationRollout` 对 weighted→HashiCorp 目标新增 source membership sidecar gate：首次建 rollout 状态、stopping/fencing 恢复和 starting 前都复读 canonical evidence、source durable fence 与 weighted hard-state ConfigHash；缺失/漂移在 Stop/Fence/target materialize 前 fail closed。paired/HashiCorp source 不要求该 weighted sidecar；它仍不等同 live operator fence、WAL/native conversion、跨机或掉电证据，详见 [`migration-rollout-source-membership`](../../docs/migration-rollout-source-membership-20261129.md)。

2026-11-29 weighted RuntimeConfig 的私有 piggyback 接线仅留隔离树；主树未引入cap字段或组装变更，Hashi/wire/格式不改。固定c1未达原门槛，全部源码/测试/失败保留，无提速资格。 见[拒绝记录](../../docs/raft-commit-piggyback-screen-20261129.md)。

2026-11-28 HashiCorp source transfer 在 `stopping` crash-resume 也执行 inventory+全部成员目录只读重验；inventory JSON 未变而 raft.db/snapshot/marker 变化时，状态保持 stopping、Stop helper 不再调用。初次 intent、prepared→stopping、fence 后 materializer 检查保持。该项只改善本机 fail-closed rollout，不是 operator fence/WAL conversion/跨机/掉电资格。见 [`docs/migration-rollout-stop-resume-preflight-20261128.md`](../../docs/migration-rollout-stop-resume-preflight-20261128.md)。

2026-11-28 `MigrationRollout` 在首次建立 durable state 及 `prepared`→`stopping` 前，对已配置的 HashiCorp source inventory 和全部 member state 做只读重验；已知失配会在 stop/fence 前 fail closed，starting 阶段仍保留一次 post-fence race check。该步只缩短错误 rollout 的停机窗口，不实现 WAL/native conversion、operator fence、跨机或掉电证明。见 [`docs/migration-rollout-source-state-preflight-20261128.md`](../../docs/migration-rollout-source-state-preflight-20261128.md)。

2026-11-26 rollout `rollback_in_progress` 重试不再要求 Authority destination 仍在原位：destination 缺失时用 `ValidateQuarantinedAuthorityMigration` 重验 quarantine 内的 engine marker、published manifest、stable cut 与 migration stamp，并比对 durable `AuthorityMigrationID`；native 缺失时要求 quarantine manifest 同名同 migration，`target_installed`（rename 后 phase 未写窗口）验证字节后补写 `rollback_closed`，`rollback_closed` 重新校验 domains SHA/mode/size。两者都缺失或身份不符 fail closed。仍无跨目录原子性，也不产生真实 operator/native drain、跨物理机或掉电证据，详见 [rollout quarantine resume](../../docs/migration-rollout-quarantine-resume-20261126.md)。

2026-11-26 新增 `AuthControlEndpoint`，把服务/gateway/Meta control base 规范化到 Auth 的 `/v1/auth/control`；它只解析控制地址，不拥有 Auth 生命周期或跨节点迁移语义，详见 [Auth migration-fence CLI](../../docs/auth-migration-fence-cli-20261126.md)。

2026-11-26 native migration source inspection/hash/copy now uses a platform stable regular-file descriptor: Linux `O_NOFOLLOW|O_NONBLOCK`, non-Linux final `Lstat` fallback, and post-read size checks. Manifest SHA/size/mode and staging semantics remain unchanged; this is local source binding only, not WAL conversion, operator fencing, cross-host or power-loss evidence. See [native source FD binding](../../docs/native-source-fd-binding-20261126.md).

2026-11-26 native migration manifests now use the parameterized bounded stable-FD reader (`nativeMigrationMaxBytes`), preserving missing-path errors while rejecting final symlinks and size changes on Linux. This keeps canonical manifest bytes and only hardens local operator input binding; it does not provide native/WAL conversion, cross-host, or power-loss evidence. See [native manifest stable-FD binding](../../docs/migration-native-manifest-fd-binding-20261126.md).
2026-11-26 `readMigrationRolloutState` now consumes the same bounded stable-FD reader as rollout evidence; missing state still returns `exists=false`, while symlinks, non-regular, empty, oversized, or changed files fail closed. Linux uses `O_NOFOLLOW|O_NONBLOCK`; this binds the local state inode only and does not prove service drain, cross-host rollout, or power-loss recovery. See [rollout state stable-FD binding](../../docs/migration-rollout-state-fd-binding-20261126.md).
2026-11-26 `MigrationRollout.hashiCorpTargetSourceDigest` now computes the durable source digest from the canonical inventory object already validated by `LoadHashiCorpTargetStateInventory`; it no longer reopens the path, so validation and digest cannot bind different final-path files. This preserves the canonical JSON SHA and does not add cross-host or production rollout proof. See [source inventory digest binding](../../docs/migration-rollout-source-inventory-digest-20261126.md).
2026-11-26 `953e70b` 的 rollout/fence binding 回归在 disk4 隔离 TMPDIR 通过；真实外部 argv helper 只证明环境 ID/path 传递和 proof 绑定，不证明服务 stop/start、native drain、跨物理机或掉电。详见 [binding rerun](../../docs/migration-rollout-binding-run-20261126.md)。

# cmd/cluster：共享集群进程组装

2026-12-04 `MigrationRollout` 在同一次 Step/状态校验中复用已完整验证的 source-capture，避免再次读取、解码和哈希同一 artifact；跨调用仍从磁盘重读并 fail closed。见 [source-capture reuse](../../docs/migration-rollout-source-capture-reuse-20261204.md)。这不改变 fence、receipt、Sync、外部命令顺序，也不构成 WAL/native、跨机、掉电或正式性能资格。

2026-11-29 `MigrationRollout` 从 durable `starting` intent 恢复时，在 transfer、target materialize 和 `Start` 前重新验证 source-cut 绑定的 Meta/Auth fence evidence；证据被替换或漂移则保持 `starting`、不调用目标命令。回归见 [`migration-rollout-start-resume-fence-revalidation`](../../docs/migration-rollout-start-resume-fence-revalidation-20261129.md)。这只是本机 crash-resume fail-closed，不等同 operator drain/fence、WAL/native conversion、跨机或掉电资格。

2026-11-29 `TestMigrationRolloutWeightedSourceMembershipGatesFirstStep` 用真实单节点 weighted Authority、公开 migration planner、重开后 membership capture、durable source fence 及 Authority/native target executor 组成完整 rollout bundle；缺失或篡改 sidecar 在首次 Step 前不写 rollout state、不调用 Stop/Fence helper，有效 sidecar 进入 `prepared`。normal/race 均通过；证据限同宿主本机 gate，不等同 WAL/native conversion、operator drain/fence、跨机或掉电。见 [`migration-rollout-weighted-source-regression`](../../docs/migration-rollout-weighted-source-regression-20261129.md)。

2026-11-28 `MigrationRollout` 的 `fencing` 恢复现在在重复外部 Fence 前重验 durable bundle 与 HashiCorp source 全成员状态；源 `raft.db` 漂移时保持 fencing、拒绝并且不调用 Fence helper。该项只收敛本机 crash window，不是 operator fencing、WAL/native、跨机或掉电证据。见 [`docs/migration-rollout-fence-resume-preflight-20261128.md`](../../docs/migration-rollout-fence-resume-preflight-20261128.md)。

2026-11-28 HashiCorp rollback validates any existing destination/quarantine
target manifest against the Authority migration and durable rollout target
identity before accepting quarantine evidence; missing files remain compatible
with pre-publication rollback. This is local tamper detection only and does
not implement WAL/native conversion or cross-host/power-loss proof.

2026-11-28 `MigrationRollout` now atomically publishes the validated external
HashiCorp target manifest into the prepared Authority destination before the
start command. This makes `AuthorityConfigChecked`'s exact per-member
`PeerNodeID` binding reachable in the real destination path; retries are
idempotent and conflicting identities fail closed. Authority quarantine moves
the manifest with the destination. This does not implement WAL/native
conversion, operator drain/fence, cross-host or power-loss proof. See
[`docs/hashicorp-target-manifest-materialization-20261128.md`](../../docs/hashicorp-target-manifest-materialization-20261128.md).

2026-11-28 rollout rollback now persists HashiCorp target transfer intent and
the original rollback phase. An all-missing target is a no-op only for a
durably pre-transfer source rollout; deleted materialized/starting targets and
ambiguous old rollback state fail closed. Rollback retries preserve the
original phase. State format is v2 with a v1 read/next-write migration; this is local
rollback evidence only, not service drain/fence, native/WAL conversion,
cross-host, or power-loss proof. See
[`docs/migration-rollout-empty-target-intent-20261128.md`](../../docs/migration-rollout-empty-target-intent-20261128.md).

2026-11-27 native migration 在 Plan/Execute/Validate/Rollback 前拒绝 source
目录与 destination/quarantine 的任意重叠，并逐级拒绝 ancestor symlink；source
路径在 lock/open 前检查，manifest path 也拒绝父级 redirect。该 guard 只保护本机
路径边界，不提供 native/WAL 转换、operator fence、跨机或掉电证明，详见
[`docs/native-migration-path-guards-20261127.md`](../../docs/native-migration-path-guards-20261127.md)。

继承[命令层约定](../AGENTS.md)，Go 包名 `clusterruntime`。
本包没有 CLI 命令、子命令注册或命令分派；实际命令分别在
[server](../server/AGENTS.md)、[auth](../auth/AGENTS.md)、[gw](../gw/AGENTS.md)。

2026-11-26 rollout 的 Linux 外部 stop/fence/start/confirm/rollback 命令各自进入独立
process group；context 超时会杀整个 group，避免派生 helper 继续持有输出或执行生命周期动作。
非 Linux 保持 `os/exec` 便携取消路径；该增强不替代 operator 的服务 drain/fence 证据，详见
[rollout process-group cancellation](../../docs/migration-rollout-process-group-20261126.md)。

2026-11-26 rollout evidence 在 Linux 以 `O_NOFOLLOW` 打开最终文件并从稳定 fd 读取，校验 bounded regular inode 的尺寸；路径替换不会把另一个文件的内容绑定到同一 proof。非 Linux 保留 lstat 前置检查，详见 [evidence fd binding](../../docs/migration-rollout-evidence-fd-20261126.md)。

2026-11-26 `MigrationRollout` 要求 Meta/Auth/native 三个独立 evidence 文件路径，并
在 target/rollback proof 接受前重算 SHA-256；confirm/rollback command 通过显式环境变量
写入文件，缺失/替换/摘要不符 fail closed。该绑定仍不替代真实 quiesce、跨节点 fence、
native/WAL 转换或跨物理机/掉电证据。详见 [evidence binding](../../docs/migration-rollout-evidence-binding-20261126.md)。

- `listener.go` 真实拥有 HTTP/WebSocket 连接，关闭必须包括 hijacked 连接。
  `ServeListener` 接管传入 listener；`OwnListener` 的调用方负责关闭返回的 listener。
- `gateway*.go` 负责地址、固定/动态服务租约；动态回调读取当前 role、term、generation。
  停止函数取消并 join 续租，发现结果不代替领导授权或 quorum 检查。
- `raft.go` 组装 authenticated multiplexed RPC、authority 配置和一次性 bootstrap。
  默认仍使用 weighted Raft；显式 `consensus.engine=hashicorp-raft` 时，先读取
  配置的 CA/证书/私钥和静态成员证书 pin，再构造 mutual-TLS `SecureTransport`，
  由 Meta/Auth 选择 HashiCorp Authority 启动路径。单次 quorum 请求取消不得关闭承载
  其他 RPC 的健康连接。weighted bootstrap 成功安装、验证和目录同步后才消费原文件；
  HashiCorp 节点使用自己的静态成员/持久 bootstrap 围栏，运行时丢盘不能凭旧初始材料
  恢复投票权。
- `consensus_override.go` 为 Meta/Auth 共享显式 TOML/CLI engine 入口：默认不改身份
  JSON 的 weighted 选择；选择 HashiCorp 时必须同时提供 bind/advertise、TLS 文件、
  静态成员和证书 pin，应用后重新执行完整 `cluster.Config.Validate`，并拒绝从已有
  HashiCorp 身份降级到 weighted。它只改变启动组装，不修改持久 marker 或 migration
  cut；目录 marker、TLS 内容和 Authority.Open 门禁仍是最终边界。
- `raft_materials.go`、`recovery.go` 生成真实离线配置与 Raft 材料；typed CLI 自行绑定
  可用参数，Auth 不暴露 Meta journal。新目录原子 NOREPLACE 发布，失败不修改源 DB。
  HashiCorp engine 不得从这里降级生成 weighted 材料，必须等待专用 migration executor。
  Meta journal 校验完整稳定水位及签票代数；每成员逐一构建，保留完整应用历史。
- `identity.go`、`process.go` 只放共享身份配置发布前校验、控制地址及外部进程 argv 校验。
  不拥有 Auth 数据库、namespace/core、Data inventory 或 codec 生命周期。
- `native_migration.go` 只提供 operator-owned 停机 native-domain bundle：以源文件锁、普通文件/SHA-256/
  mode 校验、canonical 清单、fresh staging、fsync+原子发布和 quarantine rollback 记录部署证据。
  它只接受 `Last==Committed==Applied` 的稳定 Authority cut；不导入 namespace/placement/writerlease 实现，
  不替代 Authority migration manifest/FSM snapshot，也不自动切换 Meta/Auth；
  `PlanNativeMigrationFromAuthority` 会加载并校验 canonical Authority manifest 的 source cut、digest 和目标引擎，
  防止 native 文件被绑定到伪造或不同的 Authority 历史。`ValidateMigrationBundle` 在切换前重新读取
  Authority source/destination、native source/target 两份清单和完整 SHA-256，要求两套目标处于同一 stable cut；
  它仍不证明旧 writer fence、客户端 quiesce 或 target 未接受应用写入，调用方必须由外部编排完成这些门禁。
- `migration_rollout.go` 提供 durable operator-owned rollout coordinator：用 `utils.LockState` 持久化
  `prepared→stopping→fencing→starting→target_confirming→serving` 意图，外部 stop/fence/start/confirm
  argv 在执行前先落盘，重启按同一 migration ID 重试。confirm 必须返回 canonical v2 target proof（两套 migration ID、
  目标 engine/version、`accepted_writes=0`、Meta/Auth quiesce 与 native/service drain 三个 SHA-256 evidence digest），
  通过后再次执行 `ValidateMigrationBundle` 才发布 serving；rollback 仅接受未 serving 目标，并要求同样 evidence digest
  加 `target_serving=false`/`accepted_writes=0` proof，再逐目录核对 ID 后 quarantine。stopping intent 可在命令返回后崩溃时安全重试；旧非 serving state 仍可继续，旧 serving proof fail closed。
  若进程在 `rollback_in_progress` 的 proof/quarantine 窗口崩溃，后续 `Step` 会按同一 rollout ID
  重放 rollback proof，并逐目录补齐 quarantine 后才写入 `rolled_back`；不会把未完成的 rollback intent 当作终态。
  对 `hashicorp-raft` 目标还必须提供 canonical target manifest、逐成员 state inventory、NodeID→state
  directory 映射和 target quarantine；每次 bundle preflight 只读重检 identity/configuration、bootstrap marker、
  raft.db、snapshots 和 SHA-256，且 durable state 绑定 target migration ID/digest，防止 resume 时替换目标。
  若再提供 source inventory/map，starting intent 落盘后会在 stop/fence 之后调用 target-state transfer，复核
  destination inventory 后才启动 target，并把 source inventory SHA-256 绑定 durable state；rollback proof 后按同一 inventory quarantine target members。该路径不导入/转换
  WAL、不替代 native migration、不提供跨目录、跨物理机或掉电保证。详见
  [`docs/authority-rollout-target-preflight-20261125.md`](../../docs/authority-rollout-target-preflight-20261125.md)。
  该包不使用进程内 mutex、不提供跨目录原子性，也不把同机 helper 测试扩展成跨物理机或掉电证据。详见
  [`docs/migration-rollout-controller-20261125.md`](../../docs/migration-rollout-controller-20261125.md)。
- 只依赖顶级 `conf` 与公开协议/共识/工具包，不导入任何真实命令包或 `cmd/storage`。
  不增加旧命令 API 别名、按名称转发的命令工厂或运行时的重复包装。

验证：`CGO_ENABLED=0 GOWORK=off go test ./cmd/cluster ./cmd/server ./cmd/auth ./cmd/gw`；
连接、取消、续租或共识组装变更追加这些受影响包的 race。

2026-11-27 `NewMigrationRollout` 把 durable rollout state 与三份
quiesce/drain evidence 按绝对规范路径检查，拒绝 `.`/相对拼写造成的
state/evidence alias，避免阶段写覆盖后续 proof 输入。该 guard 只保护本机
配置与证据完整性，不提供跨目录原子性、operator drain/fence、跨机、掉电或
weighted→HashiCorp WAL 转换。
2026-11-26 `MigrationRollout` now binds rollback of an opened HashiCorp target to a post-run inventory digest. Rollback proof version 3 is accepted alongside version 2 for unchanged state; changed `raft.db`/snapshot state requires the proof digest, gets a separate `.rollback` inventory, and leaves the pre-start transfer inventory untouched. This preserves zero-write/target-fenced evidence and does not add cross-host, power-loss, or cross-directory atomicity. See [post-start rollback inventory](../../docs/migration-rollout-post-start-inventory-20261126.md).
2026-11-26 `MigrationRollout.rollbackHashiCorpTargetState` now safely no-ops when rollback happens before any HashiCorp destination member or inventory is published; a present member with a missing inventory remains fail-closed. This only fixes the pre-transfer rollback boundary and does not add post-start inventory refresh, cross-directory atomicity, cross-host, or power-loss evidence. See [empty target rollback](../../docs/migration-rollout-empty-target-rollback-20261126.md).
# 2026-11-26 rollout evidence envelope

`MigrationRollout` validates canonical v1 `MigrationFenceEvidence` for Meta/Auth and `MigrationDrainEvidence` for native before accepting proof digests. It binds kind, fencing/confirm/rollback phase, all migration IDs, destination and quiesce/drained payload state, rejecting arbitrary, stale or swapped files. This remains operator input validation only; native/WAL conversion, cross-host, power-loss and production engine cutover are open. See [rollout evidence envelope](../../docs/migration-rollout-evidence-envelope-20261126.md).
# 2026-11-26 rollout source-cut binding

Target confirmation now validates the canonical bundle before evidence and binds Meta/Auth fence `Source` to `MigrationBundle.Authority.Source`; rollback revalidates only the prepared Authority manifest so HashiCorp post-start inventory proof remains separate. Wrong source cuts fail closed. This is local manifest binding only, not native/WAL, cross-host, power-loss or production-engine qualification. See [source-cut binding](../../docs/migration-rollout-source-cut-binding-20261126.md).
# 2026-11-26 rollout command environment binding

External rollout commands now receive a de-duplicated environment: inherited coordinator-owned `CPFS_MIGRATION_*` keys are removed before current durable values are appended. This prevents stale parent identities from being selected by a child process; it does not add service fencing, native/WAL, cross-host, power-loss or production evidence. See [environment binding](../../docs/migration-rollout-environment-binding-20261126.md).
2026-11-28 `MigrationRollout` 现在对 durable state、Meta/Auth/native evidence 和 HashiCorp rollback inventory 逐级拒绝 final/ancestor symlink；构造、Status/Step/Rollback、state/evidence 读写前都会复核，避免 `LockState`、临时文件 rename 或证据读取被父目录 redirect。缺失组件仍允许新建；这是本机路径 hardening，不提供稳定 openat 链、operator drain/fence、跨机、掉电或生产 engine 切换证据，详见 [`docs/migration-rollout-path-guards-20261128.md`](../../docs/migration-rollout-path-guards-20261128.md)。
2026-11-28 `ParseProcessCommand` now resolves an existing executable symlink before applying the shell/no-op basename denylist, rejecting a fence/provision path that points to `sh` or another blocked interpreter through an alias. Missing executables remain configurable; this is local argv hardening and does not provide exec-FD pinning, service drain/fence, cross-host or power-loss evidence. See [`docs/process-command-shell-identity-20261128.md`](../../docs/process-command-shell-identity-20261128.md).
2026-11-28 `MigrationRollout.validateStateConfig` now binds HashiCorp source-transfer intent symmetrically: durable `HashiCorpSourceDigest` requires source inventory/directories on resume, and configured source transfer requires the digest. This prevents a resumed `starting` phase from silently skipping transfer and starting an unmaterialized target. It is local rollout-config binding only; WAL/native conversion, operator drain/fence, cross-host and power-loss evidence remain open. See [`docs/migration-rollout-source-transfer-intent-20261128.md`](../../docs/migration-rollout-source-transfer-intent-20261128.md).

2026-11-28 production HashiCorp assembly now preserves shared `PeerNodeID=raft:<GroupID>` only without a target manifest; a validated version-1 target manifest supplies the exact unique local member identity before Authority open. Startup preflight repeats the binding; WAL/native conversion, operator fencing, cross-host and power-loss evidence remain open. See [`docs/hashicorp-peer-node-id-assembly-20261128.md`](../../docs/hashicorp-peer-node-id-assembly-20261128.md).
2026-11-28 `MigrationRollout` 在 `FenceCommand` 返回成功后、持久化 `starting` 前强制读取并校验 Meta/Auth canonical `MigrationFenceEvidence`：绑定 rollout/Authority/native IDs、destination、durable fence、quiesced 和当前 source cut；缺失、过期、交换或仅 exit-0 时保持 `fencing`、不调用 Start。native drain 仍只在 target confirmation 校验；这只是本机 operator evidence fail-closed，不是跨机/shared-block fencing、WAL/native conversion 或掉电资格。见 [`docs/migration-rollout-prestart-fence-evidence-20261128.md`](../../docs/migration-rollout-prestart-fence-evidence-20261128.md)。
2026-11-28 `MigrationRollout` 构造和每次 Stop/Fence/Start/Confirm/Rollback exec 前统一调用 executable identity 校验；构造后将真实路径替换为 shell symlink 时 fail closed，durable phase 不推进。此为本机 argv hardening，尚非 Linux exec-FD pin、跨机 fencing、drain 或掉电证据。见 [`docs/migration-rollout-executable-identity-20261128.md`](../../docs/migration-rollout-executable-identity-20261128.md)。
2026-11-29 `MigrationRollout` target confirmation now requires HashiCorp target-proof v3 with a fresh per-member post-start inventory digest. `Node.Start` may update `raft.db`; the coordinator therefore binds identity/bootstrap/snapshot records to the pre-start inventory while accepting the opened Raft store digest, and rejects missing/readback drift or member tampering before `serving`. v2 proofs remain valid for non-HashiCorp destinations. This is same-host readback/fail-closed logic only; WAL/native conversion, operator drain/fence, cross-host and power-loss evidence remain open. See [`target readback`](../../docs/migration-rollout-target-readback-20261129.md).
2026-11-30 MigrationRollout 可选绑定 HashiCorp conversion receipt 的 canonical digest；starting receipt-aware 路径使用 Authority evidence promotion helper，恢复时拒绝 receipt 省略、缺失或漂移。无 receipt 路径保持旧 target-only 兼容；Node.Start/WAL/native、跨机和掉电仍未闭合。见 [`rollout evidence`](../../docs/migration-rollout-hashicorp-conversion-evidence-20261130.md).

2026-11-30 `MigrationRollout` receipt promotion 新增显式 `HashiCorpAuthorityDestinationDirectories`（NodeID→Authority runtime root）：多成员 target 必须完整匹配成员集合，按稳定 NodeID 顺序逐目录发布 receipt/inventory/target，禁止从 HashiCorp state-dir 猜父目录；单成员保留旧单目录兼容，跨目录仍非原子。见 [`docs/migration-rollout-hashicorp-runtime-map-20261130.md`](../../docs/migration-rollout-hashicorp-runtime-map-20261130.md)。

2026-12-03 首启 HashiCorp rollout 在显式多成员 Authority root map 下调用
`ValidateMigrationBundleForHashiCorpFirstStart`，只重验 source stable cut 与
native bundle，不再要求 primary root 含 `authority.db`；随后调用
`ValidateHashiCorpAuthorityRootSet` 逐成员检查 canonical migration/target
manifest 和 fresh-root 禁止文件。旧 prepared destination 仍走原校验；fresh-root
rollback quarantine 已接入；真实 weighted receipt/native full lifecycle、WAL/native
转换、operator fence、跨机和掉电仍待独立验收。

2026-12-03 fresh-root rollback 分支不再读取单一 primary prepared destination：
`rollbackFreshAuthorityManifest` 可从任一成员 destination/quarantine 取得一致
manifest，`RollbackHashiCorpAuthorityRootSetToQuarantines` 对完整 map 做 exactly-one
预检后按稳定成员逐目录 rename+fsync；缺失两侧、双侧存在、source/跨成员 overlap
和 fresh root 禁止文件均 fail closed。legacy receipt rollback 不变。

2026-11-30 receipt runtime map 的每个 `authority-migration.json` 现在在首次写 rollout state 和 `prepared→stopping` 前预检；缺失/漂移不会先执行外部 Stop/Fence。见 [`docs/migration-rollout-hashicorp-runtime-map-20261130.md`](../../docs/migration-rollout-hashicorp-runtime-map-20261130.md)。

2026-11-30 receipt 多 runtime rollout 新增 `HashiCorpAuthorityQuarantineDirectories`：显式 map 与 destination map 同成员、持久化 digest，rollback 逐 runtime 验证并 quarantine；任一目录失败保持 `rollback_in_progress`，不声明跨目录原子性。见 [`docs/migration-rollout-hashicorp-runtime-map-20261130.md`](../../docs/migration-rollout-hashicorp-runtime-map-20261130.md)。

2026-11-30 receipt-aware `MigrationRollout` 现在绑定 `NativeManifestPath` 的 canonical SHA 和逐域 Applied/Size/Mode/SHA，首次状态写入与恢复均 fail closed；这仍是 native 文件身份检查，不是 WAL 转换或 drain/fence 证明。见 [`docs/migration-rollout-hashicorp-native-binding-20261130.md`](../../docs/migration-rollout-hashicorp-native-binding-20261130.md)。
2026-12-01 After a HashiCorp first-start completion marker arrives, `MigrationRollout` reuses `validateHashiCorpTargetReadback` before persisting `serving`; this catches leader/replay `raft.db` or snapshot drift during the wait. See [`post-activation readback`](../../docs/migration-rollout-first-start-readback-recheck-20261201.md).
2026-12-01 `MigrationRollout` 在首启 fresh seed 尚未发布 completed target inventory 时，rollback 改走 `RollbackHashiCorpAuthoritySeedState`，按 initializing seed inventory 校验每个成员并将目录幂等移入 quarantine；只有已存在 completed/rollback inventory 才走普通 target-state rollback。该修复只闭合本机首启失败隔离窗口，不提供 WAL/native 转换、operator drain/fence、跨机或掉电证明，见 [`first-start seed rollback`](../../docs/migration-rollout-first-start-seed-rollback-20261201.md)。
2026-12-01 `MigrationRollout.validateStateConfig` now loads the configured HashiCorp target manifest and requires its migration ID and canonical digest to equal durable rollout state before status/rollback/quarantine inspection. A replacement, drifted or missing manifest fails closed before moving target state; non-HashiCorp validation is unchanged. See [target identity binding](../../docs/migration-rollout-target-identity-state-20261201.md). This is local rollout evidence only, not operator drain/fence, WAL/native conversion, cross-host or power-loss qualification.
2026-12-04 state8 初始化转换的 ConfigDigest v2 绑定恢复/回滚静态路径与 per-member maps；旧无版本 state8 在读写前 fail closed，旧 state1..7 不变。见 `../../docs/hashicorp-transition-path-binding-20261204.md`。

2026-12-04 首启 HashiCorp transition leader hint 现在要求 authenticated status 的 `Consensus` 精确为 `hashicorp-raft`，错误 weighted/paired endpoint 在 proof/capture 前 fail closed；身份、ready/active/voting-ready、term 和 rollout 状态边界不变。见 [共识引擎门禁](../../docs/hashicorp-transition-leader-consensus-gate-20261204.md)。

2026-12-04 state8 rollback preflight now checks per-member activation release/Complete in both destination and quarantine maps before accepting legacy offline rollback; partial Resume artifacts fail closed before proof/command/rename. Started fenced rollback remains separate. See [partial activation rollback guard](../../docs/hashicorp-transition-partial-activation-rollback-20261204.md).
2026-12-04 state8 rollback preflight additionally rejects orphaned or partial per-member activation-attempt markers in both destination and quarantine maps, before rollback proof/commands/rename. Release/Complete checks remain; this local guard does not qualify started fenced rollback or operator drain/fence. 见[记录](../../docs/hashicorp-transition-orphan-activation-attempt-20261204.md)。
2026-12-04 `MigrationRollout` 在 weighted/HashiCorp source 的 PhaseFence 与 PhaseStart 重新读取 durable MigrationFence，比较 IDs、destination 与完整 stable cut；清 fence 或漂移 evidence 在 transfer/materialize/Start 前 fail closed。见[记录](../../docs/migration-rollout-current-source-fence-20261204.md)。
2026-12-04 legacy weighted→HashiCorp 无 receipt 首步复用 authenticated membership 的 SourceFenceID，避免随机 rollout ID 与 durable fence 断开；receipt/paired lane 保持原契约。见[记录](../../docs/migration-rollout-source-fence-id-20261204.md)。

2026-12-04 新增 MigrationRollout state v9 source-capture bridge：`HashiCorpSourceCapturePath` 接受 bounded canonical weighted capture，首次状态绑定 Authority/native/fence 后记录 capture SHA256；Status/Step/Rollback 复读 artifact、manifest、membership 与 durable fence，漂移 fail closed。仅 legacy unscoped weighted→HashiCorp；scoped、receipt、first-start/state8 组合显式拒绝。见 [bridge record](../../docs/migration-rollout-source-capture-bridge-20261204.md)。

2026-12-04 后续 v10 允许 source capture 与 conversion receipt 同时绑定：receipt 的 source fence/cut、Authority/native ID、image SHA/bytes 必须与 capture 精确一致；receipt 仍独立承担 native manifest/domain 证明。first-start/state8/scoped lane 继续拒绝，见同一 [bridge record](../../docs/migration-rollout-source-capture-bridge-20261204.md)。
2026-12-05 `MigrationRollout` state v11 binds an authenticated weighted source capture to the scoped HashiCorp first-start/state8 transition. The v11 transition digest schema adds the normalized capture path while v2 remains byte-compatible for old state8; Status/Step revalidate capture, source fence, native identity and receipt before side effects. v9/v10 remain unscoped legacy lanes. This is evidence/version gating only: operator drain/fence, WAL/native conversion, started rollback and cross-host/power-loss qualification remain open. See [`docs/migration-rollout-source-capture-firststart-20261205.md`](../../docs/migration-rollout-source-capture-firststart-20261205.md).
2026-12-05 state8 `release_pending` 默认使用 Authority 的 per-member source-fence recheck，在每个 serving grant 前复读 weighted/HashiCorp durable fence；漂移 fail closed，前序 partial grants 保留给后续 recovery。该 hook 不提供 operation token 或原子跨目录 fencing，started rollback 仍 OPEN。见[记录](../../docs/hashicorp-serving-release-fence-recheck-20261205.md)。

2026-12-05 `MigrationRollout` state8 can bind an offline HashiCorp pre-start plan/checkpoint pair. The initial state stores normalized paths and plan SHA; ready/start resumes revalidate exact package, source/target evidence and member maps immediately before `StartCommand`. Digest schema v4 covers these paths while old state8/source-capture schemas remain compatible. This is a pre-start TOCTOU gate only; it does not start/read back members, convert WAL/native, grant serving, or qualify cross-host/power-loss. See [record](../../docs/migration-rollout-prestart-plan-gate-20261205.md).
2026-12-05 state8 `target_confirming` 的 `initializationTransitionLeaderHint` 现在认证读取固定 target 的全部 HashiCorp 成员，再用 Authority typed set validator 校验身份、稳定 frontier、统一 term/leader 和唯一 leader；仅 elected leader 的 `Ready/Active/VotingReady` 允许进入原 whole collector。状态 RPC 只对明确 `CodeUnavailable` 做有界重连，不改变 Raft/Sync/serving 边界。证据限同宿主 coordinator，WAL/native、owner drain/fence、started rollback、跨机和掉电仍 OPEN。见[记录](../../docs/migration-rollout-status-readback-20261205.md)。
2026-12-05 state8 transition path validation now treats the release plan and its fixed `.complete` marker as one permitted artifact pair; unrelated output overlaps remain fail-closed before lifecycle commands. See[record](../../docs/migration-rollout-transition-path-preflight-20261205.md).
2026-12-05 `MigrationStartedRollbackProof` adds a separate strict canonical owner/target evidence envelope. Owner proofs require service identity/incarnation, drained, zero accepted writes, non-serving state and retained evidence SHA; target proofs require stopped zero-write members, pre/post inventory and destination/quarantine map digests with sorted member records. `ValidateStartedRollbackProof` re-reads the held source fence and binds token/base digest/maps to the durable started intent, but performs no drain, stop, remote readback, quarantine or End. Legacy rollback proof and intent formats are unchanged. See [`started rollback proof`](../../docs/migration-rollout-started-rollback-proof-20261205.md).
2026-12-05 The started proof codec now requires source and operation fence digests to be identical at encode/decode time. Its local fence reread is offline bbolt I/O and must not be used against a live Authority writer; production execution needs an authenticated status response or explicit close boundary.
2026-12-05 `LoadMigrationStartedRollbackProof` and `ValidateStartedRollbackProofFile` are the bounded non-symlink file entry points; they execute no command and do not infer proof from exit status or stdout.
2026-12-05 `MigrationStartedRollbackCheckpoint` is an additive sidecar with monotonic prepared→owner_drained→target_stopped→quarantine_partial→hold_ended→closed stages. `AdvanceStartedRollbackCheckpoint` atomically fsyncs replacement JSON under the rollout flock, binds token/base fence and sorted partial member progress, and never runs external callbacks; `closed` does not mutate rollout phase.
2026-12-05 Started target proofs recompute `member_set_sha256` from the canonical sorted member-ID array before accepting the envelope; manifest, post-stop inventory and map digest comparison remains executor work.
2026-12-05 state8 transition normalization treats source-capture as optional unless the v11 capture lane is explicitly configured; present capture paths remain fully normalized/bound. See[record](../../docs/migration-rollout-transition-optional-capture-20261205.md).
2026-12-05 `MigrationRollout` stores a nested `MigrationStartedRollbackIntent` for target/release_pending/serving states after `StartAttempted`; prepare and bind re-read the source Authority fence and require the exact operation token and stable fence digest. `Step` and legacy `Rollback` refuse to consume this state until a separately fenced executor exists. This commit does not implement owner drain, target stop/readback, quarantine or operation release; same-host source-binding tests only. See [record](../../docs/migration-rollout-started-rollback-intent-20261205.md).
2026-12-05 Started intent lifecycle flags are monotonic: Prepare cannot claim `hold_started/hold_ended`, and Bind rejects a persisted ended hold before any source read or state write. The post-End observer/finalizer remains a future executor concern.
2026-12-05 `ObserveStartedRollbackOperation` re-reads the durable source fence after End ACK loss and persists `hold_ended` only for no token plus the same base digest/IDs; it never closes the rollout or treats a live/replaced/missing fence as success.
2026-12-05 Started rollback now has live-result bind/observe methods: they validate authenticated Authority Begin/End responses and persist hold state without offline bbolt reads. The test's End fixture does not claim durable token removal; full owner/target executor and closure remain open. See [live operation response](../../docs/migration-rollout-live-operation-response-20261205.md).
2026-12-05 Started rollback proof validation accepts an authenticated live Begin result through ValidateStartedRollbackProofResult; exact token/base-fence/intent/map checks remain, and offline proof validation remains recovery-only. No owner/target lifecycle executor is implied. See [live proof response](../../docs/migration-rollout-live-proof-response-20261205.md).
2026-12-06 Started rollback checkpoint stages prepared through quarantine_partial now have a live Authority Begin-result path; ended stages remain closed-writer recovery only. No lifecycle executor or stopped/drained proof is implied. See [live checkpoint response](../../docs/migration-rollout-live-checkpoint-response-20261206.md).
2026-12-06 Started rollback ended checkpoint stages now have a live End-result path that rejects active tokens and preserves the exact operation identity; offline source-fence observation remains recovery-only. See [live End checkpoint](../../docs/migration-rollout-live-end-checkpoint-20261206.md).
2026-12-06 Checkpoint binding now fails closed when an active stage appears before the exact Authority operation is bound; only prepared may precede HoldStarted. See the unbound checkpoint regression.

2026-12-06 `migration_rollout_started_rollback_executor.go` adds a retryable started-rollback coordinator. A required caller-owned `OwnerDrain` encloses authenticated Begin/LiveStatus/End, validates owner/target proof callbacks, executes one quarantine callback per target member outside `LockState`, persists each partial member set, and finalizes hold_ended/closed only after exact End. It does not infer target stop/readback or provide cross-directory/cross-host/power-loss guarantees. See [executor record](../../docs/migration-rollout-started-rollback-executor-20261206.md).
2026-12-06 `MigrationRollout` accepts an optional `HashiCorpMaterializationCheckpointPath` only with the pre-start plan/checkpoint pair, stores its canonical digest, and re-inspects it before Start. Transition digest v5 adds only the normalized marker path; v2-v4 state/config behavior remains compatible. This is offline validation, not Node.Start, serving, WAL/native conversion or physical qualification. See [record](../../docs/migration-rollout-materialization-binding-20261206.md).
2026-12-06 Target phase re-inspects the bound materialization marker after StartCommand and before confirm/initialization-transition readback; drift fails closed as proof error. Unmarked rollouts remain unchanged. This closes only a coordinator TOCTOU window and does not provide target lifecycle, WAL/native, serving, cross-directory, cross-host or power-loss semantics. See [record](../../docs/migration-rollout-materialization-readback-20261206.md).
2026-12-06 `release_pending` recovery now re-inspects the materialization marker and opened target inventory immediately before `ResumeServing`; the digest must equal the transition intent's completed inventory and drift prevents the serving callback. See [record](../../docs/migration-rollout-release-readback-gate-20261206.md).
2026-12-06 `MigrationAuthorityOperationRPC` dials each authenticated Authority Begin/Status/End call independently and validates Begin/End against the exact operation token and immutable fence digest. It is an RPC adapter only: no owner-drain barrier, target Stop/readback, quarantine or production executor assembly is claimed. See [record](../../docs/migration-authority-operation-rpc-adapter-20261206.md).
2026-12-06 `HashiCorpTargetStopRPC` is a short-lived authenticated client for the target stop-acceptance protocol. It validates the exact request and response but does not own target cancellation, process wait or inventory collection. See [record](../../docs/hashicorp-target-stop-protocol-20261206.md).
2026-12-06 `HashiCorpTargetStopSupervisor` owns the post-accepted callback order and completion-first retry. `CancelTarget`/`WaitTarget`/inventory remain caller-owned and run outside the RPC handler; it never ends Authority or claims serving. See [record](../../docs/hashicorp-target-stop-supervisor-20261206.md).
2026-12-06 `BuildHashiCorpTargetStopHandler` selects a caller-owned direct target-stop route or builds one from the exact Authority member directory and bounded accepted callback. It never cancels/waits or infers stopped/readback state. See [record](../../docs/hashicorp-target-stop-handler-builder-20261206.md).
2026-12-06 `RunWithHashiCorpTargetStop` bridges the accepted callback through a capacity-one channel to a parent watcher that cancels the child product Run context; the RPC callback never waits or cancels synchronously. Meta/Auth command assembly uses it, while operation End, quarantine, inventory and serving remain external. See [record](../../docs/hashicorp-target-stop-product-lifecycle-20261206.md).
2026-12-06 `HashiCorpTargetStopSupervisor` now accepts only the explicit `ErrHashiCorpTargetStopAlreadyStopping` from an idempotent CancelTarget callback after the target's accepted RPC has already begun Run cleanup; unrelated cancellation errors still fail before Wait/inventory/completion. This resolves duplicate-cancel integration ordering without weakening completion or Authority hold semantics. See [record](../../docs/hashicorp-target-stop-supervisor-idempotency-20261206.md).
2026-12-06 `HashiCorpTargetStopSupervisor.RequireInventory` is an opt-in strict mode for started-rollback consumers: it rejects a missing/invalid inventory callback result and refuses persisted completions without a canonical lower-case SHA-256 inventory digest. The default optional-inventory behavior remains compatible; this is still a caller-owned producer boundary. See [record](../../docs/hashicorp-target-stop-supervisor-20261206.md).
2026-12-06 `MigrationRollout.RunStartedRollback` admits a durable `rollback_in_progress` intent under a short state lock and invokes `StartedRollbackExecutor` only after releasing it; the executor rechecks the phase before snapshot/checkpoint writes. This removes the Step-to-executor self-deadlock seam but does not assemble production owner/target callbacks. See [record](../../docs/migration-rollout-started-rollback-lock-boundary-20261206.md).
2026-12-06 Response-aware target-stop lifecycle now exposes `cluster.RPCResponseQueued`; product callbacks receive the RPC context, enqueue the accepted stop, and wait for response queueing before the watcher cancels Run. This closes the authenticated Accepted→listener-shutdown EOF race without sleeps or TTLs; the legacy callback API remains unchanged. See [record](../../docs/hashicorp-target-stop-response-boundary-20261206.md).
2026-12-06 `LoadMigrationStartedRollbackTargetCompletionsForManifest` derives strict completion descriptors from a validated HashiCorp target manifest and exact per-member completion/intent directory maps. It binds NodeID, PeerNodeID, Incarnation, target migration/digest and static group identity before reusing the canonical loader; this remains offline supervisor evidence and does not perform target lifecycle or Authority End/quarantine. See [record](../../docs/migration-rollout-target-completion-manifest-adapter-20261206.md).
2026-12-06 `NewHashiCorpStartedRollbackExecutor` now accepts exactly one target assembly source: the existing callback or a manifest-bound `HashiCorpTargetStopInventorySet`; the typed path copies and binds supervisor paths and passes canonical completion records directly to proof validation. CLI/default behavior remains unchanged and lifecycle ownership stays with the caller. See [record](../../docs/migration-rollout-hashicorp-executor-factory-set-20261206.md).
2026-12-07 `MigrationOwnerDrainSession` adds a channel-owned, no-mutex local barrier session for the future authenticated Meta/Auth assembly. It validates the exact operation begin response, holds caller Quiesce through Authority End, retries failed End without releasing the barrier, and releases only on successful End or parent shutdown. This is a reusable primitive only; production Run wiring, target Stop/inventory, quarantine, cross-host and power-loss remain open. See [record](../../docs/migration-owner-drain-session-20261207.md).
2026-12-07 `MigrationOwnerDrainSession.Detach` now releases a retiring local Quiesce barrier while retaining the exact Authority operation for later validated End/retry. Parent Close remains terminal and never claims distributed End; completion-vs-detach races fail closed. This is a reusable channel-owned seam only; Meta generation registry, target lifecycle, quarantine, cross-host and power-loss remain open. See [record](../../docs/migration-owner-drain-detach-20261207.md).
2026-12-07 `MigrationOwnerDrainRegistry` now owns one channel-serialized owner-drain session per generation. It waits for pending Begin, retains the complete operation tuple across Detach, routes old-generation End retries, and keeps parent shutdown from claiming distributed End. Meta Run wiring and target lifecycle remain open. See [record](../../docs/migration-owner-drain-registry-20261207.md).
2026-12-07 `MigrationOwnerDrainOperationAdapter` binds StartedRollback owner work to a Begin-backed Session or Registry, validates the exact operation and fence digest, preserves the hold on run failure, and leaves End explicit for the executor. See [record](../../docs/migration-owner-drain-operation-adapter-20261207.md).
2026-12-07 Started-rollback runtime endpoints now require the caller-supplied service control path (`/v1/control` or `/v1/auth/control`); root and unknown paths are rejected before any RPC dial. No path is inferred from state or service labels. See [record](../../docs/migration-rollout-runtime-control-endpoint-20261207.md).

2026-12-05 HashiCorp pre-start rollback now has a retry-specific exact-one observer
2026-12-07 `authority.migration.operation.proof` is an authenticated,
exact-operation owner evidence seam. The channel-owned owner-drain session
executes its callback only while Files/Auth Quiesce is held; after Detach or
End it fails closed. RPC validation requires the exact token/fence digest and
non-null versioned evidence. This does not produce the final started-rollback
envelope or imply target/quarantine/cross-host/power-loss qualification.
2026-12-07 `PrepareStartedRollbackOwnerProof` materializes authenticated
evidence into a strict owner envelope only with explicit service, identity and
incarnation inputs. It retains canonical evidence no-replace with
byte-identical retries and hashes the retained bytes; target stop, quarantine,
End and physical qualification remain open. See [record](../../docs/migration-rollout-owner-proof-materializer-20261207.md).
