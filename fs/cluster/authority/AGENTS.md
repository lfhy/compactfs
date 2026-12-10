2026-12-10 Serving-drain exact End replay across later cycles: an exact End now writes a content-addressed `history-end/<sha256>` marker in the same bbolt transaction that clears the active record, writes `last/` and persists the replay watermark. An older retained End is accepted only when its canonical command bytes match that history; changing node/id/epoch still fails closed. Begin history stays under `history/`, and pre-history databases retain the old last-End fallback. The new regression covers begin/end, a later active begin, exact old-End replay, tamper rejection, a second End, close/reopen and epoch reuse. Public records, Raft command bytes, snapshots, wire, Sync/RF3, Lease/Fencing/CAS and volume format are unchanged. See [record](../../../docs/authority-serving-drain-end-replay-history-20261210.md).
2026-12-10 Serving-drain v2 mixed-version gate: weighted and HashiCorp runtimes advertise the independent `compactfs.authority.serving-drain-v2` v1 capability. Every new begin and every clear of an active v2 record requires an all-voter capability barrier before proposal; a definite refusal returns `ErrNotReady` without appending a control record or advancing an applied cut. Exact repeated begin/end behavior is preserved, and a legacy v1 active record is ended with a v1 command so old voters can decode it. Real three-voter filtered-cap response tests cover begin/end failure and recovery; the full Authority package and focused race pass. A real two-product-ELF rolling upgrade, real HashiCorp missing-capability lifecycle, cross-host, power loss and formal performance remain OPEN. See [record](../../../docs/authority-serving-drain-v2-mixed-version-20261210.md).
2026-12-10 Migration-hold follower serving drain: `BeginServingDrainForMemberUnderMigration` extends the exact applied fence/operation/evidence and retired stable-cut checks to a healthy applied voter follower target, committing the same v2 `phase=preserving` record after the leader revalidates exact cluster/engine/epoch/leader term/applied prefix and current membership. `EndServingDrainUnderMigration` clears one exact record while the leader remains non-active and the hold/token stay applied; it does not require the follower record's activation. New internal/admin RPCs are `authority.serving_drain.begin_member_under_migration` and `authority.serving_drain.end_under_migration`. Weighted three-voter and product-process tests cover wrong hold, target validation, replication and exact End. Mixed-version rolling upgrade, real `>3` choreography, cross-host, power loss and formal performance remain OPEN. See [record](../../../docs/authority-serving-drain-under-migration-follower-20261210.md).
2026-12-10 Follower pre-serving drain: `Authority.BeginServingDrainForMember` accepts an exact healthy follower status only from the product leader path, verifies cluster/engine/epoch/incarnation/leader term/applied prefix and current weighted or HashiCorp voter membership, and commits `ServingDrain` v2 `phase=preserving` with no Files evidence or activation. The record excludes later Files publication but does not remove voting or replication. v1 serving records remain readable; v2 checks enforce version/phase consistency. Every begin now atomically records a SHA-256 content history key, so replay of a retained older begin survives exact End without inventing active state; exact history mismatch fails closed and pre-history databases retain the last-end identity fallback. HashiCorp FSM poison now prints its original stderr error. Focused normal/race and full gates pass; migration-hold follower drain, mixed-version rolling upgrade, cross-host, power loss and formal performance remain OPEN. See [record](../../../docs/authority-follower-serving-drain-preserving-20261210.md).
2026-12-10 `Authority.TransferHashiCorpLeadership` exposes the live-plan-gated `Node.TransferLeadership` primitive. The admin RPC consumes a two-principal one-use approval bound to the exact target member ID and is audited; it does not edit membership or relax Lease/Fencing/CAS. Production default remains weighted. See [record](../../docs/hashicorp-live-leader-transfer-20261210.md).
2026-12-10 Deferred native/WAL A/B (neutral, flag stays off): same clean ELF `26f75c13...` at `0ea82fe3`, two 10k×4KiB c8 off/on pairs: off wall 78.400/77.605 s vs on 76.839/77.341 s (median 78.003→77.090, about 1.17%), p50 48,652→47,698 us, p99 about 89,007→88,125 us, all success/0 failures/full readback. The change is close to same-host noise, so it is not a default-on throughput fix; block/off-CPU attribution of Data RF3 Sync is the next wall-time step. See [record](../../../docs/writepath-deferred-native-wal-ab-20261210.md).
2026-12-10 Deferred native/WAL journal kernel (opt-in, default off): `EnableDeferredNativeWALJournal` merges the original journal entry bytes and the final applied/DomainApplied cut into one Authority bbolt transaction for only the explicitly registered `RegisterNativeWALSuffix`/`RegisterNativeRangeWALSuffix` complete ranges. Native Apply/Batch and native Sync still run in their original order; the WAL tail is staged only after every native callback succeeds, and staged RAM publishes only after the final transaction is durable. Native/stage/final-transaction failures write the original journal plus the recoverable Pending/native prefix; the deferred window marks RAM Pending and blocks another proposal from planning on the old cut. `applyWeightedBatch`, local snapshot capture and restore share `raftApplyMu`, so a snapshot cannot capture/truncate a moving cut. Real SIGKILL cold replay covers before-native, after-native-Sync, before-final-transaction, after-completion-before-publish and Apply-return for both scalar and deferred modes. No Sync/Raft/RF3/Lease/CAS boundary or journal byte changes; product A/B is OPEN. See [record](../../../docs/authority-deferred-native-wal-journal-20261210.md).
2026-12-10 Write-path profile evidence: [record](../../../docs/writepath-profile-4ebfedb4-20261210.md) attributes the real 10k × 4 KiB c8 leader CPU to Raft apply 24.6%, `applyWeightedBatch` 23.2%, bbolt Update 24.8% (fdatasync 14.4%) and native range/WAL suffix 9.6%/8.7%; Data is only ~0.2 core. Each registered native range still commits two Authority bbolt transactions (journal + applied). Candidate O1 is a deferred local journal for explicit weighted native ranges that merges journal+applied into one transaction while keeping Raft quorum, native Apply/Sync, lease/fence/CAS and the confirmation edge. It is not implemented; SIGKILL prefix proof and a same-ELF A/B remain OPEN, and Sync/RF3/Lease/CAS must not be disabled for throughput.
2026-12-09 Product group-commit wiring and shared-domain retry: `EnableGroupCommit(window,maxCallers)` is now exposed by `server meta` as default-off `--authority-group-commit-window` / `--authority-group-commit-callers`. The window is scheduling-only; every caller keeps its own prepare, ordered journal entries, `DomainApplied`, Apply, Sync and confirmation. A caller refused by `ErrGroupCommitDomainConflict` before proposal is retried in its own single-caller range, which re-prepares against the newly applied state; two callers on one shared domain may therefore produce two proposals. Non-weighted/HashiCorp startup with a nonzero window fails closed. No throughput claim: the prior 8-writer negative A/B remains authoritative, and product A/B is OPEN. See [record](../../../docs/writepath-group-commit-wiring-20261209.md).
2026-12-10 Group-commit once-only prepare fix: `PrepareDomainBatchFunc` is at-most-once, so the old post-prepare `ErrGroupCommitDomainConflict` retry violated the contract (real 10k c8 window=250us failed with "create-with-lease prepare called more than once"). New `TransactBatchHinted`/`TransactBatchWithPostCommitProofHinted` declare a conservative domain superset before prepare; conflicting hinted callers are refused without invoking prepare and retried alone. Unhinted `TransactBatch` no longer retries and returns the definite conflict. Planned domains must all be declared. Product create+lease and placement publish use hints. Unit tests cover hinted retry once, unhinted no retry, undeclared-domain rejection; real dirty diagnostic c8 completed 10,000/10,000 but was slower than baseline. Confirmation/journal/Apply/Sync/RF3/lease boundaries unchanged; group commit remains default off. See [record](../../../docs/multiwriter-authority-group-commit-hints-20261210.md).

2026-12-09 Four-member migrated started-rollback support: `HashiCorpTargetManifest` version 2 is a derived effective rollback target carrying `StaticMembers`, `SourceTargetDigest`, `MembershipPlanRevision` and `MembershipPlanDigest`; version 1 remains immutable and three-member. `NewHashiCorpRollbackTargetManifest`/`ValidateHashiCorpRollbackTargetManifest` re-derive it from the exact live plan, and state inventory records explicit `BootstrapState` (`complete` for static migrated members, `absent` for a plan-added joiner whose first durable state came through InstallSnapshot) while version-1 inventory stays canonical. Product fix: `hashicorpControlSourceMember` accepts a plan-added fence-install source in startup control replay and durable install-cut verification; static/no-plan behavior is unchanged. `TestHashiCorpRollbackTarget*`, `TestStartupInstallControlAcceptsPlanAddedFenceSource` and `TestStartupControlSourceMemberUsesPlanHistory` cover the derivation/drift and source-history paths. Same-host only; cross-host, power loss and formal performance remain OPEN. See [record](../../../docs/migrated-started-rollback-four-member-20261209.md).

2026-12-09 HashiCorp local certificate rotation API: `Authority.InstallHashiCorpLocalCertificate(ctx, cert, plan)` requires the live v2 overlap plan, delegates the atomic swap to `Node.InstallLocalCertificate`, and returns the active leaf fingerprint. The admin router keeps `authority.membership.certificate` local to the contacted voter (not leader-gated) while remaining admin-authenticated. No Authority command, journal, snapshot, wire or volume format changes. See [record](../../docs/hashicorp-certificate-rotation-operations-20261209.md).

2026-12-09 Post-commit range domain membership：`postCommitRangeCut` 现在记录该 exact ordered range 内每个 domain 的最后 sequence；新增只读 `PostCommitProof.RangeDomainSequence(domain)`。fused writerlease v4 命令可以占据 range 物理尾部，native `namespace` 仍可通过自身 exact sequence 被 replica 确认，不再被迫走全量 barrier+Sync。`postCommitRangeMatches` 要求 map 中每个 domain 的 `DomainApplied` 都等于记录 sequence，range/tail/hash/Raft cut 全部不变；缺失、陈旧、foreign、revoked、部分应用仍 `false,nil` 回退。无 wire/卷格式/Sync 边界变化；真实 fused SIGKILL 前缀见 `fs/cluster/files` 记录。
2026-12-09 Writerlease v4 batch capability：新增独立 `compactfs.writerlease.relocatable-release-batch` v1 广告与 `Authority.RelocatableReleaseBatchReady`。它要求 weighted 稳定 leader 且 **每个正权重 voter 同时具备 v3+v4**，正向缓存按 term+activation，失败下次重试；仅 quorum 不能绕过。真实三 voter fixture 隐藏一个 follower 的 v4 时 batch=false 而 v3 仍为 true，恢复后 batch=true。无卷格式/Sync/RF3 改动；8/32 A/B、崩溃前缀和正式性能仍 OPEN。见[记录](../../../docs/writepath-release-batch-v4-20261209.md)。
2026-12-09 FIX scoped（migrated target effective membership）：`validateHashiCorpTargetManifestForRuntime` 与 `hashicorpSnapshotPeersIfPresent` 现在以 live `Hashicorp.Membership` 为 effective set：target manifest 中仍被 plan 保留的成员必须地址/身份/证书 pin 完全一致，plan-only 成员必须携带完整 `PeerNodeID`/`Incarnation`/`Epoch`，target 文件保持不可变；plan-only 成员缺身份时 fail closed，snapshot producer map 覆盖所有 planned voter。focused `TestHashiCorpSnapshotPeersFollowEffectiveMembershipPlan` 覆盖三成员 target+四成员 plan 及无身份负例。真实 migrated-target 四成员冷重启仍 OPEN。见 [记录](../../../docs/hashicorp-effective-membership-projection-20261209.md)。
2026-12-09 FIX scoped（HashiCorp startup hold-release replay）：`started-rollback-end` 用同一 fence base、带 retained `hold_token` 的第二条 install 命令去掉 operation token。live FSM 一直允许，但冷启动 `validateStartupControlTail` 曾要求每次 install 与已重建 fence 逐字节相同，导致已应用该命令的成员重启时报 `ErrMigrationFenced`。现抽出 `validateMigrationFenceInstallTransition`，由 FSM 事务和 startup control replay 共用：不同 base 仍 `ErrMigrationFenced`，无 exact hold token 去掉 token 仍 `ErrMigrationOperationHeld`，fresh token 仍要求 v2+ atomic install+hold。最终 fence/control/application cut 必须与 durable terminal evidence 精确相等。真实三进程 post-`closed` full Meta 重启已覆盖。见 [记录](../../../docs/authority-hashicorp-startup-hold-release-replay-20261209.md)。
2026-12-09 FIX scoped（HashiCorp full-runtime newer operator snapshot）：`Authority.restoreRaftSnapshot` 现在也允许 full Meta 冷启动遇到“Raft index 高于 durable FSM watermark、application cut 完全相同”的 operator snapshot；在调用任何 native participant `Restore` 前，必须通过 journal prefix、migration fence/control、deletion fence、serving drain 全量校验，随后只推进 FSM watermark（kind=snapshot，index/term/payload SHA），不重写 native 状态、不推进应用序列、不改变 fence。真实单节点测试覆盖 non-fresh participant 零 Restore、cut/fence 不变、exact clear 后新提交；跨机/掉电未验证。见 [记录](../../../docs/authority-hashicorp-full-startup-newer-snapshot-20261209.md)。
2026-12-09 FIX scoped（operator snapshot × control-only）：`Authority.restoreRaftSnapshot` 的 control-only 分支现接受 Raft index 高于 durable FSM watermark、但 application cut 与本地完全相同的启动快照；必须同时逐条校验 journal prefix、migration fence/control、deletion fence 与 serving drains，任一不一致继续 `ErrRaftFSMRestoreOrder`。这覆盖 HashiCorp snapshot 包含 leader no-op/configuration index 的合法形态，不写回 stopped root、不推进 watermark、不注册 native domain、不放宽应用 cut。真实单节点 HashiCorp 回归通过；真实三进程产品 `TestMetaInitializationTransitionProductRolloutProcesses` 在 started-rollback 前创建 operator snapshot（index=314/term4）后完整走到 `closed`，PASS 11.82s。同宿主 loopback，跨机/掉电/24h/正式性能仍 OPEN。见 [记录](../../../docs/authority-hashicorp-snapshot-control-only-20261209.md)。
2026-12-09 HashiCorp 运维快照产品接线：`AdminSnapshotHandler` 现按 `Config.Engine` 分派，`EngineHashiCorpRaft` 调用新的 `Authority.CreateHashiCorpSnapshotInfo`，不再落到返回 `local Authority snapshot requires weighted Raft` 的 `CreateLocalSnapshot`。`utils/hashicorpraft.Node.SnapshotInfo` 强制一次 upstream snapshot 后经校验的 `callbackSnapshotStore.List/Open` 读回最新 durable envelope，返回 envelope generation、精确 index/term、当前 term/commit/applied、实际字节数和 SHA-256；`CreateHashiCorpSnapshot` 保留 error-only 兼容包装。`server snapshot create` 的 CLI/结果字段与校验不变。真实单 voter HashiCorp Authority admin-handler 测试创建两次快照并校验 index 不回退；`utils/hashicorpraft` 11.527s PASS。无 snapshot envelope、Raft 配置、wire 或卷格式变化。跨机、掉电、远端安装、WAL compaction 与正式性能仍 OPEN。见 [记录](../../../docs/authority-hashicorp-snapshot-20261209.md)。
2026-12-09 native range 与 WAL suffix 共享 native 前缀注册：`RegisterNativeRange("placement","namespace")` 与 `RegisterNativeRangeWALSuffix(["placement","namespace"], "writerlease")` 现在可共存，顺序任意；前缀必须逐项相等，否则拒绝。`applyWeightedBatch` 先试 mixed matcher，带 WAL 尾的 range 走一次 completion；没有 WAL 尾的 placement→namespace range 仍走原 native range 的共享 journal/completion，不需要为 release 融合牺牲普通 publish。同时修复 mixed apply 用 native domain 数量当 split 的缺陷：K 条同一 native run（如 batch close 的 K 个 placement 命令）会把多余 placement 误归入 suffix；现从尾部连续 WAL 域反推 split。新增双注册顺序 matcher 与 3×primary+suffix+2×WAL 测试；无 wire/卷/Sync/Raft 变化。见 [记录](../../../docs/authority-native-range-wal-suffix-20261209.md)。
2026-12-09 relocatable-release 全员 capability 门禁（内核，未接线）：`weightedRelocatableReleaseCapability` v1 独立于 migration fence 能力集合广告；`Authority.RelocatableReleaseReady` 只在 weighted 稳定 leader 上通过 `AllVoterRequiredCapabilitiesBarrier` 探测**每个**正权重 voter，成功按 term+activation 正向缓存、失败下次重试。真实三 voter fixture：隐藏一个 follower → false 且 Raft `Last/Committed` 不变；恢复 → true；SIGKILL leader 后第三 voter 未回归 → replacement false（quorum 不能绕过）；同根重启追平 → true；follower/重启成员均 false。无 emitter，`proposals/file` 不变。成员二进制降级需伴随 leader term 变化，生产接线前须纳入升级/回滚规程或扩展探测。见 [记录](../../../docs/authority-relocatable-release-capability-20261209.md)。
2026-12-09 `Authority.BeginServingDrainUnderMigration` 允许在被 applied migration hold 退掉 serving generation 后记录 drain，但必须先验证精确的 hold（migration id、operation token、fence digest），且被联系成员必须是稳定 leader 且 `Active=false`、`Activation!=0`；普通 `BeginServingDrain` 对同一成员仍返回 `ErrNotReady`，所以这不是 `Active` 旁路。drain 绑定 retired cut、不消耗应用序列、不重新激活 serving，exact self `EndServingDrain` 在 fenced 状态仍可释放。真实单节点 HashiCorp 与 weighted Raft 测试 PASS（5.494s / 3.496s）。产品接线已闭合：`authority.serving_drain.begin_under_migration` 只接受 `migration_id`+`token`，由 contacted leader 的 `MigrationFencedOperation` 解析已应用 fence/operation/evidence 后调用本方法；CLI `server drain begin --migration-id --token` 两参数必须同时出现（或普通空对象 begin），错误 hold 映射 conflict 且不写 drain。真实 weighted Authority + 产品 RPC/CLI E2E `-count=3` PASS 4.690s / 0.658s，race 2.788s / 1.383s，整包 authority 150.227s、cmd/server 57.487s。三进程 supervisor 编排、started-rollback 组合门禁、>3 成员、跨机与掉电仍 OPEN。见 [记录](../../../docs/authority-serving-drain-under-migration-20261209.md)。
2026-12-09 `transactBatchMany` 现在在编码任何命令前拒绝共享 Authority domain 的第二个 caller，返回确定错误 `ErrGroupCommitDomainConflict`；`ErrGroupCommitClosed` 保持原义。原因：两个依赖 applied-state 的 prepare（例如两条 `writerlease` 命令）在同一 range 内看到同一状态，第一条 apply 会使第二条的 fence/event sequence 失效，真实 8 writer 基准得到 `weighted raft failed closed: writerlease event sequence or fence mismatch`。拒绝发生在提案前，前一个 caller 正常提交；新增真实两 caller/单 voter weighted 测试（1 proposal/1 entry、一个成功一个确定拒绝）。需要 domain planned-state 串接或提案前 CAS 重准备才能合并同域 caller。group commit 仍默认关闭。见 [记录](../../../docs/writepath-concurrent-prepared-create-20261209.md)。
2026-12-09 8 writer group-commit A/B（负面）：同一三 voter fixture 上打开 coalescer，`writers=8-files=1` 的 `proposals/file` 在 0/250µs/3ms 窗口下都是 3.006，files/s 83.99/87.16 → 79.22/80.86（250µs）→ 56.29（3ms），零失败。串行点不在 Authority gate 而在其下：`fs/meta/prepared_create.go` 的 `Namespace.mutationMu` 从 `BeginPreparedCreate` 持有到 Publish/Abort，整段 create+lease range 在全局 namespace mutation 内；且每命令仍有独立 journal/`DomainApplied`/Sync，`meta-syncs/file` 恒为 3.000。因此 capability 保持默认关闭，不作为性能修复交付；后续需要 per-name/inode 预留 + Authority CAS 冲突重试，或带崩溃前缀证明的每命令持久化收敛。见 [记录](../../../docs/writepath-group-commit-20261209.md)。
2026-12-09 跨 writer proposal group commit（可选，默认关闭）：`EnableGroupCommit(window,maxCallers)` 安装 collector，把多个独立 caller 的有序命令计划合成一个 weighted Raft range。`transactBatchMany` 一次 gate、一次状态检查、一次 `ProposeBatchInTerm`，但每个 caller 的 prepare、序列、Result 与错误仍独立；某 caller 的确定 prepare 失败或排队中取消只丢弃它自己。每条命令仍保留独立 journal entry、`DomainApplied`、Apply 与 Sync，确认边界不变；exact post-commit proof 只给共享 range 的尾 caller，其余 caller 走原有 fresh read + 原生 Sync 回退；队列满时 caller 退回单 caller 提案。真实两 voter weighted RPC 测试覆盖合并、失败隔离与排队取消，`-count=3` PASS 4.656s、race 2.818s、authority 全包 139.435s。产品 `cmd/server` 接线与 8/32 writer 吞吐 A/B 仍 OPEN，跨机/掉电/正式性能不变。见[记录](../../../docs/writepath-group-commit-20261209.md)。
2026-12-09 `RegisterNativeRangeWALSuffix(nativeDomains, walDomain)` 新增“完整 native range + WAL-only batch 尾部”内核（未接线）：显式、weighted、pre-consensus、不可变；native pattern 2..63 个非 WAL-only 域，WAL 尾部只能是一种已注册 `RegisterWALOnlyBatch` 域。匹配 fresh 连续 ≤64 条无控制命令的完整 range 后，整条 range 一次 committed/Pending journal，native runs 按原顺序 Apply/Batch+Sync，只有全部成功后才 Stage WAL 尾部，最后一笔 Authority 事务同时推进两段 Applied 并发布 RAM。native 失败不发布前缀；WAL stage/完成事务失败发布 native 前缀并把尾部留在 committed/Pending，scalar 重放恢复。真实 Authority + 两个 native bbolt + WAL fixture：K1/K8/K62 opt 2 tx（vs 非 opt 5 tx）、native 各 1 tx、WAL 一次发布、原始 journal 字节不变；注册/失败/重放/不合格形状测试 PASS。当前生产仍注册 `placement→namespace` 两域，proposal 数/性能不变。OPEN：v3 “fence 前进/记录已空即已满足”语义、Files publish 携带 exact release 并抑制重复 cleanup、namespace 冲突时 release 不生效、committed/Pending 崩溃前缀、全员 capability 门禁、8/32 A/B。见 [记录](../../../docs/authority-native-range-wal-suffix-20261209.md)。

2026-12-09 serving drain drained-leader self-release 修复：真实三进程测试把集群推进到「唯一 leader 正是被 drain 的成员」后，精确 End 返回 `ErrNotReady: serving drain end requires an activated leader`。原因是 `EndServingDrain` 要求 `status.Active`，而 drained 成员的 Files generation 永远无法激活，自己在当选后也就永远无法清除自己的 drain；单节点或其余成员已丢失时不可恢复。现在 End 仍要求当前 leader、Ready 与稳定 applied cut，但允许 contacted leader 在不 Active 时精确释放**它自己的**活动 drain（node/id/epoch 全匹配）；结束其他成员记录仍要求 Active。新增 `TestServingDrainEndReleasesInactiveSelfLeader`（真实单 voter weighted Authority，人为新 term 未激活）：foreign drain End 返回 `ErrNotReady` 且记录不变，self drain 精确 End 成功且不影响 foreign 记录。同宿主三进程产品 ELF 生命周期 `-count=3` PASS 5.09/4.65/4.27s；跨机、掉电、follower drain 转发、外部 supervisor 与 24h retention 仍 OPEN。见[三进程记录](../../../docs/authority-serving-drain-three-process-20261209.md)。

2026-12-09 serving drain 产品控制面：新增 `authority.serving_drain.begin|status|end` admin RPC 与 `AdminServingDrainHandler`；begin 的 owner barrier 由 `cmd/server` 注入，status 是 contacted process 的 applied 视图，end 只接受精确 node/id/epoch。Meta `beginMetaServingDrain` 在同一个 `Files.Quiesce` callback 内采样 canonical `QuiesceProof` 并绑定 live leader cut；`metaServiceGeneration` 的 Gate/Admit 读取按 NodeID keyed 的 applied drain，active 时返回确定 `EBUSY`，retirement 后不再发布 Files，重启成员也不会 activation。真实单 voter weighted Authority + 真实 bolt/Memory Files 与产品 CLI 测试覆盖重复 begin conflict、错配 end 不变更、精确 end 恢复 admission。queued evidence 现按 map key canonical 编码，修复先前 `json.Marshal(QuiesceProof)` 字段顺序被 migration-evidence 拒绝的问题。follower barrier+转发、外部 supervisor 三进程、跨机/掉电仍 OPEN。见[记录](../../../docs/authority-serving-drain-product-20261209.md)。

2026-12-09 新增 replication-only serving drain 控制记录：`compactfs-authority-serving-drain` v1 的 begin/end 经 weighted 与 HashiCorp FSM 同一 Apply 落到按成员分键的 `authority-serving-drain-v1` bucket，记录绑定 incarnation/consensus epoch/term/activation/applied/head hash 与可选 canonical owner evidence；epoch 按成员单调、begin/end 幂等、错配 fail closed。`BeginServingDrain` 目前仅允许 leader 自停，follower 的 barrier+转发明确未实现。CPFSAIM1 升 v5、CPFSAUS1 升 v6，旧版本禁带字段；`InstallSnapshotBase`/`RestoreLocalSnapshot`/equal-index/`replaceRaftCut` 在同一事务内替换活动集合，并保留每成员 epoch last 记录。测试 6 项 PASS 0.351s、authority 全包 138.569s、placement/replica 通过。product Quiesce→proof→CLI→activation gate、外部 supervisor 生命周期、跨机/掉电仍 OPEN。见[记录](../../../docs/authority-serving-drain-control-20261209.md)。

2026-12-09 product capture 测试的 leadership-flip 重试：全量 `go test ./...` 在进程 gate 并发施压时，`TestProductInitializationCaptureStrictProtocolAndBounds` 会在 fixture 等到 leader 之后、最后一次 admin 调用前遇到 100ms 选举定时器导致的换主。admin handler 把 typed `ErrNotLeader` 映射成 `cluster.CodeUnavailable` 的 RPCError，所以测试现在按该 RPC code 做 15s 有界重试，并且仅在 observer 计数仍为 0 时；这不是重放窗口，也不会制造第二次 proof。单独 `-count=10` PASS 4.132s，authority 全包 PASS 138.869s，`cmd/server` PASS 54.631s；全量测试、vet、build 在提交门禁记录。仅测试改动；产品、格式、Sync、RF3、Lease 未变。

2026-12-09 删除围栏 End 状态分类：`EndDeletionFence` 在 Authority gate 内把「角色丢失」返回 `ErrNotLeader`、「未激活/未 Ready」返回 `ErrNotReady`、仅 `Pending` 或 `last/committed/applied` 不一致返回新的 `ErrUnstableCut`；`cmd/server` 的 GC 收尾只重试 `ErrUnstableCut`。此前所有 `ErrNotReady` 都被当成可重试，leader 丢失后 GC handler 会重试到 30s cleanup deadline，把 `RPCServer.Close` → `Authority.Close` → 进程退出一起阻塞（SIGQUIT dump 证实 goroutine 链）。真实两节点 follower、三 voter TCP weighted 集群与三进程 SIGTERM 覆盖快速失败、journal 不动、围栏保持与关停。见[记录](../../../docs/deletion-fence-end-classification-20261209.md)。

2026-12-09 删除围栏 operator 恢复：新增 `authority.deletion_fence.status`/`end` 两个 admin 方法与 `DeletionFenceAdminResult`/`DeletionFenceEndRequest`；end 只接受精确 id+epoch，缺失/错配映射 conflict，无 Authority 映射 unavailable。`EndDeletionFence` 在 Authority gate 内先读已应用状态，错配在提案前失败；此前错配会进入 apply 并让 weighted 节点以 `metadata commit outcome is indeterminate` 关闭。精确重复 end 仍幂等。真实单节点 weighted RPC 测试覆盖非 admin、严格 JSON、错配不变更、精确清除与重放；三进程分区/跨机仍 OPEN。见[记录](../../../docs/deletion-fence-operator-recovery-20261209.md)。

2026-12-09 删除围栏的提案顺序：`BeginDeletionFence`/`EndDeletionFence` 现在在拿到 Authority gate 后才读取稳定 cut 并提交控制记录，直到返回前都不释放。这样一条已经进入 Transact prepare、尚未提案的发布必然先完成；begin 返回后的发布在 prepare 内检查 `DeletionFenceState` 得到 `EBUSY`。真实单节点 weighted Authority 测试把一条 prepare 停在 payload 返回前，验证 begin 等待该发布、随后发布被拒、精确 end 后恢复；`AdmitSweep` 与 health `Gate` 不受影响。三进程分区/跨机仍 OPEN。见[记录](../../../docs/deletion-fence-publication-gate-20261209.md)。

2026-12-09 删除围栏进入快照：CPFSAIM1 v4、CPFSAUS1 v5 可选携带 `deletion_fence`，v1–v3/v1–v4 保持可读且禁止该字段；恢复在 `InstallSnapshotBase`、`RestoreLocalSnapshot`、HashiCorp equal-index 与 `replaceRaftCut` 的同一事务内写 bucket，且从不清除本地活动围栏，镜像冲突 fail closed。捕获侧临时禁止快照的安全闸已移除。真实 active weighted 节点捕获 v5 → 新目录 base install → 重开读回同一围栏；版本绑定负向与 race 通过，authority 全包 136.039s。`Admit` 与 `Store.GC` 仍未接线。



2026-12-09 新增 replication-only 删除围栏控制记录 `compactfs-authority-deletion-fence` v1：begin/end 经 weighted 与 HashiCorp FSM 同一 Apply 落盘到 `authority-deletion-fence-v1` bucket，记录绑定 engine/index/term/payload 摘要，epoch 单调、begin/end 幂等与错配 fail closed；`DeletionFenceState()` 暴露本地已应用状态。活动围栏下快照捕获显式拒绝，避免在 versioned image 落地前压掉 begin。尚未接 `Admit`、快照字段与 `Store.GC`，`--maintenance-gc` 仍拒绝启动。测试 codec/状态机/损坏记录/weighted dispatch/真实单节点 HashiCorp 生命周期通过，race 通过，authority 全包 137.934s。跨机/掉电未验证。见 [记录](../../../docs/authority-deletion-fence-control-20261209.md)。

2026-12-09 新增只读诊断 `Authority.ProposalCount() (calls, entries)`：在 weighted/HashiCorp proposal 调用前累加，统计 proposal 次数与携带的应用命令数；不 gate、不改 proposal/Apply/Sync/journal 或确认边界，失败/不确定调用也计入。整文件 A/B 显示 scalar `3.062` proposal / `5.062` entry / `8.062` authority.db Tx per file，K=8 为 `0.383` / `2.383` / `2.758`（每 8 文件组约 3 个 proposal、19 个命令、22 个 Tx）。结论：批次已合并 proposal，但 journal/`DomainApplied` 仍按 entry 持久化；下一步只能减少每文件命令数或合并并发 writer 的 proposal，不能把 per-entry durability edge 换成批内一次状态写。见[记录](../../../docs/writepath-proposal-attribution-20261209.md)。

2026-12-09 真实三进程 started HashiCorp target 补上重启/重入与静态成员集移除边界：在 source cut+1 提交、三成员 applied 且 legacy rollback 全部拒绝后，三个成员从同一 durable root 和保留 listener 重启，重新选主并追平 namespace=4；随后以两成员 runtime set + 两个匹配 pin 启动，进程在写 `ready` 前以 `target has 3 members but runtime has 2` 退出，未打开 Raft。normal 0.69s、`-count=3` 2.302s、focused race 16.82s、authority 全包 137.572s。仅同宿主真实进程；动态成员变更、SIGKILL/掉电、生产 drain、跨机仍 OPEN。见 [记录](../../../docs/authority-hashicorp-started-member-restart-20261209.md)。

2026-12-08 新增真实三进程 started-target 回滚负向演练：从生产 seed 路径（CPFSAIM1 image、fence、membership、root set、seed inventory）起三成员 mTLS 集群，leader 在 source cut+1 提交 namespace 条目、三成员全部 applied，随后用关闭 stdin 的方式干净停机，再对每个成成员执行 legacy `RollbackAuthorityMigration`。三名成员全部 `ErrMigrationMismatch`（`not at the source cut`），无 quarantine，`authority.db`/migration manifest/`hashicorp/raft.db` 保留；同一测试先证明“已准备但从未启动”的 destination 仍可正常回滚。PASS 0.48s，`-count=3` 1.109s，focused race 9.588s。跨机、掉电、成员重启/移除与生产 drain 仍 OPEN。见 [记录](../../docs/authority-rollback-started-three-member-20261208.md)。
2026-12-08 fence 请求支持可选 native preview：`MigrationNativePreviewRequest/Result/Domain` 与 `MigrationNativePreviewFunc` 只在同一 `Files.Quiesce` barrier 内计算 native manifest ID；`installMigrationFenceBarrier` 强制 preview source 与 fence source 相等、fence native ID 为空、无 operation token、服务存在，校验 manifest SHA/ID/cut/domain 后把 ID 写入 fence，任何失败都不安装。新增 handler 单元测试覆盖成功、回调失败、digest/cut/authority-digest 漂移、畸形 manifest、缺服务与 source 不一致。真实三进程同宿主 PASS 5.84s；跨机、掉电与完整 conversion/seed/serving 链仍 OPEN。见 [记录](../../docs/native-preview-fence-20261208.md)。

2026-12-08 新增 `TestRollbackAuthorityMigrationRejectsStartedHashiCorpDestination`：prepared destination 真实启动单节点 HashiCorp Raft 并提交 post-cut entry 后，`RollbackAuthorityMigration` 必须 `ErrMigrationMismatch`，quarantine 不得创建，destination 保留。PASS 1.43s、`-count=3` 4.600s、focused race 2.786s。无生产代码改动；完整多成员 CLI 回滚、跨机与掉电仍 OPEN。见 [记录](../../docs/authority-rollback-after-started-target-20261208.md)。

2026-12-08 HashiCorp cold startup may now restore a HashiCorp snapshot that predates an active migration-fence install only during startup replay (`meta.AppliedIndex < durable FSM index`). The snapshot image is independently validated, then `startupReplayContext` must prove the exact retained Raft control chain reaches the durable terminal fence/control; runtime InstallSnapshot, equal/newer startup snapshots and any missing/foreign/contradictory control log remain strict and fail closed. Real single-node cold-open tests cover snapshot→install(active) and snapshot→install→clear, plus eight corruption rejects. Same-host only; full started-rollback target lifecycle, cross-host and power loss remain OPEN. See [record](../../../docs/started-rollback-restarted-fenced-end-20261208.md).

2026-12-08 Added `TestMigrationFenceEvidenceCommitSIGKILLRecoversExactHold`: a real child process commits the v3 fence+hold+owner-evidence command and is SIGKILLed; the parent process recovers byte-identical fence/operation/evidence from durable bytes without starting Raft (a fenced runtime stays inactive), accepts an exact retry, and refuses to let a later evidence sample replace the original proof. A `before-command` stage proves a pre-proposal kill leaves nothing and still permits a fresh install. Single voter, same host only; multi-voter simultaneous crash, cross-host and power loss remain OPEN. See [record](../../../docs/migration-fence-commit-sigkill-20261208.md).

2026-12-08 Owner evidence 与 fence+hold 合并为同一条 v3 共识命令：`FenceAndBeginMigrationOperationWithEvidence` 把 bounded canonical evidence 写入安装记录；control marker v2、CPFSAIM1 v3、CPFSAUS1 v4 分别持久化它，v1/v2（marker）与 v1/v2/v3（snapshot）保持可读且禁止 evidence。新增 `MigrationOperationEvidence`/`MigrationFencedOperation`/`MigrationOperationForFence` 精确读回 durable proof；token-only hold 不再伪造 evidence，已有 proof 不会被后续重试样本覆盖。`BeginMigrationOperation`（已安装 fence 的 legacy 路径）仍只能在内存结果中携带当次 barrier 样本，不具备同一条命令的持久化保证。同宿主真实单一 weighted Authority 与快照 round-trip 已验证；跨机、掉电、完整 started-rollback target 生命周期仍 OPEN。见 [记录](../../../docs/migration-fence-owner-evidence-durability-20261208.md)。

2026-12-08 `migrationFenceCommand` 增加 versioned v2 install+hold：同一 `HoldToken` 与 fence token 在一条共识记录中发布，FSM 只在该版本下允许无既有 fence 的 token 安装，v1 记录语义与重放不变；`End` 后旧 v2 记录按 base identity 重放。`FenceAndBeginMigrationOperation` 的无 fence 路径因此变为单次 proposal。仍未闭合：命令提交后 Begin 响应/evidence 丢失时无法在退役 generation 上重新采样 evidence。见 [记录](../../docs/migration-rollout-started-rollback-fenced-begin-20261208.md)。

2026-12-08 `FenceAndBeginMigrationOperation` 在产品路径上由 Meta owner barrier 调用：模板只带 immutable identity，source cut 在稳定 leader status 上采样，随后 Begin 同一 token；fence 已存在时只允许同一 identity 的 hold 重试，不同 fence fail closed。该实现仍是两条 consensus command，二者之间的崩溃窗口未闭合。见 [记录](../../docs/migration-rollout-started-rollback-fenced-begin-20261208.md)。

2026-12-08 `WithMigrationFenceRead` scopes exactly one read barrier to one exact installed migration fence for an owner-drain session; memory, weighted and HashiCorp views accept the stable inactive leader cut, still requiring a fresh quorum barrier and applied prefix. `Transact`, admission, fence changes and operation begin remain fenced. A scoped write still fails. The real product started-rollback probe now passes the former fence rejection and stops at the retired Meta generation. See [record](../../../docs/authority-fenced-owner-drain-read-20261208.md).

2026-12-07 Current HEAD `cee6700d` re-ran the real Authority HashiCorp netns/veth majority isolation, leader-kill migration-fence, and read-admission tests under normal and race settings; all passed. This is same-host kernel evidence only, not cross-host, power-loss or formal performance qualification. See [record](../../../docs/current-head-netns-multiwriter-20261207.md).
2026-12-08 `HashiCorpActivationReadbackEvidence` now separates a historical activation cut from an admitted post-grant continuation. Before any exact planned serving authorization exists, the coordinator must reproduce the stored proof/inventory/application/member bindings exactly. After a grant, only a monotonic continuation is accepted: same cluster/node/peer/incarnation/epoch and identity/bootstrap; non-regressing application/domain watermarks; no pending tail; one shared leader; unchanged head/state at the same applied cut. Proof/inventory/member replacement, regression and pending tails fail closed. Real three-process Auth/Meta state-8 tests pass on disk4; same-host only, not cross-host, power-loss or formal performance. See [record](../../../docs/migration-rollout-activation-readback-continuation-20261208.md).


2026-12-06 `InspectHashiCorpTargetState` now scans disjoint member trees with at most four workers and records results by manifest index before canonical validation. Descriptor binding, limits, hashes, format and read-only semantics remain unchanged; no formal throughput or physical qualification is claimed. See [record](../../../docs/authority-hashicorp-state-inventory-parallel-20261206.md).

2026-12-06 `MaterializeHashiCorpTargetState` now preflights destinations in manifest order and overlaps at most four independent member staging/copy/inspection jobs. Error selection, cleanup, rename/parent `SyncDir`, source re-read and publication order remain deterministic; no format, durability, cross-directory, cross-host or power-loss guarantee changes. See [record](../../../docs/authority-hashicorp-materialization-parallel-20261206.md).

2026-12-06 The target-owned stopped marker is now consumed by the additive two-phase supervisor boundary; only a strictly bound clean Run-return marker can advance to inventory/completion. This remains local owner evidence and does not authorize End/quarantine/serving or cross-host/power-loss recovery. See [record](../../../docs/hashicorp-target-stop-two-phase-20261206.md).

2026-12-06 Added `HashiCorpTargetStopStoppedMarker`: target-owned clean-Run-return marker bound to the exact accepted marker digest and request identity, with canonical no-replace publication and strict load. It does not prove inventory, Authority End/quarantine, serving, cross-host or power-loss behavior. See [record](../../../docs/hashicorp-target-stop-stopped-marker-20261206.md).

2026-12-06 `PublishHashiCorpTargetStopAcceptedMarker` now binds `marker.IntentPath` to the canonical target directory before no-replace publication; a marker from another member root fails closed. This hardens the caller-owned path boundary only and does not prove callback delivery, Stop/Wait, inventory, End, cross-host or power-loss behavior. See [record](../../../docs/hashicorp-target-stop-accepted-marker-binding-20261206.md).

2026-12-06 Authority Linux netns/veth MajorityIsolation now asserts every isolated follower and minority/old leader process remains alive before interpreting stale/rejected writes or catch-up; this prevents child crashes from masquerading as network partition. It remains same-host kernel evidence only, not cross-host or power-loss qualification.

2026-12-05 `ResumeHashiCorpFirstStartServingReleaseWithMemberCheck` 在每个 grant 前执行 caller-owned source-fence 检查，失败时保留前序 durable grant、拒绝后续成员和 complete marker；旧入口兼容。它缩短 stale-fence 窗口但不提供分布式原子 fencing，operation token/started rollback 仍 OPEN。见 [记录](../../../docs/hashicorp-serving-release-fence-recheck-20261205.md)。

2026-12-05 `CollectHashiCorpInitializationTransition` 的固定 leader 产品 RPC 现在只对明确 `CodeUnavailable` 做同请求/同连接的 32 次有界重试；leader 首末窗口比较保留所有应用和 seed 历史字段，仅允许 barrier-only Raft 尾缀。真实三 Meta/三 Data rollout、authority normal/race/full gates 通过；不改变 RPC/卷/WAL/snapshot/Sync，也不等同跨机或掉电证据。见 [记录](../../../docs/hashicorp-whole-transition-read-window-retry-20261205.md)。

2026-12-05 `RollbackHashiCorpPreStartPlan` now separates rollback inspection from the strict all-destination pre-start inspection. It permits exactly-one destination/quarantine state per root and nested seed, validates selected immutable bytes and started markers, then reuses the existing retryable seed→root quarantine helpers. Normal/race real three-member tests cover mixed partial and second-call rollback; no cross-directory atomicity or serving/Node.Start claim. See [record](../../../docs/hashicorp-prestart-rollback-retry-20261205.md).

2026-12-05 HashiCorp fixture addresses now use a fresh bound loopback port instead of fixed 23001, so independent package/test binaries cannot collide before exercising migration behavior. No production transport, quorum, format or durability semantics changed. See [record](../../../docs/authority-fixture-ephemeral-port-20261205.md).

2026-12-05 HashiCorp target quarantine 在首个 rename 前完成全成员/inventory/path预检，后续 tamper 不会留下前序 member 已移动；per-member rename仍非原子。见 [记录](../../../docs/hashicorp-quarantine-preflight-20261205.md)。

2026-12-04 `LoadMigrationSourceCapture` reads CLI-published capture artifacts through bounded descriptor-backed regular files, rejecting symlinks, duplicate/noncanonical JSON and over-limit documents before full codec validation. It is read-only and does not authorize rollout. See[record](../../../docs/migration-source-capture-loader-20261204.md).

2026-12-04 新增 `ValidateMigrationSourceCaptureAtSource`：只读绑定 canonical source capture、exact Authority manifest/source cut、weighted durable membership/fence 与独立 native migration ID；不安装 fence、不停源、不执行迁移、不授 serving。见[记录](../../../docs/migration-source-capture-source-binding-20261204.md)。

2026-12-04 public InstallMigrationFence采用try gate/Apply；仅CaptureMigrationSource选weightedViewWithNativeQuiesce(true)。普通View/acquire、FSM及Clear保持原阻塞所有权；成功仍需原fresh quorum/exact cut/native/capability/持久化。支持的native-held重入仅这两条迁移路径，不泛化为普通Check/View/capture可重入。 见[修复与实测](../../../docs/authority-migration-quiesce-lock-order-20261204.md)。

2026-12-04 CaptureMigrationSource 必须使用产品同步 quiesce，在单一 weightedView 中完整首末校验 term/activation/cut/members/native watermarks；禁止重入公共 capture。manifest/Live各64KiB，membership64KiB、quiesce1MiB、请求64KiB、镜像输出≤32MiB、总JSON48MiB；32MiB不限制既有内部1GiB capture。v2 group取实际runtime，v1不放宽；错误零结果，codec/selfSHA不认证外部proof。 见[实现与实测](../../../docs/weighted-source-capture-20261204.md)。

2026-12-04 PrepareHashiCorpFirstStartActivationTransition只在无intent时Inspect一次并固定原inventory raw/semantic/time；Load/Marshal/Decode为严格有界离线codec，Resume验证原静态/source链、全员evidence先于release且精确补做file/parent Sync。后续合法raft.db/snapshot/业务/term推进不能触发刷新；新intent禁止已有activation/serving历史。aggregate64MiB含source+raw+JSON；外部fence/native认证与whole-proof serving接线仍OPEN。 见[实现与实测记录](../../../docs/hashicorp-activation-transition-intent-20261204.md)。

2026-12-04 CollectHashiCorpInitializationTransition固定原canonical链/source/seed与初leader全份raw锚，逐员严格身份/LocalOnly/sharedcut后同leader复验。仅同member CodeUnavailable有界32次重试；累计retained raw+最终JSON≤32MiB、响应decode前收费、错误零结果。目录map仅静态形状不读盘，Decode/Validate不能认证外部proof或授grant，state8/release_pending另步实现。 见[实现与实测记录](../../../docs/hashicorp-whole-initialization-transition-20261204.md)。

2026-12-04 CaptureHashiCorpProductInitializationTransition/MemberInitializationTransition 在原 native/durable 窗口联合 effects、retained index1 seed+完整日志、原 seed raw tree 和双次 protocol2 no-attempt 记录；leader 保留 fresh barrier，member 不生成 owner/Complete/quorum。新 wrapper v1 嵌套旧 v1/v2 DTO，旧入口保持；不能替代 whole-target consumer 或 grant。 见[实现与真实验证](../../../docs/hashicorp-initialization-transition-capture-20261204.md)。

2026-12-04 显式seedHistory私有hook只消费同次owned Durable观察：精确payload/index1/term1/configIndex1、source与current control均nil、连续2..endpoint；保留duplicate-head/static set与旧v1结果，compaction缺口不能用新snapshot补推。原错误/预算/final-frontier及zero-on-error保持。 见[实现与真实回归](../../../docs/hashicorp-seed-history-verification-20261204.md)。

2026-12-04 新增显式 serving protocol2：Start 前验证 origin；direct/Resume 在 grant 前 no-replace 发布 intent 并完成 file/parent Sync；exact retry 重 Sync。Prepare 不写成员 intent，丢 grant 仍有 attempted 历史；新 capture/member response v2 携带 typed history，legacy v1 字节与精确计数不放宽。仅支持 publisher/operator trust，非 whole-transition proof。 见[实现与实测记录](../../../docs/hashicorp-serving-authorization-history-20261204.md)。

2026-12-04 CaptureHashiCorpMemberState只在新member分支免leader barrier；持Apply锁后先拒绝不完整Last/Commit/Applied，ObserveDurableState后先识别真实frontier漂移再解释日志。全量native/所有snapshot/连续恢复suffix及双读八静态记录保持，endpoint term取owned log/snapshot。旧leader verifier保留原barrier，产品capture保留原owner/Complete。 见[接口与实测记录](../../../docs/hashicorp-member-state-capture-20261204.md)。

2026-12-04 Prepare/ResumeHashiCorpFirstStartServingRelease 使用 canonical v1 plan 固定全员 root、proof 原字节、时间及历史 Complete。每轮 Resume 在首个 grant 前重新 Sync plan 文件和父目录，每份 grant（含已存在相同字节）重新 Sync，最后发布独立 .complete；错误可留 durable partial。拒绝根目录重复/全部祖孙重叠及 symlink，不只检查排序相邻项。原单成员 publisher 字节兼容，Load/Marshal 不验证外部 proof 含义。 见[执行与验收记录](../../../docs/hashicorp-serving-release-plan-20261204.md)。

2026-12-04 可选 SnapshotParticipant.ClassifyInitialization 在原 barrier/apply 窗口消费独立 owned source/tail，拒绝源后 abort/foreign domain，逐项绑定旧 proof cut/count；不改变 v1 DTO。 见[实测记录](../../../docs/hashicorp-initialization-application-effects-20261204.md)。

2026-12-04 CaptureHashiCorpProductInitialization shares original gate→fresh quorum→raftApplyMu/native/durable recovery window; mandatory pure observer twice with cloned maps and final exact frontier/generation checks. Read9 original canonical records twice, jointly charge raw/name budgets, bind raw chain including inventory time. Never refresh expected raft.db or treat existinggrant/business tail as init-only proof. See [record](../../../docs/hashicorp-product-initialization-capture-20261204.md).

2026-12-03 Weighted Authority now preserves definite no-index preappend refusal without retiring activation; nonzero proposals and either existing unknown cause retain original ErrIndeterminate/retirement. Real old4FAIL+1positive, fixed Authority/Lease normal/race and all main gates pass on1639 frozen inputs. No API/format/Sync/quorum or throughput claim. See [record](../../../docs/authority-weighted-preappend-refusal-20261203.md).

2026-12-03 VerifyHashiCorpDurableState retains NativeState v1, adds shared-budget owned store/snapshots within the same Apply window, checks persisted terms/current configuration/retained contradictions and reconstructs every published snapshot native image to the exact current journal. Only the upstream-selected snapshot has a continuous Raft/control recovery suffix; no-snapshot requires the entire index1 chain. Require unchanged fully committed/applied Raft endpoint and exact available WM anchors. Compacted clear metadata is canonical live evidence plus fence=nil equivalence, explicitly ControlLogMatched=false; CPFSAIM1 never stores cleared controls. No Restore, repair, startup permission or serving grant. See [record](../../../docs/hashicorp-durable-state-verification-20261203.md). Also reject snapshot/FSM/control term regressions even when their individual Raft log anchors were compacted; the actual valid-CRC counterexample and minimal fix are retained.

2026-12-03 VerifyHashiCorpNativeState owns a fresh ReadBarrier, serialized Apply and one charged strict journal/FSM read. It validates the full source prefix/current cut, every native verifier and reader, exact committed domain tails, and final term/cancel/fence state. Source and callback inputs/results are independently owned; all failures return zero. Preserve current/legacy commit and abort encodings. Configuration/snapshot payload authenticity and whole migration authorization remain excluded. See [online verification](../../../docs/hashicorp-online-native-verification-20261203.md).

2026-12-03 Production older-snapshot startup validates the complete persisted journal/FSM and exact retained Raft tail before lending SnapshotStartupReplay to native participants. Preserve the original durable cut across crashes, bind historical migration controls to the verified chain, revoke duplicate permissions after catch-up/failure, and prevent Capture before the completed FSM reaches that cut. Legacy engine-neutral hooks cannot mint this scope. See [cold replay record](../../../docs/hashicorp-native-cold-replay-20261203.md).

2026-12-03 HashiCorp first-start live re-election now validates and reuses its historical Complete after the original fresh activation path, rejects future-term evidence and missing Complete after this process has successfully activated, and preserves original canonical bytes/no-replace publisher semantics. Real old-source three-process same-PID term3→4 fails; final normal/race and main gates are recorded separately. All volume/marker formats and public APIs stay unchanged. Coordinator activation/readback, verified whole-target transition and actual product qualification remain OPEN. See [record](../../../docs/hashicorp-first-start-live-reelection-20261203.md).

2026-12-03 Activation hold v2 explicitly requires serving protocol v1/meta|auth scope; v1 canonical bytes stay exact. Required leaf binds full canonical restore-sidecar SHA and target/member, is checked before Node.Start even after Complete, and remains held until explicit trusted-operator authorization. The publisher validates identity/release/completion chains, not external proof-set contents. Required request checks reread immutable evidence; atomic hash latch is local drift detection only. Legacy gate performs no request filesystem I/O. See [record](../../../docs/hashicorp-first-start-serving-hold-20261203.md).

2026-12-03 Authority.ObserveHashiCorp now joins a real quorum/FSM barrier, validates same-term leader and owned immutable identity, reads one persisted application/FSM/head cut, requires every registered native watermark, and consumes Node.ObserveStore under existing lifetime/apply guards. Mandatory shared bounds, owned result/digest and zero-on-error semantics are covered by real runtime tests and full normal/race/repository/vet/pure-build gates. This is a local observation only: snapshot/native-content/authorized-transition/service-ready proof remain excluded; actual coordinator activation/readback conflict stays OPEN. See [record](../../../docs/authority-hashicorp-runtime-observation-20261203.md).

2026-12-03 `RegisterNativeWALSuffix(nativeDomain, walDomain)` is weighted/pre-consensus-only and immutable, distinct from NativeRange. Only complete fresh bounded native+same-WAL-domain slices qualify. Keep native committed/Pending Tx before original Apply/Sync; only afterward Stage original suffix, then one synchronous completion Tx and infallible Publish. Stage/cancel failure preserves native prefix1 plus committed/Pending suffix; completion rollback preserves prefix1 without suffix journal; native failure returns0/Pending. Discard stage ownership before fallback; durable completion cannot skip Publish on cancellation. Scalar replay/old journal formats remain. Real K1/K8 three-voter counters, original partial regression, five local committed-FSM SIGKILL/replay windows and exact no-dispatch FAIL are retained. See [record](../../../docs/authority-native-wal-suffix-screen-20261203.md).

2026-12-03 Added offline completed-runtime whole-root rollback inspect/quarantine APIs. They reuse strict source/path/exactly-one selection, require exact destination/hashicorp configuration and full proof-bound member inventory, then no-replace rename whole roots and Sync both parents, including already-quarantined retries. The fresh manifest-only gate remains strict. Real child-process tests verify file/mode/SHA preservation after all owned children exit; this is an API mechanism test, not operator authorization. See [record](../../../docs/migration-rollout-opened-root-rollback-20261203.md).

2026-12-03 `ValidateHashiCorpAuthorityRuntimeRootSet` is the post-Node.Start static root boundary: exact canonical manifests, HashiCorp engine marker, nonempty regular Authority DB, exact root/hashicorp map and completed member identity/bootstrap. It never opens bbolt or scans mutable WAL/snapshots; complete inventory/readback remains separate. Offline fresh-root validation still rejects DB/marker. Real three-process first-start normal/race exercise both gates. See [opened roots](../../../docs/migration-rollout-opened-roots-20261203.md).

2026-12-03 The Linux seed-process and first-start regressions now stage top-level member roots with `PrepareHashiCorpAuthorityRootSet` and validate them before `PrepareHashiCorpAuthoritySeed`; the real three-member mTLS processes no longer rely on hand-written per-member migration/target files. This is same-host process evidence, not weighted-WAL/native conversion or cross-host/power-loss qualification.

2026-12-03 Added the fresh first-start `PrepareHashiCorpAuthorityRootSet`/`RollbackHashiCorpAuthorityRootSet` boundary. Per-member roots publish only migration+target manifests with no-replace renames; source/canonical map/symlink/partial checks fail closed, and rollback quarantines seed sidecars without deletion. MigrationRollout now validates and rolls back these roots; the operator CLI is recorded separately. It does not copy authority.db, convert weighted WAL/native state, or claim cross-directory atomicity. See [root-set record](../../../docs/hashicorp-authority-root-set-20261203.md).

2026-12-03 `StartHashiCorpRaft` native reconciliation reads at most 128 journal entries/4 MiB per bbolt read transaction, closes the read transaction before existing per-entry `applyEntryTx` and native Apply, and retains sequence/decision/watermark checks. Each entry still checks cancellation. This reduces read-transaction overhead on long recovery tails without changing journal/volume/wire/quorum/Sync boundaries; no throughput qualification is claimed. See [replay batching](../../../docs/authority-hashicorp-replay-batch-20261203.md).

2026-12-02 Raft local-first recovery fix changes mixed-Priority voting fixtures to two Raft WAL transactions per explicit range (append+Commit). Authority journal/native/proof boundaries and original commands remain. Keep actual Tx assertions and static membership; see [record](../../../docs/raft-pending-noncampaigner-recovery-20261202.md).

2026-12-02 Explicit `RegisterNativeRange` owns an ordered unique native-domain pattern before consensus starts. Only a fresh full bounded exact match shares one committed/Pending and one Applied journal transaction; original native Apply/Sync and quorum remain. Failures return zero for the opted-in whole range and retain Pending/old Applied for scalar replay. Unregistered/ineligible ranges keep original prefix semantics. Kernel primitive only, no production registration or throughput claim yet. See [record](../../../docs/authority-native-range-20261202.md).

2026-12-02 Fresh migration fences bind Source engine/version to the actual runtime and preserve Destination as the target. Cross-engine install requires every voter to advertise migration-fence-cross-engine/v1; same-engine uses the original requirements through the new required-subset barrier. Snapshot owner/explicit-target lanes validate before native Restore, and seed retains legacy source-Destination compatibility. Old leaders can refuse new extra advertisements. See [record](../../../docs/authority-fence-source-target-engine-20261202.md); this does not authorize fresh import/serving or qualify a product rollout.

2026-12-02 `RegisterNativeBatch` adds a bounded ordered-range edge for an ordinary native domain. Only fresh contiguous weighted commands are coalesced; journal entries, DomainApplied, commands, snapshots, wire and formats stay per-entry. Native Apply still completes and Syncs before Applied advances. Rejected/invalid ranges write no journal. One range failure leaves the exact committed/Pending prefix for scalar replay. See [record](../../../docs/placement-native-batch-20261202.md).

2026-12-01 Weighted Authority runtimes now advertise versioned engine and migration-fence capabilities through the additive Raft response fields. `InstallMigrationFence` performs a fresh all-positive-voter capability barrier after quorum/native-watermark checks and before local activation retirement; an old or partitioned voter fails closed even with a healthy majority, while this pre-proposal failure leaves the source term retryable. This is weighted-only same-host process evidence; HashiCorp authenticated all-member capability probing, cross-host and power-loss qualification remain open. See [`docs/weighted-capability-barrier-20261201.md`](../../../docs/weighted-capability-barrier-20261201.md).

2026-12-01 Snapshot fence metadata is versioned and transportable: CPFSAIM1 remains v1 without a fence and uses v2 with `MigrationFence` plus the durable control marker; CPFSAUS1 remains v2 without a fence and uses v3 with the same metadata. Fenced public snapshots still require the underlying leader/ready and quorum barrier, then restore the fence fail-closed; HashiCorp restores cut, FSM watermark, fence and control marker in one bbolt transaction. Old payloads remain readable; HashiCorp mixed-version voter capability gating is still open. See [`docs/authority-snapshot-fence-v2-20261201.md`](../../../docs/authority-snapshot-fence-v2-20261201.md).

2026-12-01 Current HEAD `2f324582` real three-process HashiCorp netns/veth fence leader-kill normal/race passes: followers retain the replicated fence after SIGKILL, replacement rejects Check/Transact, quorum Clear reactivates only the replacement and post-clear commit succeeds. Same-host only; see `docs/authority-migration-fence-leader-kill-20261201.md`.

2026-12-01 `InstallMigrationFence` 同 canonical fence 重试现在重新执行 consensus ReadBarrier、leader/exact source cut、native domain watermark 和二次 leader/cut 校验；旧 follower 或无 quorum 不能把本地 durable fence 当作新的 operator evidence，健康重试仍幂等。HashiCorp netns 与本地 drift/runtime 负控覆盖同宿主行为，不宣称跨机/掉电/operator drain 资格。见 [retry quorum gate](../../../docs/migration-fence-retry-quorum-20261201.md)。

2026-12-01 The Authority HashiCorp netns/veth recovery helper now requires equal `DomainApplied` maps in addition to exact `Last/Committed/Applied/HeadHash` before a subset is called converged. Real MajorityIsolation normal/race 1.35/2.42s and ReadAdmissionBeforeLeaseExpiry 13.04/15.40s passed on disk4. This tightens same-host evidence only; cross-host, power-loss, operator drain/fence and weighted WAL/native conversion remain OPEN. See [applied-cut evidence](../../../docs/authority-hashicorp-netns-applied-cut-20261201.md).

2026-12-01 Authority HashiCorp netns/veth gates reran for source behavior commit `520495a0`: MajorityIsolation normal/race 1.280/2.498s and ReadAdmissionBeforeLeaseExpiry 15.610/14.588s. The harness uses real same-host namespaces/veth and mTLS ports; it does not prove cross-host, power-loss, operator drain/fence or weighted WAL/native conversion. See [`current network evidence`](../../../docs/authority-hashicorp-netns-current-520495a0.md).

2026-12-01 `StartHashiCorpRaft` validates a present first-start sidecar against local migration/target/NodeID/hold seed evidence. A versioned no-replace activation-attempt marker is written only before a local leader callback when the source cut must be checked; completion is written only after callback plus final barrier. Release-before-completion and completed-bootstrap crash windows stay held. Complete applied post-cut prefixes prove safe follower rejoin; unfinished attempts remain strict. See [`docs/hashicorp-first-start-activation-complete-20261201.md`](../../../docs/hashicorp-first-start-activation-complete-20261201.md).

2026-12-01 `hashicorpSnapshotPeersIfPresent` now gates the receipt cut only for a sidecar-marked initializing bootstrap. Completed HashiCorp members validate static receipt/inventory and can restart after legal post-cut writes; the seed process regression covers append, member reopen and later leader term. This corrects a startup false rejection without importing weighted WAL or weakening fencing/Sync. See [cold-restart correction](../../../docs/hashicorp-conversion-cut-restart-20261201.md).

2026-11-30 HashiCorp conversion evidence adds a one-time post-restore cut readback: before first activation, the live Authority status must match receipt journal count/head and every native watermark. The runtime latches this proof after activation so future terms can advance normally while retaining static receipt/inventory checks. This is an equivalence gate, not weighted WAL conversion or cross-host/power-loss evidence. See [cut readback](../../../docs/hashicorp-conversion-cut-readback-20261130.md).

2026-11-30 `HashiCorpFirstStartActivationHold`/`Release` are canonical no-replace runtime markers. A sidecar-marked initializing member must publish the hold before `Node.Start`; the activation loop rereads a matching release and completed receipt/inventory before invoking the application callback. Ordinary runtimes without the sidecar remain compatible. This is local durable gating only, not weighted WAL conversion, operator fencing, cross-host or power-loss evidence. See [rollout preflight](../../../docs/migration-rollout-first-start-preflight-20261130.md).

2026-11-30 Added `HashiCorpFirstStartRestore` canonical sidecar evidence. It binds one initializing seed member to the exact authority/target/receipt/seed digests and publishes with no-replace + fsync; strict load rejects drift, malformed JSON, and completed inventories. It does not alter `Node.Start`, serving gates, or restore WAL/native state. See [sidecar](../../../docs/authority-hashicorp-first-start-sidecar-20261130.md).
2026-11-30 `HashiCorpFirstStartRestoreBundle` adds a canonical/no-replace all-member hash of those sidecars; missing/extra/drifted member evidence fails closed. It remains offline preflight and does not finalize or activate a target.
2026-11-30 `LoadAndValidateHashiCorpFirstStartRestoreBundle` binds that bundle to sidecars loaded from every existing member state directory before Start; it never opens Raft or authorizes serving.

2026-11-30 HashiCorp conversion receipt 现在在 target-manifest 预检路径显式接入：receipt 存在即要求完整 target manifest 和 HashiCorp state inventory，缺失/漂移 fail closed；无 receipt 的普通已物化 runtime 保持兼容，仍不做 WAL/restore。见 [start gate](../../../docs/hashicorp-conversion-start-gate-20261130.md)。
2026-11-30 `AuthorityConversionReceipt` 是未来 weighted→HashiCorp 非空转换的 versioned bridge evidence：canonical strict JSON、no-replace、source fence/membership/CPFSAIM1/native/target 全绑定，fresh anchor 固定 1/1；当前不解释 weighted WAL、不接 Node.Start。见 [receipt](../../../docs/hashicorp-conversion-receipt-20261130.md)。
2026-11-30 Authority adds weighted-only explicit TransactBatch: one caller/prepare, independent original domain entries, term-bound durable Raft range and ordered native Apply/Sync. No automatic Files consumer, per-file command reduction or throughput qualification. New syscall evidence carries conservative786144 including trace/identity observations. See [implementation/evidence](../../../docs/authority-mixed-transact-batch-20261130.md).

2026-11-30 StartHashiCorpRaft supplies a complete snapshot producer map from the same fully validated target manifest, before the validating store/bootstrap preflight. Ordinary no-manifest runtimes keep legacy peer matching; local engine/bootstrap identity is unchanged. Three-process runtime install, cold reopen and append7 normal/race pass on disk4 with test domains. See [record](../../../docs/hashicorp-snapshot-producer-binding-20261130.md).

2026-11-29 HashiCorp proposal error mapping retains Authority ErrClosed and ErrIndeterminate together when upstream reports both, preserving possible-token cleanup contracts. Pure closed admission remains definite; this does not assert a production Close race. See [kernel contract](../../../docs/writerlease-acquire-after-release-kernel-20261129.md).

2026-11-29 HashiCorp Open rejects unusable local TLS DER/signer material before marker/database publication; tests retain valid asymmetric peer trust/ServerName semantics. No format, consensus or confirmation change. See [record](../../../docs/hashicorp-local-key-preflight-20261129.md).

2026-11-29 Current HEAD `917ee031` reran the real Authority HashiCorp netns/veth majority and read-admission gates (normal/race 1.30/1.46s and 12.52/19.86s). The live stale leader rejoin remains fail-closed at the replacement cut before catch-up. Same-host evidence only; no cross-host, power-loss, operator drain/fence or weighted WAL/native conversion claim.

2026-11-29 HashiCorp target runtime preflight now compares every target member's certificate fingerprint with the configured mTLS pin table, not only the local member. A changed remote pin fails with `ErrMigrationMismatch` before `Node.Open`; this is a local fail-closed identity check and does not add cross-host, power-loss, WAL/native conversion or production cutover evidence. See [`docs/hashicorp-target-runtime-preflight-20261128.md`](../../../docs/hashicorp-target-runtime-preflight-20261128.md).

2026-11-29 netns harness now uses a short per-run token in bridge, namespace and veth names instead of PID-only names; this prevents stale/interrupted objects from making a later normal/race run fail with RTNETLINK `File exists`. The topology and majority/read admission assertions are unchanged. See [netns harness record](../../../docs/netns-harness-unique-names-20261129.md).

2026-11-29 Current HEAD `21c41a95` netns/veth rerun passes: MajorityIsolation 1.15/1.56s and ReadAdmissionBeforeLeaseExpiry 16.39/14.09s (normal/race). Same-host evidence only; no cross-host or power-loss claim.

2026-11-29 Linux `TestPrepareHashiCorpAuthoritySeedFromLiveWeightedSource`
connects a real weighted source commit/capture/reopen/membership/fence sequence
to three fresh HashiCorp member directories and real mTLS child `Node.Start`
readback. Identity, completed marker, restored domain watermarks/values,
post-seed append, leader replacement and failover append all pass normal/race.
This is same-host evidence only; weighted WAL/native conversion, operator
drain/fence, cross-host networking and power-loss qualification remain open.
See `docs/authority-hashicorp-live-source-seed-process-20261129.md`.

2026-11-29 HashiCorp Authority Linux netns MajorityIsolation now verifies a
live stale leader after veth restoration: the replacement commits sequence 3,
the old process remains alive, and its first reconnected transact is rejected
without a Result or sequence beyond 3 before catch-up. Normal/race runs use
only owned disk4 namespaces and resources. This is a fail-closed same-host
network regression; it does not prove cross-host, power-loss, operator
drain/fence, or WAL/native migration.

2026-11-29 `PlanAuthorityMigrationTo` 先读取并校验 source engine identity，再做 migration-only foreign-state 检查：真实 weighted source 的 `raft/` 允许作为 source-owned state 参与 weighted→HashiCorp manifest 规划；paired source 或任何 HashiCorp state 仍 fail closed。正常 Authority open/start 继续使用严格 ownership gate，因此不放宽 in-place engine switch、WAL/native conversion、operator fence 或跨机/掉电边界。见 `docs/authority-migration-planner-source-engine-20261129.md`。

2026-11-29 新增独立 `WeightedSourceMembershipEvidence` sidecar/API，不改 MigrationFence v1/Authority manifest：canonical Load/Validate/Publish no-replace 绑定 migration/source digest/fence id、排序唯一与 weighted quorum 规则；AtSource 复读 durable fence 和 weighted hard-state ConfigHash。它是离线配置身份证据，不替代 fence fresh quorum、operator drain、跨机或掉电证明。
2026-11-29 `Authority.CaptureWeightedSourceMembershipEvidence` 在 `weightedView` 的 fresh quorum/native barrier 后读取 immutable runtime members 与 ConfigHash，绑定 manifest/source cut/fence id；它不安装 fence，caller 必须在同一 quiesce 内随后调用 `InstallMigrationFence`，两步不构成原子切换。

2026-11-29 `PrepareHashiCorpAuthoritySeed` 先读取并校验 source 目录中与 Authority manifest 精确匹配的 durable `MigrationFence`（destination 仍为 source engine），再为已验证 CPFSAIM1 artifact 生成多成员 HashiCorp fresh identity/configuration/raft.db/snapshot；初始化 marker 在真实 Node.Start 前保持 initializing。Linux staging→destination 使用 `renameat2(RENAME_NOREPLACE)`，失败移动 quarantine，seed inventory 与 serving inventory 分离；不支持原子目录 no-replace 的平台 fail closed。它不转换 weighted WAL、不证明 source 成员集合、跨机或掉电；见 `docs/authority-hashicorp-fresh-seed-20261129.md`。

2026-11-29 T 诊断的 authority.gate_wait/prepare/proposal_complete 只作 caller-rooted观测；proposal 包含 quorum、持久提交和 local Apply 等待，不能解释为单独 fsync。生产 Authority 不变。

2026-11-28 HashiCorp Bootstrap 改等真实 ReadBarrier/FSM future并在等待后复核ctx/poison，普通写仍VerifyLeader，原term/quorum/native Sync/格式保持。旧四失败叶由离线WAL两条不同seq1证实；五case×20 normal/race各100叶PASS、三overlay负控真实FAIL，完整17QA/四实际ELF/八normal-race网络门禁通过。1415输入110d4d38…冻结，无文件吞吐A/B，不修已有poison WAL，20.5397倍写差距与迁移/在线重建/跨机掉电继续OPEN。 见[实现与证据](../../../docs/authority-hashicorp-bootstrap-prefix-20261128.md)。

2026-11-28 weighted Bootstrap fresh-zero正确性门禁已实现：weightedTransactWithPostCommitProof复用单份engine Status做decorate与tail检查；所有进入prepare分支重验七项Authority cut，普通Activation/activeTerm原样，fresh Bootstrap另需Authority完整、v.Last=Commit=Applied且selfLeader。已有历史Last>0 no-op保留，不是读证明；真实quorum/Sync/Apply不变。三旧反例/三弱化负控与4case×20 normal/race各80PASS；完整17QA/四实际ELF及八项normal/race网络门禁通过，不修已有poison WAL。 见[报告](../../../docs/authority-bootstrap-cut-20261128.md)。

2026-11-28 flat raw Entry typed单遍候选NOT_ADOPTED：micro时间过关但versioned128B B/op+11.798680%/allocs+12，真实c1中位−0.2922779556%/1正不达≥5%且2正。command_codec.go逐byte回b188，command_codec_compatibility_test.go保留5Tests+Fuzz/冻结oracle；候选1413 f0db…与恢复1413 7f605838…独立QA。Bootstrap三个边界目前仅静态计划，须先真实复现，不能称已修复。 见[完整记录](../../../docs/weighted-entry-decode-screen-20261128.md)。

2026-11-28 HashiCorp hashicorpView/hashicorpLeaderBarrier/migrationFenceQuorumBarrier只移除紧邻新ReadBarrier前的VerifyLeader；真实新quorum日志/FSM future保持，View末尾同term/Active/apply锁保持。取消后的空Barrier可能晚提交，错误时序不承诺相同；normal/race重复、still-Active netns、两个移除Barrier负控及全QA/实际Meta/Auth产品通过。 见[实现与真实验证](../../../docs/hashicorp-read-admission-20261128.md)。

2026-11-28 `RegisterWALOnlyBatch`/`TransactWALOnlyBatch` 和 weighted range Apply 只对显式注册同域 fresh stable prefix 合并同步 journal Tx；至多64条/8MiB encoded 原命令，cut/activation/term及原 quorum/Apply 保持。StageBatch 一次 Publish/Discard，失败保留原 decided pending range；坏后缀先完成合法 prefix，旧/abort/native 仍 scalar。没有新 Entry/WAL/wire/卷格式，不能将显式接口称 Files 自动合批或整体提速。见[实现与边界](../../../docs/authority-wal-range-apply-20261128.md)。

2026-11-28 `AdminMigrationHandlerWithQuiesce` 在已存在同一 durable `MigrationFence` 时允许 evidence crash-resume：仍在 caller quiesce barrier 内调用 idempotent `InstallMigrationFence`，StableCut 使用既有 fence.Source，AuthorityStatus 仅作当前 inactive 诊断；不同 fence 返回 `ErrMigrationFenced`。首次 fence 的稳定 cut/quorum/watermark 约束未变，见 [`../../docs/authority-fence-evidence-retry-20261128.md`](../../../docs/authority-fence-evidence-retry-20261128.md)。

2026-11-28 `PublishHashiCorpTargetManifest` resolves and walks the final/ancestor path before no-replace publication; a Linux negative control proves a symlinked parent cannot receive the manifest. Identity, canonical bytes and fsync semantics remain unchanged; this does not add WAL/native conversion or physical-failure evidence. See [`docs/hashicorp-target-manifest-path-guard-20261128.md`](../../../docs/hashicorp-target-manifest-path-guard-20261128.md).

2026-11-28 `QuarantineHashiCorpTargetState` now walks the configured quarantine root with the existing symlink guard before creating it or renaming members. A Linux negative control proves an ancestor redirect fails closed and leaves every destination member untouched; WAL/native conversion and cross-host/power-loss scope are unchanged. See [`docs/hashicorp-target-quarantine-path-guard-20261128.md`](../../../docs/hashicorp-target-quarantine-path-guard-20261128.md).

2026-11-28 HashiCorp `hashicorpTransact` 直接以 `VerifyLeader` 后的单次 `Node.Status` 检查 leader/term/Ready，并由 `decorateStatus` 复用刚完成 `VerifyLeader`/`ReadBarrier` 的快照；删除验证前只作预检的重复状态读。proposal expected-term、Authority gate、Apply、native Sync、最终状态复核和错误边界不变。见[状态快照复用](../../../docs/hashicorp-status-snapshot-reuse-20261128.md)。

2026-11-27 `Authority.Close` 先取得既有 gate、标记 closed，再停止 weighted/HashiCorp runtime 并关闭 bbolt；修复 Start 在 Node.Open→runtime publish 窗口与 Close 交错导致 DB 已关但 Raft 仍活的竞态。测试放大该窗口并检查 Node Closed；不新增锁、线/卷格式或确认边界。见[Close/Start gate ordering](../../../docs/authority-close-start-gate-20261127.md)。

2026-11-28 clean `fdfa36b` Authority netns/veth normal/race passed
(1.204s/2.479s) with majority loss, inactive old leader, replacement and
catch-up; disk4 TMPDIR and owned resources were cleaned. This remains same-host
Linux network evidence and does not qualify cross-host, power-loss,
WAL/native-conversion or operator-fence behavior. See
[`docs/meta-hashicorp-authority-netns-current-fdfa36b.md`](../../../docs/meta-hashicorp-authority-netns-current-fdfa36b.md).

2026-11-28 clean `9a78c5c` target-state rehearsal normal/race passed
(0.916s/2.067s) with three mTLS members, target failover and rollback
quarantine; disk4-owned roots were cleaned. This is same-host lifecycle
evidence only. Copy-only transfer still does not convert WAL/native state or
prove operator fencing, cross-host networking or power loss. See
[`docs/authority-hashicorp-target-rehearsal-current-9a78c5c.md`](../../../docs/authority-hashicorp-target-rehearsal-current-9a78c5c.md).

2026-11-28 Rollback now fail-closes when an existing quarantined
`hashicorp-target.json` is malformed, not bound to the Authority migration, or
differs from the durable rollout target ID/digest. Missing files remain
compatible with pre-publication rollback. This checks local evidence only and
does not add WAL/native conversion, operator fencing, cross-host or power-loss
proof. See [`docs/hashicorp-target-manifest-materialization-20261128.md`](../../../docs/hashicorp-target-manifest-materialization-20261128.md).

2026-11-28 `MigrationRollout` now publishes the validated HashiCorp target
manifest into the prepared Authority destination before start, so the
versioned per-member `PeerNodeID` selected by command assembly is present at
the path opened by the target process. Publication is canonical, synced and
no-replace; Authority quarantine carries it on rollback. WAL/native
conversion, operator fencing, cross-host and power-loss evidence remain open.
See [`docs/hashicorp-target-manifest-materialization-20261128.md`](../../../docs/hashicorp-target-manifest-materialization-20261128.md).

2026-11-28 HashiCorp production migration remains blocked by the offline
multi-member state boundary: command assembly and rollout now bind the
versioned per-member `PeerNodeID`, but no WAL conversion or durable state
generation is implemented. See [`docs/hashicorp-peer-node-id-contract-20261128.md`](../../../docs/hashicorp-peer-node-id-contract-20261128.md).

2026-11-27 `StartHashiCorpRaft` 在 fresh `Last==0` 路径的 `MkdirAll(<authority>/hashicorp)` 前逐级 `Lstat`，拒绝最终目录或任一父级 symlink，避免空 Authority 启动把 identity/raft/snapshot 写到外部树；既有 marker、migration、FSM、TLS 与确认边界不变。见[Fresh state path guard](../../../docs/authority-hashicorp-fresh-state-path-guard-20261127.md)。

2026-11-27 离线 Authority migration executor 增加 source/destination/quarantine 的 lexical overlap 与逐级 `Lstat` ancestor symlink guard；在 lock、`MkdirAll`、copy 或 rename 前拒绝 nested source、symlink parent/final path，覆盖 Execute/Validate/Rollback。source marker ownership、外部 fence/switch 和 migration manifest 语义不变。见[路径 guard](../../../docs/authority-migration-path-guards-20261127.md)。

2026-11-27 HashiCorp 启动时的 FSM snapshot Restore 错误会把本次 Authority 标记为 process-local startup poison；关闭失败的单次 Node 后，同一 Authority 不得重试并重新回放可能部分恢复的 native 状态，必须重新 Open。失败路径还关闭尚未启动 activationLoop 的 done，避免并发 Close 永久等待。该门禁只覆盖本机启动生命周期，不能外推跨机、掉电或生产迁移。

2026-11-27 direct.prepare 同 RPC 读证明候选筛选未采纳：主树保持原 fresh Gate/fresh RF3 与1384/e5a，私有候选仅留disk4；局部轮数变化不作吞吐、事务或生产API结论。见报告 `docs/direct-prepare-read-proof-screen-20261127.md`。

2026-11-27 Acquire cohort候选未采纳：三对c1/c8中位观察−0.579312%/+0.518242%，未达预声明5%；36DB无可观察整轮事务减少/多请求合批证明，完整QA/产品/首审PASS不能称提速。候选6prod+5newtests仅留disk4，当前Authority/Acquire生产仍single。 见[未采纳筛选](../../../docs/writerlease-acquire-cohort-screen-20261127.md)。

2026-11-27 底层weighted raft已有ProposeBatchInTerm原语，Authority当前仍调用单条ProposeInTermProof；不得循环prepare读旧RAM或重复Stage借锁冒充安全批接线，跨域Fence/mapping与通用groupcommit仍待实现。 见[实现](../../../docs/weighted-durable-batch-20261127.md)。

2026-11-27 本步原失败、guard-only 负控、后续 fresh 进展及完整普通/race/真实三 Meta 三 RF3 产品验证均已留证。R 单事务 native-first 候选未保留接口/接线，普通 Register/native 两事务保持。Bootstrap 任意外部并发仍为独立未证风险，已分歧 committed WAL 无自动修复。 见[准入修复](../../../docs/authority-admission-cut-20261127.md)与[拒绝筛选](../../../docs/placement-native-atomic-screen-20261127.md)。

2026-11-27 普通 weighted Transact 在动态准入通过后、prepare 前重采 journal 标量 cut；Last/Committed/Applied/HeadHash/Pending/Epoch/Incarnation 或已读 activation/activeTerm 不匹配就返回 ErrNotReady，不调用 prepare、不追加/自动重跑。已取消 caller 可能释放 gate 而旧 committed FSM 仍在 journal→RAM 发布，activation 不持该 gate；禁止拼接旧 cut 与新激活代际。新的显式调用重新准入。只增加本机标量复核，原 quorum/term-bound proposal/native Apply/Sync 保持，HashiCorp/paired/bootstrap 旧分支不变；不把普通 Active 证明外推为 Bootstrap 完整前缀资格。包内 nil afterJournalTxBeforeRAM/afterTransactStatus 仅供真实单 voter 回归确定性暂停原边界，不生产注入、不能递归 Authority。

2026-11-27 Linux HashiCorp process helper 不再预选后关闭端口：父 TCPListener 由 cleanup 拥有跨 SIGKILL/restart，ExtraFiles 每次临时 dup 必关，child FileListener 复制后关 FD wrapper，再由原认证 transport/cleanup 关 child listener；host socket 禁止传入 NetNS helper。父 backlog 存活不产生 Raft ACK，不能把此 fixture 称 TCP endpoint 死亡测试。原三进程 snapshot/failover 与 target materialize rehearsal 保留，确定性原 net.Listen 负控和关闭后 rebind 见[记录](../../../docs/hashicorp-listener-handoff-20261127.md)。

2026-11-26 HashiCorp `decorate` 的 Ready 代表已激活服务代生命周期：仅已 Started、同 term 已激活的 self Leader、地址已知且未 suspend/poison，在真实 `Commit>Applied` dispatch gap 时保活。底层 `Node.Status.Ready`、诊断 `engineStatus`、首次激活完整前缀及每次 Check/View/Transact 的原 quorum/barrier/native-prefix 检查保持；这不是读写准入或远端多数派发现。新回归暂停真实 native bbolt Apply，以 129 个分别提交的上游 barrier 填满 128 项 FSM 队列并保持 gap 超过 Meta 100ms 轮询，证明同代不退休且 native 完成前不确认操作；只属本机单 voter 生命周期证据，不是跨机或掉电资格。

2026-11-26 `RegisterWALOnly(domain, originalApply, stage)` 显式注册无第二 native DB、全部状态可由完整 committed WAL 或同 cut snapshot 重建的 RAM 域；它是下文普通 `ApplyFunc` native 同事务要求的独立例外，不允许 namespace/placement/Auth 借此跳过 native 持久边界。原 Apply 与 stage 在同一次 pre-start 注册中关联，ReplayDomain、旧前缀、duplicate、pending 和 abort 仍走原 Apply 路径，事件/journal bucket/快照格式不变。实现与验证范围见 [WAL-only atomic apply](../../../docs/writerlease-wal-atomic-apply-20261126.md)。

原 `ApplyFunc` 必须对外层已验证为同一 journal entry 的已应用序号幂等：HashiCorp 启动 reconcile 可先重建域 RAM/推进 Authority Applied，而旧 FSM 水位后的相同 command 随后仍会重放。WAL-only 域用 RAM applied marker 判断该受信重试，fresh manager 必须完整按序重建；新 Stage 仍严格校验 epoch/fence，不得用幂等重试放宽新事件或不同 payload/hash 的外层拒绝。Authority 的 native、旧前缀及 duplicate 调用路径不因本说明改变。

`StageApplyFunc` 在 serialized Raft apply 下返回有界未发布 delta 与 `StagedApply{Publish,Discard}`，成功必须两者非 nil；可借域锁跨 Authority bbolt Tx，但不能提前改可见 RAM、做 native I/O 或回调 Authority。只有 fresh commit、`Last==Committed==Applied`、非 Pending 且完整 sequence/Previous/hash/limit 校验成功时，weighted/HashiCorp 共用单笔默认同步事务写 entry+Committed+Applied/DomainApplied，HashiCorp FSM hook 水位也在该事务；成功后不可失败的 Publish 先更新域 RAM/归还锁，再发布 Authority RAMstatus。Publish 不检查取消、不做 I/O/返回错误/panic；Tx 内或提交后取消不跳过完成。失败 exact-once Discard；Stage 返回错误或畸形所有权时如有 Discard 也须调用，随后仍持久原 committed/Pending 决定并返回错误，由现有 Raft failclosed/Hashi poison 处理。错误且无 Discard 时 Stage 不得保留资源。`walOnlyCommitBefore`/`walOnlyCommitAfter` 是包内提交前/后测试断点，生产 nil，不得递归 Authority；Close 仍先 join consensus Apply 后关 journal。

2026-11-26 HashiCorp decorate 不再把正常 committed/native Apply 的 Pending 水位差额外转换为 Ready=false/Active=false，避免 Meta runtime 将正常提交误作退役。底层 engine Ready、role/term/activeTerm、suspend/poison、完整 prefix 激活与 proposal/read barrier 均保留；不提前 ACK。见 [回归与边界](../../../docs/hashicorp-native-apply-readiness-20261126.md)。

2026-11-26 HashiCorp target inventory 发布重试按完整 state 内容匹配，CreatedAt 仅作 observation，不以跨秒时间差拒绝同状态；保留首次 canonical 文件，Execute 返回已发布记录。changed member/identity 仍拒绝。见 [跨秒幂等修复](../../../docs/authority-hashicorp-inventory-idempotence-20261126.md)。

2026-11-26 weighted raw command分类后复用同一输入首次严格JSON检查得到的fields，只省重复Token遍历；standalone legacy与versioned内层仍自行inspect，未知/大小写/所有层重复/trailing/limit/hash校验保留，Payload独立拥有。见 [实现与测量](../../../docs/authority-command-inspection-20261126.md)。无格式/接口/确认边界变化。

2026-11-26 serialized weighted/HashiCorp apply now calls private validated journal-store variants after the decoded command hash has been checked, avoiding one duplicate full-payload `json.Marshal`. The ordinary `storeEntry`, `storeCommittedEntryWithStatus`, and `applyRaftEntryTx` wrappers retain their hash checks for untrusted/direct callers; command bytes, hash input, replay, commit/abort and quorum/native confirmation boundaries are unchanged. Malformed-input and commit/abort wire-byte regressions plus a local bbolt benchmark are in [Authority entry-hash hot path](../../../docs/authority-entry-hash-hotpath-20261126.md).

2026-11-26 `RollbackHashiCorpTargetStateMigration` now passes the published inventory into partial-quarantine retries and compares every existing quarantine member record, rejecting post-move digest changes. Public `QuarantineHashiCorpTargetState` keeps its inventory-free identity check; per-member publication remains non-atomic and this adds no WAL conversion, cross-host or power-loss evidence. See [quarantine inventory binding](../../../docs/authority-hashicorp-quarantine-inventory-binding-20261126.md).

2026-11-26 exported `HashiCorpTargetStateInventorySHA256` and `PublishHashiCorpTargetStateInventory` support rollout rollback proof binding: the digest covers target identity and ordered member records while excluding `CreatedAt`, and publication is canonical no-replace. They preserve the pre-start inventory and do not import WAL/native state or add cross-host/power guarantees.
2026-11-26 opt-in `TestHashiCorpTargetStateMaterializeRestartFailoverRollback` now runs the real three-member mTLS Authority helper from isolated disk2/disk4 paths: it materializes canonical target state, restarts it, kills the leader, verifies a higher-term replacement, and quarantines the stopped target using a post-run inventory. This is same-host lifecycle evidence only; it does not prove cross-host, power-loss, native/WAL conversion, or production default-engine cutover. Target `incarnation` is an Authority generation shared by static voters; NodeID/address/PeerNodeID provide member uniqueness. See [target-state lifecycle rehearsal](../../../docs/authority-hashicorp-target-rehearsal-20261126.md).
2026-11-26 `copyHashiCorpStateTree` now opens each source regular file through the bounded stable-FD helper before streaming into staging, rechecking source size and aggregate limits after copy. Snapshot/WAL bytes and per-directory staging semantics are unchanged; this only closes a local source-path replacement window and does not provide cross-directory, cross-host, or power-loss migration proof. See [materializer stable-FD copy](../../../docs/authority-hashicorp-materializer-fd-binding-20261126.md).
2026-11-26 current `48992ca` Authority HashiCorp netns/veth gate：三真实多进程节点在
单 follower 隔离、双 follower 丢多数派、旧 leader 隔离和恢复追赶下通过；1.456s，
disk4/CGO=0，结果只限同宿主 Linux，不是跨物理机、掉电或生产迁移资格。

2026-11-26 weighted proposal proof：`weightedTransact` 使用 `utils/raft.ProposeInTermProof` 在 proposal gate 内取得 index/term/applied/leader/ready completion proof，移除 proposal 后第二次完整 Raft `Status()`；term/leader/ready 不一致仍返回 `ErrIndeterminate`，quorum、native Apply、Sync、RF3 与确认边界不变。普通/race 回归通过，暂无端到端吞吐资格。

2026-11-25 HashiCorp target-state transfer：新增显式 `ExecuteHashiCorpTargetStateMigration`，加载 canonical
target manifest/source inventory，逐成员复核并调用既有 materializer，最后以 NOREPLACE atomic inventory 发布；
`RollbackHashiCorpTargetStateMigration` 按 inventory 校验仍在场成员后调用 quarantine，保留证据、可重试。
这不是 `ExecuteAuthorityMigration` 的跨目录事务，不生成/转换 WAL、不启动 Raft、不复制 native、不证明跨机、
掉电或生产迁移资格。详见 [state transfer](../../../docs/authority-hashicorp-state-transfer-20261125.md)。

2026-11-25 HashiCorp target inventory loader：`LoadHashiCorpTargetStateInventory` 只接受 bounded regular
canonical JSON，拒绝 symlink、duplicate/unknown key、trailing data，并按 target manifest 重新校验 migration
ID、digest、成员摘要。它只是 rollout 的只读证据，不复制、转换、修复或启动 WAL；`Inspect`/`Validate` 仍需在
每成员目录上复核实际文件，不能外推跨机、掉电或生产迁移资格。见
[rollout target preflight](../../../docs/authority-rollout-target-preflight-20261125.md)。

2026-11-25 HashiCorp post-apply 热路径：`RaftApplyResult.HeadHash` 由 serialized FSM apply 从已校验 command/watermark
返回，`hashicorpTransact` 校验 sequence/index/term/head 后不再重复 `Status()` 和 `authority.db` read transaction。
该步只去除本地重复读取，quorum `VerifyLeader`、term-bound proposal、native Apply、FSM watermark 与确认边界不变；
回归和限制见 [post-apply hot path](../../../docs/authority-hashicorp-postapply-hotpath-20261125.md)。

2026-11-25 authenticated migration admin：`admin_migration.go` 提供 admin-only strict JSON 的 `authority.migration.fence|clear|status`；with-quiesce 变体把调用方的 Files barrier/evidence 与 Authority pre-fence stable cut、DomainApplied 绑定，post-fence Status 只作诊断。它不导入 files，也不替 Auth 证明 native 状态。见 [Meta migration proof](../../../docs/meta-migration-admin-20261125.md)。

2026-12-02 `TransactBatchWithPostCommitProof` may mint one runtime/generation-bound proof only after a successful range is completely applied and the exact tail application/Raft cut is stable. Proofs carry the batch range cut and can be checked by `TryViewAfterCommit` without an implicit fresh read; false means callers must use the full path. `ViewAfterCommit`, scalar proofs, HashiCorp/paired, native Sync and all wire/on-disk formats remain unchanged. No production consumer or endpoint throughput claim exists yet. See [record](../../../docs/authority-batch-postcommit-proof-20261202.md).

# authority：Meta/Auth共用应用WAL与准入门禁

2026-11-25 durable migration fence：新增版本化 `authority-migration-fence-v1` bucket 和
`InstallMigrationFence`/`ClearMigrationFence`。fence 绑定 migration IDs、目标 engine 和稳定 source cut；安装
先执行当前 term 的 quorum read barrier，再
与 inactive state 同一 bbolt transaction 持久化，weighted/HashiCorp activation 在每个 term 的 callback 前后
检查 fence，重启不会自动重新开放 `Check`、`ViewBarrier` 或写入。quorum read barrier 后还会复核已注册
native watermark；只有 exact migration ID 加同样 barrier 才能 clear；无 TTL/进程重启旁路。它是 target-side
Authority primitive，尚未接 authenticated
Meta/Auth quiesce、native domain proof 或跨节点 rollout。见 [durable migration fence](../../../docs/authority-migration-fence-20261125.md)。

2026-11-25 HashiCorp 非空迁移的 fresh bootstrap 只允许单成员静态组；executor 只复制
`authority.db`，没有目标 Raft WAL、逐成员 identity 或跨节点 bootstrap 材料。目标配置含两个或更多
成员且 `<authority>/hashicorp/` 尚不存在时，`StartHashiCorpRaft` fail closed，必须先准备并校验
目标各节点的 durable HashiCorp state；已有 state 仍逐文件和静态成员摘要校验。该 guard 防止非空
应用 cut 被错误接到全新多成员共识历史。见 [HashiCorp migration bootstrap](../../../docs/authority-hashicorp-migration-bootstrap-20261125.md)。

2026-11-25 `MaterializeHashiCorpTargetState` 只把已经通过逐成员 inventory 的 HashiCorp state
复制到新目录：每个成员独立 staging、文件/目录 fsync、逐目录 rename，复制前后重新校验源摘要。
它不生成或转换 WAL、不启动节点，也不提供跨目录事务；部分发布由
`QuarantineHashiCorpTargetState` 按成员校验后移入隔离目录。成员目录名使用 NodeID 的 SHA-256
后缀，目标 manifest、identity、bootstrap marker 和 raft.db 仍由既有校验门禁约束。见
[HashiCorp state materialization](../../../docs/authority-hashicorp-state-materialization-20261125.md)。

2026-11-25 weighted 写成功路径移除一次重复的完整 `Authority.Status()` 快照：`ProposeInTerm`
已经等待该 command 的本机 Apply，随后直接核对 engine leader/ready/error、原 term 和
`activeTerm`。这只减少 map clone/状态锁读取，不改变 quorum、native Apply、RF3 或 Sync 确认边界；
暂无端到端吞吐资格。见 [weighted post-proposal hot path](../../../docs/authority-weighted-postproposal-hotpath-20261125.md)。

2026-11-25 weighted/HashiCorp 写准入改用 `transactStatus` 标量快照，再由当前 engine decorate
补齐 live role/term/ready/active；不再在 proposal 前复制 `DomainApplied`。Apply、view、snapshot 和
诊断仍返回完整 map，quorum/native Apply/RF3/Sync/fence 边界不变。见 [write-admission hot path](../../../docs/authority-write-admission-hotpath-20261125.md)。

2026-11-25 `weightedView` 与 `hashicorpView` 的 barrier 前准入检查改用
`transactStatus` 加 live engine decorate，避免仅为 `Active` 判断复制 `DomainApplied`；read barrier、fence、
`raftApplyMu` 和传给回调的完整 `Status` 保持不变。见 [view admission hot path](../../../docs/authority-view-admission-hotpath-20261125.md)。

2026-11-25 新增版本化 `HashiCorpTargetManifest`：它以 migration ID 绑定 cluster/group/generation/epoch，
按 NodeID 排序记录每个目标成员的地址、PeerNodeID、incarnation、epoch 和 leaf 证书 SHA-256，并以 target digest
覆盖全部字段。严格 canonical JSON 发布/读取位于 `hashicorp-target.json`；该文件不含 Raft WAL、bootstrap
marker 或应用历史，因此多成员非空目标仍由 `StartHashiCorpRaft` fail closed，不能把 manifest 冒充三节点迁移状态。
见 [HashiCorp target manifest](../../../docs/authority-hashicorp-target-manifest-20261125.md)。

2026-11-25 HashiCorp fresh-bootstrap 例外若发现 `hashicorp-target.json`，会在启动前加载并绑定同一
Authority migration manifest；缺失文件仍保持旧 singleton-only 开发路径，非法或错绑文件 fail closed，不能授权
多成员无 WAL/bootstrap 状态启动。

2026-11-25 新增 `InspectHashiCorpTargetState`/`ValidateHashiCorpTargetState`：只读检查每个目标成员的
HashiCorp identity、completed bootstrap marker、非空 `raft.db`、snapshots 目录和有界 SHA-256 inventory，
并绑定静态 voter digest。它不创建/导入/修复 WAL、不启动 Raft，也不授权 2+ 成员 fresh bootstrap；见
[HashiCorp state inventory](../../../docs/authority-hashicorp-state-inventory-20261125.md)。

2026-11-25 HashiCorp migration bootstrap：`ExecuteAuthorityMigration` 产出的非空稳定
`authority.db` 没有可复制的目标 Raft WAL；`StartHashiCorpRaft` 仅在目标 marker、canonical
manifest、migration stamp 和 `Last==Committed==Applied` 完整匹配且 `<authority>/hashicorp/` 尚不存在时
创建一次新的静态组。目录一旦存在，缺失 identity/store 或 bootstrap 半成品继续拒绝；native watermark
仍先重建/校验，post-cut sequence 从 source applied 后继续。见
[HashiCorp migration bootstrap](../../../docs/authority-hashicorp-migration-bootstrap-20261125.md)。

2026-11-25 migration cut head hash 修复：manifest v1 接受运行时 `Entry.Hash` 的 32 位小写
xxh3-128 表示，同时保留 64 位小写形状兼容；source digest/migration id 仍绑定完整 head hash，空 cut
和非法长度继续拒绝。见 [migration head hash](../../../docs/authority-migration-head-hash-20261125.md)。

2026-11-25 apply snapshot reuse：weighted/HashiCorp 的 serialized apply 将持久水位快照从
`storeCommittedEntryWithStatus` 传给 `applyEntryTxWithStatus`，duplicate replay 也复用；修改
`DomainApplied` 前重新 clone，避免已发布 state map 与 `Status()` 竞争。普通/race 已通过，未改变
bbolt/Raft/native/RF3 确认边界；见 [apply snapshot reuse](../../../docs/authority-apply-status-snapshot-reuse-20261125.md)。

2026-11-25 FSM apply 水位快路径：`journalStatus()` 只复制持久 Authority state，不读取动态 Raft
role/term/ready/active；`storeCommittedEntry`、`applyEntryTx`、weighted/HashiCorp apply replay
使用该快路径，准入、选主、快照和诊断仍保留完整 `Status()`；fresh disk4 A/B 只确认无回归，未形成
端到端收益。不改变 bbolt/Raft/native/RF3 确认边界；
见 [journal status hot path](../../../docs/authority-journal-status-hotpath-20261125.md) 和
[journal A/B](../../../docs/authority-journal-status-hotpath-ab-20261125.md)。

2026-11-25 `weightedTransact` 删除了进入 serialized gate 后多余的第一次
`Status().Active` 读取；后续完整 `Status` 仍校验 role/ready/active/pending，proposal、Apply、native
同步和确认边界不变。HashiCorp 的 post-proposal journal/hash 完整性读取保留，不能为了吞吐跳过。
该步的 fresh disk4 smoke A/B 只确认无回归，未形成可辨识端到端收益；见
[weighted status hot path](../../../docs/authority-weighted-status-hotpath-20261125.md)。

2026-11-25 更新（HashiCorp native 重启重建）：`StartHashiCorpRaft` 在打开上游 Raft 前按
committed journal 顺序重建各 native domain 缺失的 applied 前缀；持久 namespace/placement
watermark 可跳过，fresh writerlease 状态会重放旧 fence。`Committed>Applied` 的 tail 仍经
`applyEntryTx` 同时推进 Authority 状态，最后重新核对 domain watermark；正常同状态重启在 head 与各
watermark 对齐时走单次 head 校验快路径，避免逐条 bbolt 读取；该路径不改卷格式、Raft WAL 或确认边界。无 snapshot 同状态重启和 pending tail 回归见
[HashiCorp native restart](../../../docs/authority-hashicorp-native-restart-20261125.md)。

2026-11-24 更新（提交应用事务）：weighted `applyWeighted` 与 HashiCorp `applyRaftEntryTx` 在 Raft command 已由 quorum 持久提交后，用 `storeCommittedEntry` 一次 bbolt transaction 同时写入 journal entry、decision 和 `Last/Committed/Pending`；native Apply 成功后才由第二次 transaction 推进 Applied/domain watermark（FSM 另含 raft watermark）。Apply 失败保留 `Committed>Applied`/`Pending=true`，重放按相同 hash/decision 重试，旧的 pending journal 仍由兼容分支处理。该优化只减少一次本机 writable transaction/fsync，不改变 Raft WAL、quorum、native Apply 或 RF3 确认边界；事务 ID 与失败重开重放回归见 [Authority committed apply transaction](../../../docs/authority-apply-transaction-20261124.md)。

2026-11-24 更新（迁移清单）：Authority 目录改变共识引擎前必须有 canonical
`authority-migration.json`，记录源 engine/version、稳定 cut（cluster/node/incarnation/epoch/
last/committed/applied/head_hash）、cut digest、目的 engine/version、确定性 migration id 与
sequence。清单用 temp→file fsync→hard-link NOREPLACE→目录 fsync 发布，重复计划同一逻辑迁移
幂等、任何 cut/目的差异都是 `ErrMigrationFork`。门禁只在“清单 source == marker、destination ==
请求引擎、数据库 `Status.Consensus` 已指向目的引擎、cut 完全一致、数据库带
`authority-migration-v1/applied` stamp”时原子替换 marker；否则按 required/pending/mismatch
fail closed。`hashicorp-raft/v1` 已与真实 `StartHashiCorpRaft`、adapter 存储布局和
快照恢复同一提交开放；marker 仍只由 `Open` 的同一门禁发布，缺少 `HashicorpConfig`
时不能重新打开。`ExecuteAuthorityMigration` 只创建独立 destination、写入 applied
stamp 并保留 source；`RollbackAuthorityMigration` 把已准备 destination 原子移入
quarantine，二者都不自动复制 native domain 或 weighted `raft/`。Plan/Execute、目标校验和
engine gate 还要求 `Pending=false` 且 `Last==Committed==Applied`，不会把 committed tail
当作稳定 cut。生产默认切换、第二次
迁移与跨主机目录仍不在本步。见[迁移清单](../../../docs/authority-migration-manifest-20261124.md)。

迁移清单的 cut 绑定是闭合的：`Last==0` 时 `head_hash` 必须为空，`Last>0` 时必须为
64 位小写十六进制值；缺失或多余 hash 都在 digest/migration-id 校验前 fail closed，不能只凭水位宣称 journal 前缀已绑定。

公开的 `LoadAuthorityMigrationManifest` 只读加载并复用 canonical decoder；缺少清单返回
`ErrMigrationRequired`，不会给 native-domain bundle 一个可误用的空 cut。`cmd/cluster`
的 `PlanNativeMigrationFromAuthority` 以此绑定 source cut、SourceDigest 和 destination engine，
但仍不自动执行停机、旧 writer fence 或 Meta/Auth 切换。

外部 operator/API 使用 `PlanAuthorityMigrationTo(directory, EngineID, now)` 规划 Authority
迁移；它固定选择当前引擎版本并复用同一 stable-cut、engine marker 和 canonical manifest 门禁，
不暴露内部 `consensusEngine` 类型，也不执行切换。

`ValidatePreparedAuthorityMigration(source, destination, engine)` 是切换前只读门禁：重新锁定并检查
source 的 marker、数据库 stable cut 和 canonical manifest，再检查 destination 的 applied stamp、cut、状态和
文件完整性。它不会替换 engine marker、启动共识或证明旧 writer 已被 fence；跨目录原子切换仍由 operator 编排。

`TestExecuteAuthorityMigrationDoesNotCopySiblingNativeDomains` 固定这一边界：executor
只能复制 Authority bbolt，source 目录旁由 operator 管理的 namespace/placement/writerlease
文件必须保持原样且不会出现在 destination；native participant 的停机复制和恢复校验仍由
部署编排负责。

Linux `TestAuthorityHashiCorpNetNSMajorityIsolation` 只有在显式设置
`COMPACTFS_AUTHORITY_NETNS=1` 且以 root 运行时启用；它创建本次测试独有的 bridge/veth
和三个 named netns，通过关闭自有 veth 验证 follower 隔离、无多数派拒写及旧 leader 追赶，
不改宿主 firewall/routes。独立 guardian 绑定测试进程 PID/starttime，异常终止时清理 netns
和 bridge；默认测试跳过，结果仍只代表同机 Linux 网络命名空间，不代表跨物理机或掉电。

继承[集群层约定](../AGENTS.md)、[存储层约定](../../AGENTS.md)和[根约定](../../../AGENTS.md)。

2026-11-24 更新（FSM 适配）：`Authority.RaftFSMHooks()` 把既有确定性应用日志接到
`utils/hashicorpraft` 的 Apply/Capture/Restore，不复制状态机、不替换生产 weighted Raft。
命令解码复用 canonical envelope；应用 seq/Previous 链仍是缺口检测，raft index 跳号
（engine noop/config）合法。`authority.db` 新增加法 bucket `authority-raft-fsm-v1`
保存 `{index, term, kind, payload_sha256, sequence, head_hash}` 水位，与 applied-prefix
在同一 bbolt 事务推进；同 index 同 term/kind/payload 幂等，同 index 换内容
`ErrRaftFSMReplay`，更旧 index 必须能在 journal 找到同 hash 才按重复处理。Capture 复用
`captureAppliedImage` 输出 `CPFSAIM1`，raft index/term 由 adapter envelope 绑定；Restore
要求 `meta.AppliedIndex >= 水位`，先恢复 native participant 再单事务替换 cut 与水位，失败
不改 Authority 数据库但 adapter 会 poison。Restore 持 apply 锁，participant 不得回调
Authority。见[FSM 适配](../../../docs/authority-fsm-20261124.md)。

2026-11-24 更新（HashiCorp 运行时）：`StartHashiCorpRaft(ctx, activate)` 在既有
`Open` marker 门禁之后打开 `<authority>/hashicorp/`，把 `RaftFSMHooks()` 接到
`utils/hashicorpraft`，要求静态成员、group/generation 与 mutual-TLS
`SecureTransport`；没有第二套状态机。`Transact` 用一次 `VerifyLeader` quorum
heartbeat 核对 term，再用 `ProposeInTerm` 提交 canonical Entry；Authority gate 与已
激活的完整 applied prefix 保证不需额外本地 `ReadBarrier`。`Check`/`ViewBarrier` 执行
新的 quorum-committed `ReadBarrier` 后再核对同一 term；2026-11-28 移除紧邻它之前的重复 `VerifyLeader`，见[读准入边界](../../../docs/hashicorp-read-admission-20261128.md)。follower、term 改变、leadership lost 与入队/apply 超时分别映射为
`ErrNotLeader`/`ErrIndeterminate`，FSM/Restore 失败 poison 本进程并停止写。
leader term 的 activation callback 只在新 quorum barrier 和完整 applied prefix
校验后执行。运行中 InstallSnapshot 拒绝旧索引、application cut 回退和同 application
index 的 head 分叉；启动时允许 HashiCorp 已恢复的旧 snapshot 作为 durable journal
的精确前缀，仅限 `Start` 内，然后再重放 committed tail。测试在 Linux 启动三个真实
mTLS loopback 子进程，执行 namespace/inode/writer-lease 命令、snapshot+tail、
leader `SIGKILL`、新 leader 提交、旧 leader 重启追赶、重复 snapshot/restart、
stale term 与 raw-Propose 负控以及 malformed command poison。生产 Meta/Auth 默认
仍为 weighted，CLI/TOML、跨物理机 rollout 和物理掉电证据未完成；迁移 executor 只覆盖
独立 Authority destination 的 staging/rollback，不覆盖 native domain。
见[HashiCorp 运行时](../../../docs/authority-hashicorp-engine-20261124.md)。

2026-11-24 更新：Authority 根目录已经由 canonical `authority-engine.json` 绑定到显式 `weighted-raft/v1` 或 `paired-authority/v1`。`Open`、`InstallSnapshotBase`、`RestoreRecord`、`ReplicaRestoreExactGeneration` 在创建/替换 `authority.db` 前统一执行目录锁与 engine 门禁；无 marker 的真实旧 bbolt 只能按其 persisted `Status.Consensus` 回填，未知/分叉/跨 engine 均 fail closed。marker 使用单 JSON、严格未知/重复字段与 canonical-byte 检查、0600 temp/file fsync/hard-link NOREPLACE/目录 fsync；符号链接或非普通 marker/database 拒绝。`RestoreOptions.Engine`/`EngineVersion` 可显式断言源 engine，不能借恢复改 engine；weighted genesis 同样拒绝 paired 源。生产 Meta/Auth weighted 与旧 Auth HA paired 组装均写显式字段，零值 Config 仅保留旧 Go 调用兼容。HashiCorp `EnsureIdentity` 在目录锁下反向拒绝 Authority marker/database。

验证：`CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/authority ./cmd/cluster ./cmd/auth ./cmd/server ./fs/cluster/backup`；Linux marker crash/双引擎子进程竞争与旧卷回填见[记录](../../../docs/authority-engine-ownership-20261124.md)，相关并发追加 race。该门禁不提供物理掉电、旧 binary 反向拒绝、认证 transport、Authority FSM 或 migration manifest。

2026-11-22 更新：pending `CPFSAUS1` cut 的 fresh namespace/placement 安装、最终打开、participant/writerlease 注册和最后 Start Raft 已接入生产。运行中远端 InstallSnapshot 现在只在本地 `InspectLocalSnapshot` 失败、独立 `InspectSnapshotForConfig` 完整验证同一 payload、且本地 journal 是安全可替换前缀时设置进程内 `SnapshotRestartState` 并返回 `ErrSnapshotRestartRequired`；坏 payload、身份不匹配、ahead/分叉和 participant 失败保持普通 fail closed。该标记不授权 hot swap，只供 `cmd/server` 关闭 Meta 全部资源后受控重开。`CompactRaftWAL` 现经默认关闭的 admin RPC/CLI 显式可达，但不会由启动、恢复、snapshot 创建或本次重启自动触发；它不替代启动重放。

- namespace 和 placement 使用同一个 Authority 的严格有序提交 gate 与 WAL；不能各自复制后冒充一致前缀。
- PREPARE 仅持久化，不对客户端暴露。持久 COMMIT 决定不能因超时、取消或 ACK 丢失而回滚；不确定期间关闭客户端读写，恢复对齐后才能重新激活。
- PREPARE/COMMIT 的响应必须证明相同 head hash 和已持久/应用水位；RPC 成功本身不构成证明。复制调用有内部 timeout。全局序号跨 domain 和 abort 递增，各域 marker 允许跳号，全局连续性由 Authority 验证。
- 元数据状态机由 fs/replica.Engine 注册，具体 edits/marker 原语仍属 fs/meta；Authority 不拥有业务 native DB。
- ApplyFunc 必须把 seq marker 和确定 payload 的修改在目标数据库同一事务中持久化；不得重跑依赖当前状态的原始业务 callback。调用者拥有目标数据库，Authority 拥有自身 bbolt 日志与复制状态。
- 底层 paired 协议的 follower 只提供复制 RPC；其 Promote/FailoverController 必须实际 fencing、持久审核、提高 epoch/incarnation 并确认 Data 门禁，不得因网络失败直接授权领导。当前默认部署使用下述固定成员加权 Raft，不启动这套 paired 提升流程。
- ViewBarrier/Quiesce 覆盖三个镜像的一致捕获；Export 在持有屏障时使用，不重复加 gate。离线恢复拒覆盖，使用新 incarnation 和更高 epoch，默认不可服务。

- 独立 Auth 使用自己的 auth 域和固定物理成员身份；Auth 选举 term 与 Meta/Data 的 STS 代数不同，不能因 Auth 独立切换擅自更改业务票据代数。普通 Lookup/Issue/管理请求受新 quorum gate 约束；只有已认证复制身份可在 follower 准入 authority RPC。

- 单namespace离线恢复必须保留当前完整WAL与所有domain marker。RestoreRecord的AppendRecords显式预留新代数、未发布的副本；AppendRestoreRecords只追加确定mutation，持久化全batch摘要以同计划续作。batch封存前禁止Recover/镜像验证，成功后仍须fresh standby完整重放和门禁激活；普通inactive leader不能借此绕过同步提交。

验证：`CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/authority ./fs/meta`；取消、分区、崩溃、重复及坏序号追加相关 race。运行中 snapshot 恢复另由 `TestRuntimeInstallSnapshotRequiresRestartAndPreservesPublishedCut` 使用真实 bbolt/weighted Raft 和实际 `Handle` 安装，并由 `TestRuntimeInstallSnapshotRestartClassificationFailClosed` 覆盖坏 payload、身份不符、journal 分叉和 participant 失败。

- ReplicaRestoreExactGeneration仅把完整、稳定、inactive的leader检查点克隆为同generation、身份互换的fresh follower；保留全部WAL/hash/domain水位，清Ready/Active，不推进代数或授权领导。调用方必须fence旧身份并配对相同检查点的native DB；缺少Auth灾备seed时不能靠旧JSON+新WAL重建。整套材料的原子发布由组装方负责。

## 固定成员加权 Raft

- Weighted Authority在native域注册后Start；新quorum屏障与激活hook完成才开放客户端。写事务由 `ProposeInTerm` 自身完成新 weighted quorum append 与本机 Apply，Authority gate 串行化已应用前缀，不再在每次写入前重复 `ReadBarrier`；`View`/`Check` 仍保留读屏障。storeEntry/saveState均剥离动态Role/Term/Active/Activation再持久化。正常Commit/Apply水位差不能关闭runtime；不确定结果清activeTerm，重激活递增Activation使旧core/会话退休。View在Apply锁内重取Status，先前超时提案完成commit/apply后才运行下次Prepare。
- Prepare 的结果必须通过 ProposeInTerm 绑定准备时的 term，在 proposal gate 后、追加前原子核对，不能提交跨任期陈旧结果。Raft 启动后不允许再注册 domain/watermark。仅 authority/WAL 丢失而 native 保留时，恢复态可先追完整存活前缀；任何激活仍须在新 quorum 屏障后严格核对 native 水位，不能吞掉不一致。
- `CreateLocalSnapshot` 的锁顺序固定为 Authority gate -> Raft snapshot/apply -> participant native lock；不能在 Raft `CreateSnapshot` 内回取 gate，否则与正常 `gate -> applyMu` 路径死锁。每个已注册 domain 必须提供 capture/restore participant，缺一个就拒绝发布。
- `CompactRaftWAL(ctx)` 是 manual-only、默认由配置门禁关闭的 Authority 库门禁：`AdminRaftWALCompactionHandler` 在服务端未启用 `allow-raft-wal-compaction` 时先返回 `CodeNotFound`，启用后才检查 admin/body 并调用本方法。前置必须同时满足 weighted、Authority 未关闭、Raft 已 Start、当前 `Active` leader、一次新 `ReadBarrier` 成功、全部已注册 domain 都有本地 applied watermark 且等于 Authority 的逐域 applied，以及 Raft 进程内 verified snapshot proof 与实际文件/anchor/WAL 校验成功。watermark callback 不在 Authority gate、Raft applyMu 或 writer domain 锁内执行；applyMu 只用于取稳定 cut，并在回调返回后再次核对 status/Raft index/snapshot 未变化。随后把原 ctx 交给 `raft.Node.CompactWAL`，取消原样传播。compact 后重新核对同一 leader/term；变化时即使本地前缀已安全删除也返回错误，结果绝不充当新 term 的读证明。成功结果只描述 `<= active snapshot LastIncludedIndex` 的回收及保留尾部，不承诺 bbolt 文件缩小。新建 snapshot、InstallSnapshot 和 restore 后的 S+1 tail 重放必须完成并在本进程重新建立 proof 后才能再次调用；Runtime install/startup 顺序仍前置于 compaction，且这些路径都不会自动调用它。
- `AdminRaftWALCompactionHandler` 是 `authority.raft.compact-wal` 的 admin-only 控制面：服务端未启用时返回 `CodeNotFound` 且不调用 compact；启用后也只接受严格单个空 `{}`，不接收或传递调用方 index/generation/term/boundary，只调用 `CompactRaftWAL` 并返回 typed `RaftWALCompaction`。admin snapshot 创建、启动和恢复均不触发该 handler；重复调用由底层 marker 保持幂等。
- `AdminSnapshotHandler` 是 `authority.snapshot.create` 的 admin-only 控制面：只接受严格单个空 `{}`，不接收路径、generation 或 payload；仅调用 `CreateLocalSnapshot`，并把 nil/inactive/非 leader Authority 映射为 unavailable。结果只返回持久检查点描述和 payload SHA-256，不提供 payload、远端安装或 WAL 裁剪能力；创建 snapshot 不会调用 `CompactRaftWAL`。
- Authority payload 使用 `CPFSAUS1` 版本头，v2 绑定 cluster/node/incarnation/epoch、Raft generation/index/term/commit/applied、Authority 静态状态、journal head/domain watermarks、完整 length-framed Authority entries（含 abort）及按 domain 排序的长度/XXH3 镜像；v1 仍可读取，但不能携带 journal section，旧 binary 对新 v2 fail closed。新 v2 的 journal 依次校验连续序号、`Previous`/entry hash、决策连续性、head 和 domain watermarks；本机 inspect 还逐条比对保留 bbolt journal。restore 先核对当前保留 journal 的同一 applied 前缀和 domain watermarks，再调用各 participant；动态 Role/Ready/Active/Term/leader/activation/Ticket 状态不得从快照信任。
- 2026-11-24 快照核心已抽出内存 `AuthoritySnapshotImage` 与独立 `CPFSAIM1` v1 codec；它只含 source provenance、稳定 applied journal 和 opaque domain images，不含 consensus engine/term/index/role。weighted writer 经 `weightedSnapshotMetadata` 适配器把这些 neutral sections 注入冻结的 flat `CPFSAUS1` v2，不嵌入 `CPFSAIM1`；reader 在低层 v2 decode 即执行 frozen weighted domain-set/journal-watermark 严格校验，再按 production 入口分别核对 source/Raft 身份、retained journal 或 destination base。CPFSAUS1 历史要求 domain-applied map 与 journal commit watermarks 一一对应，standalone image 才允许额外的 `Applied=0` 注册域。两种 journal 都只接受 canonical raw Entry JSON，版本化 command envelope 不进入任何 snapshot frame。完整 SHA-256 helper 只做传输期望，不提供持久 manifest、跨调用分叉检测或发布权。capture 以单次 journal 扫描保留 `Entry` 并直接构造 framed stream，避免第二整份 journal stream；峰值仍包含完整 journal structs、domain payload 和最终 wire payload，不能称常量内存。golden 与真实 capture 字节等价见 [设计/验证](../../../docs/authority-snapshot-image-20261124.md)。
- `StartWeightedRaft` 在调用方未提供 callback 时自动设置本 Authority `RestoreLocalSnapshot`，并把零值 `MaxSnapshotBytes` 提到 Authority 上限；`PendingWeightedSnapshot`/`InspectLocalSnapshot` 允许在 native 打开前读取并校验同一 `CPFSAUS1` cut/domain 镜像（并返回 v2 journal），但仍须在注册全部 domain/participant 后只 Start 一次。`RestoreLocalSnapshot` 的正常路径仍要求保留 journal 覆盖同一 head；本地 inspect 失败后只有独立 v2 payload 校验和 `classifyLocalSnapshotReplacement` 的精确前缀关系成功才设置重启状态，任何其他差异原样 fail closed。生产 Meta 启动、跨 NodeID base 安装、fresh native 和 tail 已接线；`authority.raft` 按 opaque `raft.Request` 转发 `install_snapshot`，运行中命中该状态时由外层重启并重新执行这些门禁。该 API 不是活动 Store 替换，也不执行 WAL compaction。
- `InspectSnapshotForConfig`/`InstallSnapshotBase`/`OpenWithSnapshot` 是隐藏的 Authority bbolt 基线安装原语：只接受经独立来源验证的 v2 `CPFSAUS1`，校验 source/destination 身份、完整 journal/hash/watermark 与 Raft cut，目标必须是未打开的 inactive Authority。已有目标的 committed prefix 必须与新 journal 完全相同；ahead 或分叉 fail closed。替换时先为旧 inode 建唯一 hard-link backup 并同步目录，再原子 rename 已 fsync 的新 DB 并再次同步目录，因此 authority 路径不会出现被移走的窗口；exact-cut 重试只重做目录屏障、不制造 backup。它不安装 Raft DB/native domains，也不替代远端 `install_snapshot` 生产接线。

- [`utils/raft`](../../../utils/raft/AGENTS.md) 独占固定成员加权协议、hard-state/WAL、有界复制和安全空盘票权恢复；本包不读取其私有数据库。算法、权重、日志保留及生命周期约束在其指南维护。
- `raft.Initialize` 仅离线首次预建投票身份，组装方在网络准入前持久消费一次性 bootstrap 材料。runtime 不用 Bootstrap=true 重建丢盘票权；节点须由排除自身的存活 weighted quorum 认证并完整追齐。
- 核心只提交 opaque command。`DecodeCommand` 接受唯一、无尾随数据的版本化 `compactfs-authority-command` v1 envelope，同时严格兼容既有 raw Entry JSON；未知 format/version、重复/未知字段、混合 envelope 与 raw Entry、超限 payload 均 fail closed。`weightedTransact` 必须以 `encodeLegacyCommand` 保持加权 WAL 的命令字节完全不变；版本化 codec 不进入 `CPFSAUS1` journal frame。applyWeighted 随后仍校验应用 seq/hash/epoch/incarnation，再以同事务 native marker 幂等重放；Raft noop 不消耗应用 seq。业务 Apply 错误关闭服务准入。见[命令 codec](../../../docs/authority-command-codec-20261124.md)。
- 核心拥有 bbolt 和内部任务，Authority 借用业务 DB/transport。关闭先取消并等待核心，再关闭 native DB；Apply 不得递归提案/屏障/Close。
- 验证：`CGO_ENABLED=0 GOWORK=off go test ./utils/raft ./fs/cluster/authority ./cmd/...` 与相关 race；Authority 集成继续覆盖真实认证RPC、native全盘/部分丢失重建、Apply失败、准入及genesis恢复。
- 核心持有自己的错误，weighted_authority.go 在 Authority 边界转换成业务错误，不在本包保留旧核心类型别名或转发。
- weighted_genesis.go 的 InitializeWeightedRaftFromAuthority 验证并编码应用日志，通过 `raft.InitializeFromCommands` 有界导入 opaque commands，不访问核心私有日志或数据库。它仅离线创建新组：验证稳定完整的 authority 镜像，将commit/abort的全部应用seq/hash顺序转入term1初始WAL，分batch有界落盘，最后持久commit并NOREPLACE发布。commit的Decision在Raft命令中为空，abort保留Decision且不applynative。原voters必须已停止并隔离；这不是在线改权重。新组运行时按已认证committed日志重放较早epoch历史，同epoch仍要求incarnation相符，未来epoch拒绝；native marker保证完整重放幂等。
2026-11-26 新增只读 `ValidateQuarantinedAuthorityMigration`：对已 rename 到 quarantine 的 prepared destination 单独校验 canonical manifest、engine marker、stable source cut 与 migration stamp，不重读 source。它只证明 quarantine 中保留的是已发布迁移目标字节，不替代 rollout 身份绑定、跨目录原子性、跨物理机或掉电证据，详见 [rollout quarantine resume](../../../docs/migration-rollout-quarantine-resume-20261126.md)。

2026-12-03 新增只读 `ValidateAuthorityMigrationSource`，供 HashiCorp
first-start 在没有 prepared `authority.db` 的情况下重验 source manifest、engine
marker、stable status 和 migration cut；`ValidateHashiCorpAuthorityRootSet`
逐成员复核 manifest-only fresh roots，并拒绝 `authority.db`/engine marker。
这些 API 不创建共识状态、不转换 weighted WAL/native、不提供跨目录原子提交或
跨机/掉电证据。

2026-12-03 `RollbackHashiCorpAuthorityRootSetToQuarantines` 接受 source 路径和
显式 per-member destination/quarantine map，校验 source/跨成员 overlap、exactly-one
存在性及 manifest-only 身份，再逐目录 rename+fsync；已 quarantine 成员可安全重试，
不删除 root 内 seed/hold/sidecar。它仍不是跨目录事务或 weighted WAL/native 转换。

2026-11-26 HashiCorp target manifest/inventory and per-member state readers now
bind validation to stable file descriptors. Linux uses `O_NOFOLLOW`, bounded
reads/streaming hashes, and post-read size checks; snapshot-tree digest bytes
remain `relative-path\x00` plus raw file content. Non-Linux keeps the portable
`Lstat` fallback. This only closes local final-path replacement races; it does
not provide operator drain/fencing, cross-host, power-loss, or production
cutover evidence. See [stable-FD binding](../../../docs/authority-hashicorp-state-fd-binding-20261126.md).
2026-11-26 `TransactWithPostCommitProof` 保留原 `Transact`/`Result` 契约，仅 weighted 成功的 term-bound quorum 提案和本地 Apply 后可返回 opaque、共享 atomic 单次消费的 `PostCommitProof`。`ViewAfterCommit` 在同一高层操作中供紧随提交的原生 Sync 使用：持 Authority gate→raftApplyMu 核对同 Authority/runtime、完整身份与 term/activation、稳定应用 head/domain 水位以及精确 Raft last/commit/applied/snapshot cut；全匹配仅省去再次 read quorum，callback 仍执行真实原生工作并传播错误。nil/已用/外来/变化 cut 锁外回原 `ViewBarrier`，fence/不活跃/关闭/取消不绕过；任何尝试（含 nil callback/error/panic）消费一次，复制 wrapper 不能复制消费权。proof 不得跨请求、session、后台 cleanup 或变成 TTL/进程 leader lease；调用方在真实同一操作结束处 defer `Revoke`，共享原子撤销在取得 gate/apply 锁后重查，覆盖已取 proof 仍在等准入的窗口。仅保存 mint context 的 Done channel，不保留 context/CommitAdmission 闭包；Done 已关闭改走 fresh view，background 的 nil Done 不表示逻辑操作会自动过期。Revoke 不取消或等待已通过锁内验证的 callback；HashiCorp/paired 走原 Transact/ViewBarrier 且不签发 proof。新测试的真实两 voter 认证 TCP/WebSocket 只统计远端实际成功回显的非空 ReadID 空 Append，与同进程 RAM fixture、真实单 voter HashiCorp 及 paired Exchange 兼容检查分清范围，不构成产品多进程、跨机、掉电或吞吐资格。

2026-11-27 `HashicorpConfig.validate` 通过 `hashicorpraft.ValidateOptions` 在 `ensureConsensusEngineOwnership` 前拒绝 malformed bind/advertise 和不合法 upstream raft timer，避免 authority-engine marker 先落盘再在 Start 失败。该预检不改变默认 weighted engine 或 TLS/跨机资格。

2026-11-27 `TestHashiCorpTargetStateMaterializeRestartFailoverRollback` current HEAD rehearsal passed normal/race on disk4: materialized per-member state starts, elects, survives leader kill/replacement, inventories post-start election metadata, and quarantines on rollback. It still does not convert weighted WAL or prove cross-directory atomicity, external drain/fence, cross-host, or power-loss semantics.

2026-11-27 `InspectHashiCorpTargetState` 复用 member path normalization，拒绝父级 symlink、成员路径重叠和非 regular directory；inventory/Validate 的本地路径绑定与 Materialize 一致。该修复只强化本机 operator 输入，不提供跨机、掉电、WAL 转换或默认 engine 切换证据。
2026-11-28 `ExecuteAuthorityMigration` 在已存在 destination 的幂等验证路径先取得 destination engine flock，再校验 marker/manifest/stamp/status；source→destination 锁序保持，目标与源 overlap 仍在加锁前拒绝。该锁只串行本机 ownership check，不是全生命周期 writer fencing；离线 operator drain、跨机和掉电边界不变。见[目标锁](../../../docs/authority-migration-destination-lock-20261128.md)。
2026-11-28 `b9e5a74` 的 `TestHashiCorpTargetStateMaterializeRestartFailoverRollback` 在 disk4 normal/race 通过（1.181/2.239s）：三成员 mTLS target materialize、重启/替代选主、inventory 和 rollback quarantine 均通过；仍不生成 weighted→HashiCorp WAL/native conversion，也不覆盖外部 drain/fence、跨目录原子、跨机、掉电或默认 engine switch。见[当前 rehearsal](../../../docs/authority-hashicorp-target-rehearsal-current-b9e5a74.md)。
2026-11-28 HashiCorp target inventory load/publish/transfer preflight now rejects final or ancestor symlinks via the existing stable path guard before read, `MkdirAll`, temp write, or no-replace link; Linux regression confirms a redirected parent is untouched. This is local input hardening, not member-directory fencing or cross-host/power-loss evidence. See[inventory path guard](../../../docs/hashicorp-inventory-parent-path-guard-20261128.md).
2026-11-28 entry-hash benchmark fixture now sets `MaxEntryBytes=64<<20` explicitly, so its 64 MiB sub-benchmark is a valid upper-bound measurement rather than an `ErrSequence` caused by the 8 MiB production default. This changes tests only; production defaults, journal bytes and confirmation boundaries are unchanged.
2026-11-28 `b461404` HashiCorp Authority 三进程 veth/netns majority-isolation normal/race 重新通过（1.462s/2.355s）；资源清理为空，范围仍限同宿主 Linux，不是跨机、掉电或默认 engine 切换资格。见 [`docs/meta-auth-hashicorp-netns-current-b461404.md`](../../../docs/meta-auth-hashicorp-netns-current-b461404.md)。
2026-11-28 `48a04af` target-state lifecycle rehearsal normal/race 重新通过（0.995s/2.338s）：三成员 mTLS materialize、restart、leader failover、inventory 与 rollback quarantine 均验证；范围仅同宿主，不是 operator drain/fence、native/WAL、跨机、掉电或默认 engine 资格。见 [`docs/authority-hashicorp-target-rehearsal-current-48a04af.md`](../../../docs/authority-hashicorp-target-rehearsal-current-48a04af.md)。
2026-11-28 HashiCorp target manifest 现在在 `StartHashiCorpRaft` 前做只读 runtime preflight：绑定 cluster/group/generation/epoch、完整静态成员地址集合和本地 Advertise/PeerNodeID/incarnation/epoch（可用时校验 TLS pin），不匹配即 `ErrMigrationMismatch`。这只提前暴露配置与 manifest 不一致，不改变 shared PeerNodeID、WAL/native conversion、卷格式或生产切换资格。见 [`docs/hashicorp-target-runtime-preflight-20261128.md`](../../../docs/hashicorp-target-runtime-preflight-20261128.md)。
2026-11-28 HashiCorp `hashicorpView` 在 `VerifyLeader`/`ReadBarrier` 后把最终 `Node.Status` 放到既有 `raftApplyMu` 临界区，直接投影完整 Authority snapshot，去掉重复状态锁读和标量快照；callback 前 term/leader、dispatch backlog、native/Sync/quorum 边界保持。见 [`docs/hashicorp-view-status-lock-20261128.md`](../../../docs/hashicorp-view-status-lock-20261128.md)。
2026-11-28 Authority HashiCorp netns gate 在关闭旧 leader veth 后新增确定性 `Active=false` 与外部事务拒绝断言，再验证剩余多数派选主和恢复追赶；这是同宿主测试证据增强，不是跨机/掉电或 shared-block fencing。见 [`docs/hashicorp-authority-netns-old-leader-assertion-20261128.md`](../../../docs/hashicorp-authority-netns-old-leader-assertion-20261128.md)。
2026-11-28 Authority netns no-majority 负控现在先等待 leader 失去 `Active`，再要求事务返回拒绝；不再用一次瞬时 transport error 作为多数派丢失证据。生产代码和确认边界未改。
2026-11-28 HashiCorp `RaftStatus` 只读取一次 poison 状态并同时投影 `Ready/Error`，去掉诊断轮询的重复锁读并保持快照一致；不参与写读准入、quorum、Apply、Sync 或 RF3。见 [`docs/hashicorp-raft-status-poison-snapshot-20261128.md`](../../../docs/hashicorp-raft-status-poison-snapshot-20261128.md)。
2026-11-28 weighted PostCommit proof mint/consume now use one `snapshotState` plus one captured `raft.Status` via `decorateStatus`, instead of `Authority.Status()` followed by a duplicate engine status lock read. Complete cut/domain map, `raftApplyMu`, term/leader, fallback ViewBarrier and quorum/Apply/Sync boundaries remain unchanged. See [`docs/postcommit-proof-status-snapshot-20261128.md`](../../../docs/postcommit-proof-status-snapshot-20261128.md).
2026-11-28 `journalStatusApply` 为 serialized weighted/HashiCorp FSM apply 提供只读的浅状态快照，避免先复制 `DomainApplied`、随后 `applyEntryTxWithStatus`/WAL-only 再复制一次；所有实际发布前的 map clone、bbolt Update/Sync、quorum、native Apply 与 replay 边界保持。多域 benchmark 只作分配诊断，见 [`../../../docs/authority-apply-status-copy-20261128.md`](../../../docs/authority-apply-status-copy-20261128.md)。

## 2026-11-28 migration image cut preflight

`ValidateAuthoritySnapshotImageAtMigrationCut` is a read-only helper for a
future offline executor. It validates the existing v1 migration manifest and
neutral `CPFSAIM1` image, then binds cluster/source identity, epoch, stable
watermarks and journal head hash field by field. It does not change the
manifest format, persist an image digest, convert weighted WAL/native state,
fence a writer, or publish a destination; multi-member migration remains
fail-closed.
2026-11-28 `PublishAuthoritySnapshotImageArtifact` 持久化 canonical CPFSAIM1 与 version-1 sidecar；sidecar 绑定 migration ID/source digest/destination、image size/SHA，payload 与 sidecar 采用 stable bounded read、fsync temp、NOREPLACE link 和目录 fsync，重复同 bytes 幂等、cut/digest/path 漂移 fail closed。它只是 future fresh HashiCorp staging 的 source image evidence，不是 WAL/quorum/membership/fence 或多成员启动授权；`ExecuteAuthorityMigration` 与现有 multi-member gate 不变。见 [`docs/authority-snapshot-image-artifact-20261128.md`](../../../docs/authority-snapshot-image-artifact-20261128.md)。
2026-11-28 `ValidatePreparedAuthorityMigrationWithSnapshotImage` 在原 source/destination 只读重验后加载并校验 CPFSAIM1 artifact，只有 migration manifest、stable cut、destination stamp 和 sidecar/image digest 全部绑定时才返回 neutral payload。它不创建 WAL、复制 native、fence writer 或放宽 multi-member gate，供后续 engine-specific staging 使用。见 [`docs/authority-prepared-image-preflight-20261128.md`](../../../docs/authority-prepared-image-preflight-20261128.md)。
2026-11-28 `Authority.CaptureAuthoritySnapshotImage` 通过现有 `ViewBarrier` 读取稳定、已应用的完整前缀；weighted/HashiCorp 在 FSM apply boundary 内捕获 participants+journal，空/待处理/不稳定 cut 拒绝，返回 canonical CPFSAIM1。它不写盘、不带 term/index/quorum/membership/fence，迁移调用方仍需用 versioned artifact 绑定 manifest。见 [`docs/authority-snapshot-image-capture-20261128.md`](../../../docs/authority-snapshot-image-capture-20261128.md)。
2026-11-29 Linux `TestPrepareHashiCorpAuthoritySeedStartsThreeMembers` now exercises the CPFSAIM1 fresh seed in three real mTLS child processes: restore/readback, post-seed append, leader SIGKILL and higher-term failover append all pass normal/race. The test uses a synthetic durable source-fence fixture; this is same-host loopback evidence only; it does not authorize default HashiCorp production cutover or claim cross-host/power-loss qualification. See `docs/authority-hashicorp-seed-process-start-20261129.md`.
2026-11-29 `PrepareHashiCorpAuthoritySeed` 对 weighted source 强制要求 `SourceMembershipPath`，在任何 target staging 前加载 sidecar 并复读 durable fence/weighted hard-state ConfigHash；缺失或失配 fail closed，不改 MigrationFence/manifest 格式，也不把 sidecar 当 live quorum/operator fence 证明。
2026-11-29 HEAD `0bc996bf` 的 `hashicorp_netns_linux_test.go` 两项 Authority netns/veth 门禁 normal/race 均通过；测试需每项独立进程运行以避开 PID-derived veth 名冲突，资源清理后为空，结论限定同宿主网络。
2026-11-30 `HashiCorpAuthoritySeedSpec.ConversionReceiptPath` 接入离线 seed：在任何目标写入前校验 receipt 与 target、source fence、weighted membership、CPFSAIM1 artifact/image；目标仍以 initializing marker/seed inventory 发布，未接 Node.Start restore。见 [seed receipt](../../../docs/authority-hashicorp-seed-conversion-receipt-20261130.md)。
2026-11-30 `PublishHashiCorpConversionEvidence` 先验证 receipt/target 与 completed 全成员 inventory，再向 Authority 保留路径逐文件 no-replace 发布；不接受 seed initializing inventory，不启动 Raft/WAL。见 [promotion](../../../docs/hashicorp-conversion-evidence-promotion-20261130.md)。
2026-11-30 `TestPrepareHashiCorpAuthoritySeedStartsThreeMembers` 现在真实生成 bound conversion receipt，seed 后启动三成员 mTLS、逐 runtime 发布 evidence、冷重启复核 receipt gate；normal/race 通过，仅同宿主证据。见 [record](../../../docs/authority-hashicorp-receipt-process-20261130.md)。

2026-11-30 opt-in `TestHashiCorpTargetStateMaterializeRestartFailoverRollback` 在 disk4 隔离目录 normal 0.921s、race 2.439s 通过，覆盖 target state materialize/启动读回/leader SIGKILL failover/post-run inventory/rollback quarantine；证据限同宿主 helper，不扩展 WAL/native、operator fence、跨机或掉电。见 [rehearsal](../../../docs/authority-target-rehearsal-20261130.md)。

2026-11-30 `TransactBatch` 在 payload 编码前一次性 RLock 验证完整 planned domain range，编码循环不再逐条取锁；注册表不可变，Lease/Fencing、term/quorum、native Apply/Sync、RF3 和 indeterminate prefix 均不变。仅微优化，无端到端吞吐结论。见 [lock scope](../../../docs/authority-transact-batch-lock-scope-20261130.md)。

2026-11-30 current HEAD `dca71fd3` 的 Authority HashiCorp netns/veth MajorityIsolation 与 ReadAdmissionBeforeLeaseExpiry normal/race 重新通过（17.728s/15.862s）；覆盖多数派丢失、stale rejoin 和 quorum read barrier，范围仍限同宿主 Linux，不扩展到跨机、掉电、operator fence 或 WAL/native conversion。见 [`docs/authority-hashicorp-netns-current-dca71fd3-20261130.md`](../../../docs/authority-hashicorp-netns-current-dca71fd3-20261130.md)。

2026-11-30 新增 `RollbackHashiCorpAuthoritySeedState`/`QuarantineHashiCorpAuthoritySeedState`：只接受 initializing seed inventory，逐成员验证身份、marker 和 digest，rename 到 quarantine 可重试且不删除；completed target inventory、缺成员、目录漂移和 symlink fail closed。它不启动 Raft、不发布 receipt、不改变 serving gate。见 [`docs/authority-hashicorp-seed-quarantine-20261130.md`](../../../docs/authority-hashicorp-seed-quarantine-20261130.md)。
2026-12-01 `StartHashiCorpRaft` now re-inspects the local initializing member state before accepting a first-start restore sidecar: `engine-identity.json`, `raft.db`, `bootstrap-state.json`, `snapshots` and the combined state digest must equal `SeedStateSHA256`. Completed bootstrap markers skip this historical seed check so legal post-cut journal/re-election remains compatible. This is local pre-Start tamper detection only; it does not implement native restore, weighted WAL conversion, operator fencing, cross-host or power-loss proof. See [seed readback](../../../docs/hashicorp-first-start-seed-state-readback-20261201.md).
2026-12-01 当前 HEAD `849b8c44` 的 `TestPrepareHashiCorpAuthoritySeedFirstStartActivationReadback` 在 disk4 真实三进程 TCP/mTLS normal 0.690s、CGO1 race 1.914s 通过，覆盖 seed/hold/release、完成 promotion、post-cut write、成员重开和 failover；范围仅同宿主。见 [`e2e record`](../../../docs/hashicorp-first-start-seed-readback-e2e-20261201.md)。
2026-12-01 Current-head netns/veth MajorityIsolation and ReadAdmissionBeforeLeaseExpiry reran normal/race at `fa8f3065` and both exited 0 (17.915s/17.601s) using disk4. The evidence remains same-host only; cross-host, power-loss, external operator fencing and weighted WAL/native conversion remain open. See [current-head record](../../../docs/authority-hashicorp-netns-current-fa8f3065.md).
2026-12-01 `InstallMigrationFence`/`ClearMigrationFence` now submit a strict versioned consensus control command for weighted and HashiCorp Raft. The command does not advance the application journal cut; every FSM writes the fence bucket, control marker and persisted state in one bbolt transaction, then retires its local activation. Same-fence retries reuse the marker instead of appending another log record. Before 2026-12-01 fenced snapshots failed closed because their payloads lacked fence metadata; the versioned CPFSAIM1 v2/CPFSAUS1 v3 path now carries the control marker. Weighted Install now has the all-voter capability gate; HashiCorp authenticated capability probing remains open. Old HashiCorp voters therefore require upgrade before this command is used; a rejected proposal is indeterminate and never falls back to local success. See `docs/authority-migration-fence-control-20261201.md`.
2026-12-01 Authority.Open now uses the same strict canonical migration-fence decoder as offline reads, rejecting duplicate keys and trailing bytes before loading a runtime fence. The regression is separate from the consensus control command and preserves the durable format.
2026-12-01 Install pre-retires the proposing weighted term or HashiCorp runtime before enqueueing the control command because activation callbacks do not take `Authority.gate`; definite pre-proposal failures release this temporary gate, while indeterminate proposals remain retired and require explicit retry. FSM apply still makes the suspension durable on every member.
2026-12-01 The opt-in `TestAuthorityHashiCorpNetNSMigrationFenceLeaderKill` now installs a replicated fence on three netns/veth Authority processes, kills the leader, checks replacement and surviving members reject fenced reads/writes, then clears through quorum and commits after reactivation. Its result remains same-host evidence until rebound to the post-commit HEAD.
2026-12-01 HashiCorp `InstallMigrationFence` now performs an authenticated all-static-voter capability barrier after its fresh quorum/native-watermark checks and before source-term retirement or control proposal. The reserved `CPFS-CAP1` probe is additive to the existing mTLS hello; old/missing/partitioned voters fail closed and pre-proposal failure preserves the source term for retry. This is same-host transport/Authority evidence only; product ELF rollout, weighted WAL/native conversion, cross-host, power-loss and operator drain/fence remain open. See [`docs/hashicorp-capability-barrier-20261201.md`](../../../docs/hashicorp-capability-barrier-20261201.md).

2026-12-04 `ExecuteHashiCorpTargetStateMigration` now rejects both cross-tree inventory overlaps (source inventory inside destination state and destination inventory inside source state) before loading or materializing. Existing no-replace inventory, per-member rename/quarantine and rollback semantics remain. See [inventory isolation](../../../docs/hashicorp-state-transfer-inventory-isolation-20261204.md).

2026-12-04 HEAD `1b728f7a` re-ran the three real Linux netns/veth Authority gates serially: MajorityIsolation, MigrationFenceLeaderKill and ReadAdmissionBeforeLeaseExpiry normal 20.547s/race 19.296s. Scope remains same-host only. See [current evidence](../../../docs/authority-hashicorp-netns-current-1b728f7a.md).
2026-12-04 Whole-transition collector now binds initial/final captures from the same leader to identical retained SeedHistory and SeedTree; cross-member local LogsSHA/FSM/snapshot differences remain allowed by contract. 见[记录](../../../docs/hashicorp-whole-leader-window-history-20261204.md)。

2026-12-04 当前 HEAD `5788e80a` 重新运行真实 HashiCorp Authority Linux netns/veth 多数派、fence leader-kill 与 read-admission-before-lease-expiry 门禁：三独立 namespace、私有 bridge/veth，normal 17.494s、race 19.459s；覆盖少数派拒写、替代选主、旧 leader 重连 stale mutation 拒绝、恢复追赶及 fence 继承/新 quorum clear。日志 SHA 与 disk4 隔离路径见 [记录](../../../docs/authority-hashicorp-netns-current-5788e80a.md)。证据仅同宿主 kernel 网络，不代表跨物理机、掉电、operator rollout 或正式性能。
2026-12-04 `PrepareHashiCorpAuthoritySeed` 可选消费 `SourceCapturePath`，在任何目标目录写入前绑定 exact source manifest/fence/native ID 与 CPFSAIM1 image；空值保持兼容。它是离线 fail-closed gate，不执行 WAL/native 转换、Node.Start、owner drain 或原子 fence→start。见 [记录](../../../docs/hashicorp-seed-source-capture-20261204.md)。
2026-12-04 离线 migration executor 的 source/destination 双目录 flock 统一按绝对路径排序；已有 destination 分支释放早期 source lock 后重取双锁并复核 source，避免反向调用 ABBA。Linux normal/race 回归通过；不构成跨目录事务或原子 fence→start。见 [记录](../../../docs/migration-executor-lock-order-20261204.md)。
2026-12-05 HashiCorp target quarantine now preflights all present member digests and quarantine paths before creating the root or renaming any member; a later tamper leaves every serving path untouched. Per-member rename remains non-atomic and this does not provide WAL/native conversion, cross-host or power-loss evidence. See [record](../../../docs/hashicorp-quarantine-preflight-20261205.md).
2026-12-05 `PrepareHashiCorpAuthoritySeed` 的全成员幂等重试现在重新调用 `ValidateFreshStaticSnapshot`，将当前 CPFSAIM1 artifact payload SHA 与每个 initializing member 的 target identity、bootstrap/configuration 和 snapshot envelope 绑定；image-A 后以 image-B 重试在任何写入前 `ErrMigrationMismatch`，成员目录与 seed inventory 原字节保持不变。格式/API不变；仍不转换 WAL/native、不 fence/start、不提供跨机或掉电证据。见 [`docs/hashicorp-seed-idempotent-image-binding-20261205.md`](../../../docs/hashicorp-seed-idempotent-image-binding-20261205.md)。

2026-12-05 新增 `HashiCorpPreStartExecutorSpec` 离线 pre-start plan/checkpoint API：复读 exact source fence 与 membership digest、三成员 root/initializing seed/sidecar/bundle、canonical no-replace plan 与 prepared checkpoint；rollback 先移 nested seed 再移 Authority root，并在任何 rename 前拒绝 authority.db/engine、completed bootstrap、activation/release/serving artifact。它只验证已有 root/seed 物料，不创建 root/seed、不转换 WAL/native、不 Node.Start、不 fence/serving；同机测试证据，跨机/掉电/started rollback/跨目录原子性仍 OPEN。见 [记录](../../../docs/hashicorp-prestart-package-executor-20261205.md)。
2026-12-05 HashiCorp pre-start executor plan v2 optionally binds `SourceCapturePath` and its SHA to the exact source fence/native migration/image/receipt chain; prepare/inspect/checkpoint/rollback re-read the capture and fail closed on missing or replaced evidence. Empty keeps v1 compatibility. This remains offline evidence only: no root creation, WAL/native conversion, Node.Start, fence/serving or cross-directory/cross-host/power-loss claim. See [record](../../../docs/hashicorp-prestart-source-capture-20261205.md).
2026-12-05 The pre-start executor exposes canonical plan SHA and checkpoint-to-plan validation for coordinator consumers. Validation is read-only and preserves v1/v2 plan compatibility; it does not start Raft or convert WAL/native state. See [record](../../../docs/migration-rollout-prestart-plan-gate-20261205.md).
2026-12-05 新增 `ValidateHashiCorpMemberStatus[Set]` typed readback validator：严格绑定 target member identity、HashiCorp consensus、leader/follower term、stable Last/Committed/Applied 与 Ready/VotingReady；Active 可独立门禁以保留 first-start hold。纯只读状态验证，不是 quorum/fence/serving 或跨机证据。见 [target status readback](../../../docs/hashicorp-target-status-readback-20261205.md)。
2026-12-05 Target status set validation now rejects split Raft windows: every member must report the same leader term/ID and exactly one leader. This is a readback coherence check only; it does not supply quorum or serving authorization. See [record](../../../docs/hashicorp-target-status-readback-20261205.md).
2026-12-05 `MigrationOperation` is a consensus-backed, digest-bound token held inside `MigrationFence.OperationToken`; `BeginMigrationOperation`/`EndMigrationOperation` use quorum, native watermark and all-voter capability barriers, while Clear is rejected both before proposal and in the FSM when a token is active. Existing fence JSON remains readable; the additive control field is only proposed after the new capability gate. Real HashiCorp restart/snapshot coverage passes. See [record](../../../docs/authority-migration-operation-hold-20261205.md). Started/admitted rollback and operator drain remain open.
2026-12-05 Exported `MigrationFenceSHA256` gives rollout consumers the canonical immutable fence digest with the operation token removed. Started rollback intent tests use it to bind a durable source fence and caller-owned `MigrationOperation`; it does not add a new fence format or lifecycle executor. See [record](../../../docs/migration-rollout-started-rollback-intent-20261205.md).
2026-12-05 `ValidateMigrationOperationBeginResult`/`ValidateMigrationOperationEndResult` validate authenticated operation RPC responses against the exact token and immutable base-fence digest without reopening bbolt. They are the live-safe input boundary for a future executor; offline `ReadMigrationFence` remains only for closed-writer recovery. See [record](../../../docs/authority-operation-response-validation-20261205.md).
2026-12-06 Added `HashiCorpMaterializationCheckpoint`: a versioned no-replace offline marker binds the validated pre-start plan/checkpoint to exact seed inventory, restore bundle and target identity digests. `Prepare`/`Inspect` revalidate the existing package and never open Raft or grant serving; weighted WAL conversion, cross-directory, cross-host and power-loss semantics remain OPEN. See [record](../../../docs/hashicorp-materialization-checkpoint-20261206.md).
2026-12-06 `HashiCorpMaterializationCheckpointSHA256` exposes the canonical digest of a validated no-replace materialization marker for coordinator state binding. It remains an offline package digest and does not grant serving or open a HashiCorp node. See [record](../../../docs/migration-rollout-materialization-binding-20261206.md).
2026-12-06 Current HEAD `ac0e1e8d` reran Authority HashiCorp MajorityIsolation, MigrationFenceLeaderKill, and ReadAdmissionBeforeLeaseExpiry with three real mTLS processes in owned netns/veth (normal 16.877s, race 19.702s). Same-host network evidence only; cross-host, power-loss, weighted WAL/native conversion and production lifecycle remain OPEN. See [record](../../../docs/current-head-netns-multiwriter-20261206.md).
2026-12-06 `HashiCorpTargetStopIntent` is a versioned canonical marker published with no-replace file/parent sync. It binds rollout ID, source fence, target digest and exact member identity. The API is deliberately not a runtime Stop/Wait/readback proof and must not be used to authorize serving or rollback by itself. See [record](../../../docs/hashicorp-target-stop-intent-20261206.md).
2026-12-06 `HashiCorpTargetStopHandler` validates admin principal, canonical intent path/digest and member binding, then returns a versioned accepted acknowledgement. It deliberately does not cancel `Run`, wait for process exit, or produce stopped/readback proof. See [record](../../../docs/hashicorp-target-stop-protocol-20261206.md).
2026-12-06 `publishHashiCorpPreStartFile` now fsyncs the parent directory after exact existing/retry observations and uses descriptor-backed bounded reads, preserving no-replace/fork semantics under concurrent publishers. See [record](../../../docs/hashicorp-prestart-publish-retry-fsync-20261206.md).
2026-12-06 `HashiCorpTargetStopCompletion` is a versioned canonical supervisor artifact binding the stop intent and optional target inventory digest. It records exit observation but does not perform Stop/Wait, inventory collection or Authority release. See [record](../../../docs/hashicorp-target-stop-completion-20261206.md).
2026-12-06 Completion markers can be built from an exact accepted request via `BuildHashiCorpTargetStopCompletionFromAccepted`, preserving intent path/acceptance time plus exit/inventory evidence. The marker remains supervisor evidence only. See [record](../../../docs/hashicorp-target-stop-supervisor-20261206.md).
2026-12-06 Target stop protocol now has an optional callback hook after exact marker/principal validation. It does not cancel or wait in the RPC handler; product lifecycle wiring remains a separate step. See [record](../../../docs/hashicorp-target-stop-callback-20261206.md).
2026-12-06 `NewHashiCorpTargetStopHandler` eagerly validates the canonical intent path and member identity before returning the callback-capable target-stop handler. It remains an authenticated acceptance hook; lifecycle cancellation, Wait and completion evidence stay external. See [record](../../../docs/hashicorp-target-stop-handler-builder-20261206.md).
2026-12-06 Target-stop acceptance reuses the exact canonical intent bytes from one strict load when calculating the request digest, removing the second marshal/full validation. Public load/digest APIs and marker format remain unchanged; this is a local hot-path optimization only. See [record](../../../docs/hashicorp-target-stop-intent-hotpath-20261206.md).
2026-12-06 Authority HashiCorp fence-leader-kill and read-admission netns regressions now assert liveness of every process not intentionally killed across replicated fence, minority rejection, clear/reactivation, replacement election and rejoin checkpoints. This prevents exits from masquerading as quorum/read evidence; scope remains same-host Linux only. See [record](../../../docs/authority-hashicorp-netns-liveness-guards-20261206.md).
2026-12-06 `HashiCorpTargetStopAcceptedMarker` adds a target-owned, versioned canonical acceptance file bound to exact intent path/SHA, member, caller and `AcceptedAt`; no-replace publication fsyncs the parent and rejects symlink/path, malformed, noncanonical and forked bytes. The target-stop handler loads or publishes it before callback/Accepted, so callback rejection leaves a stable identity for exact retry. It proves only target-owned acceptance, not queue delivery, stopped/inventory/End, cross-host or power-loss semantics. See [record](../../../docs/hashicorp-target-stop-accepted-marker-20261206.md).
2026-12-07 `AdminMigrationHandlerWithQuiesceAndOperations` adds optional authenticated operation Begin/End callbacks for a caller-owned owner-drain session. Strict admin/JSON routing, fence/clear/status semantics and default direct Authority callbacks remain unchanged; injected callbacks do not grant migration, serving or cross-host authority by themselves.
2026-12-07 Added `authority.migration.operation.proof`. It accepts only an
authenticated admin request for the exact held operation and validates
callback-scoped JSON evidence plus the immutable fence digest. Authority
status is never treated as owner proof; callers must inject a local barrier
callback. Started rollback lifecycle and physical qualification remain open.
2026-12-07 `InspectHashiCorpTargetState` now computes the immutable target static member configuration digest once and reuses it across bounded member workers. Identity/bootstrap/file hashes, manifest order, error semantics and read-only boundaries remain unchanged; wrappers retain their old behavior. This is a local O(M² log M)→O(M log M) inventory optimization, not formal throughput or WAL/physical qualification. See [record](../../../docs/hashicorp-state-inventory-static-digest-20261207.md).
2026-12-09 Started-rollback stable target-state projection: `HashiCorpTargetStateStableSHA256` hashes `target_digest` plus sorted member `identity_sha256`/`bootstrap_sha256`, excluding volatile `raft.db` term/vote/log bytes and snapshot files. `HashiCorpTargetStopCompletion` v2 carries `target_state_stable_sha256` and requires it; v1 remains loadable but cannot satisfy the started-rollback proof. `HashiCorpTargetStateDigests` is the single-pass reader result used by the supervisor. Full inventory digest is unchanged as the control-copy/quarantine byte baseline. No FSM/wire/volume/Sync change; full product v2 lifecycle, cross-host and power loss remain OPEN. See [record](../../../docs/started-rollback-stable-projection-20261209.md).
2026-12-09 HashiCorp online membership plan install: `Authority.InstallHashiCorpMembershipPlan` delegates to the running `hashicorpraft.Node`, which validates the exact plan successor and full pin table, fsyncs the per-engine `membership-plan.json`, then swaps transport routes/pins and configuration-log authorization without a restart. `HashiCorpMembershipPlan` now reports the live runtime plan. `authority.membership.plan` is admin-only and local to the contacted process; it intentionally bypasses the active-leader `Authority.Check` because every voter, including followers, must stage the same plan before AddVoter/RemoveServer. Real four-Meta/three-RF3-Data product lifecycle PASS 5.72s. Existing-member certificate hot rotation, new-member snapshot/restore, cross-host, power loss, 24h, production supervisor and formal performance remain OPEN. See [record](../../../docs/hashicorp-membership-online-plan-install-20261209.md).
2026-12-09 HashiCorp planned membership reaches the Authority product path: HashicorpConfig carries a validated MembershipPlan and JoinExisting, plan pins become the transport exact pin table, and admin-only authority.membership.config|add|remove control RPCs call AddVoter/RemoveServer; every change is committed by the Raft configuration log. A real four-process product gate on disk4 covered 3-voter bootstrap from plan r1, join + AddVoter meta-4, rolling restart to plan r2, RemoveServer meta-3, and SIGKILL of the leader with writes before/after (PASS 5.66s). Offline `server membership-plan` CLI implemented; online pin rotation, cross-host and power loss remain OPEN.
2026-12-09 PASS scoped（started-rollback full lifecycle at HEAD 901a964e）：真实产品 ELF 三 Meta+三 RF3 Data 在 HashiCorp membership 接线后复跑完整链：fence/begin cut35 owner_drained、operator snapshot g2 i327 t4、单 target stop + SIGKILL、marker 恢复 + 第二次 SIGKILL、offline proof 重建、三 control-only meta-1 term5、quarantine、End 到 closed；post-closed full Meta meta-3 term6 cut39 读回 pre-cut 两文件并写读 16KiB，ended token 不存在。PASS 12.86s，binary SHA 6a24318f...，root /srv/compactfs-xfs/disk4/meta-sr-full-Dh8Bec/…。同宿主 loopback；跨机/掉电/24h/生产 supervisor/>3 成员/正式性能 OPEN。见 docs/started-rollback-current-head-901a964e-20261209.md。

2026-12-10 Reverse migration operator APIs: `PrepareHashiCorpWeightedGenesisFile` reads a bounded regular source file; preparation now stores complete weighted members, uses `<destination>.authority-reverse-staging-<journal-prefix>` so blind retries fail closed after SIGKILL, and `ValidatePreparedHashiCorpReverseGenesis` checks the weighted marker, converted journal/cut/domain watermarks and `raft.InspectDurableConfig`/config hash. `QuarantineHashiCorpReverseGenesis` validates before one same-filesystem rename; `ValidateQuarantined...` rechecks without deleting. Manifest v2 now binds source peer identity and full `raft.Member` records. Retained real cut 47 passed product prepare+rollback; real 16 MiB SIGKILL at 1,900,544 staged bytes preserved source, left destination absent and completed after residue archival. Native replay/readback, serving, cross-host and power loss remain OPEN. See [record](../../../docs/authority-hashicorp-reverse-cli-20261210.md).

2026-12-10 HashiCorp→weighted reverse genesis primitive: `hashicorp_reverse_genesis.go` inspects a stopped HashiCorp `authority.db`, validates stable cut, full hash chain, head, domain maxima/watermarks and absence of active deletion fence/serving drains; it copies the journal into a new weighted Authority, rewrites identity/epoch, retires target control buckets in the copy, writes the weighted marker, provisions weighted Raft via `InitializeWeightedRaftFromAuthority`, and publishes v2 `authority-reverse-genesis.json`. Native DBs are intentionally not copied; callers must replay the journal into empty natives. Real retained target cut 47 (namespace46/placement45/writer-lease47) replayed to the same cut in 1.54s. Synthetic tests cover aborted history, pending/serving/weighted source, active deletion fence, tampered head and manifest tamper; focused race 2.290s, full package 152.074s. Offline only; native/Data readback, CLI, serving, cross-host, power loss and production default remain OPEN. See [record](../../../docs/authority-hashicorp-reverse-genesis-20261210.md).
