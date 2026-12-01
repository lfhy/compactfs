2026-12-02 create+writerlease 单 range 候选 **REJECTED**：独立 worktree 完成 ordered batch、prepared create/acquire、capability 与首写复用，但 indeterminate 后已通过 admission 的同名 create 仍可在 namespace 锁释放后覆盖新 dentry；sticky 仅拦新请求，不能停止在途 mutation。复现测试真实 FAIL，未提交、未改主树。安全闭合需要 namespace 级 poison/fail-stop 并统一所有 admission 路径，故本轮不采用。见[拒绝记录](../../docs/create-lease-batch-rejected-20261202.md)。

2026-12-02 只读审查 `/root/compactfs-authority-engine2`：HEAD `7dd4e39d`、工作树干净、基于 `ed574fa`；engine identity/FSM/snapshot/mTLS/manifest 已有实现，但生产 Meta/Auth 仍 weighted，无 CLI/TOML 切换、证书加载、离线 executor 或回滚。相对基点 35/42 个路径已被主仓库后续修改，**没有可安全 cherry-pick 的提交**；旧提交会回退现有迁移/恢复门禁。主仓库继续推进只读预检与离线转换。全仓编译、两个目标包测试和 vet 通过。见[审查](../../docs/authority-engine2-review-20261202.md)。

2026-12-02 已提交（`5fd1abc0`，文档 `bb245001` 与结果提交）full-window raw `direct.begin_prepare`：把 begin 快照/Gate、writerlease Acquire、placement reservation 与 Data 票据合到一个可选控制请求，成功后仍进入已合并的 placement+namespace 单 range。旧 peer、部分/增长窗口、CDC、append、history、压缩继续 scalar；只显式 busy 重试、只显式 fallback 回落，未知结果不重放。三配对 c=1 smoke（1000×64 KiB）为 +6.56%/+4.59%/+6.11%，中位 +6.11%，3/3 正向，达到预声明门槛；它减少的是控制往返，不减少四条 Authority 命令/native Sync，20.54× 差距仍 OPEN。完整 tests/vet/build 与定向 race 通过。见[记录](../../docs/direct-begin-prepare-rebase-20261201.md)。

2026-12-01 已提交（`25e74f8c`）`direct.publish_commit` 单 range 发布：fixed/raw 单窗口在 weighted batch capability + core prepared direct commit 同时可用时，把原 placement 命令和依赖的 namespace mapping 放进同一个 `TransactBatch`（placement 在前、mapping 在精确的下一条序号），两个 native 域仍各自 Apply+Sync；RF3 收据先验签，mapping payload 在 gate 内按 canonical ref 生成，成功返回后才发布 RAM、标记 handle durable 并 drop lease。不可用的引擎/history/CDC/append/旧 peer 继续 scalar。三 voter 机制测试与拒绝 admission 负控通过。绑定 `fa341224` 的三配对 c=1 loopback smoke A/B 为 +3.15%/+2.65%/+2.08%，中位 +2.65%，低于 5% 门槛；机制保留但未关闭 20.54× 差距，也不构成跨机/掉电资格。下一步必须继续减少每文件 Authority 命令（例如 create/首写租约），见[记录](../../docs/multiwriter-placement-namespace-range-20261201.md)。

2026-12-01 补齐 stop/fence resume 的 first-start 全量 sidecar 预检：新增 `validateExternalCommandPreflight`，`ready`、恢复的 `stopping`、恢复的 `fencing` 在外部 Stop/Fence 前统一复核 source target/membership 及 receipt/native manifest/seed/逐成员 restore sidecar/restore bundle。首次状态写入后被删除或替换的证据现在会先 fail closed，不会先停服再发现。格式与外部命令契约不变；新增缺失 evidence 负控。product-ELF rollout、start 后回滚、weighted WAL/native 转换与跨机/掉电仍 OPEN。见[记录](docs/migration-rollout-resume-preflight-20261201.md)。

2026-12-01 修复 fresh HashiCorp first-start rollout 的 hold 死锁：materialize/finalize 此前都从调用方旧 state 的 `UpdatedAt` 重建 hold，任何持久状态写入推进时间后，release 与已发布 hold 字节不符，目标永远停在 `target_confirming/starting`；部分成员已发布 hold 时重试也无法补齐。现在 `loadHashiCorpFirstStartHoldSet` 校验 regular/非 symlink、逐字段绑定与跨成员逐字节一致，materialize 复用它补齐缺失成员，finalize 用其稳定 `CreatedAt` 发布 release，缺失/漂移 fail closed。新增状态时间前移、部分发布重试、bundle 漂移和成员 hold 漂移负控。格式未变；仅本地 coordinator 证据，product-ELF rollout、start 后回滚与跨机/掉电仍 OPEN。见[记录](docs/migration-rollout-first-start-hold-reuse-20261201.md)。

2026-12-01 写性能诊断（docs-only，无产品变更）：c6e3dc14 smoke c=1 write 9.778s/1000=102.3 ops/s，与历史 107.7 一致。weighted Raft bbolt `NoSync`+单次显式 Sync 使 fdatasync 减半，write c1 −1.0%、c2 无变化，不采纳；客户端凭 `BackendDurable` 跳过 `file.sync` 被共享 inode handle 既有测试拒绝，不采纳。瓶颈是每文件约四条串行 Meta 控制/共识轮次（每轮约 2 ms），不是 fsync 次数或载荷字节。下一优化必须真正减少轮次并以 c1 app commands/file 下降证明。见[诊断](docs/multiwriter-writepath-latency-diagnosis-20261201.md)。

2026-12-01 Weighted and HashiCorp migration-fence capability gates are implemented: each probes every configured voter and waits for all exact responses; missing/old/partitioned voters fail closed despite a healthy majority. HashiCorp uses authenticated `CPFS-CAP1` frames after the unchanged `CPFS-RFT1` hello. Product-ELF rollout, cross-host and power-loss evidence remain OPEN. See `docs/weighted-capability-barrier-20261201.md` and `docs/hashicorp-capability-barrier-20261201.md`.

2026-12-01 Snapshot-v2 fence transport is now implemented in the working tree: no-fence CPFSAIM1 v1/CPFSAUS1 v2 bytes remain compatible; fenced images use CPFSAIM1 v2/CPFSAUS1 v3 with exact source cut, fence digest and durable control marker. Fenced public snapshots still use the underlying leader/ready and quorum barriers. HashiCorp capture/restore and weighted capture/restore retain the durable fence; restore remains fenced until consensus clear. Focused and full authority tests pass; mixed-version capability, product-binary rollout, cross-host and power-loss remain OPEN. See `docs/authority-snapshot-fence-v2-20261201.md`.

2026-12-01 Snapshot fence API regression closed: public weighted and HashiCorp snapshot calls now return `ErrMigrationFenced` for a durable replicated fence before deactivated-runtime `ErrNotLeader`; focused HashiCorp install/snapshot test passes. Snapshot payloads still lack fence metadata, so fenced snapshot creation remains blocked until consensus clear. This is local error-contract evidence only; snapshot-v2, WAL/native conversion, operator drain/fence, cross-host and power-loss remain OPEN. See `docs/authority-migration-fence-snapshot-gate-20261201.md`.

2026-12-01 Current HEAD `2f324582` real three-process HashiCorp netns/veth fence leader-kill gate passes normal 1.111s and CGO1 race 2.382s on disk4: install replicated fence, wait followers, SIGKILL leader, replacement rejects Check/Transact on survivors, quorum Clear reactivates replacement and post-clear commit succeeds. Same-host only; snapshot-v2, mixed-version capability, product-binary rollout, cross-host and power-loss remain OPEN. See `docs/authority-migration-fence-leader-kill-20261201.md`.

2026-12-01 Authority same-fence migration retries now re-enter quorum ReadBarrier and validate leader, exact source cut, native domain watermarks and a second leader/cut sample before acknowledging. Isolated HashiCorp netns retry, source-cut drift and closed-runtime negatives are covered; healthy retry remains idempotent. This is a same-host/local fail-closed retry gate, not external operator drain/fence, cross-host or power-loss evidence. See `docs/migration-fence-retry-quorum-20261201.md`.

2026-12-01 Public `MigrationRollout.Rollback` first-start rehearsal now passes canonical receipt/sidecar/bundle and initializing seed evidence through the public API, quarantining every member and closing durable state. Normal/race focused tests pass. This is local synthetic evidence only; weighted WAL/native conversion, external operator fence, cross-host and power-loss remain OPEN. See `docs/migration-rollout-public-first-start-rollback-20261201.md`.

2026-12-01 Authority HashiCorp netns/veth recovery helper now requires equal `DomainApplied` maps in addition to exact `Last/Committed/Applied/HeadHash`. Real MajorityIsolation normal/race 1.35/2.42s and ReadAdmissionBeforeLeaseExpiry 13.04/15.40s pass on disk4. This strengthens same-host evidence only; cross-host, power-loss, operator drain/fence and weighted WAL/native conversion remain OPEN. See `docs/authority-hashicorp-netns-applied-cut-20261201.md`.

2026-12-01 Files FastCDC `uploadBatchLeaves` now caches the exact fixed Lease/Session/Handle request-envelope length for one upload window and refreshes on identity changes. Normal/race focused boundary and CDC tests pass on disk4; final wire marshal, RF3, Lease/Fencing, CAS, mapping `direct.commit` and Sync/quorum are unchanged. This is a local allocation reduction with no end-to-end throughput claim; formal old/current gap remains OPEN. See `docs/files-publication-batch-envelope-cache-20261201.md`.

2026-12-01 Authority source behavior commit `520495a0` HashiCorp netns/veth rerun passed: MajorityIsolation normal/race 1.280/2.498s and ReadAdmissionBeforeLeaseExpiry 15.610/14.588s on disk4. It covers same-host majority loss, stale leader rejection, replacement and read fencing only; cross-host, power loss, operator drain/fence and weighted WAL/native conversion remain OPEN. See docs/authority-hashicorp-netns-current-520495a0.md.

2026-12-01 `MigrationRollout` now waits after publishing first-start activation releases: at least one target leader must persist the completion marker after its final ReadBarrier before state can become `serving`; followers may remain held. Existing marker drift fails immediately. If no valid completion exists, missing completion waits to OperationTimeout/context and fails closed. Focused normal/race and cmd/cluster tests cover delayed completion, timeout and drift. This is local same-host rollout evidence only; weighted WAL/native conversion, operator drain/fence/rollback, cross-host and power-loss remain OPEN. See docs/migration-rollout-first-start-completion-gate-20261201.md.

2026-12-01 Implemented the HashiCorp first-start crash gate. Each sidecar-marked member keeps canonical hold/release evidence, publishes a no-replace attempt marker only before a local leader callback when strict cut proof is required, and writes completion only after callback plus final ReadBarrier. Release/bootstrap without completion remains pending across restart. Startup binds sidecar authority/target/NodeID/hold-seed identity and rechecks a local receipt digest when available; completed activation without a receipt fails. A follower beyond the source cut can skip historical readback only after the receipt cut entry and native watermarks prove a complete applied prefix. Focused normal/race and real three-process first-start append/reopen/failover pass. See docs/hashicorp-first-start-activation-complete-20261201.md.

2026-12-01 CLOSED receipt cut cold-restart false rejection: `hashicorpSnapshotPeersIfPresent` now performs the historical live-cut comparison only for a sidecar-marked `initializing` bootstrap. After completed first activation, static receipt/inventory evidence remains fail-closed while legal post-cut writes, member reopen and leader failover proceed. Real three-process seed test passes with append/reopen/failover; this remains same-host evidence and not WAL/native conversion or operator/cross-host/power qualification. See `docs/hashicorp-conversion-cut-restart-20261201.md`.

2026-11-30 CLOSED conversion cut-readback gap: when a HashiCorp conversion receipt is present, the first activation now compares live Authority `Last/Committed/Applied/HeadHash/DomainApplied` with receipt journal/native evidence. The proof latches only after activation succeeds; later terms keep static receipt/inventory validation while allowing legitimate writes. This remains an equivalence gate, not weighted WAL conversion or operator/cross-host/power-loss qualification. See `docs/hashicorp-conversion-cut-readback-20261130.md`.

2026-11-30 MigrationRollout state v4 now accepts an explicit fresh HashiCorp first-start bundle + initializing seed inventory. It validates every disk-bound sidecar before lifecycle commands, publishes only per-runtime target manifests before Node.Start, promotes completed inventory/receipt only after all members expose completed markers, and releases a durable activation marker afterward. Authority blocks sidecar-marked initializing members until that release and rechecks promoted evidence. Weighted WAL/native conversion, operator drain/fence, cross-host and power-loss remain OPEN. See [rollout preflight](../../docs/migration-rollout-first-start-preflight-20261130.md).

2026-11-30 CLOSED explicit conversion startup evidence gap: when `hashicorp-conversion-receipt.json` is present, HashiCorp target preflight now requires bound target manifest and complete per-member state inventory; missing/tampered receipt, target or inventory fails before Raft start. Ordinary no-receipt materialized runtimes remain compatible. WAL/native restore, operator rollout, cross-host and power-loss remain OPEN. See [record](../../docs/hashicorp-conversion-start-gate-20261130.md).
2026-11-30 CLOSED receipt evidence gap: `AuthorityConversionReceipt` strictly binds non-empty weighted source fence/cut, membership/config, CPFSAIM1 image, native domains, complete HashiCorp target members and fresh 1/1 anchor. Canonical/no-replace normal/race authority tests pass. It remains offline evidence only; no Node.Start restore, WAL reinterpretation, operator rollout, cross-host or power-loss claim. See [record](../../docs/hashicorp-conversion-receipt-20261130.md).
2026-11-30 CLOSED same-host Meta HashiCorp port isolation gap: `TestMetaHashiCorpIptablesNetworkIsolationNetNS` uses real three-process netns/veth plus per-member mTLS Raft ports and owned iptables chains. Normal 9.440s and CGO1 race 9.385s passed with packet counters, majority-loss rejection, exact watermark convergence, live stale leader rejection and restart/native readback. This is same-host Linux evidence only; cross-host, power-loss, operator drain/fence and weighted WAL/native conversion remain OPEN. See [record](../../docs/meta-hashicorp-iptables-netns-20261130.md).
2026-11-30 Files FastCDC publication consumer is integrated in the isolated source and is ready for the next independent commit. Multi-leaf windows use immutable `VolumeInfo.PublishBatch`, pages of <=64 objects and <=256KiB JSON after all RF3 PUTs join; fixed/raw and single-leaf lanes stay scalar. Original direct.commit still owns mapping Lease/Fence/expiry/CAS/native admission. Main-tree reproduction: focused `TestDirectPublishBatch*` normal exit0 12.964819s, Files full normal 27.037s, Files full race with CGO1/`-race` exit0 60.19s, fs/cluster 2.251s, full Go normal passed in a short disk4 TMPDIR. The first full-tree run with a long TMPDIR failed only at existing cmd/blk Unix socket bind; short-path rerun passed. Frozen source manifest `45e996e6…44f9`, race log `a76c6e3c…e21c`. Three-voter/three-Local-Data mechanism checks pass; they are not cross-host/power evidence. CDC performance screen was rejected before commands/READY: prior820180 + conservative six-case212016 =1,032,196 >1M. No throughput claim; next step is commit after vet/build and docs. See [Files CDC batch](../../docs/files-cdc-publication-batch-20261130.md).

2026-11-30 Placement publication batch kernel is integrated from exact8Go patch e9c4853f…9766 on c530a543. Bounded64 items with sorted stripe/canonical/CAS/capacity planning and exact reservation ownership; weighted registerPlacement consumes TransactBatch. Real3voter RaftTx+1/nativeTx+3/Sync+3/AuthorityTx+6, complete stopped journals, real1voter lateApply/secondSync-prefix/Close and cold replay pass. Seven final focusedN/R/affectedN/R/full-count1/vet/build checks exit0;1463 source map26563bc9…a6d7 matches main. Files automatic consumer still absent, no4KiB reduction/throughput claim; prior820180 unchanged. See [publication batch](../../docs/placement-publication-batch-20261130.md).

2026-11-30 Completed bounded CPU diagnostic: one declared case, warm64/c1+c8 each128 writes/fullreads, four official3s profiles, original backend Sync/RF3/full journal/native markers/empty leases and36/36 checks. Actual product remains6a020de3, not currentbe96fc30. Meta65/63 CPU events, Data7 each; pre/post-write work prevents ACK-only attribution. Frozen ledger total820180=prior786144+2085files+14321physicalKV+586logical+17044observations. See [CPU evidence](../../docs/multiwriter-cpu-diagnostic-20261130.md).

2026-11-30 Explicit mixed-domain TransactBatch is implemented in main from frozen1458-source/5b4ad9a2…83b63, with original legacy entries, caller payload ownership, before-prepare cut checks and ErrIndeterminate planned identities. Native remains scalar Apply/Sync; true3voter WS checks each native2/Sync2/AuthorityTx5 and leaderRaftTx1; three real single-voter SIGKILL cold-reopens and late-cancel/reactivation tests pass N/R. Nine original QA checks (focused N/R, primitive N/R, eight affected packages N/R, full Go, vet, pure build) all exit0/joined; full source and6807/6963 actual dependency inputs unchanged; main rebuilt ELF1860390e…f1ca exactly matches QA, integration proof f801ea06…0929. No automatic Files consumer or file-throughput result. Same-host baseline6a syscall diagnostic independently passes34/34; new conservative ledger786144 includes27611trace+125identity and must be carried forward. See docs/authority-mixed-transact-batch-20261130.md and docs/multiwriter-sync-syscall-diagnostic-20261130.md.

2026-11-30 RPC writer encoder NOT_ADOPTED after actual fixed C/B,B/C,C/B screen: c1 median3.676388940837616%<5, c8 median2.9146376659474393%, 3positive, 712/712 integrity checks; candidate three Go files remain only in disk4. Main retains original codec. Screen opDVVw final cumulative747284=prior599310+23042new regular files+119676physicalKV+5256logical (72sample reads included). No retries, threshold changes or production adoption. See docs/rpc-frame-encoder-screen-20261130.md.

2026-11-30 External single-check diagnostic NOT_ADOPTED: c1 paired median1.1052116088297481%<5 (2/3 positive), c8 .648510051115414%; 705/705 integrity, 12000writes/fullreads zero failures, six original cases, cumulative599310. Production unchanged; candidate tests/source retained only disk4. Main affected/fullGo/vet/purebuild exit0, complete1453 Go inputs unchanged from baseline. See docs/core-external-single-check-screen-20261130.md.

2026-11-30 Auth native SnapshotParticipant is wired through shared weighted/HashiCorp registration. Final six target normal/race checks pass: full process source→3targets, startup native-ahead/tail, real runtime3→5→6, original revoked AK rejection and full Auth/cmdAuth packages. Main1453 source inputs match target; fullGo/vet/purebuild exit0 after shortening TMPDIR; initial socket/ephemeral-port failure retained. Native schema2/raw marker/hash unchanged; evidence in docs/auth-native-authority-snapshot-20261130.md.

2026-11-30 HashiCorp manifest-bound producer mapping closes runtime peer mismatch. After d04a8222, default real3process mTLS install/cold-reopen/append7 normal/race and both affected packages normal/race pass; 1449 full source inputs match main; fullGo/vet/purebuild all exit0. See docs/hashicorp-snapshot-producer-binding-20261130.md.

2026-11-30 HashiCorp valid snapshot-covered WAL holes now use first-usable verified snapshot cut plus actual-record VisitLogs. Old real Node.Start failure retained; final focused/affected normal/race pass, including 2^40 two-record bounded traversal and older-file priority/fallback negatives. Main affected/race/fullGo/vet/purebuild all exit0. Main QA/evidence: docs/hashicorp-snapshot-covered-wal-gap-20261130.md.

2026-11-30 Meta long Incarnation activation fix uses bounded term/Activation fence audit reason, retaining complete generation in Authority entries. Old production genuinely failed with Authority Active/Files unavailable; isolated fixed focused and complete cmd/server normal/race pass, real backend Sync and176000-byte fullread verified. Main focused/affected/race/fullGo/vet/purebuild all exit0. Main integration receipts: docs/meta-long-incarnation-activation-20261130.md.

2026-11-30 Auth first named namespace policy fixed: current native Tx cursor replaces stale Stats, and legacy open repairs only false MultiUser header. HTTP immediate-origin/reopen plus all non-header raw-record compatibility regressions pass focused normal; affected Auth/cmd-auth normal/race pass. Full Go/vet/pure build and both affected packages race all pass; QA receipts in disk4 artifact; see docs/auth-first-namespace-policy-20261130.md.

2026-11-30 oldcmp known-over-budget execution now refuses before mkdir/build/workload. Fixed3×(1k,10k) floor=1,031,097 from complete logical operations and measured-create leader dual logs; 12 historical raws independently recount965,097 logical. No new benchmark; Python51/65/55, full Go/vet/build pass. See docs/old-singlewriter-cumulative-budget-20261130.md.

2026-11-29 weighted Files release/acquire wiring adopted after original six-case diagnostic screen: c1 paired median +10.744821906% (3/3 positive), c8 +14.000828821%; 12k writes/fullread zero failures, 692/692 audit, actual commands/file/replica 5.080910853→4.082364341 and all leases empty. Main Go source and ELF exactly match screened candidate. See docs/files-release-acquire-screen-20261129.md.

2026-11-29 AcquireAfterRelease kernel is implemented with existing v1 Remove, original quorum/Sync/Apply and exact token matching. Real weighted cancel/late Apply, paired lost-ACK recovery and independent baseline-reader replay pass in isolation; Files is not yet wired and no throughput gain is claimed. See docs/writerlease-acquire-after-release-kernel-20261129.md.

2026-11-29 HashiCorp TLS local key preflight rejects malformed DER and missing/mismatched signer material before Authority marker/database publication; old-code negatives reproduced the gap. Peer RootCAs/ServerName remain remote settings. See docs/hashicorp-local-key-preflight-20261129.md.

2026-11-29 Corrective current-head product evidence: Auth HashiCorp netns/veth normal/race 4.28/4.92s and Meta 15.79/17.14s pass after removing the over-strict missing-manifest guard. The 45.57s Auth no-leader attempt is retained as a regression diagnostic; same-host only. See `docs/meta-auth-hashicorp-netns-current-11daf32c.md`.

2026-11-29 HEAD `917ee031` Authority HashiCorp netns/veth majority-loss and read-admission gates reran normal/race on disk4 (1.30/1.46s and 12.52/19.86s). The live stale rejoin probe stayed at the replacement cut before catch-up. Same-host only; cross-host, power-loss, operator drain/fence and WAL/native conversion remain OPEN. See `docs/authority-hashicorp-netns-current-917ee031.md`.

2026-11-29 HashiCorp PeerNodeID fallback compatibility restored: ordinary multi-member runtimes use shared `raft:<GroupID>` application identity while static NodeID remains unique; target manifest identity is still authoritative when present. The over-strict missing-manifest guard reproduced an Auth product quorum failure and was removed. See `docs/hashicorp-peer-node-id-fallback-regression-20261129.md`.

2026-11-29 Auth HashiCorp product netns now keeps the old leader alive through replacement; after veth restoration its first `CreateNamespace` fails and `Last/Committed/Applied` remain at or below the replacement cut before catch-up. Normal/race disk4 opt-in passed (4.28s/4.92s). Same-host only; cross-host, power-loss, operator drain/fence and WAL/native conversion remain OPEN. See `docs/auth-hashicorp-live-stale-netns-20261129.md`.
2026-11-29 MigrationRollout state v3 now records `start_attempted` before StartCommand. A crash or ambiguous Start result never reruns the target command; resume enters target confirmation and relies on existing proof/readback/rollback gates. The validator rejects marker=true in prepared/stopping/fencing and marker=false in target_confirming/serving; legacy v1/v2 target/serving states infer the historical marker before validation and upgrade on write. This remains local crash safety, not operator drain/fence, WAL/native, cross-host or power-loss evidence. See `docs/migration-rollout-start-attempt-marker-20261129.md`.
2026-11-29 MigrationRollout quiesce evidence is now kind-specific: Meta must be concrete Files.QuiesceProof with every namespace drained; Auth must be concrete Auth.QuiesceProof bound to source cluster/epoch/incarnation and exact Authority `DomainApplied["auth"]` sequence. Opaque/stale/replayed proof payloads fail closed before `starting`. This is local evidence only; operator drain/fence, WAL/native conversion, cross-host and power-loss remain OPEN. See `docs/migration-rollout-quiesce-proof-binding-20261129.md`.

2026-11-29 Meta HashiCorp product netns now keeps the isolated old leader alive through replacement; after veth restoration its first direct write is rejected and Last/Committed/Applied cannot pass the replacement cut, then the process catches up and the existing restart/readback check runs. Disk4 normal/race opt-in runs passed (14.69s/16.88s). Same-host only; cross-host, power-loss, operator drain/fence and WAL/native conversion remain OPEN. See `docs/meta-hashicorp-live-stale-netns-20261129.md`.

2026-11-29 写路径热点审查已绑定 `c4084307`：disk4 direct fixed/raw 4KiB 微基准中位约 1.64ms/op，profile 主要为 RPC/JSON、ExternalVersion、syscall、GC；没有安全生产旁路可合入。锁外化需完整 prepared owner/Lease/CAS/取消回收证明，正式 20× old/current gap 仍 OPEN。见 `docs/multiwriter-writepath-hotpath-audit-20261129.md`。

2026-11-29 `MigrationRollout` HashiCorp target confirmation now uses proof v3 with a fresh post-start per-member inventory digest. It allows `raft.db` changes made by `Node.Start`, while identity/bootstrap/snapshot records remain bound to the pre-start inventory; missing/readback/tamper cases fail closed. v2 remains valid for non-HashiCorp targets. Same-host evidence only; WAL/native conversion, operator drain/fence, cross-host and power-loss remain OPEN. See `docs/migration-rollout-target-readback-20261129.md`.

2026-11-29 HashiCorp target manifest preflight now compares every static member certificate fingerprint with the configured mTLS pin table before opening the node; remote pin drift returns `ErrMigrationMismatch`. Focused normal test added. This closes a local late-failure identity gap only; WAL/native conversion, operator drain/fence, cross-host and power-loss remain OPEN.

2026-11-29 Meta product HashiCorp netns/veth normal/race now pass at current HEAD (18.942s/15.813s) with real Meta+RF3 Data processes, stale writer fence and restart mapping readback. Product fixture names now include the per-run token; evidence is same-host only.

2026-11-29 CLOSED netns fixture repeatability: Authority and Auth product bridge/namespace/veth names now include a per-run token. The previous combined race run exposed `RTNETLINK answers: File exists` from PID-only reuse; current Authority majority/read gates and Auth product isolation pass normal/race on disk4. Evidence remains same-host only. See `docs/netns-harness-unique-names-20261129.md`.

2026-11-29 direct snapshot version reuse committed candidate: core returns the exact hash from `ExternalSnapshotForDirectWithVersion`, Files carries it into direct.begin/legacy plan, and no durability or fencing boundary changed. A matched local 5x100 screen was about 7.8% median faster for 4KiB raw write miss; this is a micro-screen only, not formal qualification. The 20x write gap remains OPEN. See `docs/direct-snapshot-version-reuse-20261129.md`.

2026-11-29 `MigrationRollout` starting crash-resume now revalidates source-cut Meta/Auth fence evidence before transfer, target materialize, or Start. Tampering returns `ErrMigrationRolloutProof`, preserves durable `starting`, and emits no target-start command; normal/race cmd/cluster tests pass. This is local fail-closed evidence only, not operator drain/fence, WAL/native conversion, cross-host, or power-loss proof. See `docs/migration-rollout-start-resume-fence-revalidation-20261129.md`.

2026-11-29 current HEAD `21c41a95` Authority netns/veth rerun passes: MajorityIsolation normal/race 1.15/1.56s and ReadAdmissionBeforeLeaseExpiry 16.39/14.09s. Four runs used isolated disk4 roots and cleaned resources; evidence remains same-host only.

2026-11-29 安全撤回 `90f76935`/`106587da`/`95bc23a9` 的 client-local direct durable Sync/Fsync elision：server `core.Handle` 按 inode 跨 session 共享 dirtyGeneration，另一 writer 的 mutation 无法线性化通知旧 client。新增 cross-handle authenticated negative regression；当前仍保留 server Sync/Fsync，无性能资格结论。

2026-11-29 current HEAD `9c6474316bcf` re-bound Authority-only netns/veth normal/race gates: MajorityIsolation 1.47/1.15s and ReadAdmissionBeforeLeaseExpiry 17.05/16.89s PASS. This is same-host disk4 evidence only; cross-host, power-loss, operator fence and WAL/native conversion remain open.

2026-11-29 新增 live weighted source→HashiCorp seed process 回归：真实单 voter weighted Authority commit/image，close→planner，reopen capture membership/install durable fence，再生成三成员 seed；三 mTLS child Node.Start 校验 target identity、completed marker、三域 restore/value、post-seed append、leader replacement/failover append。normal/race 1.48/2.10s，仍仅同宿主，不闭合 WAL/native/operator fence/跨机/掉电。

2026-11-29 Authority HashiCorp netns MajorityIsolation 增强为 live stale rejoin 回归：replacement 在 sequence 3 提交后旧 leader 不杀进程，恢复 veth 后第一次 transact 必须无 Result、带 admission error 且不得超过 sequence 3，随后正常追赶。source tree `45aa4924` normal 1.37s、race 2.62s；ReadAdmission 15.26/19.25s，disk4 资源清理空。仅同宿主网络 fail-closed 证据，不闭合跨机、掉电、operator fence 或 WAL/native conversion。

2026-11-29 product commit `5a264c05` (before documentation-only `d9f0e4a6`) old/current formal 3×(1k,10k) 完成：producer report SHA `896f2097…`、verifier SHA `25272e94…`，6+6 raw、零失败、读回、时间配对、ELF/清理/三 Meta 三 Data RF3 全 PASS。10k write current 112.066 vs legacy 2260.045 ops/s（0.049586×），20× gap 仍 OPEN；未改变 Sync/quorum/RF3/native 边界。

2026-11-29 MigrationRollout 真实 weighted source bundle 正负向回归通过：planner 在 close 后读取 source，reopen capture membership，安装 durable fence，执行 Authority/native destinations；missing/tampered sidecar 首次 Step 前无 state 且 helper log 为空，valid 进入 prepared。normal 1.302s，race 2.559s。
2026-11-29 真实 seed CLI positive/negative 回归已通过：weighted source 关闭后由公开 planner 生成 manifest，重开捕获 membership、安装 durable fence、发布 CPFSAIM1/target；valid inventory 可读，缺 sidecar 不创建 destination。normal 0.43s，race 1.58s；仅同宿主组合证据。

2026-11-29 已修复真实 weighted→HashiCorp manifest planner 阻塞：先读取 source engine identity，再允许 source-owned `raft/`；paired source/HashiCorp foreign state 仍拒绝。authority focused planner tests 已通过；本步只改变离线 manifest 规划，未改变 runtime ownership、serving、WAL/native conversion 或物理资格。

2026-11-29 current HEAD `6257b9f6` fresh-seed three-member process regression rebound：normal 0.765s、race 1.753s PASS，覆盖 seed 后真实 mTLS child start/readback、append、leader SIGKILL、higher-term replacement/reconverge；同宿主证据，不等于跨机/掉电/WAL conversion。
2026-11-29 `MigrationRollout` 已接入 weighted→HashiCorp source membership gate：首次写状态及 Stop/Fence/Start 恢复前复读 canonical sidecar、source durable fence 和 weighted ConfigHash，缺失/漂移不调用外部命令。paired/HashiCorp source 兼容，live fence/WAL conversion/跨机/掉电仍 OPEN。
2026-11-29 `migration-authority-seed prepare` 已接入现有离线 `PrepareHashiCorpAuthoritySeed`：operator 可从 source manifest/target manifest/map 直接执行 fresh 多成员 seed；weighted source 传 membership sidecar 后在写目标前复核 durable fence/ConfigHash。CLI 不启动服务、不转换 WAL、不授跨机/掉电资格。见 `docs/authority-hashicorp-seed-cli-20261129.md`。
2026-11-29 `PrepareHashiCorpAuthoritySeed` 现在先读取 source 目录中与 Authority manifest 精确匹配的 durable `MigrationFence`（其安装路径已执行 quorum barrier），再为每个 HashiCorp static member 生成 fresh identity/configuration/raft.db/snapshot。初始化 marker 保持 initializing，Linux staging 发布使用 `RENAME_NOREPLACE`，seed inventory 与 serving inventory 分开；失败移动 quarantine，不删除源。定向 authority normal/race 及全包测试通过；不宣称 weighted WAL 转换、source 成员集合、跨机或掉电资格。见 [记录](../../docs/authority-hashicorp-fresh-seed-20261129.md)。

2026-11-29 T 后续热点审查结论：Gate fresh ViewBarrier/ sealed cohort 是线性化与 fencing 边界，既往 c1 Gate A/B 中位 -0.2645906961%，不引入 TTL/cache/跨请求证明复用；direct.publish_commit 重复 hash/LeafRefs 仅微秒级且不值得独立提交。主树保持32d3488，生产边界未放宽。

2026-11-29 T 私有 Meta phase diagnostic 已完成：small(0 preseed)+large(9000 preseed)，各 1000 measured write、full measured readback，large 另 full seed readback；v2 修复 warmup `verified,omitempty` verifier 失败后复用 small，large 首次执行。7,314 checks/0 fail，actual spans 19,244、allocated 96,000；primary budget 637,510，敏感性 656,754。`direct.publish_commit` proposal/namespace commit 与 caller `files.gate_wait` 为后续优化线索，不能称端到端提速。见 [报告](../../docs/multiwriter-meta-phase-diagnostic-20261129.md)。

2026-11-29 piggyback固定12case terminal0但success=false/NOT_ADOPTED：c1中位4.778374048790468%/2正未达原5%，c8 guard通过；12k写/全读与reader均0失败。候选五生产/六测试始终私有，主树仍原路径；两代17QA和最终63/74审计、1887/526 E2E拒绝审计分别绑定，原失败全部留存。 见[拒绝记录](../../docs/raft-commit-piggyback-screen-20261129.md)。 本步主树1419/c275六QA也全部实际退出0，来源独立于候选。

2026-11-29 parent4955b0a上D私有阶段诊断完成：独立clean dc22056产品+patched SDK，固定c1/c8各1000写/全读/64warm，38000 spans全ok、2000Sync/6000PUT。c1 RPC并集87.122%且publish_commit最大，c8各worker97.184–97.416%且begin最大；不能当服务端Sync归因/跨workerwall。原v1 selector FAIL保留，v2只重验c1/首次c8；两个reader exit0、61项摘要审核、预算67966。主树仅MD，六QA已由root实测全部退出0；差距OPEN，见[报告](../../docs/multiwriter-writepath-phase-diagnostic-20261129.md)。

2026-11-29 parent ea30115主树已集成两份build-ignore离线journal工具，生产730输入原字节相同；1419/c27542c5…六QA全0，显式normal/race各31事件/28叶PASS。旧A停止案例8783/8783/8782兼容及14输入不变仅为留存观察，原screen FAIL不改，见[报告](../../docs/multiwriter-offline-journal-verifier-20261129.md)。

2026-11-29 dc22056上的native checkpoint固定12case完成且NOT_ADOPTED：c1三对+3.5340966621/−2.6406069853/+2.6747598814%，中位未过5%；c8中位+2.4210270531%。候选1421/92571d完整17QA/八网络门禁、12k写全读及E2E40checks630refs独立核验通过只属正确性，原success=false保留。10份候选Go已封存N/withdrawn-source并全部撤回；首次恢复1417/fde fullFAIL，由独立core夹具修复0e27357解决，现1417/0a746538恢复六QA全部通过。D私有阶段计时SDK正在准备，尚未启动新负载；20.5397倍差距OPEN。 见[拒绝记录](../../docs/authority-native-checkpoint-screen-20261129.md)。

2026-11-29 parent dc22056 的 core 创建夹具已独立完成最小修复和六QA：原强制 RAM 窗口 normal/race各4叶FAIL，新原场景各80叶PASS、同门控各40叶PASS；生产730输入原字节相同，1417输入0a746538…，详见[报告](../../docs/core-create-publication-fixture-20261129.md)。

2026-11-29 bf2上的Acquire借用规划screen NOT_ADOPTED：原screen最终FAIL，c1中位−0.5002864706287635%/1正，24组只读拒绝观察保留TxExact1false；生产已撤回，仅330行测试。首轮acdf只3rows且fullFAIL；独立RPCfix f9提交FF后，生产==f9、1417/fde430六QA全部通过，本步测试/18MD待审阅提交，见[报告](../../docs/writerlease-acquire-borrow-screen-20261129.md)。

2026-11-29 parent bf2 的独立 RPC 修复已冻结1416输入465bc754…：旧 observer-only normal/race 各2断言FAIL+1限流PASS；修复三例各150 PASS、原 Eventual 集成各20次/60 Test events PASS，47项/36引用独立审核完成。完整17QA与独立审核已完成、尚未提交合入；旧 acdf full FAIL与Acquire NOT_ADOPTED另步保留，见[报告](../../docs/rpc-response-retirement-20261129.md)。

2026-11-29 parent490的独立Files夹具修复已完成验证、待最终审阅提交：旧normal200 PASS、race193 PASS/7原断言FAIL；修复两例normal/race各400 PASS、六QA和44/44检查/32引用通过，1415输入45d741…且730生产输入与旧490相同。ELF无VCS字段；主Acquire候选仍未提交、原完整QA FAIL、E2E未开始，见[报告](../../docs/read-unlink-fixture-order-20261129.md)。

2026-11-28 HashiCorp Bootstrap 改等真实 ReadBarrier/FSM future并在等待后复核ctx/poison，普通写仍VerifyLeader，原term/quorum/native Sync/格式保持。旧四失败叶由离线WAL两条不同seq1证实；五case×20 normal/race各100叶PASS、三overlay负控真实FAIL，完整17QA/四实际ELF/八normal-race网络门禁通过。1415输入110d4d38…冻结，无文件吞吐A/B，不修已有poison WAL，20.5397倍写差距与迁移/在线重建/跨机掉电继续OPEN。 见[实现与证据](../../docs/authority-hashicorp-bootstrap-prefix-20261128.md)。

2026-11-28 parent0a51faf上的weighted Bootstrap fresh-zero准入已实现，唯一prod weighted_authority.go重验七项journal cut并检查单份engine完整前缀；原nonzero-history no-op/Active前activation seed/quorum/Sync保持。旧v2真实三FAIL含同term重激活后旧seq1、committed Apply gap、三voter丢多数tail 2→3；正控PASS。1414输入67ed2386…稳定，四case×20 normal/race各80PASS，三weakening精确FAIL；完整17QA及八项显式PASS网络门禁通过，四实际ELF留存，1414输入前后相同；18项/47引用独立审计完成，资源仅按later单cut陈述。首fixture/JSONchunk解析错误保留，不授吞吐或poison WAL恢复资格，20.5397倍差距OPEN。 见[实现与证据](../../docs/authority-bootstrap-cut-20261128.md)。

2026-11-28 parent b1887d4的weighted flat Entry decoder筛选NOT_ADOPTED：micro raw128/4096速度+71.691988%/+87.955108%，真实12case/36stage 12k写及全读零失败，但c1三对中位−0.2922779556%/1正未达原门槛，c8+0.3231007384%。候选15QA/八项真实Meta/Auth normal/actualrace及2499审计通过；生产已回b188，5兼容tests+Fuzz保留，恢复1413输入7f605838…独立6QA/4279审计通过。174身份/96端口仅后来单cut无存活，首失败、fuzz非隔离/非coverage轮次和network瞬时extra均保留。20.5397倍差距仍OPEN。 见[未采纳记录](../../docs/weighted-entry-decode-screen-20261128.md)。

2026-11-28 parent43d25de上完成HashiCorp读准入优化：三处仅省真正ReadBarrier前VerifyLeader，quorum新日志/FSM/最终term-active/Sync保持。1412输入6c7c7983552d9a83…，affected/full/race/vet/pure build及actual-race Meta/Auth全部PASS；still-Active新netns、3顶级FIFO测试20次normal/race、两个去Barrier机制负控均留证。独立2951/2951审计、51引用及后续owned-live空；baseline normal-v1与unused-r负控compileFAIL保留，未运行性能A/B；weighted20.5397倍差距仍OPEN。 见[实现与真实验证](../../docs/hashicorp-read-admission-20261128.md)。

2026-11-28 clean detached8cd3639的正式old/current声明矩阵3×(1k/10k)完成，原独立verifier18检查PASS、12rawround+6current summary，wall2192.968275s。10k write107.676 vs2211.629289 ops/s（current/legacy0.04868628，仍慢20.5397倍），random_read391.996 vs71188.052931；PASS仅指证据/正确性矩阵，不是性能目标达成。 disk4新隔离root cpfs-oldcmp-8cd3639-5kyysuxo，所有work/client保留；1411输入与8cd候选4a98078a…一致，全Go门禁复过。独立拓扑/sidecar/清理补审随报告记录，无/data1或新物理资格。 见[正式对比记录](../../docs/old-singlewriter-qualification-8cd3639.md)。

2026-11-28 在603b0da后实现weighted Files sealed-cohort fresh Gate，queued64+active64、无linger/TTL/cache、晚到必须新round、独立取消与Close保留owner。1411输入冻结4a98078a…，全五门禁/两负控通过；三对c8中位+10.3548865741%、c1−0.2645906961%，12k写/12k全读/192抽查零失败。772/772审计+1653/1653来源核验，Gate实际calls<requests/max7，Authority Tx两侧151623相同。真实netns普通27.481s/实际race产品36.376s通过，14owned与网络资源清理空。无新格式/公共接口，旧Acquire候选仍撤回。 见[实现与实测](../../docs/meta-files-gate-cohort-screen-20261128.md)。

2026-11-28 HEAD8986159上的Files range collector已全量实现/测试后按门槛撤回：三对c1中位+2.5634962133%、c8+4.9902600961%<原5%；12k写/12k全读/192抽查零失败，真实少2,994 Authority Tx。740/740审计及1611/1611重哈通过，原race fixture FAIL保留并修复后全QA通过。全部候选/两个新tests/1410输入tar留disk4；生产1407输入恢复898并重过affected/full/vet/build，Files仍scalar，内核range保留。 见[筛选记录](../../docs/files-acquire-range-screen-20261128.md)。

2026-11-28 本步最终门禁已通过：affected normal/race、full、vet、pure trimpath build；Go/module 1407 输入前后SHA相同。真实三TCP voter每副本3原事件Tx+1，禁用batch hook负控Tx+3 FAIL；移除cutguard负控复现stale seq1/diverged FAIL。Files collector仍OPEN，不宣称写吞吐收益。证据在 docs/authority-wal-range-apply-20261128.md。

2026-11-28 在 parent21a7a20 实现真正 WAL-only range Apply：Raft可选有界 ApplyBatch、Authority显式原命令组同同步journal Tx、Writerlease AcquireBatch虚拟规划与一次StageBatch发布。Files仍scalar Acquire，不宣称吞吐改善。单条旧格式、取消/Stage失败/pending、坏后缀prefix、三断点batch SIGKILL与两次scalar重放纳入门禁。最终门禁及证据见 docs/authority-wal-range-apply-20261128.md；当前提交以git log核实。

2026-11-28 clean523c6f7三Meta具体FD采集完成：64warm+1000×4KiB c1写/1000全读/16抽查零失败，14owned进程及tracer均退出。SDK printed包络内Authority DB/WAL成功fdatasync 48,724/50,594、pwrite字节合计80.712%；namespace/placement为9,159/3,087次fdatasync，不能把全部nativeSync归timer。69/69run、21/21独立parser、12fixtures、35/35精度审核通过，32冻结引用root重哈无差。公开Sync缓存因新I/O错误契约在实现前拒绝，尚无写吞吐改善；见 docs/multiwriter-meta-fd-20261128.md。

2026-11-28 有界分角色进程采样已实现：PID/PGID/starttime双检、missing/regression显式、首末sidecar及独立验算，原aggregate保持。disk4真实1000×4KiB×c1/c8+2000全读+32抽查零失败；本轮Meta占sampled write_bytes 94.264%/93.850%，并非物理流量或具体DB归因。55/46/65/129项脚本tests（129另以无int限制复跑）、独立514/514实际审计、Go full/vet/build通过；无Go改动或提速结论。首轮SDK构建180s timeout和UID65534路径环境FAIL原件保留。见 docs/multiwriter-process-io-20261128.md。

2026-11-28 weighted Raft NoFreelistSync候选已完整撤回/保留disk4（types.go+新compat测试）。2新行为测试/full/race/vet/build、36项syscall与889项受限A/B审计PASS，但三对c1中位−0.0614852703%/c8+0.6253093434%未达原5%。单voter少4,096,000B/1000proposals且2000fdatasync+1fsync只属局部成本。12k写/12k全读/192抽查零失败，原FAIL与证据限制保留。见 docs/raft-freelist-screen-20261128.md。

2026-11-28 begin+prepare同RPC候选全门禁/14新回归/887项受限审计PASS，但三对c1中位+4.9929637955%未达原5%，c8−0.2525363755%，NOT_ADOPTED且12Go完整撤回/保留disk4。12000写+12000全读+192抽查零失败；原FAIL和baseline无VCS stamp限制均记录。生产仍c44读批签+原两个写RPC。见 docs/direct-begin-prepare-screen-20261128.md。

2026-11-28 用户要求优先修实际性能：format-2 readGrants漏接既有BatchIssuer已修，每批最多3个独立target/page，单叶RF3签票由3次Meta view/Auth RPC降到1批。9fda8a7 vs preserved patch 的3对disk4真实集群A/B，c1配对吞吐中位观察+23.715%、c8+1.823%，36k完整读校验、0失败/0自有进程残留；normal/race/full/vet/pure build及独立1834/1834审核通过。只作256文件同机诊断，写入20.6倍差距仍OPEN。见 docs/read-page-grant-batch-20261128.md。

2026-11-28 新增 `ValidateFreshStaticSnapshot` 与 `raftstore.OpenReadOnly`，affected normal/race、root full/vet、bin/compactfs pure-Go build 已通过。validator 只读校验 identity、initializing marker、term/index=1 配置日志、唯一 snapshot 的 metadata/CRC/envelope 和 payload SHA；测试确认 marker/state bytes 不变并拒绝错误 digest/篡改。仍不转换 weighted WAL、不证明 source quorum、operator fence、多成员发布、跨机或掉电。见 `docs/hashicorp-fresh-snapshot-validation-20261128.md`。
2026-11-28 工作树待提交：`FreshSnapshotSpec.PayloadSHA256` 在 `PrepareFreshStaticSnapshot` 首次写入前校验 artifact payload digest，错 SHA/uppercase/非法长度保持 staging 目录空。它只防止 artifact→staging 输入替换，不是 WAL 转换、source quorum/membership、fence 或多成员 serving 授权。见 `docs/hashicorp-fresh-snapshot-payload-digest-20261128.md`。

2026-11-28 工作树待提交：MigrationRollout 构造及每次外部 exec 前统一复核 executable identity；构造后 symlink 替换为 shell 时在 phase 不推进前 fail closed。此为本机命令输入 hardening，仍非 exec-FD pin、跨机 fence、drain 或掉电证明。见 `docs/migration-rollout-executable-identity-20261128.md`。

2026-11-28 工作树待提交：新增 `Authority.CaptureAuthoritySnapshotImage`，通过 ViewBarrier 的现有 quorum/leader barrier 和 FSM apply serialization 捕获 stable applied participants+journal，返回 canonical CPFSAIM1；empty/pending/不稳定 cut fail closed。只读，不带 term/index/quorum/membership/fence；迁移仍需 artifact sidecar。见 `docs/authority-snapshot-image-capture-20261128.md`。

2026-11-28 工作树待提交：新增 `ValidatePreparedAuthorityMigrationWithSnapshotImage`，先复用 source/destination/stamp 只读重验，再加载 CPFSAIM1 artifact；只有相同 migration/source cut/image digest 才返回 payload。它不发布、不创建 WAL、不复制 native、不 fence、不放宽 multi-member gate。见 `docs/authority-prepared-image-preflight-20261128.md`。

2026-11-28 工作树待提交：MigrationRollout fencing→starting 现在在 FenceCommand 成功后强制校验 Meta/Auth canonical fence evidence，绑定 rollout/Authority/native IDs、destination、durable fence/quiesced 和 freshly validated source cut；缺失或仅 exit-0 保持 fencing，不调用 Start。native drain 仍只在 target_confirming 校验；不声称跨机/shared-block fence、WAL/native conversion 或掉电。见 `docs/migration-rollout-prestart-fence-evidence-20261128.md`。

2026-11-28 `6360201` 后新增 CPFSAIM1 artifact/sidecar 绑定（工作树待提交）：canonical image 按 migration source cut 校验，持久记录 migration/source digest、destination、image size/SHA，stable bounded read + fsync temp + NOREPLACE + dir fsync；同 bytes 幂等，cut/digest/path 漂移拒绝。它只为 future fresh HashiCorp staging 提供 source image evidence，不是 WAL/quorum/source membership/operator fence，也未放宽 2+ 成员 non-empty gate。见 `docs/authority-snapshot-image-artifact-20261128.md`。

2026-11-28 MigrationRollout fencing-resume preflight 已补：source `raft.db` 漂移且 inventory 不变时，Step 保持 `fencing`、返回 ErrMigrationRollout、不调用 Fence helper；cmd/cluster normal/race、root full/vet/build 通过。首次 full test 仅因 TMPDIR 过长导致 Unix socket bind invalid argument，短 disk4 TMPDIR 重跑 PASS。见 `docs/migration-rollout-fence-resume-preflight-20261128.md`。

2026-11-28 current detached `4e75209` old/current 3×(1k/10k) comparison passed independent verifier (18 checks, all current artifacts rehashed). 10k write current 110.606 vs legacy 2279.090 ops/s, ratio 0.04853; random_read ratio 0.00467. This confirms the durable distributed path remains much slower; no Sync/quorum relaxation is justified. See `docs/old-singlewriter-qualification-4e75209.md`.

2026-11-28 clean `090bc4a` disk4 pprof smoke completed with 12/12 captures, benchmark exit 0 and `diagnostic_only=true`. Meta CPU is dominated by durable bbolt/Raft commit, syscall, RPC/WebSocket and JSON; Data has too few samples for a hotspot claim. No safe shortcut was found that preserves Sync/quorum/Apply/fencing, so no performance qualification is claimed. See `docs/multiwriter-pprof-diagnostic-20261128.md`.

2026-11-28 Authority quiesce fence handler 已修复 durable fence→evidence 写回前崩溃窗口：同一 canonical fence 重试时重新取 quiesce evidence、保留原 StableCut 并幂等返回；不同 fence 仍 conflict。normal/race focused 通过；首次 active/stable/quorum/watermark gate 未放宽。见 `docs/authority-fence-evidence-retry-20261128.md`。

2026-11-28 HashiCorp MigrationRollout 的 `stopping` crash-resume 路径已补 source inventory+全部成员目录 preflight；inventory 未变但 raft.db/snapshot 漂移时保持 stopping 且不再调用 Stop。cmd/cluster normal/race 待本步完整门禁确认；该项仍只收敛本机 rollout 窗口，不是 operator fence/WAL conversion/跨机/掉电证据。见 `docs/migration-rollout-stop-resume-preflight-20261128.md`。

2026-11-28 RAID5/EC foreground `Array.Repair` 新增不同对象并发门禁，normal/race 通过；暂停对象 A 分片发布时，对象 B 写入/读回完成，随后 A 修复收敛。只证明 per-object Repair 并发，不覆盖后台 rebuild/reshape、进度/代际、物理盘故障或正式性能。见 `docs/array-repair-different-key-concurrency-20261128.md`。

2026-11-28 weighted Raft `advanceCommitLocked` 已把下降 commit candidate probe 合并到一次 bbolt read transaction；逐项 raw/index/kind/term/size/checksum 校验与损坏 fail-closed 保持。`utils/raft` normal/race 通过；这是本地事务 setup 优化，不是端到端吞吐资格。见 `docs/raft-commit-range-read-20261128.md`。

2026-11-28 新增 weighted AuthServer 三进程真实 netns/veth 门禁，normal/race 均通过（2.861s/3.862s），覆盖 follower 隔离多数派提交、双 follower 丢多数拒写、替代选主和旧节点重启追赶；disk4 owned 根、namespace、helper 清理完成。仅同宿主 Linux 网络证据，不覆盖跨机、掉电、operator drain/fence、HashiCorp WAL/native conversion 或默认生产 engine 切换。见 `docs/auth-weighted-netns-20261128.md`。

2026-11-28 HashiCorp target-manifest publication now rejects final/ancestor
symlinks before `MkdirAll`, temp creation, or no-replace link. The Linux
negative control confirms a redirected parent remains untouched. Identity,
canonical bytes and fsync semantics are unchanged; WAL/native conversion,
operator fencing, cross-host and power-loss evidence remain open. See
`docs/hashicorp-target-manifest-path-guard-20261128.md`.

2026-11-28 HashiCorp target-state quarantine now rejects final/ancestor
symlinks in its root before creation or member rename. The Linux negative
control leaves the outside tree and all prepared members untouched. This is
local path hardening only; no WAL/native conversion, cross-directory
atomicity, operator fencing, cross-host or power-loss evidence is added. See
`docs/hashicorp-target-quarantine-path-guard-20261128.md`.

2026-11-28 HashiCorp source transfer now performs a read-only full-member
preflight before the first durable rollout intent and before `prepared`→
`stopping`; a known stale inventory/member digest fails without invoking stop.
The post-fence materializer still rechecks the live source cut. This only
narrows the local outage window and does not implement WAL/native conversion,
operator fencing, cross-host or power-loss recovery. See
`docs/migration-rollout-source-state-preflight-20261128.md`.

2026-11-28 source `1c7050e` pure-Go product ELF 绑定的 Meta HashiCorp/weighted
netns-veth normal/race gates 全部 PASS（15.665/17.369s、21.859/23.999s）；
disk4、namespace、process 清理完成。race 只 instrument harness，spawned product
仍为纯 Go；不扩大为跨机、掉电、WAL/native 或 operator fence 证据。见
`docs/meta-auth-hashicorp-product-netns-current-1c7050e.md`。

2026-11-28 clean `fdfa36b` HashiCorp Authority netns/veth gate 在 disk4
TMPDIR 通过 normal/race 1.204s/2.479s：多数派提交、少数派拒写、旧 leader
隔离失活、替代选主和追赶均通过，测试根清理完成。仍仅同宿主 Linux 网络证据，
不覆盖跨机、掉电、WAL/native conversion 或 operator drain/fence。见
`docs/meta-hashicorp-authority-netns-current-fdfa36b.md`。

2026-11-28 clean `9a78c5c` 在 disk4 隔离根重跑 HashiCorp 三成员
target-state rehearsal：normal/race 0.916s/2.067s PASS，覆盖 mTLS
materialize、目标选主、leader SIGKILL/高任期替代、状态追赶和 rollback
quarantine；测试根已清理。仍只是同宿主 lifecycle，不是 WAL/native conversion、
operator drain/fence、跨机或掉电证据。见
`docs/authority-hashicorp-target-rehearsal-current-9a78c5c.md`。

2026-11-28 HashiCorp rollback now validates any existing destination or
quarantine `hashicorp-target.json` against the Authority migration and durable
rollout target ID/digest before accepting rollback evidence. Missing files
remain compatible with pre-publication rollback; this is local evidence
hardening only and does not add WAL/native conversion or cross-host/power-loss
proof. See `docs/hashicorp-target-manifest-materialization-20261128.md`.

2026-11-28 HashiCorp rollout identity materialization is now wired: phase
`starting` validates the external target manifest against the prepared
Authority migration and publishes canonical no-replace
`<authority-destination>/hashicorp-target.json` before the start command.
Retries accept the same target and conflicting identities fail closed; the
Authority quarantine carries the file. This closes only the runtime
PeerNodeID path gap; no multi-member WAL/native conversion or cross-host/
power-loss proof is claimed. See
`docs/hashicorp-target-manifest-materialization-20261128.md`.

2026-11-28 `migration-fence --evidence-file` now rejects ancestor symlink redirects before temp/rename; server normal/race, root full test, vet and pure Go build passed before commit. Evidence/rollout/Sync semantics unchanged; local path hardening only. See `docs/migration-fence-evidence-path-guard-20261128.md`.

2026-11-28 HashiCorp open/FSM/snapshot/member wiring and target identity assembly are present: explicit command startup consumes the version-1 manifest's exact local PeerNodeID and keeps shared legacy fallback only without a target manifest. Production migration remains blocked by the multi-member WAL/native executor and rollback. See `docs/hashicorp-peer-node-id-assembly-20261128.md`.

2026-11-28 `d1bb05b` Raft duplicate ACK gate: replication/read-barrier only rescan commit tail when peer `match` or `VotingReady` changes; full WAL/checksum/current-term path remains. utils/raft normal/race, root full, vet, and pure Go build passed; no end-to-end throughput claim. See `docs/raft-duplicate-ack-advance-gate-20261128.md`.

2026-11-28 `8d76d0d` HashiCorp rollout rollback now durably records target transfer-start and rollback-origin phase; all-missing materialized/ambiguous targets fail closed. Follow-up bumps rollout state to v2, accepts v1 read and upgrades on next write, and rejects legacy rollback without origin. Cluster normal/race, root full test, vet, pure Go build passed. See `docs/migration-rollout-empty-target-intent-20261128.md`.

2026-11-28 `commitDirect` 单对象 fixed-window 现在绕过 published map 分配，保留 append/多对象 map 与所有引用/lease/CAS/Sync 校验；定向 normal/race、files 全量、root 全量、vet 和纯 Go build 已通过。局部 allocation 优化不作端到端吞吐结论。

2026-11-28 `beginDirect` confirmed-`EAGAIN` retry now reuses one timer instead of allocating per 2ms wait; files normal/race, root full test, vet and pure Go build passed. This is a bounded client allocation optimization only; no end-to-end throughput or distributed durability claim.

2026-11-28 当前交接：`67555c2` inventory parent-path guard、`fa03dab` target rehearsal、`22f1cc7` netns gate、`b9e5a74` destination flock、`606a640` apply prefetch 均已提交并实测；只关闭本机路径/检查和同宿主证据，HashiCorp 默认切换、operator drain/fence、WAL/native conversion、跨机、掉电与在线 RAID/EC 仍 OPEN。

2026-11-28 HashiCorp SecureTransport 证书 pin 修复已实现：`Validate` 之前跳过本地成员的重复指纹检查，现在把本地 leaf fingerprint 先放入 `seen`，复用本地证书的另一 voter 配置 fail closed；新增 normal/race 负控待本步门禁。TLS hello、quorum、WAL 与线格式不变。见 `docs/hashicorp-transport-cert-pin-uniqueness-20261128.md`。

2026-11-28 当前 `c347b72` weighted/HashiCorp veth/netns 门禁已重绑：weighted normal/race 21.784/30.613s，HashiCorp Authority normal/race 1.451/2.607s，四次 PASS，`ip netns list`/owned process 清空。仅同宿主 Linux，见 `../../docs/meta-auth-hashicorp-netns-current-c347b72.md`。

2026-11-28 `fc29951` post-fix disk4 smoke 已成功：三 Meta/三 RF3 loopback、全部 stage 0 failures/errors、CAS/snapshot/cleanup PASS；write c1/c2 99.430/121.689 ops/s。报告/summary/ELF SHA 见 `../../docs/core-create-durable-generation-current-smoke-20261128.md`。仅同宿主方向性回归，不是正式性能资格。

2026-11-28 durable Create 后 external pre-drain 回归已修复：`commitExternal` 只 invalidate handle durable 标记，仍强制原 pre-drain Sync；三个 replica 边界测试和 root full 已通过，待本步 race/vet/build 后独立提交。普通 ExternalSnapshot/Sync generation 复用不变。见 `../../docs/core-external-pre-drain-after-durable-create-20261128.md`。

2026-11-28 HashiCorp status snapshot reuse 已实现：`hashicorpTransact` 去掉 VerifyLeader 前只作预检的 Node.Status，Transact/View 复用 VerifyLeader/ReadBarrier 后快照做投影；proposal expected-term、Apply、native Sync 和最终复核不变。authority normal/race、全包后续门禁待本步提交前完成。见 `../../docs/hashicorp-status-snapshot-reuse-20261128.md`。

2026-11-27 `243277f` 已提交 strict Create durable-generation 优化：成功 replicated Update/native Sync 后复用当前 handle generation，首次 ExternalSnapshot/Sync 不重复 metadata Sync；写入后仍正确 dirty。受影响测试、root full/vet/pure build 和 race 全过。disk4 成功 A/B 的 write c1/c2 wall 观察 -4.84%/-4.04%，只有一对成功运行；候选首跑 Data 503（938/1000）原件保留，不能称正式性能资格。见 `../../docs/core-create-durable-generation-ab-20261127.md`。

2026-11-27 clean `5264885` product netns gates 已重绑：weighted Meta normal/race 26.857/36.046s；HashiCorp Meta 19.748/28.684s、Auth 5.204/7.895s；纯 Go/race ELF SHA 及 disk4 路径已记录，`ip netns list` 清空。仅同宿主 Linux veth 证据，不覆盖跨机/掉电/default engine/native-WAL。

2026-11-27 `utils/hashicorpraft.Node.Start` snapshot path guard 已实现：在打开 `raft.db` 前拒绝 `snapshots` final/ancestor symlink，新增外部目录不创建负控；hashicorpraft normal/race、root full test（并行与 `-p 1` 重跑）、vet、纯 Go build 已通过，待独立提交。性能/确认边界不变。

2026-11-27 Authority Close/Start gate ordering 已修复：Close 先持有既有 gate、标记 closed，再停止 consensus runtime/关闭 bbolt；测试 hook 确定性复现 Node.Open→publish 窗口并确认 Close 后 Node.State=Closed。authority race、root full test、vet、纯 Go build 已通过，待独立提交。

2026-11-27 HashiCorp fresh `Last==0` startup 现在在 `MkdirAll(<authority>/hashicorp)` 前拒绝 final/ancestor symlink，新增 outside-tree 负控；authority normal/race、root full test、vet、纯 Go build 已通过，待提交独立修复。该步只关闭本机路径重定向，不提供跨机、掉电、native/WAL 或默认 engine 切换资格。

2026-11-27 native migration path guard 已实现：Plan 在 manifest/source lock/open 前拒绝 manifest/source ancestor symlink；Execute/Validate 另拒绝 source/destination lexical overlap、destination ancestor symlink；Rollback 拒绝双向 overlap 和 quarantine ancestor symlink。cluster normal/race、root full test、vet、纯 Go build 已通过，待提交独立修复。该步仍不提供 native/WAL、operator fence、跨机或掉电证据。

2026-11-27 clean `8d619a6` HashiCorp Meta/Auth product netns/veth normal/race 重绑通过：Meta 19.377s/25.318s、Auth 5.371s/7.160s，均使用真实 race product ELF；覆盖多数派、少数派拒写、替代选主和重启追赶。仅同宿主 Linux，不是跨机/掉电/native-WAL migration/默认 engine 切换。见 `docs/meta-auth-hashicorp-netns-current-8d619a6.md`。

2026-11-27 clean `8d619a6` weighted Meta product netns/veth gate 重绑通过：normal 29.012s、race product+harness 29.897s；三 Meta/三 Data 覆盖 follower/majority loss、minority reject、old leader SIGKILL、replacement 与 restart catch-up，纯 Go/race ELF SHA 已记录。仅同宿主 Linux，不是跨机/掉电/默认 engine 切换。见 `docs/meta-weighted-netns-current-8d619a6.md`。

2026-11-27 离线 Authority migration path guard 已实现：Execute/Validate/Rollback 在 lock/MkdirAll/copy/rename 前拒绝 source/destination/quarantine lexical overlap 与任一路径 ancestor symlink，nested destination 不再可能改写 source，外部 symlink target 不会被创建；authority normal/race、root full/vet/build 均通过。见 `docs/authority-migration-path-guards-20261127.md`。

2026-11-27 显式 weighted batch 本机 durable 复核优化：Apply 完成后用一次 expected-range bbolt read 替代逐 entry View，仍逐项校验 index/Entry/checksum；首个 expected checksum mismatch 保持 `ErrNotLeader`，缺失/损坏 fail-closed。WAL、quorum、Sync、Apply 和确认边界不变，normal/race、root full/vet/build 已通过，未宣称端到端吞吐。见 `docs/raft-batch-durable-range-read-20261127.md`。

2026-11-27 `persistStateLocked` 尾项完整性修复：hard-state-only Update 现在检查 bbolt key 长度/大端 index、Entry index、Kind/Term/size/checksum；合法 JSON 损坏、key/index 错配和非法 entry 均回滚并 fail-closed。新增 checksum/key-index 与 hard-state rollback 回归，`utils/raft` normal/race 通过。见 `docs/raft-persist-tail-integrity-20261127.md`。

2026-11-27 `ReadBarrier` 热路径修复：当 captured `last==Commit` 且首次 committed-term lookup 成功时，将同一 index/term 传入 fresh quorum round，省去一次重复 bbolt `View`/JSON/checksum 读取；target 不同、角色/任期变化或首次 lookup 错误继续原路径并 fail-closed。`utils/raft` normal/race 通过，未宣称端到端吞吐。见 `docs/raft-read-term-reuse-20261127.md`。

2026-11-27 `faf8138` 配置门禁提交后，Auth/Meta HashiCorp netns/veth normal/race 重新通过（7.098/19.115/8.305/24.503s），disk4 隔离目录清理成功；Meta race harness 启动的 product binary 仍纯 Go。证据范围同宿主 Linux，非跨机/掉电/默认生产切换。见[当前门禁](../../docs/meta-auth-hashicorp-netns-current-faf8138.md)。

2026-11-27 HashiCorp static voter config gate 已实现：显式 HashiCorp engine 在 `cluster.Config.Validate` 拒绝零/不等权或越界 Weight、零/越界 Priority、额外 pin、成员 ID 集合漂移和本地 Advertise 不命中 static Raft address；HTTP endpoint 与 Raft address 不做字符串相等。新增正/负控在 `fs/cluster/config_test.go`，普通 `fs/cluster/...` 通过。卷格式、wire、默认 weighted 与 migration 不变。见[记录](../../docs/hashicorp-consensus-membership-gate-20261127.md)。

2026-11-27 当前 HEAD `98b3b9a` HashiCorp Auth/Meta netns/veth normal/race 已重新实测通过（Auth 5.786/7.374s，Meta 16.772/16.918s），真实多进程多数派/少数派拒写/替代选主/重启追赶；范围仍同宿主 Linux，不是跨机/掉电/生产切换。见[门禁](../../docs/meta-auth-hashicorp-netns-current-98b3b9a.md)。

2026-11-27 RPC payload 预检去重已实现：仅本进程 json.Marshal 成功的 request/response 通过私有 rpcOutbound 设置标记，wire/手工帧仍完整 Valid/compact 校验；标准最终 Marshal/HMAC/长度和协议未改。受影响包 normal/race、全量 go test、vet 和纯 Go build 均通过；该步不含正式吞吐资格。见[记录](../../docs/rpc-payload-validation-fastpath-20261127.md)。

2026-11-27 direct.prepare 读证明候选已完成真实门禁/产品/固定三对筛选：候选 NOT_ADOPTED。c1 各侧中位 +1.067184%，c8 +0.138715%，仅1/3 c8 配对正向；4800 measured writes 0 fail、156完整抽样读、首次审计1562 checks/942 refs/0 issues；36DB只读核账无E2E proof命中或整轮Tx减少证明。主树仍26ecde0/1384/e5a，候选留disk4。见[筛选](../../docs/direct-prepare-read-proof-screen-20261127.md)。

2026-11-27 验收措辞澄清：709218d历史百万级与dcdfbae历史旧/新PASS保持各自原范围；OPEN仅指尚未绑定当前HEAD的复验及原未闭合项，不撤销历史证据，不为本次短screen重授资格。 见[范围澄清](../../docs/writerlease-acquire-cohort-screen-20261127.md)。

2026-11-27 A候选NOT_ADOPTED：1392/233a、6prod+5new/663旧test0改完整QA及weighted+Hashi普通/实际race全过；3pairs4800写0fail/156完整sample读/首审1562checks942refs0issues。c1−0.579312%、c8+0.518242%<5%；36DB appTx8399/seq1..4999，Raftseq1..5000/最低Tx5007两侧相同，无实测cohort或整轮Tx减少。主树Go仍1384/e5a，候选从未合入。 见[筛选](../../docs/writerlease-acquire-cohort-screen-20261127.md)。

2026-11-27 B显式weighted batch原语完成，3prod+2newtests，旧661tests0改；1384 canonical e5a/721prod+module/663tests，真实3命令Tx+1，逐条Tx+3与partial-tail错误commit负控均FAIL后恢复。最终raft normal/race、根全量/vet/build及weighted+Hashi普通/实际race全过，生产Authority仍single、无整体提速声明。 见[实现](../../docs/weighted-durable-batch-20261127.md)。

2026-11-27 C未采纳：3pairs×400×c1/c8，−1.625077%/+1.943801%<原5%；4800写0fail、156抽样读、首审1561checks941refs0issues，完整root/真实weighted+Hashi普通及实际race全过。18DB均800singleton/0multi、Tx8399。候选1383dba/3prod+2newtests留disk4；主树1381c14未集成候选。 见[筛选](../../docs/cleanup-gate-cohort-screen-20261127.md)。

2026-11-27 Dwait v2 8000写/8000完整读回0fail，三Meta+Data1公共20s及完整attach/detach严格SDK实际窗内。各目标sync区间并集2.419542/1.486792/2.494154/0.388840s（不可相加当wall）；窗前后Meta2 leader，延迟内核统计关闭。v1漏原pprof marker触发而FAIL/0trace/0全读保留，v2仅两行更正。未定位全差距，无提速声明，见[报告](../../docs/multiwriter-sync-wait-diagnostic-20261127.md)。

2026-11-27 K same-cut ACK 候选 NOT_ADOPTED：c1/c8 各侧中位 −2.579625%/−7.097067%，c8 0/3 正向。候选完整根/产品与首审 PASS 仅对应候选正确性范围，不能覆盖吞吐；首次撤回时主树恢复 H 956d48f 的 Go/module 1379 map 0b016588…b69d8，四 owned 备份和新增测试移 disk4，原件不删。最初恢复门禁TLS双FAIL已由a71f409独立修复，当前1381测试输入/720生产输入同H，原FAIL保留。见[拒绝报告](../../docs/raft-samecut-ack-screen-20261127.md)。

2026-11-27 H956恢复后的root full真实TLS双FAIL推动独立测试fixture修复：必变指纹、明确存活peer/目标证书、Accept后sentinel与owned资源join。生产认证/共识/Sync/格式无改，不能称性能提升；K候选已撤回，其文档暂park后续恢复并重绑定，见[证据](../../docs/hashicorp-tls-rejection-fixtures-20261127.md)。

2026-11-27 H Raft复制交接已真实复现旧route丢即时kick并修复：2prod+1新测试/658旧test零改，1379map0b016588；定向普通/race、独立review及root affected47.332/full44.696/race9 61.379/vet1.216/build3.542全过。原heartbeat兜底仍在；weighted及Hashi普通/实际race产品全过；三对4800写0fail、首审1560checks/940refs，c1各侧中位+1.359%、c8−3.313%，配对中位−0.804%/−4.101%，未证提速；c8成本继续OPEN。首prepare路径FAIL/v2一行修正均保留，0样本重跑。见[记录](../../docs/raft-replication-handoff-20261127.md)。

2026-11-27 U namespace单Tx候选NOT_ADOPTED，从未合入main。基线e4bfb8b，完整候选1385输入；v2根完整/9包race/weighted及Hashi真实普通和实际race均PASS，首审1560checks/940refs/0issues。三对4800measured/0fail，c1+0.1300378%、c8−0.0433595%且仅1/3正向。18DB全case Tx8399→5866、N2533/P865/L1601只证明路由执行，不解释timed性能。原v1 full EADDRINUSE失败与V修复独立保留，见[完整记录](../../docs/namespace-native-atomic-screen-20261127.md)。

2026-11-27 V私有listener factory+原eventual fixture端口所有权已修复：最终target普通/race及忽略factory负控、affected34.474/full14.128(54ok50cached)/race-server42.730/vet0.761/build1.827全按真实结果封存。1378输入map f3557fe8；原U1384 fullFAIL与四产品PASS各保范围，AB0build0timed0audit。 见[端口所有权修复](../../docs/metadata-replica-listener-ownership-20261127.md)。

2026-11-27 R单笔native Authority候选已NOT_ADOPTED并撤回10owned：三对4800 measured/0fail、1553检查/933refs，c1+2.9468407351%、c8+3.8036584807%未过原5%门槛；18DB全case Tx8399→7534/P865仅结构核账。其后真实复现clean17c旧cut/reactivation故障，S只保留2prod+1newtest，1377Go/module与656旧test零改；root affected44.893/full47.532(54ok39cached)/race8 63.495/vet1.132/build3.057全0。实际产品weighted12.514/38.767、Hashi netns17.031/29.006普通/实际race全0清理，409refs；S73index bcd720622d68f881e807625e5c4279d8975167689fac23a952b565dd8f75e8c8，R405index62573b5c2cfbb652539d6a2d75b3a31fe2f787895f367478e06fcfd841493631。无整体性能改善或完整Multi-Writer验收声明。 见[准入修复](../../docs/authority-admission-cut-20261127.md)与[拒绝筛选](../../docs/placement-native-atomic-screen-20261127.md)。

2026-11-27 P publish_commit长锁候选已筛选并拒绝：base6c3e553，5prod/2new/1旧取消test实际owner.done同步适配；局部namespace进展、精确旧路由两点负控、v1/v2根门禁和真实weighted/Hashi普通+实际race通过。六case4800 measured/0fail/156读回、1553检查/933refs仍c1−0.3169277%、c8−4.5500876%、c8 0/3正向，未达预声明screen，NOT_ADOPTED。owned8Go+leaf已撤回，主树1376Go/module与原cc1/clean6c3一致，回退full54/54cached、vet/build通过；P=cpfs-publish-commit-lock-20261127.hl7sdgat/source保留55c完整候选，325index b24a8568eac15e54cd29def8009929da59207697ba18317b05510ef3ae2c642d。当前长锁/convoy仍OPEN；[完整记录](../../docs/direct-publish-commit-lock-screen-20261127.md)。下一显式native域Authority事务优化仅审查，未实现。

2026-11-27 通知式状态锁筛选闭合但未采纳：base cc1eb56，候选3prod+2newtests/656旧tests不改；局部无timer唤醒、两负控、root全门禁和真实weighted/Hashi普通及实际race通过，三对4800写/0失败/156回读/1553检查仍c1−2.157%、c8−1.124%，未达预声明screen。owned6files已撤回，主树1376Go/module与原clean cc1相同，回退后full/vet/build再通过。W实际3000×c1/c8新4trace严格HTTP包络，6000/0fail/155回读、36kRF3逐SHA及36,281项审计；并发等待不是墙钟因果比例。F=/srv/compactfs-xfs/disk4/cpfs-files-state-wakeup-20261127.rk7l7gvg保留完整候选/补丁，W=cpfs-write-wait-diagnostic-20261127.5_j7oksa；[完整报告](../../docs/files-state-wakeup-screen-20261127.md)。P=/srv/compactfs-xfs/disk4/cpfs-publish-commit-lock-20261127.hl7sdgat正在独立实现长publish锁边界，未验/未合入/不得报收益。

2026-11-27 direct.begin在31e6a80基线上完成：3prod/2新tests/1旧test适配，Acquire/签票锁外、非TTL本机pending预算/cleanup/mutation、最终owner/epoch/期限重验、HTTP两门禁锁外等且503/ACK不变。14轮原件保留，384B初始size和服务端取消边界已纠正；root affected19.892/full31.042(54ok45cached)/race8 54.076/vet1.011/build2.617s全0，1376/720Go-module输入不变。真实weighted13.276/37.515、Hashi netns20.896/28.419s普通/实际race全0清理，410artifact；AB3对4800写0fail/156读回/28800物理RF3files，首轮1553checks/933artifacts根重核，c1−0.805%、c8+0.454%，无整体收益。155ref index02e6558e7862e350336b0b1022bca7d5fb825a99f38765833f794a8ba13d2f63，D=kism5kux；见[报告](../../docs/direct-begin-lock-boundary-20261127.md)。

2026-11-27 RPC frameAuthenticator基于5267369（端口handoff独立fix）完成：2prod+2tests，loop方向独占HMAC/完整输入64KiB scratch，旧helpers字节相同，wire/每帧检查/Sync/quorum/RF3不改。root affected2.492/full48.494(54ok43cached)/race8 62.968/vet1.267/build3.419s通过，1373/719输入稳定；产品weighted13.963/39.137、Hashi netns16.849/25.863s普通/实际race全0清理，411artifact根重哈。AB-v2预声明3对×400×c1/c8，4800 measured+5184setup=9984/0fail/156读回，独立首轮1540checks/928artifact PASS且根重核；median c1101.707→103.839(+2.10%)、c8131.015→128.781(−1.71%)，无整体收益。micro512B sign10→1/verify9→0alloc，65536B streaming次数增加必须保留。R=p15owhqb，index58fcdf7a6a5c40051ee401765a6f104492e09ad06f6b0fef8637c900aa23c3e7；原rootrace端口FAIL、v1产品/AB0build0timed、根补核PASS大小写错误均保留；Q/T严格profile/trace窗口INCOMPLETE。见docs/rpc-frame-authenticator-20261127.md/.json。

2026-11-27 ea53bcd 后 RPC candidate 五文件完整 park 到 disk4 cpfs-rpc-frame-auth-20261127.p15owhqb/parked-main-v1（逐 SHA 与 frozen source 相同），其主树 affected/full 已过但 race7 原三进程 helper 首节点 bind EADDRINUSE，原日志保留。独立 listener handoff 修复在 o32sqzun：可选本地 SecureTransport.Listen、父预留 socket/逐子进程继承 FD、原三节点与 target rehearsal 接入，新增实际两次启动/SIGKILL/seq1→2/最后 rebind；原 net.Listen 负控2.416s真实bind失败，修复focused4.569s通过。最终v2 affected43.057/full49.066（54ok42cached）/race8 62.152/rehearsal1.639+3.231/vet1.160/build3.186s全0；1370/718输入逐gate不变，74artifact根复核/index53bad4ae...；JSON runtime-only负控0.634s也精确失败，最终focused4.241s8targets通过。v1整套PASS也保留，完整命令/日志SHA见 docs/hashicorp-listener-handoff-20261127.json；RPC AB v1 0build/0timed，不能报性能收益。

2026-11-27 同RPC post-commit proof已恢复到5027580并完成实现/验证：7生产Go+3新tests，root affected/full54包43cached/race7/vet/build通过；真实weighted+Hashi三Meta三RF3普通/实际race均通过、411artifact复核。AB v3四case3200写0失败，独立1024检查/624artifact（根复核），c1 median104.1535→102.2235(−1.85%)，c8 125.1085→129.838(+3.78%)，没有整体收益。P=/srv/compactfs-xfs/disk4/cpfs-postcommit-proof-20261126.0bhljis1，index SHA9f99d9d39cb39966d1c85e17316d8c77260a130607a01adb402474861d1e82c5；原focused/Hashi失败及AB0timed准备保留。只有weighted无History同Update→原Sync exact-cut省至多一次读quorum，native Sync/第三失败与scope finish撤销保持；主性能差距未解决。见docs/postcommit-quorum-proof-20261127.md。

2026-11-26 独立Hashi dispatch lifecycle修复（48f基线）：同已激活self leader严格Commit>dispatch保留Ready，Node/engineStatus/activate/Transact/View不改。o728qhxs旧负控2.835s精确失败，normal5.511/race10.812通过；root affected33.977/full34.015/race51.846/vet1.464/build3.486全0，full54包21cached；真实Hashi三Meta三RF3 netns20.615/actualrace37.020全0清理，180product artifacts复核。原proof产品race file.sync EOF与baseline单次诊断create EOF分别保留，不能唯一补归因；详情docs/hashicorp-dispatch-readiness-20261126.md。proof14文件仍在0bhljis1/parked-main与source/patch完整，AB0，独立commit后继续恢复。

2026-11-26 在1d92528后独立闭合709百万拓扑errata：im32cuvx audit108输入/62checks0fail，root重哈希108；startup保留三Meta实际1/1/1 priority100/80/60，原MD/raw/summary误写120/100/80、原20PASS未校此维度。旧MD仅加warning且正文逐字节保留，所有历史JSON不改；97worker重算支持原性能值，未重跑产品/百万/binary/sidecar资格。详见docs/multiwriter-cap1m-topology-erratum-20261126.md/.json。下一性能proof实现已在disk4隔离source基于1d92528推进，主树未混半成品。

2026-11-26 fac94af后完成WAL-only Writer Lease staged Apply：RegisterWALOnly+StageApplyFunc/StagedApply，fresh entry+Applied/domain+Hashi marker单笔默认同步Tx，提交后有界delta Publish，native/旧pending/abort/replay保留原路径。精确Tx/提前publish负控失败、六local FSM SIGKILL/真实Close及v1恢复失败原件保留。713生产/1359Go根mod绑定，root affected31.126/full31.321/race44.683/vet0.832/build1.350s全0；weighted真实3Meta3RF3普通12.411/race39.044、Hashi netns21.331/25.964s全0且清理。四case3200写0失败，c1 median106.8115→107.625(+0.76%)、c8 131.853→129.627(-1.69%)，没有整体收益，详见docs/writerlease-wal-atomic-apply-20261126.md/.json。

2026-11-26 在ba6058d后独立修registerNode完整失败扫描固定1s退避为min(heartbeat,1s)，默认5s心跳仍1s，只有合法ACK更新expiry；实际单voter ViewBarrier+认证RPC+Data HEAD负控证明旧代码错过原500ms期限，持续barrier超期仍403/unavailable。两Go文件与最终门禁SHA见docs/node-registration-backoff-20261126.md/.json。长TMPDIR的full失败保留并改短路径。原七包race backup写403没有AuthCode，精准baseline/current各一次PASS不作归因。WAL-only feature仍未commit/AB未开始，两端须包含本步fix。

2026-11-26 在41491ac后独立修复writerlease普通Apply的verified旧seq幂等：主树仅manager6行guard+两旧API测试，基本版本/非零seq/fresh完整校验保留。52vl6rvi实际单voter Hashi原Register/Apply注入失败→raw Last/Committed2 Applied1/FSM1→Close/Open正常New，旧代码FAIL package3.226s，修后普通0.427/race1.451s；forged有效hash不同body仍ErrDiverged。affected35.147+新包5.326/full12.875/race48.176/vet0.956/build1.345s全0；711生产输入绑定三Hashi Meta/三RF3 netns普通22.282/实际race39.315s且清理通过。无性能结论，docs/writerlease-replay-idempotence-20261126.md。

2026-11-26 在73d865e后修复benchmark Meta权重报告：实际generated members读取weight/priority，oldcmp producer与独立verifier严格要求1/1/1及100/80/60，默认矩阵/pins不变；37/46/65项Python、full/vet/build均通过。disk4 oib_n09r真实3Meta/3RF3 smoke 200 measured写0失败、11读回，264 setup共464记录；8 server身份与端口清理，711生产输入绑定。独立2r_b2ypy审计151输入/596checks确认三族14raw+14summary、42Meta误报；历史原件/数值保留，拓扑元数据完整资格撤回。详见docs/benchmark-topology-reporting-20261126.md；当前无性能增益结论，正式写差距仍open。

2026-11-26 weighted leader单条pending将可用Proof本地append+hardCommit从2笔变1笔默认同步事务，远端ACK+待持久self权重够且本机原子成功后才publish，再等原Apply；取消尾部/term/snapshot/Close/缓存所有权覆盖。真实Tx.ID、两错误计票负控、SIGKILL、完整test/race/vet/build和独立3Meta/3RF3产品恢复通过。四case3200写0失败，c1/c8中位观察+10.88%/+5.41%，但raw权重字段硬编码错误，实际12 Meta配置全为1/1/1、优先级100/80/60，raw不改、配置hash另绑，脚本报告修复下一commit；不是正式吞吐/跨机/掉电/groupcommit完成。见[报告](../../docs/weighted-pending-atomic-commit-20261126.md)。

2026-11-26 Meta Files generation修复：runtime捕获固定身份/term/activation，default与动态child共用fresh bound Gate、固定cache epoch和native DirectCommitAdmission；atomic Files/gate bundle让旧服务health不能借新代Active。真实单voter高term换代、未FenceAll且旧durable record仍valid的原RPC被拒；仅skip callback负控实际提交(namespace10→15,size4096→8192)，源码按SHA恢复。affected/full/race/vet/build及独立产品netns普通16.027s/实际race38.109s全过，scope与证据见[报告](../../docs/meta-files-generation-20261126.md)。generic/HTTP/background/dirty owner退役仍open，不是性能资格。

2026-11-26 optional VolumeInfo.PublishCommit/direct.publish_commit 已恢复到1fbe7ab（含3a83753 inventory修复）：fixed/raw 非 append 新对象少一个控制往返，canonical/native fencing/CAS/Sync/RF3 保留。affected/full/race/vet/build 与普通/实际 race 产品 netns 均通过；两组交错诊断 3200 writes/0 failure，中位 c1/c8 观察 +3.80%/+4.31%，仅同宿主小矩阵，未关闭正式性能差距。原 wb3alq0r/hashi-gates race EOF 与完整SHA备份保留，不能称精确归因；正式24.5倍写差距未关闭。见 docs/direct-publish-commit-20261126.md。

2026-11-26 HashiCorp native Apply readiness 独立修复：正常持久 Committed 与 native Applied 的 Pending 差异不再额外把生命周期 Active 关掉；common gate/read barrier/native Apply/Sync/完整 prefix 均保留。确定性新逻辑/旧表达式负控、actual normal/race product netns 与重新执行的 affected/full/race/vet/build 均按预期通过。optional direct.publish_commit 已完整备份至 disk4 cpfs-publish-commit-ab-20261126.wb3alq0r/suspended-feature，待本步 commit 后恢复，未跑 A/B；此前实际 race product baseline WriteAt EOF 失败与网络/进程清理记录保留，具体事件尚无动态归因。见 docs/hashicorp-native-apply-readiness-20261126.md。

2026-11-26 full-suite 发现 HashiCorp target inventory timestamp 幂等缺陷：starting resume 相同 state 因 CreatedAt 跨 UTC 秒被拒；独立修复保留首次文件和 actual published 返回值，fixed focused/旧源码负控、affected/full/race/vet/build 全部按预期通过。原失败 NnL6NUw0/root-gates/full-test.log；native readiness 与 direct.publish_commit 均已完整保存为各自 suspended patch，不混本步。见 docs/authority-hashicorp-inventory-idempotence-20261126.md。

2026-11-26 HashiCorp同live plan native admission增量：原RPC/session/handle与已publish plan在admin Fence前后lookup仍存，原commit必须ESTALE且含ErrStale；Version/Size/Index/Ref、Authority namespace apply watermark和完整正文不变。固定5f82ad6产品真实netns普通20.443s、实际race产品+harness25.887s通过；仅跳过Engine admission负控11.713s精确失败（旧commit成功、水位39→45）。见 [报告](../../docs/hashicorp-native-admission-netns-20261126.md)。只关闭该同宿主因果回归，完整生产rollout/跨机/掉电仍待验。 本步只改三Go测试与证据；主树cmd/server普通/race、full test/vet/pure build通过。

2026-11-26 Authority legacy命令消除重复strict Token遍历，完整初次检查与typed decode/hash/limit不变；240k固定微基准legacy128B/4KiB耗时-39.54%/-33.75%，分配217→115/226→121；真实四有效样本c1/c8中位数只观察+0.70%/+2.51%，不能确认稳定整体收益。两次SDK准备180s超时保留，复用成功轮完整缓存后完成；Sync/quorum/RF3未动。见 [报告](../../docs/authority-command-inspection-20261126.md)。

2026-11-26 正式旧/current 3×2 已闭合：预先固定clean dcdfbae/tree ccc92a2，与legacy f761ef6执行3轮×1k/10k；12 raw/22配对聚合/896,301记录，严格verifier的proof/runtime均PASS，48 PID和48端口清理通过。10k write为91.898 vs2250.352 ops/s，性能仍严重落后；共享主机c=1，不升级扩展性、100k/1M对照或跨机/掉电。见 [报告](../../docs/old-singlewriter-dcdfbae-qualification-20261126.md)。本步仅发布证据，产品无变更，全仓test/vet/build及链接/JSON检查通过。

2026-11-26 HashiCorp paused-writer真实产品netns回归完成（本步提交以git log为准，产品源码固定父提交e7749eb）：RF3 publish后暂停，旧leader veth隔离+owned SIGKILL；replacement产品health后单次fresh List在旧Expires前证明Fence2→3/Epoch7→8/旧record消失，同inode/range新writer获得更高Fence并实际RF3+mapping提交读回，旧leader同state重开追赶。纯Go17.665s、实际-race产品+harness29.953s通过；跳过后续FenceAll的隔离负控在旧Expires前约28秒FAIL。前两fixture错误（双scheme、早于Files publication查询）原样保留并修正。受影响normal/race、全仓test/vet/pure build通过，网络/产品自有资源清零。只新增tests，接口/卷格式/Sync/RF3未变；旧ESTALE非native Validate，完整rollout/跨机/掉电/正式性能仍开。详见docs/hashicorp-paused-writer-netns-20261126.md。

2026-11-26 weighted Raft有界decode cache实现：每次DB.View/Get当前WAL，index+整份raw逐字节相同于已完整验证owned快照才复用；Data miss/hit独立，8项/1MiB，不改写盘/ACK/格式。两组400×c1/c8真实进程相对5d3c3b1吞吐median观察+14.56%/+17.68%，800成功/轮0失败、RF3相关/抽样/owned清理通过。focused0.220s，raft/Authority normal12.830/30.630s、race15.745/41.548s，full test/vet/build均exit0；515k固定microbench保留cold+4%–8%成本。20s CPU entryOptional2.54→0.67s、GC4.86→5.72s不能说整体GC下降。见 docs/raft-entry-decode-cache-20261126.md。

2026-11-26 direct.prepare阶段拆分实现：短s.mu准入/预占pending+mutation，Store/签票锁外且无f.mu；最终重验session epoch、handle/file、lease/durable指针/代数/两期限，未安装Prepared由调用方锁外释放，lookup共用4096预算。Quiesce等已准入处理完成，Close先RPC join；最终commit durable Validate未动。44d1591→候选四轮各800成功/0失败、RF3 SHA相关/抽样读回/owned清理通过，wall中位数观察+0.91%/+1.10%，无吞吐收益；旧路由负控无关GetAttr 1s超时FAIL，修复focused PASS。files focused0.685s/整包12.615s/race30.800s及全仓test/vet/build均exit0；见本步docs/direct-prepare-lock-boundary-20261126.md。

2026-11-26 有界精确 cleanup 已实现：ReleaseBatch 最多64条，一次Authority prepare匹配完整token，单目标v1、多目标既有v2；files Acquire前预占MaxPlans预算，active/queued/in-flight共享，单worker立即处理既有积压，enqueue+5s最早期限，Close封队/join。受影响normal/race及全仓test/vet/build均通过。普通两组400×c1/c8 A/B均800单条释放，无可辨识收益；真实32-plan session.close三Meta各从32命令合为1条，32目标/0剩余/fence不变。见 docs/lease-cleanup-batch-20261126.md。

2026-11-26 files.Close等待durable lease cleanup已修复：RPC/reaper排空后在状态锁内建立一次releaseDone，锁外按ctx等待，再可取消重拿锁清理storage；waiter只Wait/close channel，无权稍后关闭文件。真实direct.abort/Acquire后失败RPC+可控lease替身旧函数负控两分支各1s超时失败，修复focused/files normal/race与全仓test/vet/build通过；底层ReleasePrepared/reference.Close/CloseLocal仍可能不响应ctx。见 `docs/server-close-lease-cleanup-deadline-20261126.md`。

2026-11-26 a30b97c独立git archive源码补跑HashiCorp组装：Meta启动/故障接管8.154s、Auth6.079s PASS，CGO0/disk4短TMPDIR。测试进程内三服务实例+真实mTLS TCP，不是独立OS三进程、SIGKILL、跨机或掉电；原log保存在Auth batch诊断根hashicorp-meta.log/hashicorp-auth.log。

2026-11-26 external Auth bounded批签票已实现：`token.issue.batch` / Server.IssueBatch / Client.IssueBatch为1–16项，一次fresh gate后同一snapshot重验caller与每grant policy/expiry/v3；Raft Meta一次ViewBarrier内调一个RPC。失败/取消/错数无任何scalar/local重试，旧Auth拒绝batch，部署先Auth后Meta。相对3a7a1dc两组交错400文件×c1/c8，median wall观察缩短3.87%/5.46%，每轮0失败、RF3对象SHA相关性/抽样读回及owned cleanup通过。Auth/server normal/race与full test/vet/build通过；首轮test fixture编译错误已修复并保留日志。仍5个application command，详见 `docs/auth-grant-batch-20261126.md`。

2026-11-26 Raft Meta RF3 direct grants 接入 `cluster.BatchIssuer` / `files.ServerConfig.IssueBatch`：一次 fresh Authority.ViewBarrier 内用 raw signer 签三份独立精确票，default/child namespace 共用；nil 保留逐票路径，失败/取消/错数量拒绝整批且不重试。两组交错各400文件×c1/c8真实多进程诊断，0失败、RF3对象SHA相关性与抽样读回通过，median wall观察缩短1.27%/3.31%，不是正式性能资格。normal/race、全仓test/vet/build均通过；external Auth仍3次RPC。见 `docs/meta-rf3-grant-batch-20261126.md`。

2026-11-26 更正此前性能归因口径：47次是 `de05922` 的 Meta leader 固定路径代码推导（含异步lease release、不含Data），89b12f9删除Placement两次隐式同步后相应固定基线为45；不是端到端总次数。a.gate会串行化提交，但仅凭计数不能证明全部延迟因果。create后续Sync还承担健康/领导权检查，本轮保留；下一步external Auth batch，再评估减少命令/持久事务。

2026-11-26 Data inventory 单条快路径已提交：`collect` 在队列没有第二条时直接提交，不等待 1 ms 合并窗口；有第二条时保留原窗口。receipt 仍等待同步 bbolt 事务完成，group commit 语义、payload fsync、RF3 receipt、quorum 与 fencing 不变。同 harness 100 次 256 B 实测 c=1 无变化、c=8 在噪声内，不宣称端到端收益；详见 `docs/data-inventory-singleton-fastpath-20261126.md`。

2026-11-26 性能归因（当前 HEAD）：一次 256 B 新文件写串行产生 5 个 Authority/Raft command（create、lease acquire、placement publish、namespace commit、异步 lease release），每个 command 在 Authority 与 weighted Raft 各两次 bbolt 事务，每次 bbolt 事务默认两次 fdatasync；代码推导固定路径约 47 次 fsync/op，与 trace 47–49 次一致。c=1 P50 15.4 ms、c=8 P50 88 ms 的主因是 a.gate 串行化这 5 个 quorum 提交，而不是 Placement 索引。下一步按低风险顺序消除冗余 barrier（create 已持久却标脏、三份 RF3 grant 各自执行一次 quorum Check），再评估 Raft append group commit。

2026-11-26 rollout `rollback_in_progress` crash resume 已实现并单独提交：Authority destination 缺失时用只读 `ValidateQuarantinedAuthorityMigration` 复验 quarantine 内的 canonical manifest、engine marker、stable cut 与 migration stamp，并与 durable `AuthorityMigrationID`/destination 比对；native destination 缺失时要求 quarantine manifest 同一 migration，`target_installed`（rename 后 phase 未写窗口）先按 size/mode/SHA-256 复核 domains 再补写 `rollback_closed`。两者都缺失、身份不符或字节被替换均 fail closed。受影响 normal/race、全仓 test/vet/build 通过；仍无跨目录原子性、真实 operator drain/fence、跨物理机和掉电证据。详见 `docs/migration-rollout-quarantine-resume-20261126.md`。

2026-11-26 performance：Placement 活动库/快照重开改为 `NoSync: true` + 唯一显式 `syncIndex`，只删除本机索引冗余同步；100 次 256 B 静默 A/B 为 c=1 1.615789→1.616 s、c=8 1.266681→1.316 s，无可辨识收益且 c=8 轻微回退，不宣称 PASS。真实 leader trace 仍约 49.5 fsync/op，其中 Authority 21.8、weighted Raft 21.8、Namespace 4.7、Placement 1.3；主要瓶颈是每个逻辑写串行产生多个 Authority/Raft 持久命令，不是 Placement。详见 [Placement 单屏障](../../../docs/placement-index-single-barrier-20261126.md)。

2026-11-26 rollout command environment binding 已提交：外部 stop/fence/start/confirm/rollback argv 将先移除继承的 coordinator-owned `CPFS_MIGRATION_*` 重复键，再注入当前 durable phase/IDs/destination/evidence paths；新增 exactly-one 环境负控。待受影响普通/race、全仓 test/vet/build 后单独提交。

2026-11-26 source-cut binding 已提交：target proof 先复用 canonical `MigrationBundle.Authority.Source` 再校验 Meta/Auth evidence；rollback 只重验 prepared Authority manifest，避免触碰 HashiCorp post-start inventory 语义。已补 wrong-source-cut 负控，待受影响普通/race、全仓 test/vet/build 后单独提交。

2026-11-26 本步提交 已提交 rollout evidence 语义绑定：`cmd/cluster` 对 Meta/Auth 使用 `MigrationFenceEvidence` v1（kind/phase/三类 ID/destination/嵌套 quiesce proof），native 使用 `MigrationDrainEvidence` v1（kind/phase/三类 ID/destination/drained/payload）；confirm/rollback 先 canonical 解码和语义绑定，再复核 SHA-256。`cmd/server migration-fence` 在完整 fencing 环境下保持裸 stdout、仅 evidence 文件写 wrapper；无该环境继续裸文件兼容。此修复只关闭任意字节、旧 ID、Meta/Auth 互换 replay，不证明 native/WAL、跨节点 drain、跨物理机、掉电或生产默认切换。

2026-11-26 `953e70b` rollout binding 已在 disk4 隔离 TMPDIR 复跑：cmd/cluster 外部 argv helper 的 fencing/retry/HashiCorp target identity 组合 0.086s，cmd/server Auth path/phase/identity/evidence symlink 组合 0.012s；仅是同宿主 coordinator 与本地 HTTP 证据，不含真实 stop/start、native drain、跨机或掉电。详见 `docs/migration-rollout-binding-run-20261126.md`。

2026-11-26 migration-fence rollout binding 已完成：fencing phase 自动选择 Meta/Auth evidence path，显式路径与环境路径必须一致，response 的 migration/authority/native IDs 必须匹配 rollout 环境；不匹配不会写 stdout/evidence。受影响 cmd/server 测试通过；该步仍不生成 native drain、跨节点/跨物理机、掉电或生产切换证据。

2026-11-26 current `dac78fe` 的 Auth/Meta HashiCorp netns/veth gate 已复跑：普通 6.704s/10.086s，race harness 6.766s/11.358s，均 disk4 隔离、owned namespace/process 清理干净。Meta race harness 启动的 product binary 仍是纯 Go，因此不把它写成 product binary race 资格。该证据仅限同宿主 Linux 网络；operator stop/fence/start/confirm/rollback、native/WAL、跨物理机和掉电仍未闭合。详见 `docs/meta-auth-hashicorp-netns-dac78fe.md`。

2026-11-26 `migration-fence fence --evidence-file` 已把成功的 Meta/Auth authenticated response 原子发布为 0600 evidence：文件 fsync、rename、父目录同步后 stdout 与文件字节一致，最终 symlink/非 regular 路径拒绝。真实 AuthServer path/NodeID/admin 回归、Auth/Meta HashiCorp 三节点命令层门禁（disk4，纯 Go）通过；这些仍是同宿主证据，native drain、跨节点/跨物理机、掉电和生产切换未闭合。

2026-11-26 `migration-fence --service auth` 已接入 Auth authenticated control RPC：`--server`/`--gw` 解析到 `/v1/auth/control`，RPC NodeID 固定为 `auth`；Meta 默认路径保持不变。cmd/server 与 cmd/cluster 普通/race 回归通过，验证了同宿主 HTTP 路径、admin principal 和 method。该步不证明 Auth/Meta 跨节点 drain/fence、跨物理机网络、掉电或生产切换；下一步继续真实 operator stop/fence/start/rollback 与 HashiCorp 生产边界。

2026-11-26 Authority serialized weighted/HashiCorp apply now reuses the decoded command's already validated hash when entering the journal store, avoiding one duplicate full-payload JSON marshal. Ordinary `storeEntry`, `storeCommittedEntryWithStatus`, and `applyRaftEntryTx` wrappers retain fail-closed hash checks; malformed payload, commit/abort wire bytes, replay, quorum, native Apply and confirmation boundaries remain unchanged. Same-host local bbolt benchmark ranges were checked 8.85–9.06 ms/12.10 MB/113 allocs versus validated 7.60–7.74 ms/10.68 MB/109 allocs for 1 MiB; this is not end-to-end qualification. Focused normal/race and full test/vet/build gates pass. See `docs/authority-entry-hash-hotpath-20261126.md`.

2026-11-26 `4fbd34c` makes Data transfer scratch buffers borrow a bounded process-local 64 KiB `sync.Pool` in server PUT/GET, Forwarder responses, and maintenance verification. The pool carries no object references/request state (its backing array may retain scratch bytes) and `defer` returns it after copy completion; descriptor-first publication, fsync, receipt, quorum, fencing, cancellation and client-owned response buffers are unchanged. A disk4 same-host 512 KiB GET microbenchmark moved from median 435546 ns/op, 744582 B/op, 206 allocs/op to 426066 ns/op, 702336 B/op, 205 allocs/op; this is not RF3, cross-host, crash or formal performance qualification. Data normal/race, full test, vet and build gates passed. See `docs/data-transfer-buffer-pool-20261126.md`.

2026-11-26 After `6e25b31`, the real three-member target-state rehearsal was rerun under `/srv/compactfs-xfs/disk4` and passed in 1.166s (`CGO_ENABLED=0`) and 2.223s (`CGO_ENABLED=1 -race`). It covers same-host mTLS materialize/restart/leader-kill/replacement/quarantine only; cross-host, power-loss, native/WAL conversion and production default-engine cutover remain open.

2026-11-26 HashiCorp rollback partial-quarantine retry now compares existing quarantine member records against the published destination inventory before accepting idempotent completion; a tampered `raft.db` regression rejects and a restored member retries successfully. Public inventory-free quarantine behavior remains unchanged, and per-member publication is still non-atomic. See `docs/authority-hashicorp-quarantine-inventory-binding-20261126.md`.

2026-11-26 native migration source inspection/hash/copy now use stable regular-file descriptors; Linux binds the final component with `O_NOFOLLOW|O_NONBLOCK`, while non-Linux keeps the lstat fallback, and post-read size checks fail closed. Manifest SHA/size/mode/staging semantics remain unchanged. This is local source binding only; native/WAL conversion, operator fencing, cross-host and power-loss evidence remain open. See `docs/native-source-fd-binding-20261126.md`.

2026-11-26 `migration-fence --fence-file` now reuses the bounded stable-FD reader used by target-state maps; Linux rejects final symlinks with `O_NOFOLLOW|O_NONBLOCK`, and strict duplicate/unknown/trailing JSON checks remain. This binds only the local input before the authenticated fence RPC; operator drain, cross-node fencing, cross-host and power-loss evidence remain open. See `docs/migration-fence-file-fd-binding-20261126.md`.

2026-11-26 `cmd/server` target-state directory maps now use a bounded stable-FD reader: Linux opens with `O_NOFOLLOW|O_NONBLOCK`, validates regular/1..64 KiB and rechecks size after read; non-Linux keeps final symlink precheck. Canonical/duplicate/trailing JSON behavior is unchanged. This binds local operator input only; service drain/fence, cross-directory, cross-host and power-loss evidence remain open. See `docs/migration-target-state-map-fd-binding-20261126.md`.

2026-11-26 post-start HashiCorp rollback gap fixed: rollback proof version 3 may bind `target_state_inventory_sha256`; after `TargetServing=false` and `AcceptedWrites=0`, rollout re-inspects target members. Unchanged member digest reuses the pre-start inventory; changed Raft metadata requires matching proof digest and is published to a separate `.rollback` inventory before quarantine. Version 2 remains compatible only for unchanged state. Synthetic changed-raft.db regression passes; this is local lifecycle binding, not cross-directory/host/power evidence. See [post-start rollback inventory](../../../docs/migration-rollout-post-start-inventory-20261126.md).
2026-11-26 target-state lifecycle rehearsal 已在 disk4 隔离目录通过：真实三成员 mTLS Authority 先提交两条 entry 和 snapshot，停止后由 `ExecuteHashiCorpTargetStateMigration` 物化三份 state，重启并验证 cut，SIGKILL leader 后替补 term 前进，停止后以 post-run inventory 逐成员 quarantine rollback；1.06s，`CGO_ENABLED=0`。这是同宿主 loopback 的生命周期证据，不是跨物理机、掉电、native/WAL 转换或生产默认引擎切换资格。target `incarnation` 修正为同一 Authority generation，可由静态投票成员共享，NodeID/address/PeerNodeID 才是成员唯一键。详见 [target-state lifecycle rehearsal](../../../docs/authority-hashicorp-target-rehearsal-20261126.md)。
2026-11-26 HashiCorp target-state materialization now streams source regular files through bounded stable FDs and checks source size after copy; staging, fsync, rename, and inventory semantics remain unchanged. This only hardens local source binding, not cross-directory/host/power migration.
2026-11-26 HashiCorp runtime bootstrap marker reads now use the bounded stable-FD helper shared with identity; absent markers retain the existing decision, while final path replacement fails closed on Linux. WAL/bootstrap semantics and cross-host/power limits are unchanged.
2026-11-26 native migration manifest decoding now uses the bounded stable-FD reader with its existing 256 KiB limit; Linux rejects final symlink/path replacement inputs and missing errors remain compatible. This does not add native/WAL conversion or cross-host/power evidence.
2026-11-26 rollout durable state reads now use bounded stable FDs with Linux `O_NOFOLLOW|O_NONBLOCK`; missing state keeps `exists=false`, and symlink/path replacement state fails closed. This does not prove service drain/fence, cross-host transfer, or power-loss recovery.
2026-11-26 rollout source inventory digest now hashes the canonical object returned by the stable validated loader, removing the second path read and preserving the persisted SHA. This only binds local rollout input bytes; it does not prove operator drain/fence, cross-host transfer, power loss, or production cutover.
2026-11-26 RPC `frameMAC` 小 payload 热路径改为一次长度前缀混合字段 buffer，超过 64 KiB 保留流式路径避免复制，保持 `cpfs-rpc-v1` 字节协议；旧/新同机纯 Go 受控 microbenchmark 约 2.106–2.124us、864B、36 alloc 降至 1.291–1.325us、832B、8 alloc。`TestFrameMACMatchesByteFields` 逐字节回归通过；该数字只测 HMAC CPU/分配，不是端到端性能资格，详见 `docs/rpc-frame-mac-hotpath-20261126.md`。

2026-11-26 `MigrationRollout` 的 Linux stop/fence/start/confirm/rollback 外部命令现在各自运行于自有 process group，超时/取消杀整个 group；真实子进程/孙进程回归普通与 race 通过，成功命令行为由既有 rollout 测试覆盖。非 Linux 保持便携取消路径；该增强只处理本机命令残留，不证明服务 drain、跨节点 fence、跨物理机或掉电，详见 `docs/migration-rollout-process-group-20261126.md`。

2026-11-26 rollout evidence reader 改为 Linux `O_NOFOLLOW` + 稳定 fd 的 bounded read，拒绝 final symlink/非 regular/超界文件并复核读取期间尺寸；symlink 负控通过，proof SHA 不再依赖 path 竞态窗口。非 Linux 仍是 lstat 前置检查；这只加强本机证据绑定，不产生 operator drain/fence、跨机或掉电资格，详见 `docs/migration-rollout-evidence-fd-20261126.md`。

2026-11-26 placement Publish 已去掉 serialized mutation 后仅为重建同一 canonical record 的本地 bbolt View，直接返回已验证 Prepared record 的受保护副本；三副本/receipt/fencing/Sync/authority 边界不变。真实 bbolt 回归确认一个可写事务与返回副本隔离；disk4 `BenchmarkRF3LocalHTTPPut` 纯 Go 1s×5 中位数约 1.500947ms/1107 alloc 降至 1.475214ms/1062 alloc。该 A/B 只是同机 loopback 微基准，不是端到端性能资格，详见 `docs/placement-publish-readback-hotpath-20261126.md`。

2026-11-26 old-singlewriter formal verifier 静态回归修复：2×2 fixture 构建后恢复默认 3×3 全局再调用 `verify()`，并断言验证后状态恢复，避免测试预置模块矩阵掩盖 verifier 未读取声明配置；`PYTHONDONTWRITEBYTECODE=1 python3 -B scripts/verify-old-singlewriter-formal_test.py` 61 项通过。该修复只覆盖 verifier 测试，不产生新的 old/current 性能资格。

2026-11-26 新增 Auth HashiCorp netns/veth gate：`TestAuthHashiCorpNetworkIsolationNetNS` 以三个真实 AuthServer 子进程覆盖单 follower 隔离多数派提交、双 follower 丢多数派拒写、替代选主、旧 state 重启及 `Last/Committed/Applied/HeadHash` 追赶；`CGO_ENABLED=0` 约 5.97s、`-race` 约 7.14s 均 PASS，disk4 临时根和 owned namespace/process 清理干净。该证据仍仅限同宿主 Linux，不覆盖跨物理机、掉电、native/WAL 或生产 rollout，详见 `docs/auth-hashicorp-netns-20261126.md`。

`9071aae` clean binary 的 disk4 smoke 已复跑：33 stages、`success=true`、0 failures，owned process/namespace 清理干净；报告/summary SHA 为 `a6279e6b…15cd20864` / `ea8b8adc…8c2bd578e95`，binary SHA 为 `7fd94d37…319a0bf02`。结果仍只绑定同宿主 loopback 组合正确性，不是端到端性能、跨物理机、掉电或生产资格。

2026-11-26 `6b5fe12` Data 变更后的 product HashiCorp netns/veth gate 已复跑：`TestMetaHashiCorpNetworkIsolationNetNS`
13.766s PASS，三 Meta/三 RF3 Data 的多数派、少数派拒写、替代选主、旧 leader 重开与 tail 追赶通过，owned
namespace/process 清理干净；binary SHA `7d9b4050…e856edf4`。该证据仍限同宿主 Linux，不覆盖跨物理机、掉电、
native/WAL 或生产切换，详见 `docs/meta-hashicorp-netns-20261126.md`。

2026-11-26 `6b5fe12` clean binary 的 Data inventory group commit smoke 已真实完成：disk4 隔离目录 33 stages、
`success=true`、0 failures、owned cleanup `still_running_owned=[]`；report/summary SHA 为
`b4e64767…17d2d7b` / `64441dfe…4bdd17f08d`，binary SHA 为 `7d9b4050…e856edf4`。write-c1/c2 为
15.785s/13.432s、append-c1/c2 为 14.984s/14.033s；该轮只绑定同宿主 loopback 正确性/无明显回归，
不构成端到端吞吐、跨物理机、掉电或生产资格，详见 `docs/multiwriter-inventory-group-smoke-20261126.md`。

2026-11-26 Data inventory catalog 已接入有界本地 group commit：并发 `recordInventory` 最多 256 条/1ms
合并一次 bbolt Update，调用者等待该 durable transaction 后才允许 receipt；descriptor-first、payload fsync、
RF3 receipt、Meta quorum、fencing 和跨进程边界不变。disk4 临时 32 并发 catalog microbenchmark：父 `ccdb992`
为 2.496699ms/op、32 commits/op，当前 2.096512ms/op、1 commit/op；该数据不是端到端吞吐资格，详见
`docs/data-inventory-group-commit-20261126.md`。

2026-11-26 rollout CLI 文档已同步三条 evidence flag 与 `CPFS_MIGRATION_*_EVIDENCE_PATH` 环境变量；实际 proof 仍由
外部 operator 产生，协调器只重读文件并校验 SHA-256。

2026-11-26 rollout proof evidence binding 已接线：`MigrationRolloutConfig`/CLI/TOML 要求 Meta/Auth/native 三个独立
证据路径，confirm/rollback command 通过环境变量写文件；target/rollback proof 接受前重算 bounded regular
non-symlink 文件 SHA-256，缺失、替换或不匹配 fail closed。cmd/cluster 普通/race、cmd/server CLI/TOML 与 tamper
cmd/cluster、cmd/server 普通/race、全仓 test/vet/build 均已通过；这只绑定字节证据，不制造 quiesce/fence/native/跨机证明。

2026-11-26 current `48992ca` HashiCorp netns/veth 多数派门禁已真实复跑：Authority-only 1.456s，product 三 Meta/三
RF3 Data 11.991s，均 `CGO_ENABLED=0`、disk4 隔离根；single follower 隔离继续提交、双 follower 丢多数派拒写、
旧 leader 替代与重开追赶通过；race harness 对应 2.671s/13.112s（product spawned binary 仍纯 Go），owned namespace/bridge/process 清理干净。该证据仍只限同宿主 Linux，不覆盖跨物理机、
掉电、native/WAL target-state 或生产切换，详见 `docs/meta-hashicorp-netns-20261126.md`。

2026-11-26 `VerifyCredentials` 已改为 `strings.Cut` 加小 grant 前序重复检查，大于 8 对象仍使用 map；token MAC、
过期、epoch/incarnation、节点 scope 和 fencing 语义不变。单对象微基准约 9.377–9.434µs/2552B/45 alloc 降至
9.284–9.305µs/2520B/44 alloc；仅为认证 CPU 微基准；受影响包普通/race、全仓 test/vet/build 均已通过。

2026-11-26 current `83d1415` 的 Local sync smoke 已真实完成：33 stages、`success=true`、0 failures，owned
cleanup `still_running_owned=[]`；report/summary SHA 为 `4d267373…89eb1` / `99940493…3cb8d`。主要 wall
time 为 seed-smoke-data 13.098s、write-c1 15.034s、write-c2 13.332s、append-c1 13.731s、append-c2
14.182s。该轮只绑定 disk4 单宿主 loopback 的正确性/无回归，不是正式吞吐、跨物理机、掉电或生产资格；详见
`docs/multiwriter-local-sync-smoke-20261126.md`。

2026-11-26 Local backend directory barrier 已接线：同一进程同一对象目录中，已完成 link/rename 且在同一代捕获的
请求共用一次 `SyncDir`；同步期间到达的请求等下一代，失败整代返回错误并可重试。文件/source `Sync`、原子
发布、RF3/quorum/fencing 不变。32 并发同目录临时 workload 的 strace fsync 由父实现 75/77/77 降为当前 49/49/49
（只为 syscall 局部 A/B，不是端到端资格）；backend 普通/race 已通过，完整门禁待提交前执行。

2026-11-26 `requestMAC` 已改为一次长度前缀 text buffer；原始 HMAC 字节格式未变。临时微基准约
1.814–1.819µs/792B/27 alloc 降至 1.287–1.293µs/768B/8 alloc；`VerifyRequest` 约 13.0µs/73 alloc
降至 12.35µs/54 alloc。仅为本机认证 CPU 微基准，需完成普通/race、全仓门禁后再提交，不能外推 RF3/quorum/Sync。

2026-11-26 current `815dde1` 的 disk4 smoke 已真实完成：33 stages、`success=true`、0 failures，owned cleanup
`still_running_owned=[]`；report/summary SHA 为 `8b55a58c…8457b` / `b25b5fdf…ba34`。seed-smoke-data
12.883s、write-c1 14.883s、write-c2 13.382s、append-c1 13.882s、append-c2 14.133s。该轮只绑定单宿主
loopback、无 pprof、disk4 隔离目录的正确性/无回归观察，不是正式吞吐、跨物理机、掉电或生产资格；详见
`docs/multiwriter-smoke-20261126.md`。

2026-11-26 `meta.ApplyReplication` 已把新序列 marker 读取、序号判断、payload 解码和 edits/marker 写入合并到同一 `Engine.Update`，避免正常复制 apply 先 View 再 Update；旧序号坏 payload 仍跳过解析但照常 native Sync，Sync failure/retry、幂等与取消回归保持。fs/meta、fs/replica、Authority 普通/race 通过；暂无端到端吞吐资格。

2026-11-26 weighted Authority proposal completion proof 已实现：`utils/raft.ProposeInTermProof` 在 proposal gate/state mutex 内返回 index/term/applied/leader/ready，weightedTransact 删除 proposal 后完整 `Status()` 读取；term/leader/ready 不一致仍 fail closed，旧 Propose API 保持。utils/raft 与 authority 普通/race 通过；暂无端到端吞吐资格。

2026-11-25 本步完成 placement `preferRegion` RF3 读路径优化：固定最多三个副本用 Registry 匹配后的稳定布尔分区，去掉 map、复合 identity 字符串和通用排序；区域/健康/incarnation 与持久映射语义不变。合成基准约 444–445ns/5 alloc 降至 150ns/1 alloc；仅为 microbenchmark，不是 RF3/网络吞吐资格。受影响 placement 定向测试已通过，完整门禁待本步提交后执行。

2026-11-25 本步完成 placement `validateRecord` RF3 重复检查热路径：固定最多三副本改用有界前序比较，校验语义不变。合成基准约 982–989ns 降至 897–899ns，分配保持 337B/3 alloc；仅为 microbenchmark，不是 RF3/placement 吞吐资格。受影响 placement 普通测试通过；完整门禁待本步提交后执行。

2026-11-25 本步完成 Data Client 单入口 GET 直通：单一已验证 endpoint 跳过候选 goroutine/channel/WaitGroup，保留响应身份、长度、XXH3、取消、body Close 与 slot 边界。当前本地 HTTP microbenchmark 约 440–445µs/op，相比旧 449–451µs/op，减少 8–10 alloc/op；仅为 microbenchmark，无正式吞吐资格。受影响包普通/race 通过；完整仓库门禁待本步提交后执行。

2026-11-25 本步已提交：durable HashiCorp rollout state 绑定 canonical source inventory SHA-256；starting/stop/fence
恢复前重新校验，source 替换会 fail closed。新增真实三成员 fixture 覆盖篡改后拒绝、恢复后重试；受影响普通/race、
全仓 test/vet/build 均通过。

2026-11-25 只读审查 `/root/compactfs-authority-engine2`：worktree clean，分支 `feat/authority-hashicorp-engine`，HEAD
`7dd4e39`，包含 HashiCorp Authority runtime 文档/实现历史但无未提交接线；未 cherry-pick、未修改该 worktree。

2026-11-25 current `87de481` 在 durable target-state rollout 接线后复跑真实 netns/veth：Authority-only 三节点
1.45s，三 Meta/三 Data product 10.03s，纯 Go、disk4 隔离根，owned namespace/bridge/process 清理完成。结果只
绑定同机 Linux 多数派/少数派/替代选主/追赶，不覆盖 target-state transfer、跨物理机网络、掉电或生产切换。

2026-11-25 本步已提交：durable `MigrationRollout` 接入 HashiCorp source inventory/map。它在 `starting` intent
落盘、旧服务 stop/fence 后调用 `ExecuteHashiCorpTargetStateMigration`，复核三成员 destination inventory 后才
start；rollback proof 后调用 target-state quarantine，再处理 Authority/native rollback。隔离测试覆盖 start 中途
失败重试、三成员 materialize、rollback；受影响普通/race、全仓 test/vet/build 均通过。仍不宣称跨目录、跨物理机、
掉电或正式生产切换。

2026-11-25 本步已提交：`cmd/server` 新增 `migration-target-state transfer|rollback`。它复用 canonical
target manifest/inventory 与 NodeID→state-directory map，直接调用 Authority transfer/rollback wrapper，
支持 JSON/TOML 输入、部分发布重试和 quarantine；不启动服务、不执行 fence、不复制 native 或 WAL/snapshot。
受影响普通/race、全仓 test/vet/build 均通过；不把命令层接线写成三节点、跨物理机、掉电或生产切换 PASS。

2026-11-25 本步已提交：HashiCorp target-state transfer wrapper 已实现于
`fs/cluster/authority/hashicorp_state_transfer.go`。它重新加载 canonical target manifest/source inventory，
复核三成员 source，调用既有 per-member materializer，NOREPLACE 发布 destination inventory；rollback 按 inventory
校验仍在场成员并 quarantine，保留 inventory、可重试。普通/race、全仓 test/vet/build 均已通过；不改 Authority DB executor、
不做跨目录事务/WAL 转换/启动 Raft。详见 `docs/authority-hashicorp-state-transfer-20261125.md`。

2026-11-25 本步已提交：HashiCorp rollout 已接入 fail-closed target preflight。`ValidateMigrationBundleWithHashiCorpTarget`
要求 canonical target manifest、inventory 和 NodeID→state-directory map，重新检查每成员 identity/configuration、
completed bootstrap marker、非空 raft.db、snapshots 与 SHA-256；durable rollout state 持久 target migration ID/digest，
resume/start/target-proof 前拒绝目标替换。CLI/TOML 新增三个 target 输入并拒绝非 canonical map。普通/race、全仓 test/vet/build 均已通过；
该步不导入/转换 WAL、不启动 Raft、不提供跨机/掉电/生产迁移资格。详见
`docs/authority-rollout-target-preflight-20261125.md`。

2026-11-25 当前 `7ae727a` 完整 HashiCorp 产品 netns/veth 门禁通过 10.17s：三 Meta/三 Data，少数派拒写、
替代选主和同 state 追赶均通过，owned namespace/bridge/process 清理干净。证据仍只绑定同机 Linux，
不覆盖跨物理机、掉电或生产迁移。

2026-11-25 `7ae727a` RPC frame-size smoke 复测完成：disk4 隔离目录 33 stages、0 failure、12/12 profile、
owned 进程清零；write-c1 66.959 ops/s、append-c1 73.029、randomwrite-c2 83.983。与旧单轮差异只记无明显
回退，不作端到端收益/性能资格结论；原始目录 `/srv/compactfs-xfs/disk4/compactfs-pprof-dai2hxe1`。

2026-11-25 RPC frame size 热路径已优化：常见可打印 ASCII 控制帧的 `fitsFrame`
用无分配精确长度计算跳过入队前重复 `json.Marshal`，转义字段/非法 RawMessage
回退标准库；微基准约 360ns/0 alloc 对比 1.08us/502B/2 alloc。最终 writer
仍 marshal、HMAC、限流和持久/共识边界不变，不能把微基准写成端到端性能 PASS。

2026-11-25 current `07f882a` Authority-only HashiCorp netns/veth gate 已重跑：
disk4 隔离根下普通 `CGO_ENABLED=0` 通过 1.441s，`CGO_ENABLED=1 -race`
通过 2.502s；测试自有 namespace、bridge 和临时状态均已清理，父 harness
目录为空。该证据只绑定同机 Linux，跨物理机网络、掉电和生产迁移仍未闭合。

2026-11-25 current `e50fd9d` 隔离 disk4 smoke pprof 已完成：33 阶段 `success=true`、12/12 profile 完整、owned 进程清零。Data leader 样本主要是 `Syscall6`/`Local.PutImmutable` fsync；Meta leader 主要是 JSON、weighted Raft/bbolt 与 GC/调度。该 run 只作热点诊断，不是吞吐资格；不能删除 fsync 或副本确认，下一步需在不改变确认边界的前提下分别评估 group commit/编码分配。原始证据 `/srv/compactfs-xfs/disk4/compactfs-pprof-8xyp8o6b`。

2026-11-25 Auth migration quiesce 已补齐 Apply drain：`Server.Quiesce` 在 Gate 复核后按 `mutationMu → applyMu` 排空并持有 apply barrier 到 callback 返回，`QuiesceProof.Sequence` 在 fence callback 内保持稳定；锁序与 Close/mutate 一致，拿到 apply barrier 后再次检查取消。新增正在 Apply、proof 稳定与取消回归；该证据仍只属本进程，未替代跨节点/跨物理机切换证明。

2026-11-25 rollout rollback crash gap 已修复：`Step` 遇到持久 `rollback_in_progress` 不再直接返回 terminal，而是重放同一 rollback proof，按目录幂等补齐 Authority/native quarantine，全部完成后才写 `rolled_back`。新增隔离 fixture 的重启恢复回归；证据仍只属同机临时目录/辅助进程，不扩展跨物理机或掉电资格。

2026-11-25 HashiCorp 非空迁移 fresh bootstrap 已收紧：`StartHashiCorpRaft` 只有在 canonical migration stamp/source cut 完整匹配且目标 HashiCorp state 不存在时才可创建 singleton static group；配置含 2+ 成员时 fail closed，要求先 materialize/校验每个目标节点的 durable Raft WAL、identity、bootstrap marker 与成员摘要。新增 `TestMigratedHashiCorpAuthorityRejectsMultiMemberFreshBootstrap`；这是真实安全 guard，不是三节点迁移资格。

2026-11-25 `cmd/server migration-fence` CLI 已接入：admin 身份通过 `/v1/control` 调用 `authority.migration.fence|clear|status`，省略 `--server` 时使用 `meta_server`，`--gw` 可显式走 Gateway；fence JSON 有界、只接受单值并递归拒绝重复 key。CLI 只提供 authenticated control surface，不宣称停机、native 复制、跨物理机或掉电 rollout。

2026-11-25 HashiCorp proposal post-apply 快路径已提交 `ddc1f5f`：`RaftApplyResult.HeadHash` 从 serialized FSM apply 返回已校验的持久 journal hash，`hashicorpTransact` 校验 sequence/index/term/head 后移除每次成功 proposal 的重复 `Authority.Status()` 与 bbolt read transaction；quorum、native Apply、FSM watermark 和确认边界不变。默认 weighted disk4 smoke 前后 33 阶段均成功、0 failure、owned 进程清零，write/append/randomwrite 差异在单轮噪声内；没有 HashiCorp 专属端到端性能资格。详见 [`authority-hashicorp-postapply-hotpath`](../../docs/authority-hashicorp-postapply-hotpath-20261125.md)。

2026-11-25 Auth control path 已接 admin-only `authority.migration.fence|clear|status`：当前 snapshot 重新认证，physical/meta/client 拒绝；weighted/HashiCorp/paired command wrappers 在 fence 前持有 Auth 本地 catalog quiesce barrier，并返回 generation/sequence evidence，再由 Authority 完成 quorum/native watermark fence。clear/status 在 fence 后仍可达；proof 仍不覆盖其他成员、Meta、跨机、旧 writer 外部 fence 或掉电。

2026-11-25 Meta weighted/paired 已接 authenticated `authority.migration.fence|clear|status`：fence 在 published Files.Quiesce callback 内捕获本地 QuiesceProof，再绑定 Authority pre-fence stable cut、DomainApplied、quorum barrier 和 native watermark recheck；返回 opaque evidence，post-fence status 仅诊断。Files 退休后 clear/status 仍可用。Auth 现在也有本地 catalog quiesce proof，但 Meta/Auth 统一 target-before-write、跨成员和跨机证据仍未闭合。

2026-11-25 migration fence 安装/清除在 quorum read barrier 后增加已注册 native watermark recheck；不一致返回 `ErrDiverged`，不改变安装前状态，清除失败继续保持 fence。该检查仍是本进程 Authority/native callback 观察，不是其他成员或跨机 snapshot 证明。

2026-11-25 durable fence 安装路径进一步收紧：`InstallMigrationFence` 与 `ClearMigrationFence` 都先执行 weighted/HashiCorp 当前 term quorum read barrier，再复核 stable cut，隔离旧 leader 不能仅凭本地 Status 写入 fence；普通 Authority/admin focused 回归通过。

2026-11-25 Files `Server.QuiesceProof()` 已补齐 callback-scoped 本地排空证明：遍历 default 与 namespace children，要求 barrier 已安装、`mutationOps==0` 且未关闭，返回版本化 namespace/metadata-instance。它只证明当前进程的 Quiesce flush 边界，尚未绑定 Authority stable cut、native watermark 或跨节点 rollout。见 [Files local quiesce proof](../../docs/files-quiesce-proof-20261125.md)。

2026-11-25 durable migration fence：新增 `authority-migration-fence-v1` additive bucket 与 `InstallMigrationFence`/`ClearMigrationFence`。安装先执行当前 term quorum read barrier，要求 active leader 的 `Last==Committed==Applied` stable cut，把 migration/Authority/native IDs、目标 engine 和 source identity/watermark/head hash 以 canonical JSON 与 inactive state 同一 bbolt transaction 持久化；`Check`、`ViewBarrier`、weighted/HashiCorp 写路径返回 `ErrMigrationFenced`，activation loop 在 callback 前后复核 fence，重启或新 term 不会自动重新开放。exact migration ID 加 fresh quorum barrier 才能 clear；HashiCorp 重启、canonical tamper 和 weighted activation 回归已通过普通/race。该步只提供 target-side Authority primitive，authenticated Meta/Auth quiesce、native proof、统一 stop/fence/start 和跨节点生产切换仍未闭合。见 [durable migration fence](../../docs/authority-migration-fence-20261125.md)。

2026-11-25 `authority-apply-status-snapshot-reuse-ab-20261125.md`：`f16b165`→`121d3d2` disk4 smoke
两侧 33 阶段成功、0 失败、owned 进程清零；write/randomwrite/append 差异在单轮噪声内，仅确认无回归，
未形成端到端性能资格。

2026-11-25 serialized FSM apply 已复用首个 `journalStatus()`：commit helper 返回 post-commit copy，
native Apply/duplicate replay 直接使用；`DomainApplied` 写入前重新 clone，避免与 `Status()` 读共享 map。
首版 race 负例已修复，authority 普通/race 通过；fresh A/B 待跑，不能预称端到端收益。

2026-11-25 `authority-journal-status-hotpath-ab-20261125.md`：`e46363c`→含 `cf4c332` 的 clean
current source 在 disk4 同参数 smoke 两侧 33 阶段成功、0 失败、owned 进程清零；write/randomwrite/
append 的小差异在单轮噪声内，仅确认 apply 快路径无回归，未形成端到端性能资格。

2026-11-25 Authority FSM apply 热路径已改用 `journalStatus()`：只复制持久水位，跳过动态 Raft status
装饰；weighted/HashiCorp replay、journal commit 和 native Apply 顺序不变，准入/选主/诊断仍用完整
`Status()`。受影响包普通/race 通过，disk4 A/B 已完成且仅确认无回归，不能宣称端到端收益。

2026-11-25 `authority-weighted-status-hotpath-ab-20261125.md`：以 clean `cb592c3`（before）和
`e46363c`（after）在 `/srv/compactfs-xfs/disk4` 跑同一 smoke 计划；两侧 33 阶段、0 失败、owned
进程均清零。write/randomwrite/append wall 与 P50 基本不变，确认删除重复 `Status()` 不改语义但
没有可辨识的端到端收益；仍不能把该同机 loopback A/B 写成正式性能资格。

2026-11-25 durable migration rollout controller 已实现于 `cmd/cluster/migration_rollout.go`：
`Step` 通过 `utils.LockState` 持久化 prepared→stop→fence→start→target proof→serving，每次外部 argv
前先写 intent，重启复用同一 rollout ID；target confirm 要求 canonical Authority/native ID、目标
engine/version、target identity 与 `accepted_writes=0`，并在 serving 前重新 `ValidateMigrationBundle`。
`Rollback` 仅允许未 serving，要求 `target_serving=false`/`accepted_writes=0` canonical proof，逐一
核对 Authority/native manifest ID 后 quarantine，部分失败可重试且不宣称跨目录原子性。测试覆盖 fence
失败重试、坏 target/rollback proof、serving 状态篡改、quarantine 与 serving 后 rollback 拒绝；证据仅为
隔离临时目录和辅助子进程，不是跨物理机或掉电资格。见 `docs/migration-rollout-controller-20261125.md`。

2026-11-25 HashiCorp product netns/veth gate 在当前 HEAD `9694af8` 复跑通过（14.05s）：三 Meta/三 Data 真实产品进程、
bridge 地址回连、单/双 follower veth 隔离、无多数派拒写、替代选主和同 state 追赶均重现；证据仍只属同机 Linux 网络，
不升级跨物理机、掉电或生产迁移资格。

2026-11-25 benchmark 工具启动优化：`compare-old-singlewriter.py` 在替换隔离 HOME 前解析父进程
`GOMODCACHE`（或 `go env GOMODCACHE`）并传给 legacy/current child，避免首次对比因隔离缓存重复下载
Go module、卡在不可达 proxy；42 项 Python 静态测试通过。该步不改 workload、数据根、Sync 或确认边界。

2026-11-25 当前 HEAD `9694af8` 真实完成 2 轮 × `n={1000,10000}` old/current c=1 短矩阵：报告
`/srv/compactfs-xfs/disk4/cpfs-oldcurrent-9694af8-2x1k10k-cache.json` SHA
`0df0c568254843ddc75efa3a24af40a45a824a72d3cdfc81a77ccf5daa7c7045`，producer `status=pass`、
`success=true`、`errors=[]`、1943.9s。current write/append/random_write 约 66–82 ops/s，p50 约 12–15ms；
1k/10k 接近，瓶颈稳定在逐操作 Authority/RF3/backend 确认。独立 verifier 拒绝该报告，因为 producer
用了 `--allow-nondetached`，`current_source.detached=false`；所以这是当前 HEAD 的真实同机定位证据，
不升级正式 old/current 资格。见 `docs/old-singlewriter-short-20261125.md`。

2026-11-25 迁移 bundle preflight 已实现：`ValidatePreparedAuthorityMigration(source,destination,engine)` 重新锁定并核对
Authority source marker/manifest/数据库 stable cut 与 destination stamp/cut/文件；`cmd/cluster.ValidateMigrationBundle`
再读取 native source/target 清单，要求 target phase=`target_installed`、migration id、Authority cut/digest/目标 engine
一致，并重新锁定 native source 核对 size/mode/SHA-256 和目标内容。它只是一致性 preflight，不执行 stop、旧 writer
fence、配置切换或跨目录原子发布；成功路径、source/destination 改写负例均已加入测试。见
`docs/migration-bundle-preflight-20261125.md`。

2026-11-25 当前工作步：新增并实测通过产品层 Linux netns/veth HashiCorp 门禁。
`TestMetaHashiCorpNetworkIsolationNetNS` 在三个自有 network namespace 中启动真实 Meta/Data 产品进程，
通过 bridge 地址让 Meta namespace 内的 Data health/heartbeat 回连可达；单 follower veth down 后真实文件写入
仍由多数派确认，恢复后 follower 追赶；双 follower down 后旧 leader 丢 Active、拒绝 mutation，恢复并终止
旧 leader 后替代者选主，旧 state 重开追赶。命令层普通测试默认跳过；实测 disk4、CGO_ENABLED=0、11.79s PASS。
证据只属于同机内核网络，不是跨物理机或掉电资格。此前修复的 HashiCorp 同状态重启 native domain 重建仍为：
启动前按 committed journal 与各域 watermark
重放缺失前缀，fresh writerlease 不再因 FSM 水位跳过旧 fence；`Committed>Applied` tail 通过 `applyEntryTx` 修复并再次
核对 watermark。Authority 单测和三 Meta/三 Data 独立产品进程 relay gate 均通过；后者还覆盖旧 leader 终止、新 leader
提交后使用相同 state/relay 地址重开旧 Meta。证据仍限同机 transport relay，不是跨物理机或掉电资格。HashiCorp 正常同状态重启另加 aligned watermark
快路径，避免逐条 bbolt 历史扫描；落后/缺失状态仍完整重建。

2026-11-25 迁移绑定修复：Authority 公开只读 loader 复用 canonical manifest decoder，native bundle 新增
`PlanNativeMigrationFromAuthority`/`ValidateNativeMigrationCutAgainstAuthorityManifest`，逐字段校验 source cut、
SourceDigest 和 destination engine；此前仅检查 64 位 hex 的 `AuthorityDigest` 可被伪造。该步仍不执行旧 writer
fence、target-before-write 证明或 Meta/Auth 切换。

2026-11-25 Authority 规划入口补齐：公开 `PlanAuthorityMigrationTo(directory, EngineID, now)` 固定当前
engine version 并复用 stable-cut/marker/canonical manifest 门禁，外部 operator 不再需要内部 consensus 类型。

2026-11-25 后续独立修复：Authority migration 的 Plan/Execute、目标校验和 engine gate 统一要求
`Pending=false` 且 `Last==Committed==Applied`；pending tail 或规划后状态变化均 fail closed，避免
不稳定 cut 进入 HashiCorp 切换。

2026-11-25 `1b62bb9` 同步收紧 `cmd/cluster` native domain bundle：`PlanNativeMigration` 只接受
`Last==Committed==Applied` 的稳定 Authority cut，并以 pending/uncommitted tail 负测覆盖；它仍是
operator-owned 文件复制阶段，不是统一 rollout。

- 2026-11-25 `6cdf1a1 feat(cluster): add native domain migration bundle`：Plan/Execute/Rollback 只处理停机后调用方指定的普通 `namespace.db`/`placement.db`/`writerlease` 文件，取得 `utils.LockState`，拒绝 symlink/非普通文件/路径穿越，记录 canonical cut+SHA256/size/mode，fresh sibling staging fsync+rename 发布，目标摘要幂等校验，rollback quarantine phase 持久化。它不替代 Authority/FSM 逻辑快照、旧 writer fence 或跨机证据；cmd/cluster 全包 race、整仓 test/vet/build 通过。
- 2026-11-24 `16aa5a9 fix(authority): require migration cut head hash`：此前允许 `Source.Last>0` 但省略 `head_hash`，现在要求空 cut 与空 hash 严格对应，非空 cut 必须 64 位小写 hash；两条负例测试覆盖重算 source digest/migration id 后仍 fail closed。
- 2026-11-24 `cmd/server` 新增显式 `COMPACTFS_META_HASHICORP_INTEGRATION=1` 的 `TestMetaHashiCorpStartupFailover`：三份真实 `MetaServer.Run` 通过 Gateway/Auth/三 Data 组装，使用静态成员 mTLS HashiCorp transport，验证 namespace/placement 文件提交、leader 停止重选、无多数派 mutation 在会话或提交前拒绝、旧节点重启读回。纯 Go opt-in 8.00s、race opt-in 8.97s 通过；证据只限同机 loopback，不能外推跨物理机、端口隔离或掉电。
# 当前阶段

- 2026-11-25 Authority migration cut hash compatibility：运行时 `Entry.Hash` 是 32 位小写 xxh3-128，旧 manifest 校验错误地只接受 64 位，导致非空稳定 cut 无法规划。现接受 32/64 位，source digest 与 migration id 仍绑定完整值；空 cut/非法长度继续拒绝。见 `docs/authority-migration-head-hash-20261125.md`。

- 2026-11-24 `335460e perf(authority): avoid duplicate weighted write barrier`：`weightedTransact` 保留 `ProposeInTerm` 的当前 term 加权多数 append、本机 Apply 和 `Active`/水位门禁，移除每次写前重复 `ReadBarrier`；`Check/ViewBarrier` 读线性化不变。disk4 三 Meta/RF3 Data current-only 1k 报告 `cpfs-weightedbarrier-current-1k.json`（SHA `eb36f9ca...`）random_write/append/write 为 72.705/59.853/66.990 ops/s，较 ce7d9ed 诊断约 +8.69%/+6.85%/+9.83%，仅同机单轮诊断。

- 2026-11-24 `cmd/auth` 增加 Linux opt-in HashiCorp command integration gate：`COMPACTFS_AUTH_HASHICORP_INTEGRATION=1` 下三个真实 `AuthServer.Run` 节点使用 TCP/mTLS HashiCorp transport，验证 typed seed/namespace 提交、leader 停止重选、失去多数派时 health/RPC 拒绝和旧节点恢复；普通与 race gate 均通过。证据仍限同机网络，不能替代跨物理机或掉电验收。

- 2026-11-24 HashiCorp 写事务性能修复（待提交）：`hashicorpTransact` 保留 `VerifyLeader` 的 quorum heartbeat、term/Ready/active 检查和 `ProposeInTerm`，移除每次写入前只等待本地 FSM 的重复 `ReadBarrier`；Authority gate 串行化此前 proposal，激活时已确认完整 applied prefix，读路径仍保留 `VerifyLeader + ReadBarrier`。三进程 failover 与显式 netns 隔离回归通过；尚未完成 disk4 后测。

- 2026-11-24 `e04a3a2 perf(authority): merge committed apply transaction`：weighted `applyWeighted` 与 HashiCorp FSM 将已由 Raft quorum 持久提交的 command、decision、Last/Committed/Pending 合并为一次 bbolt writable transaction；native Apply/Applied watermark 仍第二次持久，失败后保留 `Committed>Applied`/Pending 并可在重开 replay。内部测试以 bbolt tx ID 固定 fresh weighted/FSM 各 2 笔写事务，并覆盖 native failure→重开重放；只减少一次本机 fsync，不改变确认边界。disk4 同参数 current-only 后测为 65.901/55.765/60.802 ops/s；随后 1×1000 真正 old/current 配对 current 为 77.739/66.034/71.907，较上一份配对 current 观察到约 +4.7%/+4.6%/+7.6%，但仍不是正式资格。见 `docs/authority-apply-transaction-20261124.md`。

- 2026-11-24 `67490fe` 提交 core durable-generation 去重：成功 `File.Sync`/`Handle.Fsync`/external post-publish metadata barrier 只标记 barrier 开始时仍相同的代际，后续同代 Close/Sync 复用确认；SetXattr、Link、Unlink、Rename、Remove 和 history mutation 只使受影响 inode 的 Handle 失效，不把无关 writer 标脏。初始句柄、失败同步、Write/SetAttr/Discard 和 external barrier 失败仍要求重试。core generation 测试覆盖首次 Sync/Fsync、写后重同步、旁路 namespace、失败重试和 external 失败重试；整仓 test/vet/build 与 core/files race 通过。disk4 配对 1×1000 诊断报告 `/srv/compactfs-xfs/disk4/cpfs-gen-formaldiag-67490fe-run2.json` status pass，current random_write/append/write 为 74.251/63.107/66.834 ops/s；相对历史 current 中位数约 +6.5%/+6.6%/+5.1%，但不是正式资格，主要 Meta/Raft/bbolt/RPC 瓶颈仍在。详见 [core durable-generation](../../docs/core-durable-generation-20261124.md)。
- 2026-11-24 HashiCorp 运行时文档已同步生产现状：cluster JSON 与 TOML/CLI override、独立 Authority migration staging/quarantine 已有证据；native domain copy、跨物理机 rollout 与物理掉电仍是未完成项。
- 2026-11-24 `c354851` 增加显式 opt-in 的 `COMPACTFS_AUTHORITY_NETNS=1` Linux netns/veth/bridge 回归：隔离单 follower 后多数派继续提交，双 follower 隔离拒绝无多数派写入，旧 leader 隔离后新 leader 提交并追赶；独立 guardian 绑定 parent PID/starttime，直接 SIGKILL 后 netns/bridge 无残留。该证据仍只代表同机 Linux 网络命名空间，不代表跨物理机。
- 2026-11-24 `4e959e1` 让 old/current verifier 接受显式 `--expected-current-commit/tree`，默认历史 formal 绑定不变；当前 clean HEAD 可由操作者传入 Git object 期望并继续校验 ancestry、tree、raw provenance 和 harness blob。本轮未启动新的正式旧/新 benchmark。
- 2026-11-24 migration executor 增加 sibling-native 边界回归：`namespace.db`、`placement.db`、`writerlease.db` 等 operator-owned 文件保持原样且不会被复制到 Authority destination；native participant 的停机复制/恢复校验仍由 rollout 编排负责。
- 2026-11-24 Meta/Auth 的 `[meta|auth.consensus]` 与 `--consensus-*` 已接入共享 override：显式 HashiCorp 选择必须同时给出 bind/advertise、TLS 文件、静态成员与证书 pin，应用角色 JSON 后、监听和 Authority.Open 前重新 `Config.Validate`；默认 weighted，已有 HashiCorp 身份拒绝降级。该入口不改 marker、migration cut 或 native domain。
- 2026-11-24 离线 migration executor 已提交并补齐 rollback 演练：`ExecuteAuthorityMigration(source,destination,engine)` 在 source 目录锁下校验 manifest/cut，复制 authority.db 到 deterministic sibling stage，事务改写目的 engine 并写 `authority-migration-v1/applied` stamp，fsync 后原子发布独立 destination；source 不变、weighted `raft/` 不会被转换。`RollbackAuthorityMigration` 校验 destination cut/stamp 后把目录原子移入 quarantine，保留 destination 供审计和 source 供回退。native metadata/index/placement 不由 executor 自动复制，必须由停机部署步骤显式处理。
- 2026-11-24 恢复材料生成器增加 HashiCorp fail-closed：`server/auth raft-init` 读取到 `engine=hashicorp-raft` 时拒绝生成 weighted bootstrap，避免离线恢复意外降级共识引擎；独立 migration executor 已实现 Authority destination staging/stamp/quarantine，但仍不复制 native domain 或切换服务配置。
- 2026-11-24 HashiCorp consensus 校验修正：HashiCorp 静态成员不再被 weighted 的 `Weight/Priority` 约束，仍要求 generic member 集与静态成员集一一对应、身份与 endpoint 唯一；weighted 旧校验保持不变。配置测试覆盖零权重/优先级的 HashiCorp 成员。
- 2026-11-24 迁移清单文档已同步 HashiCorp runtime 现状：`hashicorp-raft/v1` 可作为目的 engine 记录；executor 负责独立 Authority destination 的 `authority.db`、applied stamp 和 quarantine，native domain copy 与首启 `hashicorp/` 状态仍由 operator-owned rollout 完成；weighted `raft/` 不会被隐式转换。

- 2026-11-24 old/current verifier 已参数化矩阵形状（本次提交）：`verify-old-singlewriter-formal.py` 从 final report 的 `configuration.rounds/scales` 读取 1..10 轮、1..1,000,000 非重复 scale，动态校验 pair/raw/aggregate/storage/work 数量；默认仍为 3×(1k,10k,100k)，固定 current/legacy commit、拓扑、阶段序列和清理门禁不变。静态 fixture 新增 2×(1k,10k) 完整验证及非法矩阵拒绝；未运行真实 benchmark，历史 3×3 `INCOMPLETE` 结论不变。

- 2026-11-24 HashiCorp Authority 生产组装已提交（`2266306`）：`cluster.Config.Consensus` 支持显式 `engine=hashicorp-raft`、静态成员和证书文件/pin；`cmd/cluster.AuthorityConfigChecked` 在 marker 发布前读取 CA/证书/私钥并构造 `SecureTransport`。Meta/Auth 按该 engine 跳过 weighted bootstrap/RPC transport，完成既有 participant 注册后调用 `StartHashiCorpRaft`，空 engine 仍默认 weighted；随后已补齐共享 TOML/CLI override，仍无 native domain migration copy、动态 membership、跨物理机网络分区或物理掉电证据。

- 2026-11-24 HashiCorp Authority runtime 接线已提交（`7b459a1`）：`EngineHashiCorpRaft`/`HashicorpConfig` 通过目录 marker 门禁，`StartHashiCorpRaft` 打开独立 `<authority>/hashicorp` store，将既有 `RaftFSMHooks` 接入 Apply/Capture/Restore；`Transact`/`ViewBarrier` 使用 VerifyLeader + ReadBarrier + term-bound proposal，激活前复核 native watermark，FSM/Restore 失败 poison。新增 snapshot 启动旧 prefix 校验、静态成员 mTLS transport、错误分类和 Linux 三真实子进程选主、snapshot+tail、leader `SIGKILL`、重启追赶/stale-term/poison 回归；普通/race authority 与 hashicorpraft/raftstore 定向测试通过。mTLS 证书/指纹在 `Open` marker 发布前完成 Validate。生产默认仍 weighted，CLI/TOML、离线 migration executor/rollback、动态 membership、跨物理机/网络分区和物理掉电未完成；不能把本机 loopback 证据称为生产切换。

- 2026-11-24 `/data1` 用量已按源码级证据复核：2.05 TB 中 99.8% 是活动负载（`datanext2` S3 archive simulator 1.20 TB，PID 2438337 的配置把 `archive_root`/`state_db` 指到该目录；`tiered-vgpu` 838 GB，`native-sessions` 在 09:02 仍有写入），加上活动 `media-gateway`/`jcache*` 约 5.6 GB；221 个根级普通文件合计约 2 MiB，104 个 symlink 无 dangling。本轮未删除、未移动任何条目。回收 GB 级空间必须由服务所有者停服后跨盘迁移。见[用量复核](../../docs/data1-usage-audit-20261124.md)。

- 2026-11-24 core `CreateFile` 锁序已修复（`fix(core): take topology gate before quota barrier in create`）：先取 `topologyMu` 读锁再取 `quotaSync` 读锁。旧序会闭合 `quotaSync → topologyMu → h.mu/state.mu → quotaSync` 死锁环（orphan reaper 持 topology 等 handle/staging，写回/staging 错误路径在锁内调 `reconcileQuota`），mutex 等待不受 context 取消影响。新增 `TestCreateFileWaitsOnTopologyBeforeQuotaBarrier` 用 `TryLock` 探针固定顺序，旧序负控 3.16 s 超时失败，新序 `-count=5` 0.76 s 通过；`-race ./fs/core ./fs/quota`、整仓 54 包、vet、Pure Go build 通过。本步只改进程内锁序，不改变 namespace/quota 语义、卷格式或确认边界。见[create 锁序](../../docs/core-create-lock-order-20261124.md)。

- 2026-11-24 普通 `Write` 的 quota 丢失更新已修复（`e4c41a0`，并入 main `903b366`）：`State.epoch` 在 BeginCreate/AbortCreate/CommitCreate/Grow/Set/Remove/成功 reconcile 时前进；core 先取 epoch 再取 namespace snapshot，`ReconcileIfUnchanged` 只在扫描期间无记账变更时发布，否则丢弃并最多重试 3 次；`reconcileLocked` 对同 inode 取 `max(snapshot, current)`，落后 snapshot 不能把提交前的 Grow 改小（暂时 over-count，下一次收敛），而 Set/Remove 已先行更新所以截断/删除仍下降。负控证明无条件 Reconcile 会把并发创建的 50 B 释放为 0；8 writer×200 Grow 与持续 reconcile 的 race 测试保持单调且最终 1,600 B。`./fs/quota ./fs/core` 与整仓 54 包、vet、build 通过。见[修复记录](../../docs/quota-reconcile-race-20261124.md)。小写 profile 的累计表也已由 `a3156c7` 按原始 pprof 重算修正。本步不改变持久格式、`quotaSync` 门禁或跨节点配额共识。

- 2026-11-24 小写路径归因与优化已并入 main（分支 `perf/write-profile`，`02f594f`…`bc25d78`）：真实 1 Gateway/1 Auth/3 weighted Meta/3 RF3 Data、2,000×256 B 的 CPU profile 显示 Leader Meta 主要成本在 bbolt `DB.Update`(12.66%)、`json.Unmarshal`(13.05%)、`applyWeighted`(9.84%)、`Transact`(7.90%) 与 `fsync`(12.40%)，Data 侧 CPU 仅 2.65–2.83s，说明瓶颈是同步持久提交与 RPC 等待；`CreateFile` 初始 size 现在与 inode/dentry/父目录属性同一次 `Namespace.CreateSized` 事务发布（删除发布后第二次 size 事务），quota reservation 前移到名字可见之前并用 `quotaSync` 隔离 create 与 reconcile。静默 A/B（同参数/同拓扑/重建数据目录）c=1 50.314→55.231 ops/s（+9.77%）、c=8 57.233→63.421 ops/s（+10.81%），4,000/4,000 成功、RF3 三根逐对象 SHA 一致、无残留进程；`go test ./...`、vet、pure-Go build、`-race fs/core fs/quota fs/meta` 通过。见[归因报告](../../docs/multiwriter-smallwrite-write-profile.md)。仍主导的成本是单 Raft group 串行 apply、每 entry 多次 bbolt 持久提交、Raft log/fsync、JSON RPC 与 RF3 publish 等待；未做 group commit/批量 fsync/并行 publish/分区 Raft。

- 2026-11-24 Authority 迁移清单已并入 main（cherry-pick `9571cbb`，落地 `7dfd7c8`）：新增 canonical `authority-migration.json`（严格字段/重复键/符号链接/0600/64 KiB 上限），记录 migration_id、sequence、源 cut（engine/cluster/node/incarnation/epoch/last/committed/applied/head_hash）、源 digest、目的 engine 与创建时间；`PlanAuthorityMigration` 在目录锁下以 temp→file fsync→hard-link NOREPLACE→dir fsync 发布，重复计划幂等、任何 cut/目的差异报 fork；marker 与请求引擎不同时必须同时满足清单 source/destination、数据库 `Status.Consensus` 与 `authority-migration-v1/applied` stamp，否则 `ErrMigrationRequired`/`ErrMigrationPending`/`ErrMigrationMismatch` fail closed。真实 bbolt 覆盖 canonical/重复键/fork/crash 窗口/8 并发发布唯一赢家；authority 全包 13.210s、race 24.636s、整仓 54 ok/0 FAIL、vet/build 通过。见[迁移清单](../../docs/authority-migration-manifest-20261124.md)。当时尚无可打开的 `hashicorp-raft` engine；本步随后补齐 runtime 接线，但仍没有 executor、回滚编排、第二次迁移或跨主机目录。

- 2026-11-24 HashiCorp Raft 认证传输已并入 main（cherry-pick `a8af87d`，落地 `f0cc6cc`；分支 `feat/hashicorp-transport` 基准 `709218d`）：新增 `utils/hashicorpraft/transport.go`，`Options.SecureTransport` 启用 mutual-TLS `raft.StreamLayer`，TLS1.2+、强制客户端证书、`CPFS-RFT1` canonical hello 精确绑定 cluster/group/generation/epoch/成员表与叶证书 DER SHA-256，`AppendEntries`/`RequestVote`/`InstallSnapshot` 共用；缺证书/根池/ServerName/指纹表不一致时启动即拒绝，认证失败只断开连接不中断 `Accept`，无明文回退。真实 socket/TLS 测试覆盖冒用 node、foreign cluster/group、另一 CA、非成员、明文探测与负控；真实三子进程 mutual-TLS 选主、提交、`SIGKILL` leader 重选，并再次用同 CA 非成员 intruder 验证拒绝。目标 1.024s/0.933s/4.299s、race 6.806s、整仓 64 包 54 ok/0 FAIL、vet/build 通过。见[认证传输](../../docs/hashicorp-raft-transport-20261124.md)。生产 Meta/Auth 仍 weighted，未强制 SecureTransport，也没有 migration manifest、成员变更、证书签发/轮换/吊销或跨物理机证据。

- 2026-11-24 Authority FSM 已并入 main（cherry-pick `f64a3d3`，落地 `280d33e`；分支 `feat/authority-fsm` 基准 `602c1b9`）：新增 `fs/cluster/authority/raft_fsm.go`，`Authority.RaftFSMHooks()` 复用既有 canonical command envelope 与 `storeEntry → decision → applyEntry`，没有第二套状态机；Apply 校验 epoch/incarnation/hash/payload 后以 raft index 推进；`authority.db` 新增 `authority-raft-fsm-v1` bucket，持久 `{index,term,kind,payload_sha256,sequence,head_hash}` 并与 applied-prefix `saveState` 同事务；同 index 同内容返回 Duplicate、换内容/更旧 index 无匹配/水位损坏均 fail closed；Capture 在 `raftApplyMu` 下产出 `CPFSAIM1`，Restore 校验 applied index/term/cut 与 participant 后单事务替换 journal/status/水位。真实 bbolt+`raft.Log` 测试覆盖双实例字节一致快照、重复幂等、跳号 config、重启重放、restore 拒绝旧 cut、domain 失败不改库、水位损坏、8 goroutine race。目标普通 0.040s/race 1.224s、authority 全包 12.684s、整仓 64 包 54 ok/10 no-test/0 FAIL、vet/build 通过。见[Authority FSM](../../docs/authority-fsm-20261124.md)。当时尚未接生产 Meta/Auth、authenticated transport bridge 或三节点 HashiCorp Authority；当前 runtime 接线见本文件顶部，仍无迁移 executor、成员变更或物理掉电证据。

- 2026-11-24 普通 `rename`（inode 路径）已移出长 `Server.mu` 并已提交 `eda42d9`：短锁完成 closed/Quiesce、session/closing/预算、源 retiring/direct lease 探测、目标 Lookup 与 retiring/lease 探测；仅对 refs=0、Nlink<=1 的目标 cache 标记 retiring。锁外先执行目标 `CloseLocal`（失败清除 retiring、保留 cache、不提交），再执行源 `Sync(ctx,true)` 并在 `core.Rename` 返回前保持源 `f.mu`，最后锁外提交；同一 mutation pin 覆盖 close、sync 与提交。WebSocket/bbolt/Local 测试覆盖 core 阻塞时 lookup/create_data 进展、Quiesce 等待/EBUSY/读继续、300ms 取消后 mutation 归零并重试、idle 目标 close 阻塞时 retiring/EAGAIN、注入 EIO 后源/目标均不变并可重试、源 Sync 阻塞时 lookup/create_data 与源 f.mu 持有、以及打开句柄在 rename 后继续写入并 Sync 时旧名字保持 ENOENT、新名字读到完整 pre/tail 内容。负控把 `s.mu` 解锁移回 core 之后时 15s 超时失败。`TestRename*` 14 个用例 0.88s。见[rename 锁边界](../../docs/server-rename-lock-boundary-20261124.md)。

- 2026-11-24 `rename_entry` 已移出长 `Server.mu` 并已提交 `a8e132b`：短锁完成 closed/Quiesce、session/closing/预算、rename flag/capability、源/目标 Lookup、NoReplace/Exchange 形状、retiring 与活动 direct lease 探测、两个 dentry 的版本预检；仅对 refs=0 且 Nlink<=1 的**不同**目标 inode 设置 retiring。锁外先执行目标 `CloseLocal`（失败清除 retiring、保留 cache、不提交），再执行源 `Sync(ctx,true)` 并把源 `f.mu` 保持到 core `RenameEntryFlags`/`RenameEntryCAS`/`RenameEntryPathCAS` 返回，全部由同一 mutation pin 覆盖。WebSocket/bbolt/Local 测试覆盖核心提交阻塞时 lookup/create_data 进展、Quiesce 等待/EBUSY/读继续、300ms 取消后 mutation 归零并重试、idle 目标 close 阻塞时 retiring 与 EAGAIN、注入 EIO 后源/目标均不变并可重试、源 Sync 阻塞时 lookup/create_data 与源 f.mu 持有、以及最终 CAS 在双预检命中后被另一 Writer 改名仍冲突。负控把 `s.mu` 解锁移回 core 之后时 15s 超时失败。`TestRenameEntry*` 普通 0.44s、目标 race 1.55s（含既有 Rename）；顺带修复 `34a57cb` 取消测试与异步 RPC cancel frame 的竞态（`2d458ee`）。见[rename_entry 锁边界](../../docs/server-rename-entry-lock-boundary-20261124.md)。

- 2026-11-24 Authority consensus engine 目录门禁已并入 main（cherry-pick `2f41a05`，落地 `fa15c61`；原分支 `feat/authority-engine-gate` 基准 `9dea789`）：canonical `authority-engine.json` 显式绑定 `weighted-raft|paired-authority/v1`，真实旧 bbolt 按 persisted `Status.Consensus` 回填；Open、snapshot base、offline record/replica restore 均在创建或替换 `authority.db` 前执行 Linux 目录 flock、HashiCorp 四项状态拒绝、marker/普通文件/身份/engine 校验。weighted genesis 拒绝 paired 源；HashiCorp `EnsureIdentity` 反向拒绝 Authority marker/database。目标普通、Linux 真实子进程 marker `temp-synced`/`linked` crash 回填、8 轮 Authority vs HashiCorp 双进程竞争、目标 race、整仓 test/vet/build 均通过；生产 Meta/Auth 仍显式 weighted、旧 Auth HA 仍 paired。合并时 `.agents/note/{CURRENT,NEXT}.md` 与 unlink 记录冲突，按“保留两侧内容”人工合并。见[目录门禁](../../docs/authority-engine-ownership-20261124.md)。本步不接 HashiCorp FSM/transport/migration manifest，也不证明物理掉电或旧 binary 反向拒绝。

- 2026-11-24 `unlink` 已移出长 `Server.mu` 并已提交 `34a57cb`：短锁完成 closed/Quiesce、session/closing/预算、retiring、dentry Lookup、typed kind 校验、活动 direct lease 探测和条件版本预检；仅对 refs=0 的最后链接 cache entry 设置 retiring，锁外只持 `f.mu` 执行 `CloseLocal`，失败清除 retiring 保留 cache，成功才删除同一 cache entry，最后锁外执行 `core.Unlink`/`UnlinkEntryCAS`/`UnlinkEntryPathCAS`。WebSocket/bbolt/Local 测试覆盖 core 阻塞时 lookup/create_data 进展、Quiesce 等待/拒绝/读继续、300ms 取消后 mutation 归零与同名重试、retiring 目标 `EAGAIN`、`CloseLocal=EIO` 保留 namespace/cache 后重试、以及最终 CAS 在准入预检命中后被另一 Writer 重命名并拒绝。锁回内的负控使 lookup 在 `handleStateRead` 互斥锁上阻塞并以 20s 超时失败。`TestUnlink*` 普通 0.434s/race 1.522s；files 全包普通 11.147s/race 28.440s；整仓 test/vet/Pure Go build 通过。见[unlink 锁边界](../../docs/server-unlink-lock-boundary-20261124.md)。

- 2026-11-24 `remove` 的 idle shared-file close 也已移出 `Server.mu` 并已提交 `ed7da1f`：仅对 refs=0、Nlink≤1 的 cache entry 在短锁内设置 `retiring`，只持 `f.mu` 在锁外调用 `CloseLocal`；失败重新短锁清除 retiring、保留 cache 且不删除 namespace，成功才删除同一 cache entry，然后继续锁外 `core.Remove`。WebSocket/bbolt/Local 测试用真实 core DataFile 暂停 CloseLocal，证明 lookup/create_data 继续、retiring 可观测、成功清 cache；注入 EIO 后 namespace 保留，第二次 remove 成功。`TestRemove*` 普通 0.432s/race 1.498s；files 全包 race 28.466s，整仓 test/vet/Pure Go build 通过。见[remove 锁边界](../../docs/server-remove-lock-boundary-20261124.md)。

- 2026-11-24 `remove` 状态锁边界已完成并提交 `db0baf6`：短锁保留 closed/Quiesce、session/principal/closing、retiring、`GetAttr`、direct lease 探测、idle `sharedFile.CloseLocal` 和 mutation pin，真实 `core.Remove` 在 `Server.mu` 外执行；Quiesce/filesystem sync 等待已准入删除，barrier 期间新 remove `EBUSY`。inode-only remove 的线性化点是 core 提交时删除当前 canonical link；丢失响应不可自动重放，后到 direct lease 不在本步全程 fence，打开 handle 仍按 orphan 保留数据。WebSocket/bbolt/Local 新测试覆盖 core 阻塞时 lookup/create_data 进展、Quiesce 等待/拒绝/读继续、300ms 取消后 mutation 归零与同 inode 重试。目标 race 1.476s、files 全包普通 10.419s/race 28.132s，整仓 test/vet/Pure Go build 通过。见[remove 锁边界](../../docs/server-remove-lock-boundary-20261124.md)。本步未拆 `unlink`/`rename`/`rename_entry` 或 idle CloseLocal。

- 2026-11-24 `create_data` 状态锁边界已完成并提交 `31c999e`：短锁完成 closed/Quiesce、session/closing 与统一 handle 预算准入，在 core 调用前分配 handle、增加 `pendingHandles` 和 mutation pin；真实 `CreateData` 在 `Server.mu` 外执行，最终短锁复核 session epoch/closing 后发布。并发 open 已先发布同一新 inode 时复用其 shared file，并关闭重复 DataFile；取消/迟到 session close 用脱离 deadline 的 5 秒 context 清理且不安装 handle。core `CreateFile` 从 dentry 提交前持有 `topologyMu` 读锁到首个 Handle 可见，不再按名字重开；回归通过 `openMu` 把 create 停在长度事务已释放 mutationMu 之后的发布点，rename/rename-over/unlink/remove 均被 topology 门禁挡住，临时移除该读锁后四例立即失败，排除了假 PASS。真实 WebSocket/bbolt/Local 测试覆盖 core 阻塞时 lookup/第二次 create_data 进展、Quiesce、取消重试、迟到 session close、`MaxHandles` 与 inode.retain 共用预算、并发 open 发布竞争。core 定向 ×10 10.032s、定向 race ×3 4.040s、files `TestCreateData*` 0.443s；`fs/core`+`files` 全包 race 10.850s/27.073s，整仓 test/vet/Pure Go build 通过。见[锁边界](../../docs/server-create-data-lock-boundary-20261124.md)。本步不覆盖 remove/rename/unlink 的长 `Server.mu`、清理失败重试、Raft fencing、掉电或集群吞吐。

- 2026-11-24 HashiCorp adapter identity 已升为 v2 static-group binding：绑定 cluster/node/peer/incarnation/epoch/group/generation 与静态 voter 摘要；`StoreLog/StoreLogs` 拒绝不同配置和 deprecated membership，启动扫描全部持久配置日志，snapshot envelope/store 核对 configuration index 与摘要，bootstrap marker 绑定全部静态字段。配置解码 recover 上游 panic 并拒绝非 canonical 数据；identity/snapshot payload v1 均 fail closed，无原地升级。目标与 race 已通过，未接生产 Authority/transport。见[HashiCorp 引擎](../../docs/hashicorp-raft-engine-20261124.md)与[迁移前置](../../docs/authority-hashicorp-migration-20261124.md)。

- 2026-11-24 `open` 状态锁边界已提交 `d8c15e8`：短锁完成 closed/Quiesce、session/closing/预算准入，`pendingHandles` 预占 handle，真实 `OpenData` 在 `Server.mu` 外执行，最终短锁复核 session epoch/closing 后发布；取消或迟到发布用脱离已取消 deadline 的 5 秒清理 context 关闭未发布 DataFile。空闲淘汰用 `sharedFile.retiring` 阻止新 opener 附着，`CloseLocal` 不持 `s.mu`；`remove`/`rename`/`rename_entry`/`unlink` 遇到 retiring 目标返回 `EAGAIN`，不形成 `s.mu -> f.mu` 反向等待。真实 WebSocket/Local 测试覆盖锁外进展、Quiesce、取消、迟到 session close、并发 opener、MaxHandles 预占、inode.retain 预算、淘汰失败重试和 retiring mutation；干净 `8f91085` 叠加目标普通/race、files 全包普通/race、整仓 test/vet/Pure Go build 通过。见[锁边界](../../docs/server-open-lock-boundary-20261124.md)。`create_data` 仍未拆锁，本结果不覆盖 Raft fencing、掉电或集群吞吐。

- 2026-11-24 Authority 快照已抽出 engine-neutral `AuthoritySnapshotImage` 与独立 `CPFSAIM1` v1 codec；weighted `CPFSAUS1` v2 通过 adapter 注入 Raft generation/index/term/commit/applied，不嵌入 neutral envelope。重构前冻结的 1766-byte golden（SHA-256 `e252ee5b...d087cc4`）与当前真实 `CreateLocalSnapshot`/decode-re-encode 逐字节相等；v1 仍可读但不能作为 neutral complete image。低层 v2 decode 即执行 weighted domain-set 严格校验，`InspectLocalSnapshot`/`InspectSnapshotForConfig`/`InstallSnapshotBase` 对额外 zero-applied map 都有真实 capture 回归。journal 只接 canonical raw Entry，command envelope 明确拒绝；capture 单次扫描生成一份 framed stream，峰值仍含完整 Entry/domain/final payload。完整 digest 只作调用方期望，不提供 manifest/fork 检测。未提交，见[设计/验证](../../docs/authority-snapshot-image-20261124.md)。

- 2026-11-24 `link` 已移出长 `Server.mu`：短锁完成 closed/quiesce、session/closing/预算准入、活动 direct lease 探测和 mutation 准入；复制 inode/parent/name 后在锁外调用 `core.Link`，dentry/Nlink/时间戳由 `meta.Namespace.Link` 的 `mutationMu` 原子提交。Quiesce/全局同步排空已准入 link，barrier 期间新 link `EBUSY`；探测后新到的 direct lease 与提交可重叠，但 direct.commit 的外部版本复核会失败关闭。真实 WebSocket/Local 测试覆盖阻塞时 lookup/create_data 进展、Quiesce 等待/拒绝/读继续、300ms deadline 取消后重试与 direct lease `EAGAIN`/释放后 Nlink=2；目标普通/race 各 5 次 2.104s/3.366s，files 包 8.888s/25.812s（race），`git archive 3a8e8d0` 干净叠加整仓 test/vet/Pure Go build 通过。见[锁边界](../../docs/server-link-lock-boundary-20261124.md)。

- 2026-11-24 `block.geometry` 已移出长 `Server.mu`：短锁完成 closed/quiesce 规则、session/closing/预算准入，可写请求另计 mutation pin；`core.EnsureBlockGeometry` 及其末尾 `SyncMetadata`（orphan 收割 + bbolt flush/fsync）在锁外执行。只读请求保留既有 barrier 豁免且不 pin，可写请求在 barrier 期间 `EBUSY`，Quiesce/全局同步排空已准入校验收尾。记录按 inode 生成固定字节，`Update` 已接受但同步失败时重试幂等。真实 WebSocket/Local 测试覆盖阻塞时 lookup/create_data 进展、Quiesce 等待/拒绝/只读豁免、取消恢复与“已接受后失败”重试；目标普通/race 各 5 次 0.602s/1.824s，files 包 8.510s/25.446s（race），干净 archive 整仓 test/vet/Pure Go build 通过。见[锁边界](../../docs/server-block-geometry-lock-boundary-20261124.md)。

- 2026-11-24 `/data1` 第五批采用跨盘可恢复迁移处理固定根 `models`：1,770 entries、1,521 文件、46,308,035,605 逻辑字节复制到 disk2 隔离归档，archive 与独立 `--reflink=never` restore 均 `entries=1770` 验证，再按清单 SHA/manifest/源 inode 精确删除并发布兼容 symlink。`/data1` used 减少 46,314,549,248 B、available 等量增加、IUsed 从 27,939 降至 26,170；archive 和 restore 各占约 46.3 GB，都是当前数据所有者。`models` 此前被保护，本次因用户重复清理请求和跨盘授权、无可见进程引用/嵌套挂载而迁移，是布局变化而非物理擦除；当前主体仍是活动 `datanext2` 与 `tiered-vgpu`。见[记录](../../docs/data1-cleanup-20261124e-report.md)。

- 2026-11-24 Authority command codec 已独立提交准备：新增 `compactfs-authority-command` v1 envelope，严格拒绝未知 format/version、尾随数据、任意层重复键、未知字段、混合 envelope/legacy 和超限 payload；reader 兼容既有 raw Entry JSON，weighted writer 通过 `encodeLegacyCommand` 保持 Raft 命令字节不变。真实 weighted transaction 读回 WAL 逐字节验证 legacy JSON；目标普通 5 次、race、authority 全包、整仓 test/vet/Pure Go build 通过。命令 envelope 不等于 snapshot 格式，`CPFSAUS1` journal 仍只接受 raw Entry；生产 engine 选择未变。见[设计记录](../../docs/authority-command-codec-20261124.md)。

- 2026-11-24 `setxattr`/`removexattr` 已移出长 `Server.mu`：短锁完成 closed/quiesce/session/closing/预算、活动 direct lease 探测和 mutation 准入，复制请求后在锁外提交；`meta.Namespace.mutationMu` 仍是单条属性事务原子点，Quiesce/全局同步会排空已准入提交，barrier 期间新 mutation `EBUSY`。真实 WebSocket/Local 测试覆盖阻塞 SetXattr 时无关 create_data、另一 xattr、lookup/getxattr 进展、Quiesce 排空/拒绝与取消重试；目标普通/race 各 5 次由代理与 Root 独立通过，files 全量普通/race、整仓 test/vet/Pure Go build 通过。探测后新到的 direct lease 与已准入 xattr 可重叠，但 direct commit 完整外部版本复核会失败关闭。见[锁边界](../../docs/server-xattr-lock-boundary-20261124.md)。

- 2026-11-24 `create`/`mknod`/`symlink` 已移出长 `Server.mu`：短锁完成 closed/quiesce/session 准入并计入 mutation，锁外由 core namespace 原子提交；Quiesce/filesystem sync 仍排空已准入 create，barrier 期间新 create 返回 `EBUSY`。真实 WebSocket/Local 测试覆盖阻塞 Create 时无关 create_data/symlink/lookup 进展、Quiesce 等待/拒绝和 symlink/char-device 属性；目标 `-count=5` 0.577s、race `-count=5` 1.747s、files 包 7.999s 通过。见[锁边界](../../docs/server-namespace-create-lock-boundary-20261124.md)。

- 2026-11-24 远端 `inode.retain` 已移出长 `Server.mu`：短锁完成 closed/quiesce/session/预算准入并计入 mutation，锁外调用 core RetainInode，发布前再次复核服务、barrier、session epoch/closing/principal 和 reference+handle 预算；失败会关闭新建引用，成功才发布 handle。真实 WebSocket/Local 阻塞测试覆盖无关 CreateData/Lookup 进展、Quiesce 拒绝/排空与发布竞态，未链接 inode 证明弃用引用被再次关闭。目标 `-count=5` 0.067s、race `-count=5` 1.207s、files 包 8.012s 通过。见[锁边界](../../docs/server-inode-retain-lock-boundary-20261124.md)。

- 2026-11-24 `/data1` 第四批清理完成：只读审计确认唯一可回收的 `>100 MiB` 草稿是被旧 `/cpfs` 挂载持有的 `compactfs-xfstests-full-5yu7jf78`。先正常卸载无打开用户的 `/cpfs`，PID 3157507 自然退出，再将该固定根 76,568 entries / 59,774 files / 1,348,085,319 逻辑字节复制到 disk4 隔离归档；archive 与独立非 reflink restore 均 `entries=76568` 全量验证，按清单/manifest/源 inode 精确删除后发布兼容 symlink。`/data1` used 减少 1,380,278,272 B、available 等量增加、IUsed 从 104,506 降至 27,939。`cpfs-xfs` 卷与配置保留，可在需要时重启；活跃 datanext2/tiered-vgpu 等仍未触碰。见[记录](../../docs/data1-cleanup-20261124d-report.md)。

- 2026-11-24 已新增独立 `utils/hashicorpraft` v1 适配器：复用纯 Go `utils/raftstore` 与上游 HashiCorp Raft v1.8.0，持久 identity、`initializing/complete` bootstrap 完成围栏、静态 voter 校验、带 engine/cluster/index/term/长度/SHA-256 envelope 的 snapshot、Apply/Capture/Restore callback 与单次 Node 生命周期。五类 must-fix 已关闭：shutdown 已接受提案返回 `ErrIndeterminate`、snapshot-only 完整状态可恢复、term=1 半 bootstrap 可安全复位、Restore callback 失败 poison FSM/Node、snapshot 断言只统计直接子目录。真实三独立 Linux 子进程 loopback TCP 选主、leader `SIGKILL`、重启追赶及单节点 snapshot SIGKILL 恢复通过；目标普通/race/vet、Darwin/Windows 交叉构建与 Pure Go build 通过。它**尚未接入生产 Authority/Meta**，无动态 membership/TLS/source-neutral migration；见[设计记录](../../docs/hashicorp-raft-engine-20261124.md)。

- 2026-11-24 远端 `inode.release` 已移出长 `Server.mu`：短锁完成 closed/quiesce/session/handle/reference 准入并计入 mutation，锁外关闭只保留 metadata owner 的 core reference；成功后才删除 map，失败与取消保留可重试，未知 handle 不创建 session。真实 WebSocket/Local 测试覆盖无关 Create/Lookup 进展、取消后重试、Quiesce 排空/拒绝与 mutation pin 清零；目标 `-count=3` 0.348s、race `-count=5` 1.728s、files 包 8.116s 通过。core Close 本身仍不可取消，客户端 release 的元数据缓存失效边界未改变。见[锁边界](../../docs/server-inode-release-lock-boundary-20261124.md)。

- 2026-11-24 旧/当前单 Writer 对比工具已加固：新运行的 coordinator 发布纳秒时间、文件 SHA/cwd/argv，保留 current client ELF；verifier 将 argv 绑定 source/work root/output/矩阵/环境，并要求 coordinator 与固定 current source 一致。Python 41+58 项临时目录测试通过；这只服务未来重跑，不升级历史 3×3 `INCOMPLETE`。见[加固记录](../../docs/old-singlewriter-provenance-hardening-20261124.md)。

- 2026-11-24 RAID/EC 八布局 current-product-path 功能证据已回填验收矩阵：clean `9c9b16d` 的 8/8 layout、86 objects/117,747,172 bytes 全 SHA 读回、EC FUSE+direct 4 objects、零残留 PASS；`9c9b16d..95d8585` 对 `fs/backend`、`fs/chunk`、`fs/core`、array runner/helper 无 diff，因此该证据适用于未改动的 Array 产品路径，但不是在同一 HEAD 重跑。剩余边界仍明确：未确认写+成员缺失可见性、generation/epoch、双成员 rebuild、全布局压缩/去重、同宿主 Local 成员和 metadata backup 关闭。见[验收](../../docs/raid-ec-current-head-9c9b16d-acceptance.md)与[矩阵](../../docs/multiwriter-acceptance-matrix.md)。

- 2026-11-24 缓存 inode 的 `setattr` 已移出长时间 `Server.mu`：状态锁内完成会话/lease 准入并固定 `sharedFile` 后，仅持 `f.mu` 执行核心属性修改并计入 mutation；无缓存 inode 保持原串行路径。真实 WebSocket/Local 测试覆盖阻塞 SetAttr 期间无关 Create/Lookup、取消释放与重试成功；目标 `-count=3` 0.022s、race 1.046s、vet/Pure Go build 通过。见[锁边界](../../docs/server-setattr-lock-boundary-20261124.md)。

- 2026-11-24 `direct.read` 已从长时间持 `Server.mu` 的通用分支移到短锁 handle 路径：校验/固定会话、句柄和 `sharedFile` 后，仅持 `f.mu` 执行外部快照、placement 引用解析和读授权签名；写 lease 的 begin/append 保持原状态路径。真实 WebSocket/Local、三 Data 测试覆盖阻塞快照期间无关 CreateData/getattr 进展、取消释放、重试和 Quiesce 期间可读；目标 `-count=3` 2.172s、race 6.776s、vet/Pure Go build 通过。见[锁边界](../../docs/server-direct-read-lock-boundary-20261124.md)。

- 2026-11-24 `sync_metadata` 已从通用 `Server.mu` 慢分支移到独立 storage barrier：短锁校验 session 后安装现有 mutation barrier、排空已准入写，再在无状态锁的路径调用 `SyncMetadata`；期间新 mutation `EBUSY`，只读继续，取消释放 barrier，与 Quiesce/filesystem sync 重叠 fail-fast。真实 WebSocket/Local + 默认 bbolt `AsyncUpdater` 暂停 queued writer 覆盖锁不阻塞、读进展、mutation 拒绝、取消恢复和 Quiesce 冲突；目标普通 0.017s、race `-count=5` 1.184s、files vet 通过。见[记录](../../docs/metadata-sync-barrier-20261124.md)。

- 2026-11-24 RAID/EC 当前 HEAD 八布局矩阵已在 clean detached `9c9b16d`（tree `ed40b63`）真实多进程运行 PASS：`matrix_validation.ok=true`、8/8 layout、86 逻辑对象/117,747,172 bytes 全 SHA 读回、EC FUSE+direct 重叠 4 objects、0 残留进程/挂载。runner 的 commit-boundary 时序已按“成员缺失时读主记录、恢复后分叉 fail closed、显式授权恢复”两阶段断言；报告与 SHA 见[验收](../../docs/raid-ec-current-head-9c9b16d-acceptance.md)和[JSON](../../docs/raid-ec-current-head-9c9b16d-acceptance.json)，run root `disk4/cpfs-raid-ec-mw-9c9b16d.WY7x6bmY` 保留。该 PASS 仍是功能/故障矩阵，不覆盖未确认写在成员缺失时的可见性治理、双成员同时重建、压缩/去重全布局、物理盘/掉电或跨主机性能。

- 2026-11-24 RAID/EC 八布局矩阵的 `commit_boundary_test` 时序缺陷已修正：成员缺失时只断言唯一可读主记录返回新 payload，恢复成员后再断言分叉 `Get`/`Repair` fail closed；矩阵新增未确认 payload 可见性观测，最终输出改为真实 `matrix/report.json`。临时同修正的诊断矩阵在 `a34cbf8` 上 8/8 layout、`matrix_validation.ok=true`、零失败，但尚未作为本提交后的正式运行。见[修正记录](../../docs/raid-ec-runner-boundary-fix-20261124.md)。

- 2026-11-24 `/data1` 第三批清理完成：17 个已停止 CompactFS/测试工件根共 2,150 entries / 55,328,387 逻辑字节，复制到 disk1 隔离归档，archive 与独立 non-reflink restore 均按 manifest 全量 verify（`entries=2150`），随后按清单 SHA 和 (dev,ino,mode) 精确删除并发布兼容 symlink。`/data1` observed used 减少 58,232,832 B，available 等量增加；`IUsed` 当前 104,506。初次清单中的 `compactfs-xfstests-full-5yu7jf78` 被工具拒绝，复核发现 PID 3157507 是仍在运行的 `cpfs mount` 且 stdout/stderr 指向其中日志，因此移出清单、未停服务。活动 datanext2/tiered-vgpu/jcache/media/cpfs-xfs/models/FPGA 未触碰；archive 与 restore 是数据所有者。见[记录](../../docs/data1-cleanup-20261124c-report.md)。

- 2026-11-24 小载荷 100k evidence 已自然结束并固化：`db20639` clean source、三 Meta/三 RF3 Data、单机 loopback，100k 文件、256 B data/64 B append，producer `success=true`，326 stages、325 raw stage dirs、196/196 expected matrix cells、0 failures；独立 verifier 仍为 **INCOMPLETE**、20 项 degraded。高层 100k `create/rename/delete` c=32 约 212.643/223.476/199.487 s，`seed_data` 1,556.128 s，`random_read` 344.534 s / 290.27 IOPS。RF3 只有单 checkpoint 内容 spot-check，不能声明所有写持久性；RAID/EC、故障、跨主机和 snapshot raw proof 未覆盖。产物和 SHA 见[资格记录](../../docs/multiwriter-evidence-small-100k-db20639-qualification.md)与[JSON](../../docs/multiwriter-evidence-small-100k-db20639-qualification.json)，运行根约 45 GB，保留不删。

- 2026-11-24 全局 `files.Client.Sync` 已复用 `Quiesce` 的 mutation barrier：短锁安装后先排空已准入写，再在 barrier 下逐个在 `f.mu` 内 backend Sync 并执行 FS Sync/SyncMetadata，`Server.mu` 不在慢 I/O 期间持有。期间新 mutation 快速 `EBUSY`，只读 Stat/lookup/readdir/read plan 继续；同步失败/取消撤销 barrier，已有 Quiesce 时全局 Sync 不并发进入。真实 WebSocket/Local + 受控 DataFile Sync 覆盖阻塞、取消、与 Quiesce 冲突；files 普通 7.790s、目标 race `-count=5` 1.174s、整仓 test/vet/Pure Go build 通过。见[全局同步边界](../../docs/server-global-sync-barrier-20261124.md)。

- 2026-11-24 `/data1` 已完成用户要求的第二批可恢复迁移：四个固定根（三个非活动 AI 数据根与 Vitis 库）共 2,213 entries / 108,715,593,111 逻辑字节，复制到 disk1 隔离归档，archive 与独立 non-reflink restore 均按同一 manifest 全量 verify 通过，再按清单 SHA 和 (dev,ino,mode) 删除源树并发布兼容 symlink。`/data1` observed used 减少 104,723,062,784 B（available 等量增加）；活动 datanext2/tiered-vgpu/jcache/media/xfstests/models/FPGA 未触碰。归档与 restore 是数据所有者；见[记录](../../docs/data1-cleanup-20261124b-report.md)。

- 2026-11-24 `/data1` 归档工具已加固并补齐真实回归：scan/copy/remove 拒绝可见嵌套挂载与当前 PID namespace 的 cwd/fd 引用，remove 在 manifest 扫描后及首个 unlink 前复检；scan manifest 改为 0600、fsync 后原子发布且不覆盖；文件复制使用 `O_NOATIME`、保留稀疏空洞并检查源 inode/尺寸/mtime/ctime。15 项 tempfile 回归覆盖全周期、恶意/变化输入、真实 `/proc` 挂载点、no-atime、活动引用、私有 manifest 和稀疏文件。该工具只做可恢复归档，仍需 source quiescence；归档和 restore 是数据所有者。

- 2026-11-24 `metadata.changes` 的首包/截止回复与 25ms RAM hint 均已把本地 journal read 移出 `s.mu`：短锁准入保存精确 session epoch，锁外读取后再次校验 closed、principal、closing 与 epoch，关闭/换代返回 EBADF 且不交付页面。真实 WebSocket + bbolt 回归让首包和 hint 同时阻塞，独立 getattr 仍须在 2s 内完成；旧实现负控失败，新目标全包 7.837s、race 复跑 1.232s。cursor、Authority Gate 和点时 page 语义未变；见[长轮询并发](../../docs/server-metadata-feed-concurrency-20261124.md)。

- 2026-11-24 `files.Server.Quiesce` 已移除持 `s.mu` 等 `f.mu` 的长锁：短锁安装 mutation barrier、计数排空已准入的 handle 数据操作/HTTP 写/file.close/session.close，再逐文件 `TryLock`/Sync，最后 FS Sync 与 capture；只读 getattr/lookup/readdir/file.stat/read plan/direct.read 继续。取消撤销 barrier 可重试，HTTP 写计划返回 503 且保留。真实 WebSocket/Local 测试覆盖 Stat 持锁时取消、已准入 truncate 排空、拒绝 mutation/读继续/重入 Quiesce；目标普通 7.913s、关闭族 race 1.868s，整仓 test/vet/Pure Go build 通过。取得两把锁后的 core Close 和 reference Close 仍可能不响应 context；见[Quiesce barrier](../../docs/server-quiesce-barrier-20261124.md)。

- 2026-11-24 已新增 `utils/raftstore`：HashiCorp Raft v1.8.0 的纯 Go bbolt `LogStore`/`StableStore`，原子批量日志、范围删除、stable 字节和新建数据库父目录同步；独立 test-binary 在全部写调用确认后被 `SIGKILL`，同库重开逐条校验 term/vote/5 条日志。三节点 loopback TCP 真实选主/提交/leader 停止/新 leader 提交/原节点重开追赶通过；目标普通 `-count=5` 和 race 通过。共享 worktree 的整仓 `go test -p=2 ./...`、`go vet ./...` 与 Pure Go build 通过，但同树有其他代理未提交改动，不能归因本提交。当前只提交持久化原语，**未接入**生产 Authority/Meta FSM，也未迁移 weighted journal；详见[记录](../../docs/hashicorp-raft-store-20261124.md)。

- 2026-11-24 远端 `session.close` 已改为短锁准入：在 `s.mu` 下标记每会话 `closing`、设置 closeMu、touch 后释放；再串行轮换 epoch、撤销 lease/plan、逐个关闭 reference 与 handle。等待 `f.mu` 时释放 `s.mu` 并响应 context，失败保留 session/handle/refs/plan 供重试；closing 会话的新 open、plan、handle 操作、direct、状态读和 `metadata.changes` 返回 EBADF。真实 RPC/Local 测试覆盖无关 inode 进展、取消后 handler 退出、失败重试和持久正文重开；`fs/cluster/files` 普通 7.363s、全包 race 25.766s、整仓测试、vet 与 Pure Go build 通过。Quiesce 仍持 `s.mu` 等待 `f.mu`，reference Close 和取得两把锁后的 core Close 仍可能阻塞；见[会话关闭](../../docs/server-session-close-wait-20261124.md)。

- 2026-11-24 远端 `file.close`/`file.close_local`/`file.release` 已使用独立短锁准入：等待 `f.mu` 时释放 `s.mu`、响应 context，每次重试复核 session epoch/handle/file；取得两把锁后保持原 core 关闭、失败保留和重试语义。修复前新增真实 RPC 测试在 3.06s 报等待者未释放状态锁；修复后三个方法均验证无关 inode 进展、取消不消费句柄、重试成功和持久正文重开。`fs/cluster/files` 普通 7.996s、目标 race 1.443s、全包 race 25.524s、vet 和 Pure Go build 通过。`session.close` 的会话级路径已由上方后续提交处理；Quiesce 及 core 关闭边界仍见记录；见[记录](../../docs/server-close-wait-cancellation-20261124.md)。

- 本步父提交为 `ea6d9be`，已记录小载荷预检和运行中的 100k 测试；同 inode 条件重命名修复为 `db20639`，历史覆盖更正为 `f891429`，Stat 生命周期修复为 `0fadd6e`，benchmark special-stage 报告修复为 `5b42a67`。真实三 Meta/三 Data、33-stage smoke 曾在隔离 clone 和 disk4 目录运行并检查三件套 SHA，producer success=true/248 个 owned 进程零残留、8 节点/端口独立采样为零；harness dirty，不构成正式性能资格。详见[记录](../../docs/multiwriter-evidence-5098761-interrupted-20261123.md)。

- 2026-11-23 兼容 HTTP 写计划已绑定同一文件服务进程内的 `writeEpoch`：同 inode direct lease 成功建立会更换代次，签票后及完整 body 写入前重验；被拒的未完成计划只在表项指针匹配时回收容量。真实独立 writer 子进程完成 direct 写与 backend Sync 后，旧半包返回 410，三个 Local Data、单 Meta/Bolt 正常关闭重开后内容一致；目标测试 5 次、完整 files race 通过。该代次不持久、只覆盖 direct lease，本地 HTTP 后台写回的元数据提交仍未带持久 admission；客户端现把 HTTP 410 映射为 `syscall.ESTALE`（不自动重试），尚未解决跨 leader fencing。见[验证边界](../../docs/server-http-write-epoch-20261123.md)。

- 2026-11-23 Array 读取不再只保留首个 tombstone：两个不同 tombstone representation 同时存在时，Get/Stat/List/Repair/Put/PutImmutable/Delete 全部 fail closed 且不改成员对象；相同部分 Delete tombstone 仍收敛 NotFound。RAID1/RAID5 真实独立子进程在 primary record 发布、replica 间隔和 shard Delete 间隔被 SIGKILL，父进程重开后验证 stopped owner marker 阻止写入、分叉记录不被自动选择，停写后人工选择完整代次、显式复制 record 再 Repair/重开读回。目标测试 5 次、backend race/vet/Pure Go build 通过；负控在 `f66f46f` 上确实接受旧 tombstone 返回 NotFound。见[记录](../../docs/array-record-ordering-fail-closed-20261123.md)。

- 2026-11-24 对 `/data1` 顶层只读安全快照后，用户明确要求清理，本轮对固定 46 个旧 CompactFS 测试根完成 no-atime `O_NOATIME` 扫描、逐文件 SHA/元数据/xattr/硬链接组比较、`sync -f`、restore 演练，再按 (dev,ino,mode) 身份精确删除 204,561 条：`/data1` used 观测减少 606,199,808 B、free inode +147,999。归档与 restore 均在 disk4，是可恢复迁移而非物理擦除；主体 2.28 TB 仍是活动 `datanext2`/jcache/模型/FPGA 数据。详见[清理记录](../../docs/data1-cleanup-20261124a-report.md)。

- 2026-11-24 `session.close`/TTL 回收已移出长 `s.mu`：准入即置 `closing` 撤销该会话新计划/租约/句柄/状态读，显式关闭与过期共享每会话 `closeMu` 票据，等待 `f.mu` 与关闭参考时释放状态锁；`CloseLocal` 失败保留所有权供同票据重试，取消不消费重试者。真实 RPC + Local 注入暂停/失败、重开读回通过；取锁后 core 关闭本身仍不响应 context，且不证明跨节点/物理故障。见[边界](../../docs/server-session-close-concurrency-20261124.md)。

- 2026-11-24 `/data1` 顶层 no-atime 尺寸图完成：378 项、87,311 文件、2,211,511,517,184 B 分配，0 拒绝、0.859 s。`datanext2`（1.20 TB）与 `tiered-vgpu`（0.84 TB）占 92.3% 且均为活动负载；其余大块是 AI/模型、FPGA/QZ、xfstests、media-gateway 与 jcache，均属受保护。46 根清理之后不存在可直接安全删除的大块；唯一 >1 GB 的旧测试草稿是策略保护的 `compactfs-xfstests-full-5yu7jf78`（1.5 GB/59,774 文件），需用户显式批准才能走同一归档流程。详见[尺寸图](../../docs/data1-size-map-20261124.md)。

- 2026-11-23 官方上游补充核查：HashiCorp Raft 最新正式 `v1.8.0`、MPL-2.0、Go 1.25；etcd Raft `v3.7.0`、Apache-2.0、Go 1.26；HashiCorp raft-boltdb/v2 最新 `v2.4.2` 也要求 Go 1.26，而项目当前 Go 1.25。较旧版本及组合的纯 Go 构建、持久化和性能均未测试，现行 weighted 组未迁移；见[审计补充](../../docs/raft-engine-maturity-audit-20261123.md)。

- 2026-11-23 已启动新 100k evidence：clean detached `db20639`、三 Meta / 三 RF3 Data、单机 loopback，独立根 `/srv/compactfs-xfs/disk4/cpfs-evidence-small-100k-rrEGv3Xb/`；data payload 256 B/文件、append 64 B/次，独立 1 MiB correctness/chunk 测试仍按原固定大小。运行于 CPU80–87、`GOMAXPROCS=4`、nice10/idle I/O，stage timeout 3600s、总体预算 6h、最小空闲 100 GiB；其他开发测试可能共享宿主和 disk4，不能称为隔离峰值。此时尚无最终报告，状态 RUNNING，不能称 PASS。日志和报告可能含测试身份；只输出安全的 stage 名/计数，不打印完整 argv 或原始日志。完成后核对 source/binary/harness、三件套 SHA、raw、实际覆盖和 owned 进程/端口，并保留全部原始数据。

- 2026-11-23 同 inode 条件 `rename_entry` 自锁已修复：只为不同 inode 的目标执行独立清理，同 inode 仍执行源 lease、Sync 和最终 CAS/PathCAS。旧版真实 RPC/Local 子进程在 20 秒负控超时；新测试覆盖两侧错误 token、事务窗口竞争、失败/重试及重开。整仓测试和完整 race 的真实结果见[回归](../../docs/server-rename-same-inode-20261123.md)；它不解决 close 等锁取消或兼容 HTTP 跨 lease fencing。

- 小载荷真实集群预检在 disk4 `/srv/compactfs-xfs/disk4/cpfs-small-preflight-lsW6lTho/` 已自然结束：clean `f891429`、3 Meta/RF3、1000 文件、每文件 256 B、每次 append 64 B、`oldcmp` c=1，producer success=true、27 stages 零 stage 错误；random read 1000/1000 完整校验，random write/append/write 各 1000 操作与 16 样本校验。report/summary/manifest SHA 分别为 `b4872615f1ccfedd8bd4b538e78ccabd5ff61cb967850f596cf57cf9c72931cf`、`f8529417a025492839021a3afea9d8518cafbdb999cb16063d489bef60da2d59`、`5af00a410115069d3d58f1f00973e6fe77084e970b2cd6ef2e52e4861d3a3750`，manifest 两级匹配；producer 报 35 owned 进程无残留，独立采样 8 个服务 PID/starttime 不匹配存活进程、8 端口无 LISTEN。仅用于验证小载荷功能和报告，不是 100k、旧版对照或隔离性能；运行期间有本机其他测试。需从更新后的 clean commit 发起新 100k evidence。

- 2026-11-23 独立重读历史 `34ff102` report（SHA-256 `10e0ac77b268a4050189d23571bbb545666ea5bf12c417ca80e09622db55de30`，326 stages）后纠正历史覆盖：100k lookup/stat/list/open 为 c=1/32，而 create/delete/rename/random read 仅 c=32；100k 不是所有操作全并发。未改原始产物，也未把历史数据外推到当前提交。

- 2026-11-23 已验证 `getattr`/`file.stat` 与最后句柄关闭竞争：不再把临时读取计入真实 handle 的 `refs`，而以 `s.mu -> f.mu` 顺序固定共享文件，文件锁竞争时释放状态锁、可取消并重新核验 session/handle。受控失败矩阵覆盖最后关闭、零引用 unlink 和不同 inode rename 替换，旧代码相关 22 个组合负控失败；另有真实 HTTP/WebSocket + core Local backend 的注入失败、重试和持久正文重开。整仓 Go test（大部分缓存）、vet、纯 Go build 及 files 全包 race PASS；关闭持状态锁等待文件锁仍不可取消，条件同 inode 自锁与兼容 HTTP 进程内跨租约代次问题已在后续分别修复；参见[生命周期](../../docs/server-stat-lifecycle-20261123.md)。

- 2026-11-23 兼容 HTTP `read.plan/write.plan` 的 core 读与签票已离开长时间状态锁；read 在 `s.mu -> f.mu` 固定共享文件后复制快照，签票前 `pendingPlans` 与已发布 plans 共同受 MaxPlans 限制。会话每次关闭尝试更新进程内身份，失败时保留句柄但拒绝关闭前已等待/签票的请求；发布前复核 context、有效期限、session/principal/handle/file、容量/ID 与 write 的活动 direct lease，lease 清理后再复核 context/期限。新增成功/失败关闭、过期、取消、容量及 HTTP body/lease 顺序回归；`fs/cluster/files` 全包普通/race PASS。该早期实现的旧计划跨 direct lease 问题已由上方本地代次修正，但仍不是完整 durable fencing；签票 callback 若忽略 context，slot/快照将保留至返回。部分测试与 disk4 formal evidence 重叠，不作为性能证据。详见[计划并发边界](../../docs/server-transfer-plan-concurrency-20261123.md)。

- 2026-11-23 旧 benchmark 停止后，同一真实 HTTP/RPC fixture 在 baseline `1b19c01` 与候选间交错两轮，在一个文件的读取被刻意阻塞 150 ms 时，另一个文件 Truncate 的 10 样本中位数分别为 150360 µs、286.5 µs；测试源码 SHA、逐样本和环境见[诊断对照](../../docs/server-transfer-plan-concurrency-20261123.md)。它不是常态吞吐、持久化或跨进程集群性能。

- 2026-11-23 整仓 `go test ./...` 曾因长 `/srv/...` TMPDIR 造成 Unix socket 路径过长而失败；改用短 symlink 后，Auth 正确拒绝带 symlink 的状态路径且其他包也失败，这两次均不能记为 PASS。随后在私有 mount namespace 内将本次专用 disk4 临时目录 bind 到短路径 `/tmp/cpfstest-1zkexl/m`，低优先级 `CGO_ENABLED=0 GOWORK=off GOMAXPROCS=4 go test -p=2 ./...` 全部 PASS，加入诊断对照测试后重跑同样 PASS（大部分包使用 Go 测试缓存，`fs/cluster/files` 6.415s）；每次私有 bind 均已卸载。`CGO_ENABLED=0 GOWORK=off go vet -p=1 ./...` 与 `go build -trimpath -o bin/compactfs .` PASS。

- 2026-11-23 本机 PID 570110 的 clean `5098761` evidence 在 special stage 已执行后被静态确认为报告构造必定 KeyError（special stage 无 `setup_only`，success/error/fallback 均直接索引）。为避免继续消耗资源，于 22:11:47 CST 以 pidfd 核验 starttime、父/进程组、脚本/隔离路径及日志 FD 后仅向该自有 supervisor 发 SIGINT；不发送进程组信号。原始工作根 `/srv/compactfs-xfs/disk4/cpfs-evidence-5098761-ymLsGdjX/` 保留，不改写或删除；日志出现 `KeyError: 'setup_only'`，report/summary/manifest 均缺失，run 为 INCOMPLETE，不得自称通过。只读核验 SIGINT 前记录的 supervisor、8 节点及 8 worker 的 PID/starttime 均消失，8 个日志识别出的端口无 LISTEN；可见进程及 mount namespace 中未发现该 run 根引用。该采样不能证明所有历史 worker 或其他网络 namespace，亦不等于 producer cleanup 报告。报告脚本修复需新提交和新隔离 run；运行中目标测试曾重叠，且该旧代码并非 current HEAD。

- 2026-11-23 `/data1` 定向 no-atime 清点：51 个 CompactFS 候选目录约 535,670,784 allocated bytes，111 个候选小文件约 679,936 bytes，均非能直接确认可丢弃的垃圾。主要占用含其他活动工作负载/模型/归档；没有删除、迁移或覆盖其内容。后续仍须完整备份、独立 restore、核验活动引用与所有权后才能清理；不能把这份候选清单当删除授权。更早上下文曾再次将隔离基准的临时 mesh key 输出到工具日志，见[审计](../../docs/data1-manual-audit-atime-20261123.md)。

- 2026-11-23 `file.setattr|truncate|discard|sync|flush|fsync` 已从长时间 `s.mu` 覆盖拆出：短锁内复核 closed/session/handle/lease 后，在仍持有 `s.mu` 时 `TryLock` 共享文件，成功即释放 `s.mu` 并按既有 `s.mu -> f.mu -> core` 锁序执行；文件锁争用和请求取消不占用状态表。不同 inode 可并发，活动 direct lease 对 setattr/truncate/discard 仍 EAGAIN。新增真实 HTTP/RPC 阻塞 Sync 回归证明无关文件可完成及取消等待有界；目标全包普通/race、vet、Pure Go build PASS。测试以 CPU94–95、nice19、GOMAXPROCS=1、-p=1 与 disk4 formal evidence 有时间重叠，不构成吞吐结论。详见[并发边界](../../docs/server-file-operation-concurrency-20261123.md)。

- 2026-11-23 两条只读审计已固化为可执行收口路径：State 锁审计区分 74ea2fe/e903556 已完成部分、必须保留的 Gate/Lease/Store/CAS/Sync/Close 线性化点和后续 operation pin 顺序；Raft 成熟性审计确认现行固定成员 weighted 引擎不能原地切换 HashiCorp/etcd，可行范围仅是显式版本化的 fresh equal-weight/single-voter 引擎加 source-neutral 离线迁移。两者都未新增能力或测试通过声明。

- 2026-11-23 `files.Server` 的 volume/heartbeat、namespace/inode 只读、xattr 读取、readdir 与已绑定 `file.stat` 曾从长时间 `s.mu` 覆盖中拆出；当时临时引用 pin 存在最后关闭误判，后由上述 Stat 生命周期修复更正。新增阻塞 `readdir` 时独立 `lookup` 必须完成的确定性 RPC 回归；当时全包普通/race、vet 与 Pure Go build 在 CPU94–95、nice 19 通过。此步没有吞吐结论，且与当时运行的 disk4 evidence benchmark 有时间重叠。

- 2026-11-23 控制 RPC 的 authority Gate 已移出 namespace 状态锁：普通 `handle`、`metadata.changes` 和兼容 HTTP 写计划在 Gate 等待期间不再占 `s.mu`，返回后短锁重验 closed/session/handle/plan/lease；新增确定性阻塞测试证明 Gate 等待时 `TryLock` 成功，完整 `fs/cluster/files`、目标 race、vet 与 Pure Go build 通过。此项不改变 Store/Raft/fencing/Sync 语义，也没有集群吞吐 A/B；全局 Store/Authority 提交串行仍是独立瓶颈。

- 2026-11-23 旧单 Writer/当前分布式 c=1 的正式 3×3 已完成，但独立 verifier 为 **`INCOMPLETE`/`success=false`/`failures=[]`**，不是性能资格。18 份 raw 的 SHA 链、27-stage、correctness/抽样、数值重建与 72 进程/72 端口清理检查通过；r2 n=10000、r3 n=1000、r3 n=100000 三处整秒时间边界无法证明配对顺序，producer 未发布 coordinator SHA/argv，current client ELF 已不可重哈希。最终报告 `edd2ee...45bf`、verification `bc5d2d...6dc87`；100k 中位数仅作诊断，不得计算正式 speedup。详见[非合格资格](../../docs/old-singlewriter-formal-3x3-incomplete-20261123.md)与[精简 JSON](../../docs/old-singlewriter-formal-3x3-incomplete-20261123.json)。

- 2026-11-23 当前主线 clean `ef98deb` 已完成真实串行 strict 双 FUSE 缓存一致性矩阵：独立 Gateway/Auth、三 Meta voter、三 RF3 Data、mount-a direct 与 mount-b proxy，62 operations/40 commands，49/49 required checks PASS、1 observational、0 failure。旧 FD 的外部写/truncate/扩展、rename/unlink/同名重建、双 writer append、不同 1 MiB 窗口和重叠 1 MiB 窗口均有真实内核读回；重叠窗口最终为单一完整 payload，无撕裂。source 运行前后 clean，binary SHA 前后一致；cleanup 无残留自有进程/挂载，8/8 动态端口关闭，`/cpfs` 未变。原始 report SHA-256 `97364a8c...1781750`，详见[记录](../../docs/multiwriter-cache-consistency-20261123.md)。正 TTL、本地 cached FUSE 跨导出页失效和跨主机 NBD 仍未覆盖。

- 2026-11-23 `/data1` 六个精确注册 worktree 已完成可恢复归档并解除注册：8,077 个普通文件、517 个子目录、262,458,810 logical bytes 与对应 Git admin 先归档到 disk4 `data1-six-worktrees-20261123T123733Z.5_xa4wrr`，并从独立 restore 副本全量校验；`SHA256SUMS` 独立复算 8,136/8,136 OK，源↔归档↔restore 的 size/SHA/mode/UID/GID/mtime/xattr 零差异。六个源根与六个 Git admin 均 ABSENT，精确注册为0，`/data1` used 减少291,856,384 B、inode 减少8,600。归档和 restore 是数据所有者，不得删除；详见[记录](../../docs/data1-six-worktree-relocation-20261123T123733Z.md)。

- 2026-11-23 detached 性能根因步骤新增固定 CPU raw 单叶直写优化：客户端跳过编码前已无收益的 `direct.lookup`，由 `direct.prepare` 的 placement 权威查找负责既有 canonical Ref、容量 reservation 和三副本票据；`fpga-raw`、压缩和 CDC 多叶不变。无 wire/卷格式/同步/fencing/RF3 改动。独立 RPC observer 和 raw 去重回归、`fs/cluster/files` 普通/目标 race 通过；同数据集进程内 1 KiB/4 KiB 微基准交错两轮，candidate median 分别约快 3.71%/4.57%，alloc/op 约少 8.2%。完整三 Meta/c=1..32 和正式 benchmark 未运行，见[记录](../../docs/direct-raw-write-preprobe-20261123.md)。

- 2026-11-23 MinLZ 单 CPU 解码栈溢出已修复：上游 `Reader.WriteTo` 固定按 `runtime.NumCPU` 选择并发，CPUs=1 时 `DecodeConcurrent(1)` 再经 `io.CopyBuffer` 重入同一 `WriteTo`。实现改为受 `GOMAXPROCS` 上限 8 的有界并行；单 worker 以只暴露 `Read` 的包装走复制路径。`GOMAXPROCS=1` 全 MinLZ 测试、`codec/decoder`、`fs/chunk` 与目标 race 通过；格式/卷兼容不变。

- 2026-11-23 全仓 `go test ./...` 暴露 `scripts` 目录同时编译两个未加构建约束的 `main`：独立 RAID/EC helper 与 open-handle helper 冲突。两者及其按文件测试现统一加 `//go:build ignore`，保留显式 `go test file.go test.go` 与 `go build file.go` 用法；这是全仓门禁修复，不改变任何 helper 逻辑或证据。

- 2026-11-23 真实双 FUSE 缓存一致性矩阵 harness 已独立提交：源码/manifest 必须来自干净且 self-hashed 的 Git worktree；构建、集群、FUSE 与 helper 子进程均先登记 PID/starttime/PGID 并在信号前复核，启动/readiness 失败和 leader 提前退出都走统一清理；报告用固定目录 fd、`O_NOFOLLOW`、独占 hard-link 与目录 fsync 原子发布。`--help`/dry plan 可用，真实 `--execute` 仍需提交后从干净 worktree 串行运行完整双挂载矩阵。61 项 Python tempfile/真实进程生命周期回归通过；未启动真实集群/FUSE，测试通过不等于缓存一致性 PASS。

- 2026-11-23 `/data1` 只读 relocation preflight 已收口：文件和目录逐组件 `O_PATH|O_NOFOLLOW` 固定、经 `/proc/self/fd` 以 `O_NOATIME` 重开并前后核对路径身份；源/归档父目录、旧工具和 manifest 均拒绝 symlink 替换。源扫描拒绝内部 symlink、特殊文件、已登记 worktree、活动进程、候选挂载和已知 benchmark，错位或不可核实时 fail closed。CLI 始终只输出 `INCOMPLETE_READ_ONLY`/`INCOMPLETE_REFUSED`，不执行复制、交换、删除、持久报告或授权迁移；57 项 tempfile 回归通过。仍不检查非主线程私有 fd 或源外 unlink 硬链接，也不是锁/快照。

- 2026-11-23 benchmark 产物收尾已独立提交：`finalize_artifacts()` 统一原子写 report/summary/manifest 的字节和 SHA 链，interruption 或首次错误报告构造再次中断时仍尝试生成失败报告，并在清理后发布三件套；未接受 plan 不再被误报为 accepted。Python 35 项 tempfile 回归通过；此提交不产生或改写任何真实性能结果。

- 2026-11-23 Array `CPFSAO01` 顺序安全边界已在本步收紧并有真实 Local 回归：tombstone 仅在与全部可达 live 记录具有同一 representation（仅 `deleted` 位不同）时优先，保留精确的 partial-Delete 收敛；tombstone 与不同 live 并存、或两份 live 不同，均返回 `ErrArrayUnavailable`+`ErrArrayRecordDivergence` 且不改各成员 record。Put/PutImmutable/Delete/Repair/Stat 使用严格读，任一选中成员 record Get/parse 失败即 fail closed，避免覆盖无法比较的未读记录；Get/List 仍可从一致可见副本降级读。新增六成员顺序、旧 tombstone 晚于已确认重建、record 读取失败后四种变更和显式全成员权威副本恢复测试；`fs/backend` 全包、目标 race、vet 与 Pure Go build 通过。未改 CPFSAO01/超块/part key/卷格式，仍无 generation/epoch，不会自动裁决历史新旧，旧二进制/Afero 混跑和物理掉电仍未验收。详见[记录](../../docs/array-record-ordering-fail-closed-20261123.md)。

- 2026-11-23 约 19:09–19:12 CST 主代理再次误执行 `du -sh /data1/*` 和逐顶层目录 `du -sxB1`，并通过顶层 `find` 读取 symlink 目标；目录及链接 atime 可能再次变化，无事前快照无法恢复。又把运行中隔离 benchmark 的临时 mesh key 随完整进程 argv 输出至工具日志；未写仓库，结束后须确认相关进程/监听停止。未主动删除/迁移/写入源文件内容；见[审计记录](../../docs/data1-manual-audit-atime-20261123.md)。禁止再次遍历 `/data1` 或打印进程 argv。

- 同时在 formal 最后一组 cleanup 阶段并行运行了 Go `./export/fuse -run TestRemote`、`./fs/backend -run TestArray...`、`./fs/cluster/files ./fs/option` 及三个 Python tempfile 套件（33/57/55 项），均通过，但未限制 CPU/优先级；随后 `nice 19` 运行 FUSE 目标 race 测试通过。它们与正在运行的性能任务发生时间重叠；不得称该组严格隔离，须在独立资格说明中披露影响不明。

- 2026-11-23 Array 审查发现 `CPFSAO01` 不含可靠代次时，不同 live 与 tombstone 混合的恢复策略存在安全歧义。最初尝试让 tombstone 在所有成员顺序中优先虽符合旧注释，却可能覆盖已确认的较新 live 记录，候选行为已撤回；正在用真实 Local 临时目录复现旧 tombstone 恢复和成员读取失败后 Repair 覆盖的边界。不得把故障状态下自动选择 tombstone 写成已确认数据安全，亦不得将临时负控外推为物理掉电或全部 RAID 布局。六种混合顺序在原行为下的保守 divergence 测试与相关文档尚在整理。

- 2026-11-23 未提交的 `/data1` 只读 relocation preflight 已强化：普通文件与目录通过 `O_PATH|O_NOFOLLOW` 逐组件 pin，持有的 inode 经 `/proc/self/fd` 加 `O_NOATIME` 重开并检查路径身份；源和归档父目录不再调用 `realpath`，比较器拒绝 `.`/NUL 无效条目。临时目录测试 57/57 通过，其中以 test double 验证 lstat 后替换成 symlink 的 xattr/atime 负例；此工具仍不会执行迁移/删除，也不是锁或快照。路径式进程检查仍可能漏掉非主线程私有 fd 和外部已 unlink 硬链接；xattr 多调用与所有身份复核也不能消除后续竞争。此候选尚未提交，也没有在 `/data1` 运行。

- 2026-11-23 约 18:36–18:38 CST 再次误用普通工具检查 `/data1`：审查代理列出顶层并读取符号链接目标，主代理的 `du -x -d1` 递归遍历同文件系统目录；可能更新目录及链接 atime。disk4 有两个归档工具文件被普通读取；没有事前快照，无法确认实际变化或恢复。未主动迁移、删除或写入源文件内容，不代表其他元数据经逐项验证。两个本地 ignored relocation `.pyc` 的 mtime 对应代理 `py_compile`，不能判断是否覆盖先前文件，保留现场。详见[记录](../../docs/data1-manual-audit-atime-20261123.md)。此后只允许 `df` 和经审核的 no-atime 定向预检。

- 2026-11-23 当前未提交工作：远端 FUSE 目录句柄跨请求保留未消费页会向后续 READDIRPLUS 返回旧名字/属性；strict TTL0 下仍可能注册已替换的旧 inode，正 TTL 下还可把旧属性授予新租约。新增本地 core+remote wrapper 的 raw 协议回归：修改/删除/重建 × TTL0/30s 六格修复前均失败，页读取后重建 × 两种 TTL 的旧 inode 注册负控也失败。候选实现每个远端 wire 请求按最后消费名重读未消费页，远端 READDIRPLUS 发零 EntryOut、无 lookup 引用；目标及原有目录回放测试和目标 race 通过。它尚未提交，未完成真实双挂载/跨进程验证或性能对照，不能把 raw 单元通过当最终缓存一致性验收；EOF、已消费游标之前插入、并发目录视图和正 TTL 叠加限制见文档。

- 正式 old-singlewriter 3×3 的最后一组在 disk1 运行期间，上述 Go 定向无挂载测试、race 与 Python tempfile 静态测试曾并行运行；Go 命令以 CPU95、`nice 19`、idle I/O、`GOMAXPROCS=1`、`-p=1` 限制，目标包不启动 FUSE 或集群。运行是共享主机环境，不能把该 benchmark 描述为完全无其他负载；非合格资格记录已如实列出重叠，不能把它解释为隔离峰值。

- 2026-11-23 formal 的最后一组还与额外轻量验证重叠：18:40:39、18:45:02 和 18:45:46 CST 的 relocation Python tempfile 测试分别 50/53/55 项通过（每次约 0.2 秒，`nice 19`）；18:42:38 的 cache-consistency Python 测试 46/46（CPU95、`nice 19`、idle I/O，0.154 秒）；18:43:29–18:43:40 的远端目录 Go 定向测试（CPU0、`nice 19`、idle I/O、`GOMAXPROCS=1`、`-p=1`）6 个顶层测试及 18 个子用例通过，覆盖 plain READDIR 的变更、回放和 rewind。这些测试不启动 FUSE 或集群，但 benchmark 可使用所有 CPU，不能宣称严格资源隔离。

- formal 运行期间 18:48:08 与 18:48:59 CST 又分别运行了 56/57 项 relocation Python tempfile 测试，均约 0.2 秒、`nice 19`；18:49:03–18:50:03 两次远端目录挂载测试的低优先级编译和默认跳过检查使用 CPU95、idle I/O，未启动挂载。新增挂载测试通过控制真实 ReadDirectory 页返回时序，设计为在两处自有 FUSE 挂载之间测试迟到 PLUS 与同名重建，但它共享进程内 core，尚未在内核实际运行，不能当作跨进程/网络证据。独立审核还发现未提交 cache-consistency runner 的短命构建/命令子进程组清理边界待修复；在完成审查和正式 benchmark 退出前不可执行该 runner。

- formal 运行期间 18:58:47 起运行了隔离 Local Array 的六顺序负控（原始实现均拒绝，证明与旧“任一 tombstone 优先”文案不符），18:59:41–18:59:49 对已撤回的候选运行了六顺序及三个边界测试；Go 测试使用 CPU95、`nice 19`、idle I/O、`GOMAXPROCS=1`、`-p=1`。19:01:12–19:01:30 运行了 cache-consistency runner 的 52 项 Python 临时测试（2.364 秒），未启动真实 FUSE 或集群。候选撤回不改变这些原始观察；全部与正式 benchmark 重叠，须在资格说明中披露。

- 2026-11-23 约 18:01–18:05 CST 代理误续 `/data1` 审计，递归遍历了 17 个历史目录、读取其中 3 个符号链接，另对 31 个历史目录执行递归 `du`，并在 disk4 做了 `find`；随后又误执行 `du -sb /data1`。relatime 下目录和链接 atime 可能更新；没有事前快照，无法确定变动范围或恢复，操作未主动写入文件内容、迁移或删除。后一次 `du` 的错误输出被重定向，数值不作为完整扫描或清理依据，完整范围见[记录](../../docs/data1-manual-audit-atime-20261123.md)。进程检查还把隔离 benchmark 临时 mesh key 输出到工具日志；未写入仓库，待 run 自然结束后确认对应进程退出及临时凭据不再使用，不应重复输出进程完整 argv。

- 2026-11-23 `/data1` safe-P 的 14 个历史测试根已完成可恢复迁移到 disk4 `data1-safe-p-20261123.92xlFs0V`：10,475 entries/7,688 文件/2,780 目录/7 symlink，1,064,745,886 logical bytes。源/归档/独立 restore/删除前对照四次 compare 零差异，7,688/7,688 SHA 与 fsync 通过；7 symlink 按 target 精确 unlink，其余按 manifest size/SHA 删除，14/14 源 ABSENT。`/data1` used `2,284,899,819,520 → 2,281,361,911,808`（-3,537,907,712 B）、inode -10,475。归档是数据所有者，不得删除；不是物理擦除，且 relatime atime 未被保留。详见[记录](../../docs/data1-safe-p-relocation-20261123.md)。

- 2026-11-23 17:50 CST 左右人工空间审计使用 `du -x -d1 -B1 /data1`、对 14 个候选根 `os.walk` 和 7 个内部 symlink `readlink`；`/data1` 为 relatime，目录及 symlink 的 atime **可能被更新**，未保存操作前值，数量与原值不可确定。没有对这些目录执行文件内容写入、迁移、交换或删除；不应声称此次审计无任何元数据副作用，也不要猜测/尝试恢复原 atime。后续预检须使用经测试的 `O_NOATIME` 并在无法无副作用读取 symlink 时拒绝。详见[记录](../../docs/data1-manual-audit-atime-20261123.md)。

- 2026-11-23 `/data1` audit-2 的 4 个 SAFE 文件已精确清理：3 个 Git-backed 顶层源码快照和 fuse-coexist `harness/__pycache__/support.cpython-314.pyc` 先归档到 disk4 唯一 no-replace 根 `/srv/compactfs-xfs/disk4/data1-safe-audit2-20261123T1648Z.BkuVMCJQ`。4/4 SHA、size/mode/uid/gid/mtime/xattr 清单、`sync -f`、删前/删后及重定位脚本恢复演练全部通过；随后只按精确路径 `unlink` 四个文件，并在确认唯一空的 `__pycache__` 后精确 `rmdir`。已删除文件 27,659 logical bytes/32,768 B 分配块、inode -5；紧邻 `df -B1` used 观测 `2,284,899,917,824 -> 2,284,899,852,288 B`（-65,536 B），但 formal benchmark 同时写入，不能把差额全部归因于本批。归档自身占 disk4 65,536 B，是可恢复迁移而非物理擦除；worktree、symlink、约 4.06 GiB 文档/证据 UNKNOWN 及全部用户/AI/FPGA/xfstests 数据未处理。详见[执行记录](../../docs/data1-safe-audit2-cleanup-20261123.md)。

- 2026-11-23 `meta.Scope` 的 durable capability 门禁已补齐：如果 base 自己实现 `AsyncUpdater`，即使同时声明 `DurableReplicatedCommitter`，Scope 也返回 false，避免 view 隐藏唯一的异步 surface 后让 core 误跳过元数据屏障。新增独立 scope 测试与目标 race 通过；生产 `replica.Engine` 不实现 AsyncUpdater，因此当前严格链行为不变。
- 2026-11-23 RAID/EC 多进程 runner 已适配 divergent live record fail-closed 语义：写提交边界先验证 Get 与 Repair 以 `unavailable` + `array commit records diverged` 拒绝，再由新增独立 `authorize-record` helper 在明确指定源成员后把该 record 复制到所选组，最后验证唯一记录和正文。`authorize-record` 只模拟停写后的运维权威选择，不是在线 API/自动 Repair；runner Python 7 项与 helper build/vet 通过，当前 HEAD 八布局真实矩阵尚未重跑。
- 2026-11-23 Array divergent live record 的回归已从进程内故障注入扩展到真实独立 Go 子进程：子进程继承两个真实 Local 成员目录，把先前完整 record 只写回主成员；父进程重新打开 Array 后 `Get`/`Stat`/`Repair`/`Put`/`PutImmutable`/`Delete` 均返回 `ErrArrayUnavailable` 包裹的 `ErrArrayRecordDivergence`，并逐成员确认两份有效 record 原字节未变。测试与目标 race 通过；不改变 CPFSAO01、无 generation/epoch，旧二进制运行中互操作仍未闭合。
- 2026-11-23 `/data1` B 级清理已实际完成：三个旧 Multi-Writer smoke evidence 根（5,708 entries/5,382 files/248,983,552 B 当前分配块）整根归档到 disk4 `data1-b-evidence-20261123.mtw7Fi`。source↔archive data/admin 双向 SHA+metadata+hardlink 零差异，三个 HEAD bundle 均独立 clone 校验，归档 SHA256SUMS 5500/5500，从归档恢复 5,708 entries 再比较零差异。随后无 `--force` 移除三个 worktree，按源 manifest 精确 `unlink`/`rmdir`，三个 `/data1` 根和三个 Git admin 目录均 ABSENT；整树 `du` 观测 `2,216,044,777,472 -> 2,215,795,769,344 B`。归档与 cleanup 日志是当前数据所有者，不得删除。详见[执行记录](../../docs/data1-b-evidence-cleanup-20261123.md)。
- 2026-11-23 Array live-record 历史分叉现在 fail closed：`readRecord` 比较全部可达选中成员的完整有效 record；任一见到的 tombstone 优先以保留部分 Delete 收敛能力，没有 tombstone 时所有 live record 必须字节一致，否则 Get/Stat/Repair/覆盖写在修改前返回 `ErrArrayUnavailable` 包裹的 `ErrArrayRecordDivergence`。新增 RAID1 真实状态机回归，证明旧 live record 仅回写主成员后不会按成员顺序静默选旧/新；目标测试、`fs/backend` 全包、vet、目标 race 与 Pure Go build 通过。CPFSAO01/超块/卷格式未变；恢复仍需停写并由运维选择权威副本，尚无 generation/epoch。
- 2026-11-23 修复远端 FUSE 元数据策略误判：`Mount` 现在要求远端 Access 显式报告 `MetadataCacheTTL`；0 表示严格、正值按 ≤1m bounded-stale，缺失/负值/超限均 fail closed，不再把 0 内核租约与底层正 TTL 用户态缓存混合误报为 strict。`files.Client` 已提供该能力，远端 wrapper 必须转发。目标 FUSE 测试、vet 与 Pure Go build 通过；双挂载旧 FD/rename/unlink/truncate 真实矩阵及本地 cached FUSE 跨导出页失效仍未验收。
- 2026-11-23 已修复 Array 部分 tombstone 不收敛：`Repair` 读到已删除 record 时先在同一 per-object 锁与成员 superblock 校验下把 tombstone 覆写到全部选中成员，再返回 `ErrNotFound`；`Delete` 对已存在 tombstone 的重试仍执行精确 part 清理并以 `errors.Join(ErrNotFound, cleanupErr)` 报告结果。新增两个真实 Local/Memory 状态机回归，`fs/backend` 全包测试、vet、目标 race 与 Pure Go build 通过；无格式/超块/record 字段变化。详见[验证](../../docs/array-tombstone-repair-convergence-20261123.md)。record 仍无 generation/epoch，历史分叉的 live record 裁决未解决。
- 2026-11-23 `/data1` B 级扩展审计确认三个旧 Multi-Writer smoke evidence 根为唯一明确 B 级批次；该批已在 formal benchmark 继续运行于独立 disk1 时完成整根归档、双向校验、恢复演练、worktree 解除和精确删除。新增确定失败产物 `cpfs-xfests-current-20261116` 只有 104 KiB；11.25 MiB 脏 evidence worktree、15 个 192 KiB scratch/patch/backup 和 102 个 560 KiB 无来源小文件均默认保留。详见[审计摘要](../../docs/data1-b-evidence-cleanup-audit-20261123.md)与[执行记录](../../docs/data1-b-evidence-cleanup-20261123.md)。
- 2026-11-23 `c7cf0d6` 已将正式 old-singlewriter verifier 从报告自述提升为固定 Git object/checkout/27-stage/topology/时间顺序证明，55 项 verifier 与 37 项 compare 回归通过；`f584d45` 将 current benchmark 的 report/summary/stage-start 时间改为 RFC3339 纳秒，28+24 项 Python 回归通过。正式 3×3 由旧的整秒 producer `8f8c9b6` 实际完成；其 r2 n=10000、r3 n=1000、r3 n=100000 三个 raw 时间量化无法证明先后，独立 verifier 最终为 `INCOMPLETE`，不能补造为 PASS；新 producer 只约束后续正式复跑。
- 2026-11-23 `39d19bb` 修复 replicated Apply 的幂等持久边界：新 seq 和已应用/更旧 seq 都走同一原生 `Syncer.Sync`，先前 Sync 失败不会被同 seq 重试误报为 durable。`fs/meta` 定向测试和 vet 通过；真实 weighted Bolt 测试证明成功 Apply 在原生 Sync 返回前不完成、同 seq live replay 仍再次 Sync，Sync 注入失败则 Raft fail closed 并保留原因。
- 2026-11-23 `6bb232d` 增加显式 `DurableReplicatedCommitter` capability：仅 base 具有经 Scope 可穿透的原生 Syncer 时，`replica.Engine` 声明成功 Update 已同事务提交 edits+marker 并完成原生 Sync；未知/standalone/无 Syncer 保守返回 false。此前未提交的 `fs/core` 跳过重复 barrier 候选经独立审查发现会丢失后续 base Sync 的健康、队列和新发 I/O 错误边界，已撤回并归档到 disk4；不运行 A/B、不声称性能收益。现有发布后完整 Sync 保留；新增 weighted Raft/Bolt scoped Sync 与 core external commit 的故障回归，去掉 Sync 的负控按预期失败，见[记录](../../docs/metadata-external-sync-boundary-20261123.md)。

- 2026-11-23 `/data1` A 级 8 个精确路径已完成可恢复清理：12 文件/117,682,725 logical bytes/117,706,752 B 分配块先归档到 disk4 `data1-safe-r-20261123T062319Z-3c2135ae`，payload 12/12 SHA 通过；首次 runner 删完全部文件后在首个空目录因父 mtime 变化主动停止，该失败在 SUMMARY/delete-failures 原样保留，随后精确 `rmdir` 四个已复核空目录。`/data1` used `2,285,239,664,640 -> 2,285,121,892,352 B`、inode -16，8/8 根 ABSENT。归档 checksums 27/27、恢复脚本语法通过；B 级 worktree 证据、C/D 均未动。详见[A 级清理记录](../../docs/data1-safe-r-cleanup-20261123.md)。

- 2026-11-23 `/data1` 下一轮只读审计完成：[报告](../../docs/data1-next-cleanup-audit-20261123.md)确认 A 级 8 路径/12 文件/117,706,752 B 分配块可在唯一归档后精确回收，B 级 3 个 old smoke evidence 根/336,429,056 B 必须整根归档并先解除 Git worktree 登记，C 级仍被文档/证据/worktree 引用，D 级活动 jcache、用户/AI/FPGA/xfstests/迁移目标禁止触碰。审计期间零删除/移动/写入 `/data1`；formal benchmark 仍运行，因此本轮只提交审计，不执行 A/B 清理。

- 2026-11-23 `e67b933` 已在 Authority 块层 runner 内补齐 `drop-writes-crash-reset` 的 fault 效力证明：正常模式下先写并 fsync sentinel baseline，激活 drop-writes 后用同长度不同正文覆盖并 fsync 文件/目录，要求普通非 lazy/force unmount 发生在 drop 仍有效时，再移除 owned dm、detach old loop、同 backing 换新 loop/ext4 冷挂。冷读必须 baseline 保留、attempted 未持久、inode 不变，fs UUID 与 backing dev/inode 不变；`drop_reset_proof` v2 从 mountinfo/dm table/loop/executable SHA/冷读重新派生四项 reset 条件，拒绝 legacy boolean-only 和所有不一致证据。Python 67/67、两个 dry-run 通过；真实 `fsync-error`/`drop-writes-crash-reset` × `namespace`/`snapshot` 四格仍未执行，不能记为 PASS。详见[证明门禁](../../docs/authority-block-fsync-proof-20261123.md)。

- 2026-11-23 正式 old-singlewriter verifier 已由 `d4fd9fd` 闭合 raw→最终报告数值链：从 18 份 raw measured stage 和 usage checkpoint 独立重建逐轮计数/字节/吞吐/percentile、current `resources`/`writer_go`、33 个聚合 stage 的 `round_values`/median/`current_over_legacy`/资源/存储数值，最终报告必须逐项回连。新增单点 p99、全组 round_values+median+ratio、resources、writer_go、storage 和 raw/final 不一致负例；producer 未发布的逐轮/聚合 `failures`/`errors` 及描述性 scope 字段明确进入 degraded，不以报告内自证。Verifier 33 项与 compare 37 项通过；正式 3×3 后来完成，但整秒时间量化与 coordinator provenance 缺口使独立 verifier 为 `INCOMPLETE`。

- 2026-11-23 正式 old-singlewriter verifier 的 runtime 契约已修正：残留 argv 扫描排除 verifier 自身及 `/proc` 启动祖先 shell，避免按文档命令验证时把自己的 `--report`/`--run-root` 判成残留 benchmark；`--skip-runtime-probe` 不再是 PASS，只输出 `status=incomplete`、`success=false` 和 `runtime_probe_qualified=false`。新增临时 `/proc` 回归覆盖自我/祖先豁免与真实残留识别，Python 27 项通过。

- 2026-11-23 Authority 块层 runner 的启动预检已扩展到 old-singlewriter compare/legacy、Multi-Writer client、Native/Authority、VM、NBD、arrays、gateway、weighted、eventual/HA、crosshost、xfstests、profile 与 cap1m 标记；同时跳过 runner 自身及 `/proc` 祖先 shell，避免把启动命令误报为并发负载。新增 19 个 marker 的固定集合回归、祖先豁免和 `related_workload` 检测测试，Python 47 项通过；这仍是启动时一次扫描，不取代串行运行前的人工窗口确认。

- 2026-11-23 Authority 块层 runner 现在拒绝 Go fixture 在 baseline/operation/fault/cold/complete 任一事件报告的非空 `observation_errors`；字段缺失或显式空数组仍兼容，verdict 另记录 `observation_errors_empty`。新增四类事件正/负例与五组件 verdict 反例，Python 44 项通过。该项只补报告门禁；drop-writes sentinel/fault-效力证明、由观测派生的 reset proof、活动 compare/NBD/VM/arrays 预检和独立 report verifier 仍未完成，真实 loop/dm/ext4 仍不能开跑。

- 2026-11-23 独立静态审计发现正式 old-singlewriter verifier 与真实 client 的 mutation 抽查间隔不一致：`rename`、`delete`、`sync_reopen` 的 client 在每个 1024 条操作（含第 0 条）抽查，1k/10k/100k 实际为 1/10/98；verifier 原先把这三类固定期望 1，n=1000 smoke 因此未暴露，而当时正在运行的正式 10k/100k 原本会在最终独立验证时被误拒。现已改为 `ceil(scale/1024)`，加入不由被测函数生成期望值的 1/10/98 回归，并更新报告契约与 scripts 指南；Python 26 项通过。正式 benchmark 仍绑定原独立 source，未修改产品代码；该次最终资格现由独立 verifier 判为 `INCOMPLETE`，不能把这段 verifier 修复当性能通过。

- 2026-11-23 旧二进制 fence 的超级块升级方案已完成源码级判定：把 `CPFSARR1` 升级为 `CPFSARR2` 可让旧进程在**重新打开或下一次成员检查**时 layout mismatch，但无法 fence 已打开、停在分片上传后或 primary record 发布前后的旧 Writer；迟到 `CPFSAO01` primary record 仍可被新 Reader 接受。因此不能把 v2 superblock 单独称为在线 fencing。真正关闭该边界必须外部停止/确认旧进程退出并经存储权限撤销其写入；若实现 v2，只应作为有 journal/备份/显式迁移的离线升级门禁，并需 Afero/S3/部分升级/Repair/真实混跑测试。当前未修改数组磁盘格式。

- 2026-11-23 修复 Authority `drop-writes-crash-reset` runner 的静态预检自相矛盾：`require_safe_drop_reset()` 原先用尚不存在的运行后 proof 做单例预检，导致即使 reset 实现已启用也必然拒绝执行。现在预检只核对实现开关，真实每轮仍由 `_drop_reset_safety(fault)` 强制四项 reset proof；关闭实现时仍 fail closed。Python 40 项与 snapshot/drop-writes dry-run 通过，尚未执行真实设备。

- 2026-11-23 `/data1` 第 m 轮保守 A+B 清理完成：7 个可由 Git 恢复的文件和 4 个无活动引用的 CompactFS profile（13 文件、2 目录）先复制到 disk4 唯一归档 `/srv/compactfs-xfs/disk4/data1-safe-ab-20261123m.3nYyzuIv`，13/13 SHA、元数据、引用/worktree 门禁和 `sync -f` 后复核，随后只用精确 `unlink`/`rmdir` 删除。`/data1` used 实测 `2,286,746,750,976 -> 2,286,746,558,464 B`（-192,512 B）、inode 350,464→350,449（-15）；归档 checksums 76/76 OK，11/11 源根 ABSENT。归档是当前数据所有者，不得删除；这是可恢复迁移，不是物理擦除。最新只读审计仍无新的大块自动 SAFE 候选，剩余约 2.286 TB 主体是受保护用户/AI/FPGA/xfstests/Multi-Writer 证据及活动数据。详见[清理记录](../../docs/data1-safe-ab-cleanup-20261123m.md)与[精简 JSON](../../docs/data1-safe-ab-cleanup-20261123m-summary.json)。

- 2026-11-23 clean detached `a896b9c` 的 n=1000 旧/当前 smoke 已真实 PASS：`status=pass`、`errors=[]`、10 项 correctness 全通过，315.374 s；legacy `f761ef6`/current 身份固定，append 后三组 `verify_samples` 各 `16/16`，current random-read `1000/1000`、random-write/append/write 各 `16/1000` 抽样，所有 measured stage `1000/1000` 零失败。Compare/current/legacy/summary/manifest SHA 分别为 `250224...09f0`/`d2e73e...85e1`/`eef891...7404`/`08f19b...30ba`/`99ac14...8f91`；无该 run 进程/端口残留。单轮数值不是正式性能资格。详见[smoke 记录](../../docs/old-singlewriter-smoke-a896.md)与[精简 JSON](../../docs/old-singlewriter-smoke-a896-summary.json)。后续正式 3×3 绑定 clean detached `8f8c9b6` 并实际完成，但三处整秒时间边界和 coordinator provenance 缺口令独立 verifier 判为 `INCOMPLETE`；不得把其报告或 100k 诊断值改写成当前 HEAD 资格。

- 2026-11-23 `/data1` 第 l 轮选择性可恢复清理完成：46 个 leaf root、4,023 entries、3,088 regular files，归档到 `/srv/compactfs-xfs/disk4/data1-selective-20261123l.kAwyTv`。3,088/3,088 SHA-256 及 size/mode/mtime/UID/GID 一致，`checksums.sha256` 67/67 OK、`delete-failures.txt` 为空、selected/removed 清单字节相同；`df` 显示 `/data1` used `-550,596,608 B`、inode `-4,023`。没有触碰 datanext2、tiered-vgpu、AI/FPGA、xfstests、9 个注册 worktree 或既有归档；归档是当前数据所有者，不得删除。详见[清理记录](../../docs/data1-selective-cleanup-20261123l.md)与[精简 JSON](../../docs/data1-selective-cleanup-20261123l-summary.json)。

- 2026-11-23 `/data1` 两段可恢复瘦身已完成并回填文档：57 个审计目录迁移到 disk2 唯一归档，861,807 files / 2,952,819,683 logical bytes，四份完整 SHA/metadata/xattr/link 比较 PASS，`/data1` used `-2,786,480,128 B`、inode `-877,536`；随后唯一 SAFE-REGENERABLE 目录 `/data1/xfs-random-stat`（100,000 个零字节文件）移到 disk4 唯一归档，used 再 `-55,111,680 B`、inode `-100,001`。最终 `df`：used `2,287,297,314,816 B`、available `1,551,583,080,448 B`、inode `354,487`。独立终审发现一条历史跨轮 allocation 差额缺少原始总和证据，已删除该不可追溯断言，只保留当前组和为 `2,977,878,016 B`、比权威整树 `du` 少4,096 B的可复算事实；数据 SHA/路径/恢复结论不变。两个归档都是当前数据所有者，不得删除；约 2.287 TB 主体是受保护用户/AI/FPGA/`datanext2`/`tiered-vgpu` 数据，没有其他自动 SAFE 大块。正式对比只在 disk1 使用，不回写 `/data1`。详见[迁移记录](../../docs/data1-relocation-20261123k.md)与[退役记录](../../docs/data1-xfs-random-stat-retirement-20261123.md)。

- 2026-11-23 old-singlewriter 证据链修复已提交为 `a896b9c`：修复 append 后抽样校验的确定性误报，原因是 append payload 从自身 stream byte 0 生成，旧校验却拿 `offset+length` 流的尾部比较；现在 `rangePayload` 只生成本次操作长度并检查短读，新增同 generation 前缀/后缀反例。legacy report 新增 `verify_every`，协调器精确校验 root/config、三组 `verify_samples` 和每阶段 `ceil(scale/64)` 抽样数；SCP `@` 歧义时固定 redaction；measured stage 缺失 `failures/errors/successes` fail closed；current report 绑定完整 `oldcmp-c1` plan、3 Meta voter/3 RF3 Data/storage/topology、本轮 fresh work root，以及 report/summary/manifest 字节数和 SHA。Python 37 项、benchmark Python 25 项、两个 Go helper 单测/vet、diff check 通过。

- 2026-11-23 真实 legacy n=1000 smoke 首次运行暴露 `verifyEmpty` 把 `errors.Join(io.EOF, nil)` 与 `io.EOF` 做直接比较，导致空目录被错误判为 `verify empty: EOF`；已改为 `emptyDirectoryReadError` 用 `errors.Is` 仅归一化 read EOF 并保留 close/non-EOF 错误，新增三路回归。该失败 report 保留在 `cpfs-oldcmp-merged-Fmg1Q6Lb/reports/compare-smoke-n1000.json`，未进入 current 阶段。Go helper 测试/vet、diff check 通过。

- 2026-11-23 old-singlewriter provenance 审查后又修复高风险缺口：SCP 形式 `user:password@host:path` 凭据清洗；协调器 harness 必须等于 `--current-source` tracked 文件；legacy 编译前后和每轮运行前后重验 clean/tree 并重新计算 artifact SHA；current product/client 按报告路径重新哈希并核对 clean source、harness/client source、runner build；legacy report variant/files/payload/workload 精确校验；每轮完整 action、operations=scale、successes=scale、list entries=scale/pages>0、数据 bytes=scale×payload/append，完成报告 JSON round-trip。Python 29 项、benchmark Python 25 项、Go helper 测试/vet 通过。审查前已启动的3×3 execute 在仅构建 legacy helper 时中止，partial report 保留 `compare-execute-3x3.json`，无 workload 执行。

- 2026-11-23 `6c4e105` 的 clean detached old-singlewriter dry-run 已通过：original report SHA-256 `2fbec02e16b361ade3b0e6fd10c96ff56379c1ed595a0719ce04cfc103ed9084`，`status=planned_dry_run`、无 rounds/stages/errors，current tree `400360c...`，legacy `f761ef6...`。未构建 workload helper、未启动 FUSE/RAID/集群/benchmark。详见[记录](../../docs/old-singlewriter-dryrun-6c4e105.md)。

- 2026-11-23 old-singlewriter comparison 正在加固 provenance 与完成报告序列化：remote URL 去除 credential/query/fragment 并覆盖 IPv6/port/scp-like，legacy helper 通过 linker 注入 source commit/tree、harness SHA 和 variant，每轮记录真实 ELF SHA 而非 harness SHA；完成报告把 tuple stage key 转为 JSON stage 列表，修复实际 `--execute` 最终发布不可序列化的问题。正确性现在逐轮要求完整 action 集、list entries 跨侧一致、payload bytes 全轮一致和 binary identity 稳定。Python 24 项测试通过；尚未提交、尚未生成新 dry-run。

- 2026-11-23 修复 legacy single-writer 随机访问基准的 `int` 乘法溢出：100,000 规模此前把置换步长退化为1、实际顺序遍历。现用 `math/bits` 128-bit multiply/divide 计算黄金比例步长，强制奇数并在目标 1,000/10,000/100,000/1,000,000 上增加非退化、互素、完整无重复/遗漏回归；尚未生成新 dry-run 或性能结果。

- 2026-11-23 old-singlewriter comparison 文档已绑定原分支最终 dry-run 的 commit/tree/SHA，但该 dry-run 仍是 `planned_dry_run`，且目标 cherry-pick 后身份已改变；它只作历史 provenance，不得作为新合并树或正式性能结果。

- 2026-11-23 `/data1` 迁移已由独立只读复核接受：原路径与归档各完整重算 226,953/226,953 SHA、元数据、1,466 个硬链接组零差异，active refs/worktree/嵌套挂载/staging 均为0。补充边界：30 个内部 symlink 中 12 个相对链接有效，18 个绝对链接在迁移前源清单已悬空，本次只逐字保留 target、未引入新断链。空间增量与 inode 释放声明成立；复核未修改源、归档或仓库。

- 2026-11-23 old-singlewriter comparison 的既有 dry-run provenance 已记录，但该报告绑定分叉源 `7725939`，只证明 `planned_dry_run`、无 workload；cherry-pick 后不得复用它作为目标树身份或性能证据。后续必须在新 clean 合并树重新生成 dry-run。

- 2026-11-23 old-singlewriter comparison 的首分布式后代 server 证据按历史目录布局识别：`0213c49` 使用 `cmd/cluster*.go` 而非后来的 `cmd/server`，provenance 检查同时覆盖两种布局；代码/测试已进入 `c9d7c59`，尚未生成新 dry-run 或正式对比。

- 2026-11-23 `/data1` 16 个旧 FPGA/QZ 工件已跨盘迁移到 `/srv/compactfs-xfs/disk1/data1-relocate-20261123j.OcyNDj`，原路径保留绝对 symlink。精确复制后比较 232,981 entries、226,953 文件、40,214,187,903 普通文件字节、1,466 个硬链接组，缺失/额外/SHA/metadata/硬链接差异均为 0；`renameat2` 原子发布后在删除旧 staging 前和删除后各完成 226,953/226,953 SHA 校验。`/data1` used 减少 30,799,331,328 B、inode 减少 230,053；归档仍占 disk1 40,439,943,168 B df 增量，是可恢复迁移不是物理擦除。未触碰用户/AI/模型、datanext2、tiered-vgpu、xfstests、当前 Multi-Writer 证据或活动 worktree。详见[迁移记录](../../docs/data1-relocation-20261123j.md)与[精简 JSON](../../docs/data1-relocation-20261123j-summary.json)。下一步等待独立迁移复核和新候选只读审计，再处理 old-singlewriter harness、Data pprof 和最终门禁。

- 2026-11-23 clean `f97823c` 的独立 cap1m 已完成并资格化：detached source `f97823cf...`/tree `e3dcc87...`、产品 SHA `3bf8c1dc...b1f`、纯 Go `vcs.modified=false`；51m22s、`success=true`、110 owned 进程和8端口清理干净。1,000,000 个零字节普通文件、0 目录；c=32 seed 451.780 ops/s（P50 70.876ms）、lookup 3,644.662 ops/s（8.688ms）、stat 1,829.388 ops/s（17.374ms），c=1 list 71,921.203 entries/s（3.564ms/page）。List sidecar 8,000,000 B、1M 非零全局唯一严格递增 inode（3..1,000,002）。Report/summary/manifest SHA 为 `25ce4560...f89d`、`01188c89...5db`、`3b7b61bf...5a15`；独立验证器 51 checks、`failures=[]`。详见[资格](../../docs/multiwriter-cap1m-f97823c-qualification.md)与[精简 JSON](../../docs/multiwriter-cap1m-f97823c-qualification.json)。这是 namespace 基数，不是1M数据对象；下一步串行审查 inventory 提交、old-singlewriter harness、真实 Data pprof 和最终门禁。
- 2026-11-23 Data PUT inventory 已合入 `5a604c4` 并完成真实 A/B：普通 PUT 保持 descriptor-first；首条 inventory intent 返回精确 `ProtectedUntil`，payload 成功后只有剩余保护不足 `min(ProtectionTTL, RequestTimeout)` 才执行第二次同步 bbolt 提交，默认/已存在对象由2次降为1次，短TTL/慢发布仍2次。合入后 `fs/cluster/data` PUT/cancel 3轮、完整包、目标 race、placement/backup 与 vet 全部 PASS。真实 smoke 三轮 before/after 六集群均成功、进程/端口清零；data 阶段 median 变化仅 -1.94%～+0.88%，没有任何可区分的端到端吞吐提升，因此该提交只作为经过语义审查的 catalog 路径优化，不能称已验证性能收益。详见[候选与边界](../../docs/multiwriter-data-put-inventory-candidate.md)、[A/B 记录](../../docs/multiwriter-data-put-inventory-ab.md)和[精简 JSON](../../docs/multiwriter-data-put-inventory-ab.json)。

- 2026-11-23 `/data1` 顶层散落测试工件已完成可恢复清理：264 个未被当前 Git 引用、未被进程打开、名称/扩展名符合 CompactFS 测试输出的顶层文件先复制到 `/srv/compactfs-xfs/disk4/data1-loose-20261123i.GSB5IH`，逐文件 SHA-256/size/mode/mtime 全部一致，`sha256sum -c` 264/264 OK 后删除源；后置独立检查 264/264 payload present、0 missing、0 source present。逻辑 3,767,923 B，`/data1` used 净减少 6,316,032 B，inode 减少 264；归档仍占 disk4，不是物理擦除。没有触碰用户/AI/模型/FPGA/xfstests/多 Writer 证据或活动 worktree，剩余 54 个 name-matched 文件仍被引用或类型不匹配。详见[清理记录](../../docs/data1-loose-cleanup-20261123i.md)与[精简 JSON](../../docs/data1-loose-cleanup-20261123i-summary.json)。
- 2026-11-23 pprof wrapper 已在独立 detached worktree 完成 v2 采样时机改进，未改产品写路径：`benchmark-multiwriter.py --pprof` 在每个 writer stage 越过 start barrier 后输出受限 `stage started: {JSON}`（key/action/data_io/UTC）；`profile-multiwriter.py` 增加显式 `--cpu-trigger first-data-write`，严格解析并仅在首个 `seed_data|write|random_write|append|chunk_write|sync` 后释放 CPU，默认 `ready` 保持原行为。heap/allocs/goroutine/mutex/block 仍从 readiness 采集；marker 缺失、触发前取消、空/失败 body、no-replace 和 benchmark success 边界均保留，manifest v2 记录 `cpu_schedule`。23+23 项无集群测试通过，未启动三 Meta/RF3 Data/FUSE/RAID/benchmark，未产生真实 profile；不能声称20秒窗口必然覆盖完整 Data stage，也没有 Data 热点归因、优化前后对比或性能资格。设计边界见[文档](../../docs/multiwriter-pprof-trigger.md)。

- 2026-11-23 在隔离 worktree 准备旧单 Writer/当前分布式 c=1 harness，未启动真实对比负载：`benchmark-singlewriter.go` 从精确 pre-distributed `f761ef6` 编译 Native Afero/bbolt/Local workload，当前侧用 `benchmark-multiwriter.py --profile oldcmp` 保留三 Meta Raft voter/三 RF3 Data、每阶段一个独立 SDK writer。`compare-old-singlewriter.py` 默认 dry-run，校验旧提交不含 `fs/cluster`、首分布式后代 `0213c49...`、来源 clean/detached、产品/client/harness SHA，交替轮次并在 data/written 删除前捕获 legacy-equivalent usage；不同 scope 的磁盘占用不计算单一比率。新增 `sync_reopen` 在单次计时内执行 Lookup+OpenData+`Sync(true)`+Close，并修复 flat dataset rename/delete 的 `<dataset>-f...` 身份。文档见[对比说明](../../docs/old-singlewriter-comparison.md)。`cap1m` 仍占用 disk4，本轮没有 benchmark/FUSE/RAID/集群结果。


- 2026-11-23 `/data1` stale worktree registry 已清理：先保存 before/dry-run，再执行 `git worktree prune -v`，139 个缺失注册被移除，306→167，立即复跑 dry-run 为0。原始四文件和 SHA 在 `/srv/compactfs-xfs/disk4/cpfs-worktree-prune-20261123h.ZivUYI`；没有删除、移动或改写 `/data1` 文件，9 个仍位于 `/data1` 的 live worktree 与受保护用户/证据目录均未触碰。证据见[清理记录](../../docs/data1-worktree-prune-20261123h.md)与[精简 JSON](../../docs/data1-worktree-prune-20261123h-summary.json)。


- 2026-11-23 `766eae3` 的 RAID0/1/5/6/10/50/60/EC 真实多进程并发矩阵 PASS：干净隔离 source `38ea61f`、产品/helper SHA `2b91fa93...70d24`/`a274e520...24457`，19.1s，`status=pass`、`failures=[]`、四 artifact 稳定、cleanup 为自有进程/mount/cap1m 全 0。八布局各有 4 个真实 helper 子进程同时越过 gate 写不同对象；最终 86 个逻辑对象、117,747,172 bytes 精确读回。同 key 且同 partial-final-stripe 几何的 Put/PutImmutable/Delete 竞争全部 `busy`，唯一 winner 记录在所选成员一致且 competitor part 缺席；产品无共享 partial stripe 原位更新，这是源码派生 unsupported，不是在位改写 PASS。丢主/非主成员写均 `unavailable`，冗余布局按 1/2 shard 边界降级 SHA 读回；Repair 期间新对象可写、同 key Delete `busy`，修复后再丢一个幸存成员仍可由重建成员恢复。成功 Delete 后丢主成员、恢复和 Repair 均 `not_found`；主记录/tombstone 复制失败会 `unavailable` 但主端新状态已可见，Repair 统一分叉记录。RAID5/EC 的 gzip winner 14,817 B、并发 duplicate `busy`、物理树去重不变、SIGKILL marker 错误 fingerprint 拒绝/正确指纹清理恢复；EC FUSE 与 direct Writer 实际操作窗口重叠，卸载/重挂 4 objects/14,680,086 B SHA 一致。原始 report/events SHA `b697ded1...7d59c`/`519afefa...00dec`，证据在 `/srv/compactfs-xfs/disk4/cpfs-raid-ec-mw-766eae3-final`；详见[并发矩阵](../../docs/multiwriter-arrays-concurrency-766eae3.md)与[精简 JSON](../../docs/multiwriter-arrays-concurrency-766eae3.json)。只覆盖同盘 Local 目录成员和目录改名失联，不含物理盘/控制器/掉电、Afero/旧 Writer、S3 或在线 TTL takeover；一条完整 `new` preflight 的后台 metadata backup 与失联注入重叠曾报 orphan，非并发 RAID/EC bug，未复现，最终矩阵用 config-only 隔离。
- 2026-11-23 clean `f97823c` 的首个真实 Multi-Writer pprof smoke 证据已分析：证据 `/srv/compactfs-xfs/disk4/compactfs-pprof-dukwps4r` 的 manifest/report/summary 均成功，12/12 profile HTTP 200 且完整；产品二进制 SHA-256 `3bf8c1dca6885d88b4e09e6bc256daa58a630a420f404ab68ee52e4ef2480b1f`。Meta CPU 745 样本出现 JSON Marshal/Unmarshal、Raft `ReadBarrier`/`entryLocked`、Authority `weightedView`/`Check`、RPC `readFrame`/`writeFrame` 与 GC 栈；Data CPU 仅 6 样本/0.06 s，CPU 窗口在 `seed-smoke-data` 前结束。heap/allocs 是 readiness 后约0.1 s快照，mutex/block 为0样本；一个 Data 样本可见 `recordInventory -> bbolt Update/Commit/write -> Fsync`，只能作为可见性。没有 Data 热点归因、性能资格或优化前后结论。详见[诊断边界](../../docs/multiwriter-pprof-diagnostic-f97823c.md)、[精简 JSON](../../docs/multiwriter-pprof-diagnostic-f97823c-summary.json)与[文本摘要](../../docs/multiwriter-pprof-diagnostic-f97823c-pprof-summary.txt)。

- 2026-11-23 `/data1` 第八轮可恢复归档清理已完成：按用户明确要求，只归档未被 Git 引用、非现有 worktree 且不属保护名单的 213 个顶层 `compactfs-*`/`cpfs-*` 测试草稿；7,370,555 非目录项/51,026 目录/3 symlink、源逻辑 6,082,472,030 B，逐文件源/目标 SHA、size/mode/mtime/symlink 校验 0 问题后才删源，213/213 源目录 ABSENT。归档 `data1-cleanup-20261123g-1795388767` 占 disk4 7,060,733,952 B；`/data1` used 2,330,020,675,584→2,320,946,249,728 B（净释放 9,074,425,856 B），inode 8,984,118→1,562,341。受引用证据、datanext2、tiered-vgpu、AI/模型、FPGA、xfstests、cpfs-xfs 未触碰。证据见[第八轮清理](../../docs/data1-cleanup-20261123g.md)与[精简 JSON](../../docs/data1-cleanup-20261123g-summary.json)。

- 2026-11-23 `bd163ca` 的独立 cap1m 真实 PASS：clean detached source/tree、纯 Go runner build，50m59s、`success=true`、110 owned 进程清理干净。1,000,000 个零字节普通文件、0 个 benchmark 目录、1M namespace entries；c=32 seed 454.88 ops/s（P50 70.9 ms）、lookup 3,706.0 ops/s（8.52 ms）、stat 1,840.7 ops/s（17.37 ms），c=1 list 72,230.4 entries/s（3.56 ms/page）。List sidecar 8,000,000 B、1M 个非零全局唯一严格递增 inode（3..1,000,002）。三个 `namespace.db` 各 318,844,928 B，work tree 14.0 GiB。Report/summary/manifest SHA 为 `7f954837...50f08`、`9512e03e...ccada`、`d623c0be...6f340`；独立 verification 44 checks 全通过。证据见[资格](../../docs/multiwriter-cap1m-bd163ca-qualification.md)与[精简 JSON](../../docs/multiwriter-cap1m-bd163ca-qualification.json)。该结果绑定 `bd163ca`，不是当前 HEAD 或数据吞吐结论。

- 2026-11-23 `/data1` 第七轮只读审计完成（未删除/移动/prune）：实际 used 2.330 TB、avail 1.509 TB、inode 8,984,118；自动 SAFE 为 0 叶/0 B，前十大占 98.6%，活动 `datanext2` 1.2026 TB 与 `tiered-vgpu` 837.8 GB 为用户数据，AI/模型、FPGA 构建、xfstests 和 `/data1/cpfs-xfs` 受保护。上轮复核集合 28.703 GB；139 个缺失 worktree 注册的 prune 只回收根盘 18,878,464 B、对 `/data1` 为 0。若扩大 FPGA/证据边界，最大前 10 可回收 12.287 GB，仍须逐叶归档和硬链接组校验。证据见[第七轮审计](../../docs/data1-audit-20261123f.md)与[精简 JSON](../../docs/data1-audit-20261123f-summary.json)，原始 report SHA `b77fbd60...d3e50`。

- 2026-11-23 `eed2ad4` 增加 loopback-only Meta/Data pprof 诊断入口：`server meta|data --pprof-listen`（TOML `[meta].pprof_listen` / `[data].pprof_listen`），默认关闭；只接受字面 `127.0.0.0/8` 或 `::1`，拒绝 wildcard/hostname/zone，bind 后再核对实际地址。独立 listener/白名单路由，不并入 health/Gateway/Data/Meta 业务 mux；context 取消时 Shutdown 并等待 handler 结束。该入口无认证，只能本机受控维护使用，不能经反向代理或 SSH 暴露；当前它只是诊断能力，不是性能结果。`go test ./cmd/server`、目标 race、全仓 vet 与纯 Go build 已通过。`c353067` 又为 `benchmark-multiwriter.py` 增加默认关闭的 `--pprof`，只给本次 3 Meta/3 Data 分配动态回环端口并在启动日志列出，报告明确标注采样扰动、仅诊断。正在运行的 `cap1m` 绑定 `bd163ca`，不含该 listener，不能用于 profile。

- 2026-11-23 独立 worktree 新增 `scripts/profile-multiwriter.py` 与其 16 项无集群静态测试：默认以 `--profile smoke --pprof` 启动现有 benchmark，全文保存 stdout/stderr，只解析 aggregate listener 与启动 leader，默认采 leader Meta+first Data 的有限 CPU/heap/allocs/goroutine/mutex/block；工作根与证据目录默认 `/srv/compactfs-xfs/disk4`、no-replace、拒绝源码树（含 linked worktree common checkout），manifest 绑定未改写的 report/summary/SHA。HTTP 空 body、非200、非法 pprof 或不完整下载会保留 `.part` 并令 capture/overall `complete=false`；采样扰动只作诊断，不改 benchmark 成功判定。本轮未运行真实 benchmark/FUSE/RAID，也尚无以该 wrapper 产出的 current-HEAD profile 或优化结论。

- 2026-11-23 `/data1` 第六轮 SAFE 归档清理已完成：上一轮只读盘点的 51 个叶、2,529 个文件、5,307 entries 先归档到 disk4 `data1-cleanup-20261123e-1795383371-exact`，逐文件 SHA/size/mode/mtime/symlink/hardlink 与父证据校验通过后删除，51/51 ABSENT。`/data1` used 2,370,395,242,496→2,330,020,675,584 B，实际净释放 40,374,566,912 B，inode 8,989,306→8,984,118；G1 29,170,376,704 B、G3 2,410,418,176 B、G2 df 8,793,772,032 B。G2 的 inode 去重 allocated 17,537,691,648 B 比 df 净释放多 8,743,919,616 B，受 XFS reflink/并发业务写入影响，未完全归因，不能把 49,118,388,224 B 全部当已回收。归档仍占 disk4；datanext2、tiered-vgpu、models/AI、jcache、media-gateway、xfstests、cpfs-xfs、FPGA 源码/bitstream/report 与未知路径未触碰。详见[第六轮清理记录](../../docs/data1-cleanup-20261123e.md)。

- 2026-11-23 修复 Meta readiness：全仓一次失败暴露了 Data 注册租约、Meta `/healthz` 与首写之间的可见性窗口。placement 新增 `Store.Ready`，按当前 Registry 重算三个 distinct、健康、非 draining 且容量足以容纳最大对象的成员；Meta 只有在 file service active、Authority quorum 和 RF3 readiness 同时成立时返回 200，成员丢失返回 503。写入仍须在 admission 时重新校验，不透明重放部分已提交写。目标 `cmd/server` 3/3、全仓 `go test ./...`、placement/server 目标 race、vet 和纯 Go build 均通过；本次修复前全仓失败未复现，原失败日志保留。

- 2026-11-23 `/data1` 第五轮可恢复清理已完成：8 个旧 CompactFS cache/backend 叶目录移动到 disk4 `data1-cleanup-20261123d-1795382577`。14,088 文件、10,349 源目录、42,567,997,235 逻辑字节；源/归档 SHA-256 清单逐字相同、`sha256sum -c` 通过、源叶 ABSENT。`df` used 减少 42,342,727,680 B 至 2,370,395,283,456 B，available 增至 1,468,485,111,808 B，inode 9,013,679→8,989,306。父目录 evidence、datanext2、tiered-vgpu、models/AI、media-gateway、jcache、xfstests、FPGA 源码/bitstream/报告未触碰；这是可恢复移动而非物理删除，42.3 GB 仍占 disk4，跨叶硬链接身份未保留。详见[清理记录](../../docs/data1-cleanup-20261123d.md)。

- 2026-11-23 QEMU VM 硬复位恢复已在干净 `ea1a7c6aab99eefec6787af9e3cd9d4c4ae4f4b6` 真实 PASS：3/3 轮、`success=true`、`failures=[]`、`cleanup.safe=true`、`cleanup.errors=[]`、`owned_qemu_after=[]`，总耗时 65.132 s；每轮确认 WriteAt/backend Sync/Close/SyncMetadata/FileSystem.Close 后，按 PID/start_ticks/host boot ID/UID/exe/完整 argv 复核 QEMU 并原子 `SIGKILL`，同 overlay dev/inode 冷启动。三轮 boot ID 均改变，machine ID、非 root UID 和 `virtio-cpfs-21c430cd3f-rNN` serial 保留；产品 format、完整 1 MiB SHA、inode 2/size 1,048,576/mode 384/kind 2、rename、旧名消失及二次重开均通过。每轮 18 项 round checks 全 true（helper result 13、wrapper 21 也全 true）。产品/helper/report/runner stdout console SHA 分别为 `d5d733c...b9ef3698`、`da222505...e1719`、`a3a4b7f2...305db3c2`、`6a8cf7db...779bdc6c8`；详见[报告](../../docs/vm-hardreset-ea1a7c6.md)与[精简 JSON](../../docs/vm-hardreset-ea1a7c6-summary.json)。该证据只证明 VM 进程硬复位与 Native+Local 同 overlay 冷重开，不证明物理市电/宿主重启、torn write、控制器缓存重排、Raft Authority/WAL 崩溃恢复或跨机。

- 2026-11-23 Native checkpoint 块层故障注入已在干净 `6c64cc15444253a38ec77895e53da5d85dbfd0da` 完成六次真实 PASS：`fsync-error` 3/3、`drop-writes-crash-reset` 3/3；每份报告均 `success=true`、`cleanup_safe=true`、`errors=[]`、`cleanup_errors=[]`，源码状态干净，测试 ELF 同为 `ff10ba1...c9c6`；boot ID `27f346fc...dcd6`、kernel `6.12.0-211.73.1.el10_2.x86_64`、Go `go1.26.0 linux/amd64` 相同。`fsync-error` 在 checkpoint rename 后得到真实目录 fsync EIO，Compact/Close fail closed 并在自有块栈重建后冷重开；`drop-writes-crash-reset` 的 sentinel 文件/目录 fsync 均成功，但 `SIGKILL` 和同 backing 的 loop/dm/ext4 重建后路径仍在、payload 全零。Python harness 无设备测试 10/10 通过；失败历史 `f1c8fa7...177a` 原样保留。清理终态 loop/mount/dm/mapper 均为 0，七个自有 run root 已删除；详见[六次报告](../../docs/native-block-fsync-fault-validation-20261123.md)与[精简 JSON](../../docs/native-block-fsync-fault-validation-20261123-summary.json)。该结果只覆盖同一存活 kernel/宿主上的 Native checkpoint 目录边界，不证明物理掉电、kernel crash、torn write、设备/控制器缓存重排、真实重启、Raft Authority/WAL 或全仓 test/vet/build。

- 历史失败（后续 `ea1a7c6` 三轮 PASS 已取代）：2026-11-23 QEMU 第二次本地实跑完成第一轮 CompactFS 确认写、QEMU SIGKILL、同 overlay 冷启动和卷目录访问，但在冷 boot 工具哈希处失败：guest 内新上传的 helper 未在硬复位前 sync，产品 ELF 碰巧保留而 helper 改变。runner 现在 install 两工具后执行 `sudo -n sync -f /var/lib/cpfs-powerloss/bin`，再哈希并启动 helper；28 项静态测试通过。失败报告保留在 `/srv/compactfs-xfs/disk4/vm-hardreset-d25219c.json`。

- 历史失败（后续 `ea1a7c6` 三轮 PASS 已取代）：2026-11-23 QEMU 三轮硬复位首次本地实跑在启动前失败并定位 harness 缺陷：QEMU 10.1 拒绝 `-drive ...,format=qcow2,...,serial=...`，因为 serial 不是 qcow2 块驱动参数。现已改为 `-drive ...,if=none,id=cpfsdisk` + `-device virtio-blk-pci,drive=cpfsdisk,serial=...`，并在身份校验中要求唯一精确 device、禁止 drive 级 serial；27 项静态测试与 helper 构建通过。失败报告保留在 `/srv/compactfs-xfs/disk4/vm-hardreset-f80bb4c.json`。


- 2026-11-23 真实 `/dev/nbd0` 端到端已 PASS。干净 `46781d8` 的纯 Go ELF（SHA-256 `4e2622b...1e193`，带 `vcs.modified=false`）在私有 mount namespace 中建立 256 MiB Local block volume，四个独立进程各写 16 MiB，完成文件/目录 fsync、`sync -f`、FLUSH、fstrim；首次统计 289 requests、67,526,656 write bytes、13 flushes、29 trims、0 errors。卸载停服后同 metadata/backend 禁 cache 只读冷重开，`e2fsck -fn` 为 0，四个文件冷前后完整 SHA 相同（冷读 68,657,152 bytes），设备最终 size=0 且无 owner/holders/mounts/openers。`report.json` success/cleanup_safe 均为 true，SHA `76063b5...f9dae`；详见[报告](../../docs/nbd-real-device-34787775.md)与[精简 JSON](../../docs/nbd-real-device-34787775-summary.json)。这是单主机功能证据，不含物理掉电、多主机块 fencing 或吞吐。

- 2026-11-23 真实 `/dev/nbd0` 运行已开始，并暴露/修复四个 harness 缺陷：linked worktree 构建的 Go ELF 没有 VCS stamp，改为一次性 shared clone 的 detached checkout；server 停止后活动 `connections=0` 是自然终态，旧检查误要求仍≥4，改为校验 requests/write bytes/flushes/trims/errors；冷启动在子进程 exec 前过早读取 argv/PGID，改为有界轮询；只读服务显式空 `--cache ""` 不出现在 `/proc` cmdline，期望 argv 改为按进程可见参数归一化。对应失败报告保留在 `/srv/compactfs-xfs/disk4/cpfs-nbd-realdevice-{ec2253f2...,c6f2e0a2...,1ae6df38...,48a5fd6f...}/evidence/report.json`，不得改写为 PASS。修复提交与最终真实报告待完成。

- 2026-11-23 干净 `d23299d` 的九种阵列布局已在同一 XFS 的本机目录上真实 PASS：single/raid0/raid1/raid5/raid6/raid10/raid50/raid60/ec 均完成健康 FUSE 写读、`sync`、完整 8,668,228-byte SHA 校验；除 single/raid0 外的布局按容错边界丢失成员后降级完整读回，各修复 6 个对象，并删除本机 metadata DB 后从 backend 重建、再次读回和写入。raid1 还负控第二个 daemon mount。`result.json` SHA `535fd67...dd8f9`，run.log SHA `bf7660c...4d403`；详见[报告](../../docs/multiwriter-arrays-nine-layout-d23299d.md)与[精简 JSON](../../docs/multiwriter-arrays-nine-layout-d23299d-summary.json)。成员都是目录，不是物理盘；不含并发 Writer/partial stripe/重建中写，不能升级阵列多 Writer 安全结论。

- 2026-11-23 从干净 `d23299d` worktree 构建纯 Go 二进制后，gateway 三 codec 已真实 PASS：raw/gzip/zstd 各一次，均 `success=true`、8 checks、`cleanup_error=null`，每轮真实启动三 Gateway/独立 Auth/Meta/三个 RF3 Data/两个 FUSE。4 MiB 确定性可压缩正文在两客户端重复写入后三 Data objects/bytes 保持不变，删除首引用后另一挂载完整读回；raw 每 Data 8,388,430 bytes，gzip 48,690 bytes，zstd 35,916 bytes。二进制 SHA-256 `4a1ac19...b110959`，report SHA 分别为 `c9fc057...d8d8`、`857cf74...415`、`a973265...d84`。详见[报告](../../docs/multiwriter-gateway-three-codec-d23299d.md)与[精简 JSON](../../docs/multiwriter-gateway-three-codec-d23299d-summary.json)。这不是吞吐、跨机或物理故障证据。

- 2026-11-23 当前 HEAD 已推进到 `98a6f1c`（产品修复 `44ae583`）。真实故障调查发现：Meta 失去 leadership 后，本地 file service 的 `Close()` 仍可能需要 authority 操作；旧 supervisor 把 `metadata authority is not the active leader` 当作致命错误并退出 Meta 进程，导致全断网恢复后只剩两个 voter，随后 SIGKILL leader 时失去 quorum。`44ae583` 改为保留未关闭 owner、记录错误并每秒重试，进程继续作为 Raft voter；全部 owner 真正关闭前禁止重新激活，即使同 term 再 active 也继续 retirement。

- 2026-11-23 从干净 `98a6f1c` worktree 构建纯 Go 二进制并连续三次运行 weighted local-only，三轮均 `success=true`、14 checks、19 owned 进程、`cleanup.status=clean`、`residual_owned_processes=[]`；全切断恢复后 leader 分别为 meta-2/meta-1/meta-3，随后 SIGKILL active Meta、重启、authority-only 丢失和 RF3 repair 均通过。二进制 SHA-256 `4a1ac19144dcca790aca1d2bd99e1a00d6f169941809910d0c139dc54b110959`。原始 report/log 留在 `/srv/compactfs-xfs/disk4/cpfs-weighted-evidence-98a6f1c-{1,2,3}`，Git 收录[报告](../../docs/multiwriter-weighted-cluster-98a6f1c.md)与[精简 JSON](../../docs/multiwriter-weighted-cluster-98a6f1c-summary.json)。这不是物理掉电、跨机或吞吐证据。

- 2026-11-23 weighted 第四次真实运行已通过 open-handle（同 inode、Nlink 1→0、正文完整、clean close）和多数派分区/FenceAll，但在完全切断后 90 s 未收敛：`status_history` 显示 meta-1 仍以 term 1 active leader、meta-2 以 term 2 active leader 并存，旧 leader 没有在窗口内降级。已把等待延长到 300 s，并在超时记录三节点 statuses 与六条 relay 的连接状态；这次失败 report 保留在 `/srv/compactfs-xfs/disk4/cpfs-weighted-evidence-cd6b7bc/report.json`。后续复现确认旧 supervisor 的 retirement 致命退出会保留部分 voter；当前已由 `44ae583` 修复并由上述三轮覆盖，本历史失败仍不得写成 PASS。

- 2026-11-23 weighted 第三次真实运行通过 open-handle 阶段，但在多数派分区处暴露 TCP relay 的 `select.select` 在 fd≥1024 时抛 `ValueError: filedescriptor out of range`，连接转发出错并阻塞。已把双向转发改为 `selectors.DefaultSelector`（Linux epoll），高 fd 不再受 `FD_SETSIZE` 限制；12 项 Python 测试通过。该次 run 由 SIGINT 中止并完成自有进程清理，report 保留在 `/srv/compactfs-xfs/disk4/cpfs-weighted-evidence-7da45a1/report.json`，不能算 PASS。

- 2026-11-23 weighted 第二次真实运行已通过 truncate 唯一 payload 阶段，但在 open-handle 最后 close 处暴露 runner 竞态：holder 已写出 `final.json`、`closed=true`、`verified=true` 并以 0 退出，`wait()` 却先看到进程退出而抛错。已改为等待 `final.json`，只在文件缺失且进程已退出时失败，然后 `wait(timeout=10)` 并核对返回码；12 项 Python 测试通过。失败 report 保留在 `/srv/compactfs-xfs/disk4/cpfs-weighted-evidence-63c40e2/report.json`，修复提交后重跑。

- 2026-11-23 weighted local-only 首次真实运行在 `truncate-delayed-writer` 处失败：截断窗口复用了上一 admin 阶段的 `delayed_old`，dedup 快路径直接完成，没有产生 Data PUT，helper 在无 `writer-put` marker 的情况下以 success 退出。已把 truncate 窗口改为每轮 `secrets.token_bytes` 的唯一 1 MiB 正文并记录 blake2b；12 项 Python harness 测试通过。失败 report 保留在 `/srv/compactfs-xfs/disk4/cpfs-weighted-evidence-80f9da5/report.json`，修复提交后用新 worktree 重跑，不能把这次失败改写成 PASS。

- 2026-11-23 `34ff102` 正式 evidence benchmark 已自然完成并单独资格化：326 stages、`success=true`、退出码 0、`error=null`、6105 个 owned 进程全停、`still_running_owned=[]`、无自有 mount/端口/进程残留；report/summary/manifest/run.log SHA-256 分别为 `10e0ac77...5de30`、`e3743e16...cd229`、`68478e5e...7f9bb`、`22f61f08...54376`。覆盖 1k/10k 全并发与 100k c=1/32 的 metadata/data 读、CAS、rename/delete 和 RF3 seed spot check；关键观测为 create 415–436 ops/s、write 约 58 ops/s/3.6 MiB/s、append 约 63 ops/s/0.245 MiB/s、random read 276 ops/s/17.3 MiB/s。原始证据在 `/srv/compactfs-xfs/disk4/cpfs-mw-evidence-current-Uqw8VdAu`，Git 只收录 [资格](../../docs/multiwriter-evidence-34ff102-qualification.md)与[精简 JSON](../../docs/multiwriter-evidence-34ff102-summary.json)。该运行不含 1M、RAID/EC、崩溃恢复或跨机吞吐。

- 2026-11-23 `/data1` 第四轮清理以可恢复移动完成：5 个 jcli writeback cache 目录（101,663,235,456 B）、1 个 1.13 GB gzip 测试 payload 和 333 个顶层 >1 MiB 构建产物/测试 payload（22,408,978,432 B）移到 `/srv/compactfs-xfs/disk4/cpfs-evidence-archive/data1-cleanup-20261123c-1795378350/`；可用空间从 1,300,935,290,880 增至 1,426,142,384,128 bytes（+125,207,093,248 B）。候选、topfiles、df、result 与 README 均有 SHA-256，原始路径可从清单恢复；`datanext2-s3-2t-20261118`、`tiered-vgpu`、models/AI、`jcache*`、media-gateway 和活动 xfstests 未触碰。

- 2026-11-23 `scripts/verify-open-handle.go` 与 weighted runner 接线已完成静态验证：独立 SDK 进程完整读取远程 inode 后，由另一客户端 rename、unlink，再核对持有句柄的同 inode、Nlink 1→0、size 和完整 SHA-256，最后 close；状态以 0600 原子发布且拒绝覆盖。Go test/vet/build、`verify-open-handle_test.go` 和 12 项 weighted Python harness 通过。真实三 voter/RF3 仍未运行，矩阵第10项保持“实现，证据部分”。

- 2026-11-23 `/data1` 第三轮安全清理已实际完成：按清理工具对该轮 cutoff `2026-11-19T16:00:00Z`、顶层名称和当时活动进程引用的筛选结果，删除 461 个旧 `compactfs-*`/`cpfs-*` 测试草稿目录，共 `10,336,534,528` bytes、零错误。已用 inode 从 `11,316,743` 降至 `9,014,160`，可用空间从 `1,289,692,504,064` 升至 `1,300,935,061,504` bytes（约 1.183 TiB）。候选/顶层清单/结果的 SHA-256 分别为 `6ecd87a8c3fde8cabc2e176c96b556f2ba9958dd23476268de3459a9597f1e1c`、`d42907f32dfc1ace3cf7cbcef5d30ca3a456c52f0a5aee36fa6d68d566af0dcc`、`0c7b1bc0c5653c01f6784c2f06a39e6f72c19d0cdd43330ab6a8e8b454732bbc`，归档在 `/srv/compactfs-xfs/disk4/cpfs-evidence-archive/data1-cleanup-20261123b-1795370454/` 且 `SHA256SUMS` 已复核。归档能复算候选、删除数和字节数，但不包含清理工具本身、完整 mount/report 排除清单或可复算的进程扫描快照；该 provenance 缺口已记入 ISSUES。

- 2026-11-23 正式 evidence benchmark 正在 `/srv/compactfs-xfs/disk4/cpfs-mw-evidence-current-Uqw8VdAu/` 运行，父 PID `1361982`、benchmark PID `1362156`；源与二进制为 `/srv/compactfs-xfs/disk4/cpfs-crosshost-run-9Hpx7Pyh/src`，绑定 `34ff102`。排除 `.agents/`、`codemap/`、`docs/`、`scripts/` 后，`git diff 34ff102..HEAD` 的产品代码差异为空；因此本次产品内核数据不变，但仍须等 report/summary 完整结束、审查 source/binary SHA 与 cleanup 后才能资格化，不能把运行中数字当最终结果。evidence profile 本身不含 1M cell，1M 由独立 cap1m 证明。

- 历史静态阶段（已由顶部 `ea1a7c6` 三轮 PASS 覆盖）：2026-11-23 VM runner 当时为 27 项静态测试，新增 run-root 半失败回滚、非 root workload 接线、Popen 前登记和未确认停止时保留 `current_qemu` 覆盖；当时实际 QEMU 轮次尚未执行。后续补到 28 项并完成真实运行，当前结论以顶部证据为准。

- 2026-11-23 真实 NBD 端到端 harness 已实现并完成 16 项无设备静态测试：`scripts/verify-nbd-e2e.py` 只选择空闲 `/dev/nbdN`，在 disk4 私有 mount namespace 中从干净提交构建纯 Go 产品，启动块 NBD + ext4，四独立进程写入，执行文件/目录 fsync、syncfs、FLUSH、fstrim；卸载停服后禁 cache 冷重挂，运行 `e2fsck -fn` 并核对完整 SHA-256。PID/starttime/PGID/完整 argv/kernel attachment 在 attach、SIGTERM、超时 SIGKILL 和错误退出时复核；构建失败会清理本次 worktree；源码不干净或已知 benchmark/块层/VM 负载活动时在设备 I/O 前拒绝。这是当时的静态阶段；随后干净 `46781d8` 已完成真实 `/dev/nbd0` PASS，四进程 64 MiB 写入、fsync/syncfs/FLUSH/fstrim、只读冷重挂、`e2fsck` 和完整 SHA 均通过。该证据仍只证明单主机 Local，不证明多主机共享块盘 fencing、物理掉电/torn write/控制器缓存或吞吐。详见 [NBD 验证](../../docs/nbd-real-device-validation.md)。

- 2026-11-23 `verify-gateway-cluster.py` 已增加 `--codec raw|gzip|zstd --compressible`：真实三网关/Auth/Meta/RF3/双 FUSE 拓扑可按 codec 启动，compressible 模式生成每 MiB 唯一且高度可压缩的确定性正文；raw 与 gzip/zstd 分别断言每 Data 的 payload 字节边界，重复写、删除首引用和双挂载读回保留。当时的 3 项无进程 Python 测试随后由干净 `d23299d` 的 raw/gzip/zstd 三次真实 gateway PASS 补充；这仍不是 current-HEAD 去重结论，不能外推吞吐、跨机或大文件。

- 历史静态阶段（已由顶部 `ea1a7c6` 三轮 PASS 覆盖）：2026-11-23 VM 硬复位恢复 runner 当时已完成无 QEMU 静态回归：`verify-vm-powerloss.py` 对每轮一次性 qcow2 overlay 运行真实 Native+Local helper，确认 WriteAt/backend Sync/Close/SyncMetadata/FileSystem.Close 后，以启动时完整 argv+starttime+host boot ID/UID 复核并远端原子 `SIGKILL` QEMU；同一 overlay dev/inode 冷重启后由产品 `format` 和 helper 校验正文、inode/size/mode/kind、rename/二次重开。prepare/format/verify 统一非 root guest UID，报告原子 no-replace、finalization 失败仍发布、全 QEMU 代次 cleanup、临时 key 失败回滚；当时 27 项 Python 单测与 helper Go build/vet 通过，尚无真实 report。随后干净 `ea1a7c6` 已完成三轮 PASS；该证据只覆盖 VM 进程硬复位，不证明物理机房掉电、宿主重启、torn write 或控制器缓存丢失。详见[VM 证据](../../docs/vm-hardreset-ea1a7c6.md)。

- 2026-11-23 `2f211af` 新版 cap1m 已完成并提交独立资格：[Markdown](../../docs/multiwriter-cap1m-2f211af-qualification.md)与[精简 JSON](../../docs/multiwriter-cap1m-2f211af-qualification.json)。干净源 worktree 在 disk4 真实启动 1 Gateway、独立 Auth、3 Meta voter 和 3 RF3 Data；`success=true`、退出0、耗时50m48s，1M 普通文件/0 benchmark 目录/1M namespace entries，c=32 seed/lookup/stat 与 c=1 list 均各1M且零错误。list sidecar 独立核对为1M个非零、严格递增且无重复 inode；三个 Meta `namespace.db` 各318,840,832 bytes，110个 owned 进程清理后无残留。原始 report/summary/manifest/qualification/sidecar 留在 `/srv/compactfs-xfs/disk4/cpfs-mw-cap1m-NS3jEUMC`，Git 只提交精简证据。该结果绑定 `2f211af`；后续 `133eefe`、`ae2048e`、`73a79c1`、`07a2a72` 未回填，禁止写成 current HEAD 峰值。共享主机 loopback、非隔离和 c=1 list 的跨 worker 归并边界见报告。

- 2026-11-23 两物理主机 Multi-Writer 已真实 PASS：干净 clone `34ff102fa982ba3325a0f1786e12069cccbf925e` 构建的产品在两台不同 boot ID 主机 `pve30.ihep.ac.cn`/`kvm.3000y.store` 上启动独立 Gateway、Meta/Data/Auth 和 SDK writer。同 inode `3` 的两侧 1 MiB 窗口完整第三读、2 host 各4条4 KiB append、远端精确 revoke 后 ESTALE/旧正文保持、leader SIGKILL 后 fence 1→2且旧 writer 不发布/新 writer 可写、Meta/authority/Data repair 后四路读回均通过；19个 owned 进程全停止且无残留。`report.json` SHA-256 `f818ae62...10980`，`run.log` `c30b21df...c146`，产品 SHA `29c83cf9...3f29e`，详见[两机报告](../../docs/multiwriter-crosshost-validation.md)。报告 check 文案写16 offset，但 receipts 实际是8个4 KiB不重叠范围；本笔记采用 receipts，不把该文案当数据。该结果为单次功能 PASS，不是吞吐、受控任意分区、跨机 direct 或物理掉电证据；单机模式第2项不据此升级。

- 2026-11-23 Multi-Writer benchmark 新增主机接口网络采样：每个 writer/correctness stage 在 barrier 释放前到 writer 结束后读取 /sys/class/net/<interface>/statistics 的 rx/tx 字节、包、drop、error 增量并写入 stage resources；CLI 默认 lo，拒绝路径式接口名。报告/AGENTS 明确这是 host-wide 计数，包含无关流量，loopback 双向重复，不是应用 payload 或逐 writer 归因。Python 22 项无负载单测和编译检查通过；已完成的 `2f211af` cap1m 早于该字段，报告不含该字段，不能回填。Raft commit、fencing latency 和 server Go GC 仍未采集。

- 2026-11-23 Writer Lease ratchet 墙钟修复 `133eefe`：Manager 的 Acquire/Renew/List/Revoke/Validate 共用一个线程安全时钟，取 `max(previousEffective, wall, anchorWall+monotonicElapsed)`。向前墙钟校正立即抬升新期限并保守结束旧 lease，向后校正不能回退或复活，suspend 仅推进墙钟时也不会延长旧 TTL。真实单节点 Authority/bbolt/Raft 回归覆盖 `+24h`、`-48h`、Renew epoch、monotonic 到期、suspended wall 和并发读取；目标普通测试、race 与 vet 通过。WAL/snapshot 绝对 `Expires` 和磁盘格式未变；Manager 重启、真实 OS/NTP 改钟、真实 suspend/resume 与跨机时钟仍未实测，外围票据/reservation 仍各自使用墙钟。

- 历史静态阶段（已由顶部 `6c64cc1` 六次真实 PASS 覆盖）：2026-11-23 Native checkpoint 块层故障注入由 `7671891` 独立提交，opt-in Go 测试、`scripts/verify-native-block-fsync.py` runner 和 9 项无设备 Python 单测进入树内；当时最终命名的三重复跑与证据回填尚未完成。后续修复 runner 的进程记录初始化，测试补到 10 项，并以相同测试 ELF 完成两种场景各 3/3。该证据仍不是物理掉电、torn-write、设备缓存重排、真实重启或 Raft Authority/WAL 验收。

- 2026-11-23 `/data1` 第二轮安全清理：只处理 mtime 早于 2026-11-18、顶层名称属于 `compactfs-*`/`cpfs-*`、单目录至少 100 MiB 且无进程 cwd/fd/命令行或嵌套挂载引用的测试草稿目录。先在 `/srv/compactfs-xfs/disk4/cpfs-evidence-archive/data1-cleanup-20261123/` 保存 2,137 条顶层大小清单、377 条候选清单、374 条实际删除清单及 681 个浅层 owner/README/summary/report 元数据文件（共约 49 MiB）；清单 SHA-256 分别为 `f8a4d69c...b29d346`、`dcc42555...adcf2c7`、`e5bab7fc...c99659`。实际删除 `cpfs-nvme-multidisk-validation-vjtskqc2`、`cpfs-spdk-ecq2a0ot` 和 372 个旧实验目录；保留全部名称含 `evidence` 的目录、活动进程仍打开日志的 `compactfs-xfstests-full-5yu7jf78`、用户/长期服务目录及所有当前 benchmark 工作目录。`/data1` 可用空间从约 218 GiB 升至 1,289,692,504,064 bytes（约 1.17 TiB），已用 inode 从约 71.7M 降至约 11.3M；没有删除 `/data1/cpfs-mw-evidence-*` 或其他原始证据。

- 2026-11-22 `/data1` 清理：确认仅 `cpfs-multiwriter-benchmark-szy21c6g` 被运行中的 cap1m 使用，保留该目录和全部 `cpfs-mw-evidence-*` 证据；删除已完成/失败的 88 GiB `cpfs-multiwriter-benchmark-kevryayq` 及另外 20 个废弃 benchmark 工作目录。可用空间由约 102 GiB 提升到约 213 GiB；未触碰用户目录、证据 JSON 和活动进程。bd7d4b6 的 report/summary 已另存到 `/srv/compactfs-xfs/disk4/cpfs-evidence-archive/bd7d4b6` 并复核 SHA-256。


- 2026-11-22 旧 evidence 运行资格审查：`bd7d4b6` 的正式 evidence 在 1M flat seed 处以 `files=0 dirs=416` 失败终止，report/summary 已固定在 `docs/multiwriter-evidence-bd7d4b6-qualification.md` 并记录三个 SHA-256。该运行只可作为 100k 及以下逐 cell 的原始观察，不能宣称 1M、完整矩阵或最终性能验收；1M 目录残留由 `91cbf24` 修复。`dca050b` 的独立 cap1m 已完成并归档，资格见 `docs/multiwriter-cap1m-dca050b-qualification.md` 与精简 JSON；它使用旧 list 客户端，不能作为新 sidecar 证据，也不与失败报告混写。


- 2026-11-23 `49330dc` 收紧 multi-writer harness：聚合吞吐改为全部 writer 首个计时操作到最后一个计时操作；list 写严格排序 uint64 inode sidecar 并归并证明跨 worker 全局唯一；公开 `EntryVersion`+`RenameEntryCAS` 进入 CAS scale/双进程竞争；`syncOnly` 在全部 worker 完成 Create/Write/`Sync(false)` 后经 barrier 一起开始计时 `Sync(true)`，setup bytes 单列。独立 disk4 smoke `cpfs-multiwriter-benchmark-jvgidbyb` 为 `success=true`、零 cleanup 残留，list c=1/c=2 全局 sidecar union 验证、CAS 一 winner/一 loser、sync `setup_or_untimed_bytes=524288` 均实测；report SHA-256 `e1c0646f...a78206`，summary `b89221fe...34fa0`。


- 2026-11-22 真实 CLI 活跃 owner 负控：新增 opt-in `TestArrayLockProcessCleanupDoesNotCheckOwnerLiveness`（`CPFS_ARRAY_LOCK_BINARY`）。测试进程用真实 Local `AcquireOwner` 持有 marker，独立产品二进制 `array lock inspect --json` 读取指纹；错误 fingerprint remove 失败且 marker 保留；正确 fingerprint `remove --yes` 在 owner 仍存活时成功删除，随后 inspect 无可读 marker。`-count=5` 通过。该结果证明 `array lock remove` 是停写后的条件清理，不是活性探测或在线 fencing。


- 2026-11-22 旧 Writer 覆盖负控：新增 opt-in `TestLegacyArrayWriterOverwritesNewCommitNegative`、`fs/backend/testdata/array_legacy_writer`（新旧 API 通用 helper）与 `scripts/verify-array-legacy-writer.sh`。脚本从固定 `94f72f7671cfc6cba5199770877f5dc461120419` 建隔离 worktree，复制 helper 后用旧模块纯 Go 构建，`-ldflags -X main.buildRevision` 自报 revision 并核对 worktree HEAD 和二进制 SHA-256。真实 RAID1 两名 Local：旧 Writer 读空 record、上传分片后在提交 record 前被 publication gate 暂停；HEAD Writer Put 成功并读回新 payload；释放后旧 Writer 返回成功并覆盖为旧 payload，两成员 record 一致。实测 helper SHA-256 `03a00d7731bfd3f50c3f967c05c876480f7e7c653fceef8b06aaf70a42d8dd83`。该负控证明旧版本没有互操作 fencing，不构成安全保证；默认测试 skip，随机化 `SIGSTOP` 不作为证据。


- 2026-11-22 Afero 跨进程负控：新增 `TestAferoImmutablePublicationIsNotCrossProcessAtomic`（两个真实子进程、两阶段 Stat 屏障）证明两边 `PutImmutable` 都返回 nil 但只存活一份 payload 且无临时文件残留；新增 `TestArrayRejectsAferoOwnerMembersWithoutMutation` 证明全 Afero 主成员在 Put/PutImmutable/Delete/Repair 上 fail closed（`ErrArrayUnavailable`+`ErrNotSupported`）且对象树逐文件 SHA-256 不变。目标普通 `-count=20` 和目标 race 通过。该结果只固定 Afero 不能作为跨进程条件叶/Array 变更主成员，不证明旧二进制混跑安全。


- 2026-11-22 WAL 前缀回收真实强杀窗口：`compactWAL` 增加包内 `compactWALWithHook`（生产两处 hook 均 nil），Linux 测试以 `os.Args[0]` 启动真实子进程并在两个边界自我 `SIGKILL`。fixture 先记录完整 durable 基线：WAL 全部 Entry、hard state、snapshot anchor 原始 JSON、snapshot 文件字节、commit/last 和 native 数据。`before-commit` 在 bbolt 删除前缀+写 marker 事务 callback 内强杀，断言 WAL/marker/anchor/hard/snapshot 字节完全回滚，重开 snapshot+tail 恢复一次且 tail 恰好重放，重试 compaction 后只保留 `S+1..L` 并发布可校验 marker。`after-commit` 在事务已提交、内存 marker 尚未发布时强杀，断言 durable marker 全字段、精确 tail、hard/anchor/snapshot 不变，重开幂等 compaction 不改盘，第二次重开 commit/applied 正确。两个场景都断言 `Open` 后 `Applied=S`、`Ready=false`，未 Start 时 `CompactWAL` 返回 `ErrNotReady` 且盘面不变。目标普通 `-count=3`、目标 race `-count=3` 通过。仍缺掉电、torn write、目录 fsync 失败；不宣称自动压缩或物理缩小。


- 2026-11-22 Array lock CLI 只读回归补强：新增 native 元数据崩溃尾的端到端 `array lock inspect/remove` 负控，断言命令拒绝、`native.wal` 内容/尺寸/mtime 不变，并把拒绝后的 owner marker 完整 SHA-256 与操作前比较。已实际把 CLI 入口临时回退到 `meta.Open` 验证该测试失败，随后恢复 `meta.OpenReadOnly`；目标普通测试和目标 race `-count=3` 通过。该测试避免健康 bbolt 路径让只读修复“假通过”。

- 2026-11-22 Array lock 只读与特殊文件审计修复：新增 `meta.OpenReadOnly`，bbolt 使用原生只读模式，Pebble 先 `Peek` 既有 manifest 再以只读 FS 包装抑制 `LOCK` 创建/截断，native 只读重放不取 owner lock、不截断不完整尾；缺失路径、外来目录和未知/不完整格式均拒绝且 `Update` 返回 `ErrReadOnly`。CLI `verifyMetadataIdentity` 改走该入口；新增三生产引擎树内容/mtime 不变、缺失不初始化、外来目录不创建 LOCK、native 崩溃尾不修复测试，以及缺失 format、缺失/不匹配 identity 下 inspect/remove 拒绝且 marker 保留的 CLI 测试。Linux Local owner marker 改为 `O_PATH|O_NOFOLLOW` 先验证普通文件，再以 `O_RDONLY|O_NOFOLLOW|O_NONBLOCK` 重开并复核 dev/inode/size；FIFO/设备/目录/替换无阻塞拒绝，inspect/remove/release 均不改特殊文件。目标普通测试、目标 race `-count=3` 与只读树断言通过。该只读保证不替代跨机器停写：Pebble 包装刻意不获取其目录锁，调用方必须先持 metadata writer lock。

- 2026-11-22 S3 owner condition capability probe：新增可选 `backend.OwnerCleanupProber`、`Array.ProbeOwnerCleanup` 与 `cpfs array lock probe --yes [--json]`。每个可探测成员在 `cpfs-array/v1/probes/owner-cleanup/` 下创建唯一 32-byte marker，要求重复 `If-None-Match:*` 被拒、错误 ETag 的 `DeleteObject.IfMatch` 被拒且 GET 仍为同一 body/ETag、正确 ETag 条件清理后对象消失；静默忽略条件返回 `ErrOwnerConditionUnsupported`，任何异常结果或失败都保留/条件清理唯一现场且不输出 key/token/ETag。探测复用 metadata writer lock、已有卷格式与阵列 identity 校验，只接受 `--yes`，本地阵列无可探测成员返回 `ErrNotSupported`。`s3TestServer` 新增正确实现、忽略 PUT 条件、忽略 DELETE 条件三种真实 HTTP 签名回归，覆盖 Prefix 单次改写和零临时对象残留；Array 覆盖多成员成功/失败聚合，CLI 覆盖参数负控和无可探测成员。目标普通测试与目标 race `-count=3` 已通过。该结果只证明 loopback 签名服务与模拟服务，真实云 bucket、IAM、对象锁和厂商兼容层仍需在目标环境执行并保存输出。

- 2026-11-22 Array 崩溃遗留 owner lock 离线维护：新增独立可选 `backend.ImmutableOwnerMaintenance` 与 opaque `OwnerMarker`，只允许检查/条件删除恰好 32-byte 的真实 owner marker；`InspectOwner` 不生成 lease，也不判断 owner 活性。Memory 在同锁内绑定 owner 代次，Linux Local 使用 `O_NOFOLLOW`、目录 flock、完整内容和同 inode 大小复核后删除并 fsync 目录，S3 绑定同一 GET 的 ETag 后使用 `DeleteObject.IfMatch`，Prefix 单次改写 key 透传；替换 marker 返回 `ErrOwnerChanged` 且保留。Array 新增 `InspectMutationLock`/`RemoveMutationLock` 和只初始化已有布局的 `ArrayConfig.OpenExisting`；`cpfs array lock inspect/remove` 要求 metadata 和 format 已存在、阵列 identity 精确匹配，remove 要求 64 位小写 SHA-256 与 `--yes`，且只串行化同进程 stripe 并排除同路径本地 core/mount，不是在线 takeover 或旧 writer fencing。新增真实 Local 子进程 `SIGKILL` 遗留锁、目录 flock 阻塞、symlink/非普通对象/非 32-byte marker 负控、Memory ABA、S3 412/缺 ETag、Prefix、Array 活跃 stripe 与 stale replacement 保留、CLI metadata 只读和无初始化测试。`fs/backend`、`fs/meta`、`cmd/array` 目标普通测试与目标 race `-count=3`、全仓 `go test ./... -count=1`、`go vet ./...` 和 `CGO_ENABLED=0` 构建通过。

- 2026-11-22 Array owner-safe lock release：新增可选 `backend.ImmutableOwnerStore`、opaque `OwnerLease` 和 `ErrOwnerLost`。Memory 在同锁内核对 acquisition 代次；Linux Local 在对象目录 `flock` 内发布、逐字节比较 32-byte token、删除并 fsync 目录；S3 从 PutObject 响应绑定 ETag，使用 `DeleteObject.IfMatch` 条件删除；Prefix 透传，Afero/非 Linux Local/自定义缺少能力的叶让 Array 变更返回 `ErrArrayUnavailable`+`ErrNotSupported`。Array 的 `beginMutation`/`release` 改用 owner lease，旧 owner 迟到释放返回 `ErrOwnerLost` 且不删除新 owner marker。新增 Memory/Local/Prefix 接管负控、Array release 负控、不支持能力 fail-closed、真实存在租约正常释放、独立子进程目录 flock 阻塞 ReleaseOwner，以及既有独立子进程竞争；S3 本地签名服务验证 If-Match、412状态映射和缺 ETag fail-closed。该机制只修复迟到释放误删，不是在线 takeover、TTL、自动清理或活动旧 writer fencing。

- 2026-11-22 路径 CAS 复核补强：非空 `MutationPlan.Ancestry` 现在必须恰好覆盖源/目标最终 parent 到 root 的可达链；缺失、无关、重复、环或与最终 parent 不连通的 token 均返回冲突。新增 meta、真实 files 和 Afero 两级目录成功路径；meta 另覆盖缺失/无关祖先负控，files/Afero 覆盖移动祖先负控，避免“所有非空 ancestry 都拒绝”的假阳性。transient 丢回复测试注释改为只声称 transport 接受后丢失响应，不再声称 handler 已执行 namespace 提交。

- 2026-11-22 本步新增可选 `core.VersionedAccess`/`VersionedPathAccess` 条件命名发布：`EntryVersion` 以实际 dentry 的完整 accepted inode image+Nlink 计算 opaque SHA-256，`RenameEntryCAS` 在同一 namespace topology 事务内同时比较源和目标，`UnlinkEntryCAS` 比较具体名称；零目标 token 表示 create-if-absent，零源拒绝。路径版本在最终事务再核对 Afero 实际采样的 root-to-parent `DentryVersion`，Afero 采样后重新解析源/目标，关闭祖先移动窗口；消失的已观察名称映射为冲突。该实现识别并移除了远端同 inode no-op rename 绕过 CAS 的路径，也把非 canonical 硬链接 token 从 inode canonical 名称改为实际遍历 parent/name。Native、Afero 具体 `*FS`（`EntryVersion`/`RenameCAS`/`RemoveCAS`）和 files 13/14 的可选 `entry_versioning`/`entry_path_versioning` capability 已接入；条件 mutation 不自动重放，冲突保留 `meta.ErrVersionConflict`+`ESTALE`，重连禁止 capability 降级。未改 metadata schema/卷格式；token 不是单调 revision，成功也不替代源正文 backend sync 或 metadata fsync。真实 bbolt/Pebble/native、core direct/staged、Afero、祖先移动负控、条件 mutation 丢回复不重放，以及 net/http+WebSocket 两客户端 create-if-absent/已有目标替换各自单赢家测试已通过，详见[条件命名发布](../../docs/entry-version-cas.md)。

- 2026-11-22 本提交修正三处已过时的运维表述：运行中 InstallSnapshot 和三 Meta 子进程 relay 隔离/旧 leader `SIGSTOP` 已由真实产品二进制覆盖，剩余边界明确为同机 loopback、物理掉电、torn write 和任意非 relay 分区；跨机验证明确是运行器启动备用 Data 后 RF3 修复，不是自动节点/成员重建；setup 的 metadata schema 从旧值 6 更正为源码 `meta.CurrentVersion=8`。本次只改文档，未启动或干扰正式 evidence 基准。

- 2026-11-22 本提交修正多 Writer 基准报告语义，不启动新的正式负载：每个 stage 显式记录 throughput/latency 单位，list 的 entries/s 与 directory-page P50/P95/P99 分开，另报 pages/s 和 entries/page；并发序列改名为 `observed_concurrency_cells`，统一标 `ordered_observed_only` 与 `causal_concurrency_effect_supported=false`，并对 random_write/append 记录复用有状态数据集、永久增长和 retained immutable history 混杂因素。`object_limit.resolution` 只在实测 high-water 达到平面1M时这样描述；RF3 记录每个已验证 checkpoint，并明确状态 partial、只覆盖 seed，不把文件系统内容相关当成 API receipt。新增机器可读 measurement domains，将 network throughput、Raft commit latency、fencing latency、server Go GC 和旧版单 Writer 对照标为 unsupported。Python 13 项单测通过；正在运行的 evidence 绑定 bd7d4b6 旧 harness，不能用新脚本语义回填，最终另写 qualification。

- 2026-11-22 本提交新增 `TestMetaRuntimeSnapshotNetworkIsolationRealProcess`：真实 3 Meta voter + 3 Data，每个 Meta 的 advertised endpoint 由测试拥有的 loopback TCP relay 转发。阻断一个存活 follower 的双向 relay 后，leader 提交 gap、admin 创建 snapshot、再提交 tail；恢复 relay 使该 follower 收到真实 InstallSnapshot，命中 typed 重启并在同一 OS PID 内完成 Authority/native base 安装、tail 重放。测试独立解析安装后的 `weighted-raft.snapshot`，核对 admin generation/index/term/bytes/SHA-256，并验证 Raft/namespace/placement applied。随后 `SIGSTOP` 整个旧 leader，另外两个 voter 选出 replacement leader 并提交文件；`SIGCONT` 后旧 leader 追赶、不能覆盖新提交，最后在 replacement leader 停止后当选并逐字节读回 baseline/gap/tail/replacement。手工保留运行观察到 snapshot index 37/term 1/92,203 bytes/SHA-256 `55b5b53c...f8618d`，follower 实测 applied 43 且日志 `attempt=1 ... progress=true`，最终 term 3；产品 ELF SHA-256 `4cc2026f...d02d`。这明确是 follower relay 隔离加旧 leader 进程暂停，不是单 relay 隔离旧 leader、跨物理机或掉电测试。

- 2026-11-22 多 Writer 基准 runner 已新增：`scripts/benchmark-multiwriter.py` 拥有1 Gateway、独立 Auth、3 Meta voter、3 独立 RF3 Data，每个并发槽为独立 Go SDK 进程；动态端口、`/data1` 隔离、PID+starttime+PGID 所有权校验、1,000,000 live file/操作上限、确定性不可压缩 payload、同文件不同范围写入与第三方 SHA-256 校验。`smoke` 已完成真实小规模运行；正式 `evidence` 矩阵和精简报告尚未产出，不能把 smoke 当性能结论。

- 2026-11-22 本步完成跨 NodeID pending Raft snapshot 启动恢复（尚未启用运行中 InstallSnapshot/WAL compaction）：`prepareMetaSnapshotStartup` 仅在本地 Raft durable anchor/hard state 与独立 `InspectSnapshotForConfig` 完整验证后，对本地 journal 不可验证的 pending `CPFSAUS1` 走 `InstallSnapshotBase`，并验证 destination NodeID、applied/watermark。placement preflight 从 payload 只读取得 source `format/storage-identity`，从现有目标或 Open 将初始化的绝对路径独立取得 local identity；`c8ac1dc` 增加 placement `VerifySnapshotRebase`，最终发布前复核完整 source Bytes/SHA256、source/local identity、applied 与仅排除 identity 的逻辑 fingerprint。安装 journal 升为 v2，分别保存 source payload 与 rebase 后 local candidate 的 Bytes/SHA256；exact-cut 与 crash retry 不复用 source hash，旧 v1 journal 在修改 target 前 fail closed。新增真实 bbolt/Authority 跨 NodeID 集成测试：源 `meta`、目标 `meta-destination`、两套绝对 metadata/index 路径，真实 Raft durable install，Authority base 重写、namespace/placement 跨路径安装/rebase、旧目标 backup、journal retry、destination 两次重开；错误 source identity/hash/NodeID/config 零改动。运行中 `RestoreLocalSnapshot` 仍可能要求重启，实时 InstallSnapshot、自动重启/活动 Store 替换、真实 3 Meta 子进程与分区测试仍未完成。

- 2026-11-22 本步把既有 manual-only `Authority.CompactRaftWAL(ctx)` 接入显式运营控制面：Meta 参数 `--allow-raft-wal-compaction`（TOML `[meta.raft] allow_wal_compaction=true`）默认 false；关闭时 `authority.raft.compact-wal` 返回 not-found 且不调用 compaction。新增 admin-only `cpfs server raft compact-wal`，复用 snapshot CLI 的凭据/RPC 模式，wire 请求严格为空 `{}`，没有 index/generation/term/boundary 参数，输出 typed `RaftWALCompaction` JSON。Authority 仍以当前 active verified snapshot 为唯一 cut，leader/read-barrier/domain-watermark/verified-proof 与原 WAL/anchor 检查全部保留；启动、恢复和 snapshot 创建不自动调用，重复调用幂等。测试覆盖 disabled 零调用、non-admin/错误 method/非空 body、真实 weighted Raft+bbolt 成功/重复调用、snapshot 创建不改 WAL、CLI 解析/真实 HMAC RPC/精确 `{}` 和 config 默认关闭。后续真实子进程 `SIGKILL` 已覆盖手动 compaction core 的 before/after commit 两个核心窗口；Authority namespace/snapshot 块层四格与生产 admin compaction crash、物理掉电、torn write、目录 fsync 故障、物理文件缩小和跨物理机仍未证明。

- 2026-11-22 复核补强（与上条同一提交）：`CompactWAL` 对 `ErrSequence`、`ErrDiverged`、snapshot/anchor 内容不一致和缺失等持久完整性错误调用 `failLocked`，`Status.Ready` 变 false；取消、瞬时 I/O 和普通可回滚事务错误不 poison，回滚测试仍证明节点可继续提交。独立 marker bucket 中存在但零长度的值显式拒绝；marker 校验要求 compacted term 不大于 anchor term，同 index 时 term 精确相等。新增真实测试覆盖完整性错误事务回滚后 fail closed，以及 payload 篡改后必须重启修复文件才能回收。

- 2026-11-22 本步在 `utils/raft` 完成手动、未接线的安全 WAL 前缀回收核心：新增 `Node.CompactWAL(ctx)`，只删除当前 durable/applied 且文件 header/长度/payload XXH3、bbolt anchor 与内存状态完全一致的 active snapshot `LastIncludedIndex S`；`S+1..last`（含 committed-unapplied 与未提交 tail）完整保留。新增独立 `weighted-raft-compaction-v1/marker`，删除与 marker 同一 bbolt 事务且失败整体回滚；Open 严格校验身份/版本/checksum、当前 snapshot anchor、durable commit、前缀残留与 tail gap，旧无 marker 库仅在缺失前缀由 snapshot 覆盖时兼容。verified 资格来自本进程同一 snapshot generation 的成功 restore 加 committed tail 全量重放，`RestoreSnapshot` 非 nil 或创建新 snapshot 均不授权；proof 不跨重启，InstallSnapshot 后重新建立。真实 bbolt 测试覆盖保留 committed-unapplied/未提交 tail、幂等、旧库兼容、坏 marker/缺 snapshot/anchor/generation/gap、事务回滚、payload 篡改、restart snapshot+tail、InstallSnapshot 后回收与文件先于 anchor 发布接管。该 primitive 现已由 `fs/cluster/authority` 的默认关闭 admin RPC 与 `server raft compact-wal` 显式调用，生产启动、恢复和 snapshot 创建仍不自动触发；页面只进 freelist，不保证文件缩小。后续 Linux 真实子进程已覆盖 before/after commit 两个 `SIGKILL` 窗口；仍未覆盖物理掉电、torn write、目录 fsync 失败，且自动压缩保持关闭。

- 2026-11-22 本步新增真实产品子进程 Authority 丢失回归：在基于 `34688cb` 的干净 detached worktree 构建产品二进制，以 `CPFS_META_RESTART_BINARY` opt-in，实际启动 1 Meta + 3 Data；写入并 backend sync baseline，经 admin `server snapshot create` 生成 snapshot，再提交 tail，SIGKILL Meta，仅删除 `authority/authority.db`，保留 `weighted-raft.db`/`weighted-raft.snapshot`，以同一 `meta-a` NodeID 和已验证释放的同一端口重启。三次 `-count=3` 均 PASS（单次约 3.55/3.59/4.55 秒）；snapshot 均为 generation 1/index 37，重启后 Authority last/applied 64，baseline/tail 精确读回，新 probe 可提交，并仅有一条 `.authority.db.backup-*` 且 `Last=0`；最终全部子进程 SIGTERM 退出、端口释放。测试的隔离 Gateway 占位地址避免默认 `127.0.0.1:7420`，失败保留目录并 `t.Log`，结束后核对 `/proc` cmdline/starttime 才发信号。详见[验证](../../docs/raft-snapshot-validation.md)。仍只覆盖本机 Self NodeID base install，不含跨 NodeID、多 Meta、真实掉电/torn write、远端 InstallSnapshot/WAL compaction。

- 2026-11-22 本步在 placement 完成活动 root Store 的本机 snapshot 替换原语（未接入 Authority/Raft）：新增 `InstallActiveSnapshot`，在活动文件同父目录私有安装并完整复验 local-rebased candidate，再以 operation gate 独占关闭旧 handle、hard-link 备份、原子 rename、目录 sync、重开并重建卷表；可恢复错误回滚旧 inode，旧/candidate handle 关闭失败或回滚 reopen/inode/水位不符必须 poison。`Open` 绝对化路径并绑定 `dbFile` inode，换库前复核路径与打开 handle 同一 inode；restore 复核旧 inode/identity/watermark。新增 `ErrActiveSnapshotBusy/Changed/Stale/Unsequenced`；要求 sequenced committer，staging 期间 mutation generation 前进即拒绝；成功后 fence 旧 Prepare/Publish 并清空 reservation，Published/Durable 只描述最终活动路径。GC/maintenance 的 CommitFunc 统一经 `commitPrepare`，回调 context 携带 operation session，解决排队 writer 下的同步 Apply 自锁、GC Roots 嵌套 WalkRecords 和 file mutex/Store admission 反序；非 session 操作继续 fail fast。真实 bbolt/HTTP 测试覆盖并发 Put/Get/List/Delete/Prepare/Publish/Apply/Repair、Close/candidate Close 失败、路径 inode 分叉、错误摘要/旧 watermark、打开失败回滚、未 sequenced 拒绝、GC/维护提交与 Roots 重入、跨路径 identity pin 和重启；placement/data、`fs/cluster/...` 全包测试及 placement race/vet 通过。仍只是本地 primitive：未启用远端安装；identity pin 仅进程内，重启后必须由 startup participant `Restore`（source!=local）或显式 pin 在 source-authored tail 前重建；生产接线还需可信 source identity、源/最终 candidate 校验分离和实际换库调用。

- 2026-11-22 本步修复真实进程 Raft backup 回归的 leader 切换竞态：客户端找到新 leader 后，Data 路由仍可能短暂未重新就绪，原测试把首次 `0 required replicas unavailable` 当作数据失败。测试把连接/文件操作拆为可返回错误的 attempt，既有正文读取在 leader 变化后按 2 秒单次、8 秒总限重试并仍精确比较 100000 字节；创建、写和显式 Sync 保持单次，不能用重试掩盖写失败。隔离树目标测试 `-count=3`、目标 race、全仓 vet/Pure Go build 通过，并在修复后连续两次整仓 `go test ./... -count=1` 通过。

- 2026-11-22 本步把 Authority 基线恢复接入生产 `MetaServer.Run`：临时 Authority 先读取 durable pending Raft cut，独立 `InspectSnapshotForConfig` 校验 v2 payload；只有本机 `InspectLocalSnapshot` 无法验证且 snapshot source NodeID 等于 destination 时才关闭 Authority、`InstallSnapshotBase`、重开并逐字段核对静态 cut，再安装 namespace/placement fresh native、注册 participant/writerlease 和 Start tail。跨 NodeID 仍 fail closed。真实 bbolt/weighted Raft 组装测试删除 `authority.db` 后验证空 journal backup、两域 ahead backup、pending cut 安装、tail 内容和关闭释放；另覆盖安装后动态字段/head/watermark 偏移拒绝。远端 InstallSnapshot、WAL compaction 和活动 placement Store fresh restore 仍未启用。隔离树 server 包、目标 race、全仓 vet 和 Pure Go build 通过；整仓并行 test 复现既有 RF3 测试就绪竞争，solo 通过，已记 ISSUES。

- 2026-11-22 本步完成 `InstallSnapshotBase`/`InspectSnapshotForConfig`/`OpenWithSnapshot`：从可信 v2 `CPFSAUS1` 重建 destination NodeID 不同的 inactive Authority bbolt journal，先验证 source/destination 身份、Raft cut、完整 entry hash/decision/head/domain watermark 和已有 committed prefix；ahead/分叉拒绝。与旧库替换先 `os.Link` 保留同 inode、目录 fsync，再原子 rename 已 fsync 的新 DB、目录 fsync，避免 target 被移走的崩溃窗口；exact cut 只重做目录屏障，所有安装失败保留旧 target 和 backup 现场。真实单节点加权 Raft 拍出的 v1/v2 之外，本步用真实 bbolt 覆盖跨 NodeID/绝对路径、空目标、ahead/分叉零改动、1000+ 含 abort journal、预取消与 1024 条 mid-txn 取消、backup inode 与幂等；尚未把该原语接到 `MetaServer.Run`，Raft DB/native 完整恢复顺序仍待下一步。

- 2026-11-22 在 `7bf8c21` 前审查 RAID0/1/5/6/10/50/60/EC 可变对象并发，发现并修复真实 Local 上的 Repair/Delete 复活：两个 Array 实例只有实例内锁，Delete 完成 tombstone 和分片删除后，暂停的 Repair 可重写未删除记录并成功返回。Put/PutImmutable/Delete/Repair 现在在所选组主成员的既有 `parts/<layout>/locks/<key-hash>` 上条件创建短生命周期 per-object 锁；另一进程并发修改返回 `ErrArrayBusy`，同进程不可变竞争仍等待后返回 `ErrExists`。真实 Local 测试覆盖八种布局、独立子进程锁竞争、修复前失败以及 Put 已上传分片但尚未发布记录时的 Delete 交错，锁不进入 List、不改 superblock/CPFSAO01/卷格式；crash/释放失败保留 fail-closed 锁，旧二进制、人工清理无 fencing、升级前已分叉记录和 Afero 叶跨进程限制已记录。详见 [验证](../../docs/array-multiwriter-lock-validation.md)。

- 2026-11-22 本步新增本机 Applied Snapshot 控制面：`fs/cluster/authority/AdminSnapshotHandler` 以 admin-only `authority.snapshot.create` 接收严格单个空 `{}`，调用真实 `CreateLocalSnapshot`，只返回 generation/Raft index/term/commit/applied/payload bytes/SHA-256；`cpfs server snapshot create -c ... --cluster-config admin.json` 复用 `cluster.LoadConfig`、`ControlEndpoint`、`DialRPC`，不指定路径、generation 或 payload，不自动重试。`MetaServer.Run` 按精确 method 路由。真实 Authority/weighted Raft 测试覆盖参与域检查点、未知 method/字段、尾随 JSON、无 leader/无 Authority 的 fail closed；CLI 测试覆盖 TOML/CLI 参数、真实 HMAC RPC、non-admin 在 RPC 前拒绝、wire 精确 `{}`、非法返回描述和 typed unavailable 传播。该 API 不安装远端快照、不裁剪 WAL；生产远端 follower 追赶仍需可信 provenance 与活动 Store fresh restore 接线。

- 2026-11-22 在 `3316cef` 后完成 placement 跨路径 snapshot 原语：`57fdf48` 为 `SnapshotExpectation` 增加独立 `SourceStorageIdentity`，同身份仍绑定源流精确 Bytes/SHA-256，跨身份则在私有 staging 完整验证后仅改写 `format/storage-identity`，canonical 重建并复核“仅排除该字段”的逻辑 fingerprint 后才 NOREPLACE 发布；`b623496` 为 participant 增加独立 source 期望，跨身份 Restore 使用同一逻辑 fingerprint，成功后进程内 pin local identity，使源身份 tail Apply 不能改回 durable identity，ahead 仍 fail closed。真实测试覆盖同一镜像安装到两个绝对路径、错误 source/local identity、损坏 payload、重复 Restore，以及 Authority + writerlease + placement 跨路径安装和 tail 重放；无 schema/version 或活动 DB 迁移。detached 干净 HEAD 的 placement test/vet/race 通过。生产 `cmd/server` 仍未传可信 source identity、仍按源 payload SHA 校验最终 local candidate，也未接活动 Store fresh restore；CPFSAUS1 本身不携带可独立认证的 placement source identity。

- 2026-11-22 在 `b927ef3` 后完成 `a8ee1e0` 启动事务复核修复：namespace/placement retained-backup journal 现在持久化 `prepared/rolling_back/rolled_back`，在移动 rejected target 前先发布 rollback intent 和 failed sibling，恢复 backup 后再发布完成态；即使 target 已恢复而 backup/candidate 消失，重启也可安全收尾并重装 fresh candidate，旧版无 phase 的同类残留只清理后重装、绝不当安装成功。无 journal 且现有 target 已通过完整 canonical/cut 校验时直接幂等返回，不创建新 backup；已有 backup 永不删除。writerlease preflight 改为真实临时 Authority + `Manager.RestoreSnapshot`，拒绝仅 `{version,applied}`；authority 与 metadata/index 的双向 ancestor 路径在打开 WAL/目录 rename 前拒绝。真实 cmd/server 测试覆盖 journal 删除失败/目录 sync 失败重启、absent rollback 残留、exact-cut 零备份、旧 journal 迁移、无效 writerlease 两域零改动及路径嵌套；未把 candidate-journal 发布前孤立的 candidate 自动删除。

- 2026-11-22 交接更正：`a8ee1e0` 已把 pending Authority cut 的 namespace/placement fresh 安装、最终打开、participant/writerlease 注册和 Start 前顺序接入生产 `MetaServer.Run`；`1951598` 修复 Start 前后重复 Close defer。`utils/raft` 的 bounded InstallSnapshot 三节点 loopback 测试已完成并待单独提交；它仍只是 core primitive，远端 Authority 恢复受 placement 路径型 `storage-identity`/rebase 和活动 Store fresh restore 阻塞，WAL compaction 未启用。

- 起始提交：`51f9b7ef53760b3cb5331f4181d4174a4cdd8df9`，工作区初始干净；当前笔记所在提交：`git log -1 --oneline -- .agents/note`。
- 阶段 1：已完成面向 multi-writer 的[源码审查](../../docs/multiwriter-audit.md)，已在当前机器重跑基础集群回归。环境和命令见[验证环境](../../docs/multiwriter-environment.md)。
- 严格模式保留 Meta/placement 同一加权 Raft 日志；数据由独立 Data 持久化 RF3。已有上传计划按 handle/session 和 inode 失效，最终提交仍由 authority 门禁和 inode CAS 约束。计划没有持久 writer lease 记录。
- 现有空间、inode、引用和版本不另开元数据库；chunk/CDC/压缩/去重沿用不可变对象。RF3 与 Local/S3 阵列是两个不同保护层。
- 默认严格客户端验证权威读取；显式缓存允许陈旧视图。已获持久成功的分布式写入经过 RF3 和 Meta 提交；本地缓存接受不是相同确认级别。

- 阶段 4：上一提交 `fdbe6b0` 固化审查基线；本步向 Native/Afero 接入原子追加。Meta 只选 EOF，不提前增长长度；全部 immutable RF3 receipts 后一次 inode CAS，metadata callback 复核计划期限。无额外磁盘格式；旧服务不存在此可选能力。
- 真实两 writer、direct/代理双路和 Meta 强杀重开见[追加验证](../../docs/multiwriter-append-validation.md)。

- 上一步 `b18b684` 实现 Native/Afero 原子追加；本步把远端 FUSE 当前 WRITE flags 接入同一路径，F_SETFL 生效。旧版双挂载丢一半记录，修复版全部可读且 Meta 强杀重启后保持，详见[FUSE 对照](../../docs/multiwriter-fuse-append-validation.md)。

- 上一步 `f6c0f23` 接通远端 FUSE append。本步[三进程严格组验证](../../docs/multiwriter-quorum-validation.md)覆盖真实 TCP 分区、无多数、选主、Meta 强杀和空盘恢复、仅 WAL 丢失、Data 强杀补副本。
- 本机另外运行原版 `verify-arrays.py`：single/RAID0/1/5/6/10/50/60/EC 九种真实布局均通过；冗余布局验证失盘读取、修复和仅靠后端快照重建 Meta，原始报告 `/data1/cpfs-multiwriter-Racp62/arrays-basic/result.json`。该 runner 串行使用独占卷，不证明跨进程可变阵列安全。
- 上一步 `fbb6430` 验证三 Meta 严格组。本步缩小已存在范围内的写冲突边界；双 writer 在同一 inode 的不同窗口同时到达 RF3 PUT，与旧版只有一路的负控形成对照。完整数据在 Meta 重开后保持；详见[同文件写入验证](../../docs/multiwriter-window-validation.md)。
- 上一步 `ef951d0` 合并同 inode 独立窗口。本步加入元数据事务 admission 基础：严格 `replica.Engine` 在 Authority prepare 内执行外部检查，非严格引擎拒绝带检查的外部提交。下一步把 Raft 持久 writer lease 接到该边界。
- 提交 `1b86227` 把 `writer-lease` domain 接入同一加权 Authority：direct 写计划在 Data 上传前持久 Acquire，提交在 admission 中验证 token；新激活先 FenceAll 再开放文件服务。旧 writer 的同门禁提交拒绝、旧映射不变、新 token 可提交及完整/单空间恢复均已验证。
- 本步在可选 `volume.writer_renew` 握手下加入 `direct.renew`：计划返回 lease epoch/fence 与到期半程时间；客户端在跨窗口上传及最终提交前刷新，Meta 校验 handle/session/文件、精确 epoch/fence，先持久 Renew，再更新本地期限和窗口读取 STS。旧 epoch、伪造 fence 返回 ESTALE；关闭句柄继续按最新 epoch Release。协议测试覆盖慢计划续租、STS 期限前移、客户端安装新计划和能力降级拒绝；三进程暂停/迟到提交仍未执行。
- 本步加入 admin-only `writerlease.revoke|fence|list` 控制 RPC。精确撤销核对 ID/epoch/可选 fence；选择器覆盖 namespace/inode/writer/session/handle/range，并在单个 Authority prepare 内完成选择与撤销。product Fence 必须携带 list 的 generation。revoke 使用 version 2 事件并完整携带 targets；新 reader 兼容 v1 acquire/renew/release/fence，未知版本/操作 fail closed。真实 HMAC RPC、并发 Renew、WAL 重开及撤销后 external commit 拒绝已覆盖。

- 基线 `df5e138` 后完成真实三进程 paused-writer 回归：独立 writer 在首个 Data PUT 前持 durable lease/STS 并 `SIGSTOP`；admin 精确撤销后恢复，`direct.commit` 明确返回 ESTALE，旧 2 MiB 文件逐字节不变。第二个 writer 跨旧 leader 双向 Raft 分区，新 leader `FenceAll` 后 fence 1→2、旧 lease 消失；新 writer 窗口提交，恢复旧 writer 失败且旧窗口不变，后续 Meta 强杀/重开、authority-only 丢失和 RF3 修复后仍保持。详见[暂停 writer 验证](../../docs/multiwriter-delayed-writer-validation.md)。
- 本步同时修正 `direct.commit` admission 错误分类：经 `leaseError` 映射，撤销后的 RPC 返回 ESTALE 而非 EIO；新增 `TestDirectLeaseAdmissionKeepsStaleErrno`。原始报告留在仓库外 `/data1/cpfs-delayed-writer-yKFEdv/report.json`，产品 SHA256 `472777de9ce40d608513ef61963af817ffbc587e4d3d7daa9b66d6adff3a9066`。
- 在提交 `0520ed3` 后修复 `direct.renew` 的客户端 epoch 假设：writerlease `Epoch` 是 domain 全局事件序号，服务端续租成功时可能因其他 Writer 的 Acquire/Release/Renew/Revoke 而跳跃。客户端现要求同一 lease ID、fence 精确不变、epoch 严格前进且新期限有效，不再要求旧值 `+1`；协议测试先让另一 Writer Acquire/Release 推进两步，再验证续租结果被接受。
- 提交 `c4c0c42` 后收紧 admin exact revoke：认证 RPC 现在拒绝缺少或为零的 fence，只接受 `{id, epoch, fence}` 完整三元组；Manager 仍在 Authority prepare 内再次核对当前 lease 的 ID/epoch、目标 fence 和实时代理 fence。真实三进程 runner 已传入 list 的 fence 重跑，`report.json` 为 `/data1/cpfs-exact-fence-Ujjj8i/report.json`，`success=true`、10 项检查，产品 SHA256 `ab4982ed1458f6b595587ff9a516ac5886a3974ee6a5e32a02b4e4907a7c0988`。
- 本步新增 `cpfs server writerlease list|revoke|fence`。CLI 使用 `-c` 应用 TOML、`--cluster-config` admin JSON，复用 `cluster.LoadConfig`、`ControlEndpoint`、`DialRPC` 和 writerlease wire 类型；exact revoke 强制非零完整三元组，selector 支持 namespace/inode/writer/session/handle/range，file/range 要求非空 namespace ID。`ListRequest` 从私有类型提升为 CLI/handler 共用 schema；测试使用真实 HMAC RPC server、admin/client 身份、exact/selector/fence payload 和 stale 错误回归。
- 本步在提交 `0e09320`（writerlease mismatched fence RPC 回归）之后补上 `writer_renew_objects` 的真实三进程证明：新增独立 `scripts/verify-renewed-writer.go` 和 runner 屏障，在 unique 1 MiB `direct.prepare` 后经认证 `direct.renew_object` 把持久 lease epoch 从 6 推进到 7、fence 保持 1，ObjectID/Ref、三节点/incarnation、UploadID/AttemptID 逐项不变，三张 STS 指纹全部更新；随后只用新票据完成三个 durable Data PUT、publish，并在 commit 前用普通 SDK 确认 inode 仍读旧正文，commit 后读回新正文。原始报告 `/data1/cpfs-renewed-UfI09I/report.json` 为 `success=true`、11 项检查，产品 SHA256 `06cc25461d0deb8a4eb6d0ccce9a3f3d8a2a37d3a48a7a9424a6d8cc34258c3a`；详见[重签验证](../../docs/multiwriter-renew-object-validation.md)。runner 本次只执行 proxy 路由；PUT 失败后的自动重签重试、上传 heartbeat 和已准入慢 PUT 的跨 leader 物理 GC 仍未实现。
- 提交 `4acb211` 固化上一项真实重签回归。本步在 `utils/raft` 加入本机 applied snapshot 基础：`CreateSnapshot` 与 Apply 串行捕获 opaque payload，记录 generation/index/term/commit/applied/config hash/长度/XXH3；临时文件校验、fsync、原子 rename、目录 sync 后才在 bbolt 持久 anchor。恢复先调用 `RestoreSnapshot`，再从保留 WAL 的 `S+1` 重放，snapshot 不投票、不授权读且不参与 ACK。`TestRaftSnapshot*` 覆盖 applied 边界、tail 恰好一次、坏 payload/尾随字节/旧 generation/anchor 缺失/restore 失败/capture 失败不发布，普通与 race 均通过；详见[snapshot 验证](../../docs/raft-snapshot-validation.md)。WAL 仍完整保留，尚无 InstallSnapshot、压缩、成员变更或 Authority opaque payload 接入。
- 本步为 Authority snapshot 准备 writerlease 完整 domain 镜像：新增 `SnapshotState`/`RestoreSnapshotState`，同一读锁捕获 lease、绝对期限、fence、domain epoch 和 applied Authority 序号。Restore 只接受 fresh manager，并拒绝版本、容量、owner/range、lease fence/epoch、冲突及 watermark 关系错误；真实加权 Raft 测试先 Fence/Acquire/Renew/精确 Revoke，关闭重开 inactive 状态机后恢复，撤销和旧 epoch token 仍 stale、活动绝对期限不变、重复恢复拒绝。Authority 全局 payload、namespace/placement native 镜像与生产 `RestoreSnapshot` 仍未接通，WAL 不能裁剪。
- 本步实现 Authority 本机 participant snapshot 协调：`RegisterSnapshotParticipant` 要求每域 capture/restore，`CreateLocalSnapshot` 按 `gate -> Raft snapshot/applyMu -> native` 捕获，版本化 `CPFSAUS1` payload 保存 Raft/Authority 全局 head 与 watermarks、逐域 applied/长度/XXH3；`RestoreLocalSnapshot` 先核对当前保留 journal 的同一前缀，再恢复 participant 并从 tail 重放。writerlease `New` 自动接入完整 `SnapshotState`。真实加权 Raft 测试覆盖 capture 阻塞 Commit、缺 participant 拒绝、writerlease snapshot+tail 只 Apply 一次及撤销 token 不复活。生产 `StartWeightedRaft` 尚未设置 restore callback，namespace/placement fresh native DB 安装仍未完成，WAL 仍不能裁剪。
- 本步实现 Data PUT 鉴权过期的有界自动重签：Data Server/Forwarder 对带 `cluster.RPCError` code 的授权拒绝在读取 body/转发前附加 `X-Cpfs-Authorization-Code`，Client 以 `HTTPStatusError`/`IsAuthenticationFailure` 只接受 403+`unauthenticated`；`writeLeaf` 每个副本最多一次，同一对象共享一次不可重放 `direct.renew_object`，复用 descriptor/upload/attempt/节点范围并安装严格前进 epoch。网络错误、503、无码 403、权限拒绝、二次失败与 ESTALE 不重放，最终 commit admission 不变。真实 httptest direct/proxy 协议回归验证 6 次 PUT 身份一致并覆盖非鉴权负控；尚未在三进程或跨 leader 中注入过期，上传 heartbeat 与跨 leader 物理 GC 仍未完成。
- 本步新增 fresh namespace snapshot 安装原语：`InstallFreshNamespace` 接受完整 canonical bbolt interchange，有界写入同目录私有流，可选精确 Bytes/SHA-256；校验全 namespace catalog、scope、`namespace` replication marker、format、VolumeID、history/ref，拒绝 staged raw cache；在私有 native/bbolt/Pebble stage 复制、Sync、关闭、重开验证后 Linux NOREPLACE 发布并重开。`bolt_precheck.go` 在 mmap 前用纯 Go 有界读取验证 active meta、freelist、HWM、page span、reachable tree、bucket/inline 元素，避免损坏镜像令 `tx.Check` SIGBUS。返回 Published/Durable；发布后错误保留目标。后续修正只输出 active HWM、拒绝尾随整页、在 `EngineStore.Load` 前累计 `MaxManifestSlots`、拒绝空 hash 的非零 ref，并让已有目标优先返回 `os.ErrExist`。测试覆盖三引擎、长度/摘要/domain/marker/volume/format/records/manifest 槽位、截断、尾随页、staged refs、空流、已有目标、取消清理、恶意 page range 和接近 64 MiB 的 page span；该原语尚不注册 Authority participant 或接生产 `StartWeightedRaft`。
- 本步新增 fresh placement index 安装原语：`InstallSnapshot` 要求精确 placement domain applied 与持久 `storage-identity`，可再绑定完整流 Bytes/SHA-256；64 KiB 有界读取处理短写、`(n>0,EOF)`、源/取消/空读，私有 staging 先经过纯 Go bbolt meta/freelist/HWM/tree/inline 预检，再执行 `CheckSnapshot` schema/记录/卷计数，hard-link NOREPLACE 发布并核对 inode。结果返回 Published/Durable，发布后清理/Sync 错误保留现场。测试覆盖精确摘要、已有目标不变、父目录契约、并发安装、损坏页/meta/schema/记录/计数、取消和 active meta page 两种布局；尚未实现 participant、启动接线或跨节点 identity 绑定。
- 本步增加 native 打开前读取本机 checkpoint 的入口：`utils/raft.PendingSnapshot`/`InspectPendingSnapshot` 只执行 Open 级身份、日志、term、payload 与 anchor 校验，不 Start、不 Restore、不 Apply；`Authority.PendingWeightedSnapshot`/`InspectLocalSnapshot` 再验证 `CPFSAUS1` 与本机保留 journal，返回 caller-owned cut/domain 镜像。`StartWeightedRaft` 在未显式提供 callback 时自动设置 `RestoreLocalSnapshot`，零值快照上限提升到 Authority 的 1 GiB。真实 Authority snapshot+tail 测试关闭首节点后先做 pending 检查再重开，普通/race 通过；生产 Meta 尚未按该 cut 先安装 fresh namespace/placement，因此仍依赖完整 WAL。
- 本步在 `fs/replica` 自动注册 namespace `SnapshotParticipant`：Capture 在 native marker 精确等于 Authority cut 时输出完整有界 bbolt interchange；Restore 不安装或覆盖活动 DB，marker 等于 cut 时以 bucket/key/value 长度帧化 SHA-256 对 payload 与当前引擎 canonical 逻辑树做精确比对，marker 超前只接受先验证同一 payload、再经精确 tail Apply 推进的 process-local receipt。真实 weighted Authority 测试覆盖 bbolt/native fresh install 后重开、snapshot+tail、落后/超前 marker、重复 Restore、坏 identity/payload 和不修改当前 DB；生产启动仍需在打开最终 DB 前执行 pending inspect + fresh install。
- 本步新增 `meta.CheckNamespaceSnapshot`：对完整 canonical namespace interchange 做与 fresh install 相同的 catalog/scope/marker/format/VolumeID/history/ref/`MaxManifestSlots` 校验，支持精确 Bytes/SHA-256 绑定，但不创建或发布目标；供 pending Authority 恢复在最终 namespace 路径已存在时先验证候选镜像，普通、race 与 vet 已通过。
- 提交 `7e56466` 为 placement 注册 Authority `SnapshotParticipant`：Capture 在 applyMu 前后核对 cut/identity，输出 canonical Store.Snapshot；Restore 只验证启动侧安装并已打开的 exact-cut Store，不写活动 DB。提交 `012bbb4` 按审查收紧该路径：删除无法由包内证明独立性的 AdvancedReplay；ahead 一律 fail closed；Capture/Restore 都通过 0600 私有临时文件执行完整 canonical/limit/applied/identity 校验；畸形非空 authority marker 不再当作 0。真实 bbolt 与单节点加权 Raft 测试、普通/race/vet 已通过。CPFSAUS1 被视为本机持久可信状态，不是 Byzantine 认证。
- 提交 `a4ddaa6` 增加 cmd/server namespace owner 安装事务：先完整验证 Authority cut，再安装同父目录 fresh candidate，要求 Published/Durable 并以独立逻辑指纹复核；旧 final target 以唯一 sibling backup 保留，两次 NOREPLACE rename 之间写持久 journal，重试不重装 candidate、不删除 backup。覆盖 bbolt/native、absent/same/behind/ahead、损坏输入、symlink/类型不符、candidate failure 和两个 rename 中断边界；尚未接生产 `MetaServer.Run`。
- 本步完成 `utils/raft` 的有界 InstallSnapshot/落后 follower 追赶原语：leader 只流式发送已持久 applied snapshot，按 `MaxSnapshotChunkBytes` 分块；follower 校验已认证 sender/cluster/config/node、term、index/term、generation、durable commit、总长度及整 payload/chunk XXH3，写入私有 staging，全量 sync/校验后才原子发布 snapshot+anchor/hard commit，再调用 `RestoreSnapshot` 并重放 committed `S+1` tail。相同 chunk/完整安装幂等，丢 ACK 不重启传输；失败取消不发布半成品，active snapshot/WAL 不回退。安装响应只用于 `next` 恢复，不更新 leader `match`/`peerVoting`/commit，也不投票。三节点真实 HTTP/TCP 测试覆盖空盘、旧 prefix、更新 generation 后重启、损坏/超限/取消/丢失 ACK/重复安装、跨 staging 冲突、snapshot 非投票/非 Append ACK，以及安装后新提案提交应用；普通/race 目标及 Authority 包已通过。WAL compaction、生产 Authority 启动接线和日志压缩仍未启用。
- 在 `b927ef3` 上完成独立崩溃/安全复核修复（紧随其后单独提交）：逐项验证低于本地 commit、同 index 错 term、旧 generation 均不回退；相同 active snapshot shortcut 在本地 commit 更高时保留 commit/applied/term/generation 且不能充当 Append ACK；simulate envelope rename 后 bbolt 前崩溃可由 Open 补写 anchor/hard，bbolt 后/restore 失败时 Close/Open 必须从同一 checkpoint 恢复，不能回退旧 WAL。完成路径移除验证后的 `os.ReadFile`，按声明长度精确有界读取并拒绝 trailing data；`RestoreSnapshot` 仍需完整 payload，硬上限 `MaxSnapshotBytes` 1 GiB，峰值另加一个 chunk/JSON 工作区。chunk 改为显式 `WriteAt` offset，短写接续、错误整次丢弃；网络测试在 staging 被丢弃后证明 leader 从 offset 0 重启收敛。Open 会清理未激活 staging 与 envelope temp。没有扩展 WAL compaction、生产 Authority install 或 placement identity。
2026-11-25 rollout controller 已接入 `cpfs server migration-rollout step|rollback`：CLI/TOML
`[cluster.migration_rollout]` 提供 state、Authority/native 两套目录、quarantine、目标 engine/version、
五个 direct JSON argv 和 timeout；每次成功调用输出持久 migration ID、phase、done、更新时间和 proof digest。
CLI 只组装 operator coordinator，不拥有服务生命周期，`~` 路径会展开，shell/no-op argv 被拒绝；新增
`MigrationRollout.Status` 在同一 process-shared lock 下读取状态。解析、shell 拒绝、status 输出与原有
rollout 阶段/rollback proof 回归均通过。见 `docs/migration-rollout-cli-20261125.md`。
2026-11-25 weighted Authority 写热点修复：`weightedTransact` 删除进入 serialized gate 后仅用于
`Active` 的第一次 `Status()`，保留后续完整 role/ready/active/pending 状态和 post-proposal gate；
不改变 quorum proposal、Apply、native Sync 或确认边界。HashiCorp post-proposal journal/hash 完整性
读取未删。authority 普通/race、整仓 test/vet/build 将绑定本步提交；当前没有 benchmark 数字，须 fresh
disk4 同参数 A/B 后才能评价收益。见 `docs/authority-weighted-status-hotpath-20261125.md`。
2026-11-25 HashiCorp migration bootstrap 已修复：离线 executor 复制非空 stable `authority.db` 后，目标首次 `StartHashiCorpRaft` 在完整 manifest/stamp、目标 marker 和无 hashicorp 状态目录时创建新的静态组；native watermark 先对齐，post-cut 写入从 source applied+1 继续。删除 store/半成品重开仍拒绝。测试仅限同机目标启动，不是跨物理机/掉电证据。
2026-11-25 Auth `Server.Quiesce` 已绑定 `AdminMigrationHandlerWithQuiesce`：fence 前持有本地 catalog mutation barrier，返回版本化 generation/sequence proof，再由 Authority 完成 quorum/native watermark fence；proof 仅覆盖当前 Auth 进程，clear/status 仍可达，不能外推完整 Meta/Auth、跨物理机或掉电 rollout。
2026-11-25 weighted proposal 成功路径已提交本机快路径：`ProposeInTerm` 返回后直接核对 engine leader/ready/error、原 term 与 `activeTerm`，移除重复 `Authority.Status()` 的 domain-watermark map clone。普通/race 与全仓门禁待本步完成；不改变 quorum/native Apply/RF3/Sync，也没有端到端性能资格。
2026-11-25 clean detached `5cccb9d` 的 old/current 2×(1k,10k) 尝试因 current c=1 1k 已约 123.6s、10k 估算约20分钟/轮而在 10k 前中止；报告 `/srv/compactfs-xfs/disk4/cpfs-oldcmp-short-5cccb9d-20261125/compare-2x-1k-10k.json` SHA `2d0862559bc335b88e299227b221174d15433f0cafad43925329a4dbea2abe33`，`status=fail success=false KeyboardInterrupt`，不是资格。热点是 `File.Sync(true)`+RF3+Meta/Authority confirmation，不能删持久边界。
2026-11-25 weighted/HashiCorp 写准入已改用 `transactStatus` 标量快照并由 engine decorate live proof，避免每个 proposal 前复制 `DomainApplied`；authority 普通/race 通过，完整状态路径未改，暂无端到端吞吐资格。
2026-11-25 weighted/HashiCorp view barrier 的前置 Active 检查已复用 `transactStatus`+engine decorate，最终 callback 仍保留完整 DomainApplied；read barrier/fence/apply 序列化未改，无端到端吞吐资格。
2026-11-25 新增 `HashiCorpTargetManifest` 版本化 target-member schema/API：migration ID 绑定 cluster/group/generation/epoch，逐节点记录地址、PeerNodeID、incarnation、epoch、TLS leaf fingerprint，canonical digest 与严格文件发布/读取已覆盖普通测试。它不含 WAL/bootstrap/history，多成员非空启动仍 fail closed，不能写成三节点迁移资格。
2026-11-25 HashiCorp fresh-bootstrap 现在若存在 `hashicorp-target.json` 会校验其与同一 Authority migration manifest 的绑定；缺失不放宽多成员门禁，非法/错绑 present file fail closed，仍无 WAL materialization。
2026-11-25 current `7830a00` 复跑 Authority-only netns 1.457s PASS、Meta/Data product netns 10.049s PASS；仅重绑同机 Linux namespace 证据，target-member materialization、跨机/掉电/生产迁移资格仍未覆盖。
2026-11-25 新增 HashiCorp target-state read-only inventory：逐节点绑定 static configuration digest，检查 completed bootstrap marker、非空 raft.db、snapshots 与有界 SHA-256；Validate 可发现 inventory 后篡改。它不导入/修复/启动 WAL，2+ 成员 fresh bootstrap 仍拒绝。
2026-11-25 HashiCorp target state materialization 已补 operator-owned `MaterializeHashiCorpTargetState`：
仅复制已通过逐节点 inventory 的 identity/bootstrap/raft.db/snapshots，逐节点 staging、fsync、源摘要复核和 rename；
`QuarantineHashiCorpTargetState` 可在部分发布后逐节点隔离。它不生成/转换 WAL、不启动 Raft、无跨目录原子性，
仍不能替代真实三节点生产迁移或跨物理机/掉电证据。
2026-11-26 HashiCorp target manifest/inventory and per-member state evidence now
use stable bounded file descriptors (`O_NOFOLLOW` on Linux) with post-read size
checks; snapshot-tree hashing preserves the existing relative-path plus raw
bytes digest and totals actual copied bytes. Non-Linux retains the portable
fallback. This closes local final-path replacement races only; it does not prove
operator drain/fencing, cross-host transfer, power loss, or production cutover.
See `docs/authority-hashicorp-state-fd-binding-20261126.md`.
2026-11-26 `utils/hashicorpraft.LoadIdentity` 也已改为稳定 FD 读取：Linux
`O_NOFOLLOW|O_NONBLOCK`、有界读取和尺寸复核，非 Linux 使用 portable fallback；Linux
inode replacement 回归通过。identity JSON/WAL 语义不变，仍不构成跨机、掉电或生产 rollout 证据。
2026-11-26 rollout pre-transfer rollback 修复：HashiCorp destination inventory 和全部 member 目录都不存在时，rollback 安全 no-op 并继续 Authority/native quarantine；任一 member 已存在但 inventory 缺失仍沿正常路径 fail closed。新增普通回归；不处理 target 启动后 Raft election metadata 导致的 post-run inventory 刷新，不扩大为跨目录/跨机/掉电证据。详见 [empty target rollback](../../../docs/migration-rollout-empty-target-rollback-20261126.md)。
2026-11-26 current `8bddbdf` 已重建纯 Go `bin/compactfs` 并复跑 Auth/Meta HashiCorp netns/veth：Auth 普通/race 5.937s/7.625s，Meta 普通/race 13.080s/10.970s；多数派/少数派/替代选主/旧状态追赶通过，owned disk4 namespace/bridge/process 清理完成。Meta race harness 的 product binary 仍非 race 构建；跨物理机、掉电、native/WAL 和生产 rollout 仍未闭合。详见 `docs/meta-auth-hashicorp-netns-8bddbdf.md`。
2026-11-26 当前工作树正在收紧 rollout evidence 语义：`cmd/cluster` 将 Meta/Auth authenticated response 包在 `MigrationFenceEvidence` v1（kind/phase/三类 ID/destination/嵌套 quiesce proof），native drain 使用 `MigrationDrainEvidence` v1（kind/phase/三类 ID/destination/drained/payload）；confirm/rollback 先 canonical 解码和语义绑定，再复核 SHA-256。`cmd/server migration-fence` 在完整 fencing 环境下保持裸 stdout、仅 evidence 文件写 wrapper；无该环境继续裸文件兼容。当前变更尚未提交，待完成 cmd/cluster 与 cmd/server 普通/race、全仓 test/vet/build 和文档 commit。此修复只关闭任意字节、旧 ID、Meta/Auth 互换 replay，不证明 native/WAL、跨节点 drain、跨物理机、掉电或生产默认切换。
2026-11-27 `persistStateLocked` 尾项快路径已实现：proposal/leader noop/init/pending/follower 连续 suffix 在同步 Update 后直接发布 `last/lastTerm`；hard-state、非连续、snapshot base 与 truncate 无替换在同一 Update 内校验尾项，损坏回滚并 fail-closed。Raft normal/race 已过；未宣称端到端提速，见 `docs/raft-persist-tail-fastpath-20261127.md`。

2026-11-27 `ca6a5ea` 后重新跑 smoke/pprof：三 Meta/三 RF3 Data/Auth/Gateway 正常，12/12 个 20 秒 profile 完整、benchmark exit 0；证据在 disk4 且只属同宿主诊断，未授予正式吞吐或跨机/掉电资格。

2026-11-27 `1b296bf` 后 smoke/pprof 仍 12/12 完整，Auth/Meta HashiCorp netns normal/race 为 4.913/19.541/7.214/18.338s；同宿主证据已绑定当前 HEAD，默认 engine、migration、跨机/掉电边界不变。见 `docs/meta-auth-hashicorp-netns-current-1b296bf.md`。
2026-11-27 weighted Raft Handle append response 已修复重复 CommitTerm WAL lookup：commit 不变复用入口 lookup 结果，commit 推进仍完整重读；新增前缀/不变 commit 回归，未宣称端到端提速。见 `docs/raft-response-committerm-reuse-20261127.md`。
2026-11-27 append previous-term lookup 在 `PrevLogIndex == Commit` 时复用入口成功结果；错误仍二次读取并触发 fail-closed。新增损坏 committed entry 回归，未宣称端到端提速。见 `docs/raft-append-prev-term-reuse-20261127.md`。
2026-11-27 HashiCorp `ValidateOptions` 已接入 Authority marker 前预检：ResolveTCPAddr、static member/TLS、identity、snapshot limit、upstream raft config；bad bind 与 500µs CommitTimeout 不再先写 marker。normal/race authority 与 adapter 通过，默认 engine/迁移/跨机边界不变。见 `docs/hashicorp-option-validation-20261127.md`。
2026-11-27 replication batch durable range 已从逐 entry bbolt View 改为单 View 读取/校验，保留 entry cache、checksum、MaxBatchBytes/Entries、pending group 与首项超大语义；Raft normal/race 通过，未宣称端到端吞吐收益。见 `docs/raft-replication-range-read-20261127.md`。
2026-11-27 `TestMetaWeightedNetworkIsolationNetNS` 真实通过 27.72s：三 Meta/三 Data product weighted-raft，single follower veth 隔离仍多数派写入，双 follower 隔离拒写，旧 leader SIGKILL 后 replacement 写入，旧节点重启追赶。仅同宿主 netns/veth，不是跨机/掉电证据。见 `cmd/server/meta_weighted_network_netns_linux_test.go`。
2026-11-27 当前 `16ca70f` 重建纯 Go binary 后，HashiCorp Meta/Auth product netns normal 分别 15.66s/6.60s PASS；证据见 `docs/meta-auth-hashicorp-netns-current-16ca70f.md`。仍非 race product、跨物理机、掉电或默认 engine 切换资格。
2026-11-27 weighted netns race product 也通过：CGO=1 race binary `a720923fa7c9e8734b65868cb83155a4628a43b25c461651839c8b2af8fc3c3c`，`TestMetaWeightedNetworkIsolationNetNS` 37.51s PASS；证据仍只限同宿主。
2026-11-27 current `a4f7c8c` HashiCorp target-state rehearsal normal/race PASS 0.917/2.068s：三成员 mTLS materialize、启动、leader SIGKILL、替代选主、post-run inventory、rollback quarantine。只绑定同宿主 copy/restart lifecycle，不生成 weighted→HashiCorp WAL。见 `docs/authority-hashicorp-target-rehearsal-current-a4f7c8c.md`。
2026-11-27 HashiCorp 启动 snapshot Restore 失败现在记录为 Authority process-local startup poison；失败的单次 Node 关闭后同一 Authority 的 Start 立即返回 ErrNotReady，不再重放可能部分恢复的 native 状态。失败路径关闭未启动 activationLoop 的 done，避免并发 Close 永久等待。真实单成员 TLS snapshot+tail 回归 normal 通过；仅本机生命周期证据，不是跨机/掉电/WAL 转换/生产切换资格。见 `docs/hashicorp-startup-poison-20261127.md`。

2026-11-27 current `e41a6bb` target-state rehearsal normal/race PASS 0.982/2.125s：三成员 mTLS materialize、启动、leader SIGKILL、替代选主、post-run inventory、rollback quarantine；仍是同宿主 copy/restart 证据，不生成 weighted→HashiCorp WAL。见 `docs/authority-hashicorp-target-rehearsal-current-e41a6bb.md`。

2026-11-27 MigrationRollout 配置现在拒绝 durable state 与 Meta/Auth/native evidence 的绝对/规范路径别名，避免阶段状态写覆盖 proof 输入；新增 alias 负控通过。仅是本机配置保护，不是跨目录原子、operator fence、跨机/掉电或 WAL 转换证据。见 `docs/migration-rollout-state-evidence-alias-20261127.md`。

2026-11-27 `InspectHashiCorpTargetState` 现在复用 member path normalization，拒绝父级 symlink 逃逸、路径重叠和非 regular directory；新增真实 symlink ancestor 负控通过。仅强化本机 inventory 输入绑定，不覆盖跨机/掉电/WAL 转换/生产切换。见 `docs/hashicorp-state-inventory-symlink-ancestor-20261127.md`。

2026-11-27 current `9161252` target-state rehearsal normal/race PASS 1.222/2.286s：三成员 mTLS materialize、启动、leader SIGKILL、替代选主、post-run inventory、rollback quarantine；仍是同宿主 copy/restart 证据。见 `docs/authority-hashicorp-target-rehearsal-current-9161252.md`。
2026-11-27 当前进行中的性能修复：`CreateFile` 只在显式 `DurableReplicatedCommitter=true` 时复用成功 metadata Update 已同步的初始 Handle 代际，避免首个 external snapshot/close 重复 barrier；新增后续 Write 失效和普通引擎保守路径回归，待本步完整门禁与真实 A/B。不是关闭 Sync/quorum/RF3，也不是端到端资格。
2026-11-28 `utils/raft.applyCommitted` 已实现有界 raw WAL range prefetch：按现有 `MaxBatchEntries`/`MaxBatchBytes` 在一次 bbolt View 中复制连续 raw，再逐条 decode/index/语义/checksum/Apply；旧顺序、applyMu、snapshot frontier、quorum/Sync/WAL 和 fail-closed 边界保持。新增 follower 隔离追赶顺序回归通过；当前只证明局部实现与语义，未取得端到端吞吐资格。见 `../../docs/raft-apply-range-prefetch-20261128.md`。
2026-11-28 `ExecuteAuthorityMigration` 已修复已存在 destination 的本机检查竞态：source lock 后先取得 destination engine flock，再验证 marker/manifest/stamp/status；Linux 回归确认锁持有期间幂等 Execute 阻塞后成功。该锁不覆盖目标 writer 全生命周期，offline drain/fence、跨机和掉电仍 OPEN。见 `../../docs/authority-migration-destination-lock-20261128.md`。
2026-11-28 当前 `b9e5a74` weighted/HashiCorp veth/netns 门禁重新绑定：weighted normal/race 22.874/36.336s，HashiCorp Authority normal/race 1.306/2.300s，四次 PASS，disk4 自有资源清理为空。仅同宿主 Linux，见 `../../docs/meta-auth-hashicorp-netns-current-b9e5a74.md`。
2026-11-28 `b9e5a74` target-state rehearsal normal/race 已在 disk4 通过（1.181/2.239s）：三成员 mTLS materialize、restart/failover、inventory 与 rollback quarantine 完成。范围仍仅同宿主 lifecycle，不闭合 WAL/native conversion、operator drain/fence、跨机、掉电或默认 engine switch。见 `../../docs/authority-hashicorp-target-rehearsal-current-b9e5a74.md`。
2026-11-28 HashiCorp target inventory load/publish/transfer now use the existing ancestor-symlink guard; Linux regression rejects a redirected parent before read or no-replace write and leaves outside tree unchanged. Runtime member fencing and cross-host/power-loss migration remain external. See `../../docs/hashicorp-inventory-parent-path-guard-20261128.md`.
2026-11-28 rollout path guard 修复待本步提交：MigrationRollout 对 durable state、Meta/Auth/native evidence 与 HashiCorp rollback inventory 逐级拒绝 final/ancestor symlink，构造及 Status/Step/Rollback、state/evidence 读写前复核；Linux 负控确认 redirect 目录不产生文件。该修复只处理本机 parent redirect，不提供 stable openat、operator drain/fence、跨机、掉电或生产 engine 切换证据。见 docs/migration-rollout-path-guards-20261128.md。
2026-11-28 entry-hash benchmark 64 MiB case fixed in test fixture by explicit `MaxEntryBytes=64<<20`; prior default 8 MiB caused `ErrSequence`, so the old failure was not performance evidence. One-shot checked/validated 64 MiB now passes (740.198ms vs 554.430ms, 90.66 vs 121.04 MB/s) as local bbolt measurement only; no production default or qualification claim.
2026-11-28 server state-directory map ancestor symlink gap 修复待本步门禁：`loadHashiCorpTargetStateDirectories` 在 stable-FD 前逐级 guard，canonical map under redirected parent 的 Linux 负控通过；仅本机 CLI 输入 hardening，不扩大 engine/transfer/fence/跨机/掉电证据。见 `docs/server-migration-target-state-path-guards-20261128.md`。
2026-11-28 `b461404` weighted/HashiCorp veth/netns 门禁重新通过：weighted normal/race 21.663/30.408s、HashiCorp Authority normal/race 1.462/2.355s；disk4 二进制 SHA 已记录，`ip netns list`/owned process 为空。仅同宿主 Linux，不覆盖跨机、掉电、默认 engine 或 native/WAL rollout。见 `docs/meta-auth-hashicorp-netns-current-b461404.md`。
2026-11-28 `ParseProcessCommand` shell/no-op symlink alias gap 修复待本步门禁：现有 executable 先 `EvalSymlinks` 再套 denylist，`link→/bin/sh` Linux 回归通过；缺失程序仍允许配置。仅本机 argv hardening，不提供 exec-FD pin、drain/fence、跨机或掉电证据。见 `docs/process-command-shell-identity-20261128.md`。
2026-11-28 rollout source-transfer intent gap 修复待本步门禁：durable `HashiCorpSourceDigest` 与恢复 cfg 的 source inventory/directories 现在必须对称存在，省略 source 时 `Step` 在启动前返回 `ErrMigrationRolloutState`；定向 normal/race 通过。见 `docs/migration-rollout-source-transfer-intent-20261128.md`。
2026-11-28 `48a04af` HashiCorp target-state rehearsal normal/race 通过（0.995/2.338s），disk4 隔离，三成员 mTLS materialize/restart/leader failover/inventory/rollback quarantine 完成；仍仅同宿主 lifecycle，不是 operator drain/fence、native/WAL、跨机、掉电或默认 engine 证据。见 `docs/authority-hashicorp-target-rehearsal-current-48a04af.md`。
2026-11-28 HashiCorp target manifest/runtime preflight 已实现并通过 authority 普通/race：启动前只读比较 cluster/group/generation/epoch、完整 NodeID→address 集合、本地 Advertise/PeerNodeID/incarnation/epoch 与可用 TLS pin；不一致 `ErrMigrationMismatch`。shared PeerNodeID、WAL/native conversion、卷格式与确认边界未改。见 `docs/hashicorp-target-runtime-preflight-20261128.md`。
2026-11-28 HashiCorp `hashicorpView` 已把最终 Node.Status 放进既有 `raftApplyMu`，直接投影完整 Authority snapshot，删除一次状态锁读和无用标量快照；callback 前 term/leader、dispatch backlog、VerifyLeader/ReadBarrier、native/Sync/quorum 未变。authority 普通/race 通过；仅局部优化，无端到端性能结论。见 `docs/hashicorp-view-status-lock-20261128.md`。
2026-11-28 HashiCorp Authority 真实 veth/netns 测试补强：关闭旧 leader veth 后明确等待 `Active=false`，并通过本地控制 API 验证事务返回 NotLeader/NotReady/Indeterminate，再做替代选主与追赶；authority 普通/race 编译回归通过。范围仍同宿主 Linux，不是跨机/掉电证据。见 `docs/hashicorp-authority-netns-old-leader-assertion-20261128.md`。
2026-11-28 `c7abb36` Authority-only HashiCorp veth/netns gate 重跑：pure Go/race 1.546/2.610s PASS，包含旧 leader Active=false/拒写，结束无 cfhns/helper 残留；仅同宿主 disk4 证据。见 `docs/hashicorp-authority-netns-current-c7abb36.md`。
2026-11-28 Authority netns 双 follower 丢多数派负控已修正为先等待 leader `Active=false` 再检查 NotLeader/NotReady/Indeterminate，真实 normal/race 1.526/2.534s PASS；避免瞬时 transport error 假通过，生产代码未改。
2026-11-28 `5552c18` Authority-only HashiCorp veth/netns evidence 重绑：pure Go/race 1.457/2.599s PASS，no-majority 与旧 leader 均先确认 Active=false 再拒写，netns/helper 清理为空；仅同宿主 disk4。见 `docs/hashicorp-authority-netns-current-5552c18.md`。
2026-11-28 HashiCorp `RaftStatus` poison 读取已合并为一次一致快照，避免 Ready/Error 诊断投影重复锁；不进入 Check/View/Transact 或 quorum/Apply/Sync。待本步 authority/root 门禁后提交，见 `docs/hashicorp-raft-status-poison-snapshot-20261128.md`。
2026-11-28 当前 `05914a4` HashiCorp Meta product netns/veth normal/race 15.878/27.421s PASS，三 Meta/三 RF3、少数派、旧 leader、paused writer/native admission/restart catch-up 均过，disk4 清理为空；仅同宿主 Linux。见 `docs/meta-hashicorp-netns-current-05914a4.md`。
2026-11-28 当前 `43d8d3b` weighted Meta product netns/veth normal/race 23.269/30.509s PASS，三 Meta/三 RF3 覆盖多数派、丢多数派拒写、旧 leader SIGKILL/替代/追赶，disk4 清理为空；仅同宿主 Linux。见 `docs/meta-weighted-netns-current-43d8d3b.md`。
2026-11-28 eventual snapshot lost-commit regression now signals durable install before waiting for the intentionally lost ACK and joins the sender under a five-second outer deadline; receipt/sequence/cursor assertions remain strict. Focused normal/race and full-suite validation are required before commit. See `docs/eventual-snapshot-commit-test-stability-20261128.md`.
2026-11-28 weighted PostCommit proof status snapshot reuse is implemented: mint/consume now use one complete journal snapshot plus one `raft.Status`, preserving exact cut/domain/term checks and fallback ViewBarrier. Focused Authority normal/race and full root gates are required before commit; no end-to-end performance claim.
2026-11-28 HashiCorp PeerNodeID assembly blocker is partially closed: `AuthorityConfigChecked` now selects the exact local member identity from a validated version-1 target manifest and retains legacy shared fallback only without a manifest; runtime preflight repeats the binding. WAL/native conversion and rollback remain open. See `docs/hashicorp-peer-node-id-assembly-20261128.md`.
2026-11-28 Authority FSM apply status snapshot now borrows `DomainApplied` only across the serialized read interval; publish paths still clone before mutation. Multi-domain local benchmark shows zero-allocation shallow snapshots versus 2–4 allocations for deep copies, but this is not an end-to-end throughput qualification. See `docs/authority-apply-status-copy-20261128.md`.
2026-11-28 HashiCorp adapter now has a staging-only `PrepareFreshStaticSnapshot`: upstream BootstrapCluster writes the target's term/config index 1, validating snapshot storage wraps the opaque application image, and real Node.Start restores before completing the marker. One- and three-member loopback regressions cover restore/election/propose. No source term/index, weighted WAL copy, Authority image digest binding, multi-member quorum proof or production cutover is claimed. See `docs/hashicorp-fresh-snapshot-import-20261128.md`.
2026-11-28 HEAD `800a2e1` weighted and explicit HashiCorp Auth real veth/netns gates pass normal/race (2.686s/8.229s, 4.691s/6.802s) with owned cleanup. This rebinds same-host majority/no-majority/replacement/catch-up evidence only; cross-host, power-loss, operator fence and WAL/native production migration remain open. See `docs/auth-current-netns-800a2e1.md`.

2026-11-28 `ValidateAuthoritySnapshotImageAtMigrationCut` now binds neutral
`CPFSAIM1` image identity, stable watermarks and head hash to the published v1
migration source cut with fail-closed `ErrMigrationMismatch`. It is read-only
future-executor preflight; it does not persist image SHA, convert weighted WAL,
fence writers, publish destinations, or close multi-member production
migration. See `docs/authority-migration-image-cut-validation-20261128.md`.

2026-11-28 detached formal old/current comparison bound to `6a04b6c` completed 3 rounds × 1k/10k with report and independent verifier PASS. Raw report SHA `c8f928c78d8d8f632ac773bec7efd975a671bc21df4d836bee761de32e6bfdd5`, verification SHA `9997a7998a02aef0ca6bbe07056ebf1e2a2ea0505322d1b9c9db599faf265177`; 10k median current write/append 111.280/95.106 ops/s vs legacy 2,287.875/1,852.775. This is same-host c=1 durable-boundary evidence exact to the detached commit, not later-HEAD, cross-host, power-loss, RAID/EC or multi-writer qualification. See `docs/old-singlewriter-qualification-6a04b6c.md`.

2026-11-28 direct immutable begin/append now carries a single-use core snapshot proof bound to handle generation and exact ExternalVersion; matching direct commit/window consumes it, while mismatch/failed/generic paths retain a fresh pre-drain. RF3 receipts, lease admission, CAS, post-publish SyncMetadata, native Sync and confirmation boundaries are unchanged. Focused core/files normal/race pass; no E2E throughput claim until fresh A/B. See `docs/core-direct-snapshot-proof-20261128.md`.

2026-11-28 same-host disk4 pure-Go direction check for `8e3c65b` vs `6a04b6c` completed with zero failures: append 83.069→85.215 ops/s, write 98.617→101.595 at 1k/c1. Single-pair noise prevents a formal performance claim; raw report SHAs and exclusions are in `docs/core-direct-snapshot-proof-ab-20261128.md`.
2026-11-29 新增 source membership evidence 最小切片：`utils/raft.InspectDurableConfig` 只读校验 weighted hard state canonical/checksum/identity，导出 `ConfigHashForMembers`/`ValidateConfigHash`；Authority 独立 canonical `WeightedSourceMembershipEvidence` sidecar 绑定 migration/source digest/fence id、成员排序/权重规则与 durable ConfigHash，Load/Publish no-replace/AtSource validator 通过定向 positive/tamper/noncanonical/missing-bucket 单测。未改 MigrationFence v1/manifest，不声称 quorum/liveness、WAL conversion、operator fence、跨机或掉电。
2026-11-29 Linux `TestPrepareHashiCorpAuthoritySeedStartsThreeMembers` 使用 synthetic source fence 真实接通 CPFSAIM1 fresh seed 到三 mTLS 子进程：三成员 restore/readback、post-seed append、leader SIGKILL/higher-term failover append normal/race PASS。仅同宿主 loopback 证据，不宣称跨机、掉电、operator fence 或 production engine switch；见 `docs/authority-hashicorp-seed-process-start-20261129.md`。
2026-11-29 `Authority.CaptureWeightedSourceMembershipEvidence` 已接入 weighted fresh ViewBarrier/runtime members+ConfigHash capture，并以真实 single-voter Authority regression 验证 cut/hash binding；它与 InstallMigrationFence 仍是 caller quiesce 下的两步，未宣称原子 fence/全体在线/跨机/掉电。
2026-11-29 `PrepareHashiCorpAuthoritySeed` 已把 weighted membership sidecar 设为 target staging 前的必需 gate，复读 source fence 与 durable ConfigHash；缺失/漂移不写目标，sidecar 仍不等价于 live operator fencing 或 WAL conversion。
2026-11-29 HEAD `0bc996bf` Authority netns/veth 多数派门禁重新实测：MajorityIsolation normal/race 1.49/2.38s，ReadAdmissionBeforeLeaseExpiry 15.61/13.71s；每项独立运行、disk4 TMPDIR、资源清理为空。仅同宿主网络证据。
2026-11-29 MigrationRollout weighted source positive/negative regression now
uses a real weighted Authority planner/reopen/capture/durable-fence bundle.
Missing or tampered membership sidecar fails on first Step with no rollout
state and no Stop/Fence helper; valid sidecar reaches prepared. Normal/race
passed on disk4; evidence remains same-host local operator-gate only.
2026-11-30 CLOSED seed evidence gap: optional `ConversionReceiptPath` now binds fresh HashiCorp per-member seed to migration/target, source fence and membership, CPFSAIM1 artifact and image cut before any target write; drift leaves destinations untouched. Seed remains initializing and does not bypass completed startup gate. See [record](../../docs/authority-hashicorp-seed-conversion-receipt-20261130.md).
2026-11-30 CLOSED seed CLI wiring gap: `server migration-authority-seed prepare --conversion-receipt` now passes the canonical receipt into the pre-write seed validator; no default behavior changes when omitted. See [record](../../docs/authority-hashicorp-seed-conversion-receipt-20261130.md).
2026-11-30 CLOSED evidence promotion primitive: `PublishHashiCorpConversionEvidence` preflights bound receipt/target and completed all-member inventory, rejects initializing seed inventory, then publishes fixed Authority records with no-replace semantics. Rollout wiring remains next; no Node.Start/WAL/cross-host/power claim. See [record](../../docs/hashicorp-conversion-evidence-promotion-20261130.md).
2026-11-30 CLOSED rollout receipt wiring: optional HashiCorp receipt now binds canonical digest in durable MigrationRollout state and starting invokes receipt→completed inventory→target promotion; omitted/changed receipt fails on resume. No first-start restore, WAL/native, cross-host or power claim. See [record](../../docs/migration-rollout-hashicorp-conversion-evidence-20261130.md).
2026-11-30 CLOSED first-start promotion boundary: `server migration-authority-evidence promote` inspects actual completed member state before publishing fixed receipt/inventory/target evidence. It does not start Raft or accept initializing seed inventory. See [record](../../docs/migration-rollout-hashicorp-conversion-evidence-20261130.md).
2026-11-30 FIXED promote retry: existing completed inventory is reloaded and byte-checked at its original timestamp before evidence promotion; only a missing inventory is freshly published.
2026-11-30 CLOSED first-start receipt process boundary: real weighted seed now validates receipt before writes, starts three mTLS members, promotes evidence per runtime after completed inventory, and cold-reopens through the explicit receipt gate; normal/race pass. Cross-host/power/native-manifest/operator rollback remain OPEN. See [record](../../docs/authority-hashicorp-receipt-process-20261130.md).
2026-11-30 CLOSED per-runtime promotion wiring: MigrationRollout now accepts an explicit NodeID→Authority runtime-root map, validates the exact target member set, and publishes bound receipt/completed inventory/target in stable member order; single-member legacy fallback remains. Cross-directory rollback/operator fence and cross-host/power remain OPEN. See [record](../../docs/migration-rollout-hashicorp-runtime-map-20261130.md).
2026-11-30 FIXED runtime-map stop window: all mapped Authority manifests are now compared before initial rollout state and prepared→stopping; missing/drifted roots fail before Stop/Fence. No cross-directory atomicity or physical-failure claim.
2026-11-30 CLOSED multi-runtime rollback wiring: receipt rollouts now require an explicit per-member Authority quarantine map, bind destination/quarantine digests in durable state, and retry each runtime rename/readback fail-closed. Cross-directory atomicity, operator drain/fence, cross-host and power remain OPEN. See [record](../../docs/migration-rollout-hashicorp-runtime-map-20261130.md).
2026-11-30 CLOSED receipt native identity gate: MigrationRollout now compares receipt NativeManifestDigest and every native domain field with the configured canonical native manifest on initial bind and resume. This is local file evidence only; native transaction/operator fence/cross-host/power remain OPEN. See [record](../../docs/migration-rollout-hashicorp-native-binding-20261130.md).
2026-11-30 VERIFIED target rehearsal: disk4 opt-in HashiCorp materialize→restart/readback→leader SIGKILL failover→post-run inventory→rollback quarantine passed normal 0.921s and race 2.439s. Same-host target-state evidence only; weighted WAL/native/operator fence/cross-host/power remain OPEN. See [record](../../docs/authority-target-rehearsal-20261130.md).
2026-11-30 CLOSED local TransactBatch lock scope: full planned domain validation now uses one immutable registry RLock before lock-free encoding; normal/race batch tests pass. This is a micro-optimization only; no throughput or formal old/current qualification claim. See [record](../../docs/authority-transact-batch-lock-scope-20261130.md).
2026-11-30 CLOSED local FastCDC page-size preflight: each publication is marshaled once and candidate request size is accumulated exactly; flush still canonical-marshals the complete wire request. Files normal/race/full gates pass. This is not formal throughput evidence or a fix for the historical ~20× gap. See [record](../../docs/files-publication-batch-size-preflight-20261130.md).
2026-11-30 CLOSED FastCDC preflight residual scan: `23b05561` carries cumulative publication bytes so candidate sizing is O(1) per leaf; full tree normal/vet/build and Files normal/race passed. Wire/durability boundaries unchanged.
2026-11-30 VERIFIED current HEAD `dca71fd3` Authority HashiCorp real namespace/veth MajorityIsolation + ReadAdmissionBeforeLeaseExpiry normal/race PASS (17.728s/15.862s), including majority-loss rejection, stale rejoin rejection and recovery convergence. Same-host only; cross-host, power, operator fence and WAL/native remain OPEN. See [record](../../docs/authority-hashicorp-netns-current-dca71fd3-20261130.md).
2026-11-30 CLOSED fresh-seed failure quarantine boundary: `RollbackHashiCorpAuthoritySeedState` validates initializing inventory/marker/identity and retries per-member rename without deletion; completed inventory is rejected. Authority normal/race passed. First-start executor/activation gate remains OPEN. See [record](../../docs/authority-hashicorp-seed-quarantine-20261130.md).
2026-11-30 CLOSED operator seed rollback entrypoint: `server migration-authority-seed rollback` now invokes the initializing-seed quarantine API; normal/race CLI regressions pass and completed inventory remains rejected. First-start restore/finalize remains OPEN. See [record](../../docs/authority-hashicorp-seed-rollback-cli-20261130.md).
2026-11-30 `HashiCorpFirstStartRestore` sidecar is now implemented as versioned canonical offline evidence. It binds one initializing seed member to authority/target/conversion receipt/full seed inventory/member-state digests; strict load/no-replace retry and drift/completed-inventory negatives pass normal/race on disk4. It does not change Node.Start, serving gate, or restore WAL/native state. See `docs/authority-hashicorp-first-start-sidecar-20261130.md`.
2026-11-30 `server migration-authority-seed sidecar --bundle` publishes one record per existing regular target directory and a complete all-member bundle after loading receipt and initializing seed inventory; CLI parser normal/race passes, and it never starts Raft or promotes partial output.
2026-11-30 `HashiCorpFirstStartRestoreBundle` now hashes the complete target-member sidecar set with strict canonical/no-replace evidence; bundle completeness/drift normal/race tests pass. It remains preflight only.
2026-11-30 Disk-bound pre-Start validation now loads every member sidecar from its existing regular state directory and checks the bundle/receipt/seed binding; missing/tampered sidecar normal/race negatives pass.
2026-12-01 Performance follow-up: current frame-MAC assembled path measured 1.165–1.174µs/832 B/op/8 allocs versus legacy streaming 1.965–1.998µs/864 B/op/36 allocs on disk4. A global pool candidate was rejected by the no-global-pool rule and would affect handshake only; steady-state per-connection scratch is already present. Durable bbolt/Raft, RPC JSON/syscalls and the formal old/current gap remain OPEN. See docs/rpc-frame-mac-screen-20261201.md.
2026-12-01 Closed a first-start rollout stale-proof window: after the leader-only completion marker, `MigrationRollout` reuses the full HashiCorp target readback validator before `serving`. Digest/static identity/bootstrap/snapshot drift during the wait fails closed. Normal/race focused and full cmd/cluster pass; scope remains local and does not qualify operator drain/fence, WAL/native, cross-host or power loss. See docs/migration-rollout-first-start-readback-recheck-20261201.md.
2026-12-01 CLOSED local first-start rollback routing gap: when a fresh HashiCorp seed has not yet published completed target inventory, `MigrationRollout` now uses the initializing seed inventory and `RollbackHashiCorpAuthoritySeedState` to validate and quarantine every member. Retries are idempotent and tampered quarantined bytes fail closed. Completed target/rollback inventories retain the existing path. This is local failure isolation only; receipt-aware native restore, operator drain/fence, weighted WAL conversion, cross-host and power-loss remain OPEN. See [record](../../docs/migration-rollout-first-start-seed-rollback-20261201.md).
2026-12-01 CLOSED local first-start sidecar state gap: before a sidecar-marked member opens from `bootstrap-state=initializing`, Authority now inspects the local identity, `raft.db`, bootstrap marker and snapshots and compares the full record digest to `SeedStateSHA256`. Completed bootstrap skips this historical comparison so post-cut writes and re-election remain valid. Receipt-aware native restore, operator drain/fence, weighted WAL conversion, cross-host and power-loss remain OPEN. See [record](../../docs/hashicorp-first-start-seed-state-readback-20261201.md).
2026-12-01 Current HEAD `849b8c44` real three-process first-start seed/readback normal 0.690s and CGO1 race 1.914s pass on disk4, covering hold/release, completion promotion, post-cut write, member reopen and failover. This binds the two local fixes to a live process path only; operator drain/fence/rollback, receipt-aware native restore, weighted WAL conversion, cross-host and power loss remain OPEN. See [e2e record](../../docs/hashicorp-first-start-seed-readback-e2e-20261201.md).
2026-12-01 HashiCorp `ValidateOptions` now rejects duplicate values in non-nil `SnapshotPeerNodeIDs` before identity publication; duplicate producer NodeIDs cannot share one PeerNodeID. Focused normal/race evidence remains local provenance validation; mTLS, weighted WAL/native conversion, operator fencing, cross-host and power-loss remain unchanged/open. See `docs/hashicorp-snapshot-producer-duplicate-peer-20261201.md`.
2026-12-01 Migration-fence CLI now rejects incomplete ProofVersion/Quiesced/StableCut/JSON responses before replacing evidence when all rollout fencing variables are present. Standalone bare-fence compatibility remains; this is an early local evidence gate, not external operator drain/fence, weighted WAL conversion, cross-host or power-loss proof. See `docs/migration-fence-cli-proof-gate-20261201.md`.
2026-12-01 Current HEAD `fa8f3065` Authority HashiCorp netns/veth MajorityIsolation and ReadAdmissionBeforeLeaseExpiry normal/race reruns pass (17.915s/17.601s) from disk4. This rebinds same-host network evidence only; cross-host, power-loss, external operator fencing, weighted WAL/native conversion and formal performance remain OPEN. See `docs/authority-hashicorp-netns-current-fa8f3065.md`.
2026-12-01 Authority migration fence replication now uses a strict engine-neutral control command through weighted/HashiCorp Raft. Install/Clear preserve the application source cut, pre-retire the proposing runtime, atomically publish fence + control marker + persisted state on every FSM, and reuse markers on same-fence retries. Fenced snapshot capture is blocked because CPFSAIM1/CPFSAUS1 do not yet carry fence state. Normal authority tests and the real HashiCorp netns/veth majority/read gates pass; this is same-host evidence only. Mixed-version capability gating, snapshot v2, cross-host and power-loss remain OPEN. See `docs/authority-migration-fence-control-20261201.md`.
2026-12-01 Follow-up hardens Authority.Open to use the strict durable-fence decoder; duplicate keys and trailing bytes now fail before runtime load, with a regression test. This preserves the existing fence format and is separate from consensus replication.
2026-12-01 Fence install now pre-retires the proposing runtime term before the consensus command, closing the activation-loop window between final cut validation and proposal. Definite pre-proposal failures release this temporary gate; indeterminate proposals remain retired and require an explicit retry; committed FSM apply still publishes the durable state cluster-wide.
2026-12-01 CLOSED HashiCorp capability-gate implementation: `Node.AllVoterCapabilityBarrier` now probes every static voter over the existing authenticated transport using bounded canonical `CPFS-CAP1` frames after the unchanged `CPFS-RFT1` hello. The lazy first-byte demux preserves ordinary Raft traffic; exact identity/version/capability-set checks wait for all probes and fail closed on old/missing/partitioned members or term change. Authority invokes it before HashiCorp migration-fence proposal and preserves the source term when pre-proposal capability validation fails. Focused mTLS and Authority tests are same-host evidence; product ELF rollout, cross-host, power-loss and weighted WAL/native conversion remain open. See `docs/hashicorp-capability-barrier-20261201.md`.
2026-12-01 CLOSED local rollout identity gap: `MigrationRollout.validateStateConfig` now loads the configured HashiCorp target manifest and compares both migration ID and canonical digest with durable state before rollback/status/quarantine inspection. A missing, replacement or drifted manifest fails closed before target movement; focused negative coverage confirms no quarantine mutation. Formats and non-HashiCorp paths are unchanged. Operator drain/fence, weighted WAL/native conversion, cross-host and power-loss remain open. See `docs/migration-rollout-target-identity-state-20261201.md`.
