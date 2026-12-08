2026-12-09 CLOSED scoped (product) drain under an applied migration hold: `authority.serving_drain.begin_under_migration` takes only `migration_id`+`token` and lets the contacted leader resolve the immutable fence/operation/canonical evidence from applied state; caller-supplied fence/evidence is rejected, and both admin routers include the method. `compactfs server drain begin --migration-id --token` requires both flags together (plain empty-object begin unchanged), maps wrong hold/id/token to `conflict`, and writes no drain on refusal. Real weighted Authority + product RPC/CLI E2E passes (`-count=3` 4.690s/0.658s, race 2.788s/1.383s), full `go test ./...`/vet/pure build pass. OPEN: three-process supervisor choreography, started-rollback composition gate, >3 members, follower forwarding, cross-host and power loss. See `docs/authority-serving-drain-under-migration-20261209.md`.
2026-12-09 CLOSED scoped (Authority primitive) serving drain under migration hold: the started-rollback × serving-drain boundary now has a hold-aware lane. `BeginServingDrainUnderMigration` requires the exact applied fence/token/digest and a stable retired leader (`Active=false`, `Activation!=0`), records a drain bound to that cut without consuming an application sequence, and leaves serving retired; the ordinary active-leader lane still refuses the same member with `ErrNotReady`, so no `Active` bypass exists. Exact self `EndServingDrain` still works while fenced. Real single-node HashiCorp and weighted Raft tests pass. OPEN: three-process supervisor choreography, >3 members, cross-host and power loss. See `docs/authority-serving-drain-under-migration-20261209.md`.
2026-12-09 CLOSED scoped concurrent prepared create + real ABBA deadlock fix: prepared creates now hold the shared `Namespace.mutationMu` gate with per-name/inode reservations, and the 8-writer real fixture exposed a product deadlock where create fail-closed took `Server.mu` while holding the namespace gate against publish (`Server.mu` → namespace write gate); the handler now releases the plan first. Fixture accounting (`Applied >=`, bounded bbolt page retry) was corrected without weakening product checks. Same-host 8 writer 97.28/102.3 files/s vs 83.99/87.16, 32 writer 95.09/97.24 vs 84.89; `proposals/file` 3.006 and `meta-syncs/file` 3.000 unchanged. Group commit stays default-off and now returns a definite `ErrGroupCommitDomainConflict` for shared-domain callers while a caller refused during encoding keeps no domain reservation; domain chaining or CAS re-prepare and per-command persistence convergence remain OPEN, as do cross-host, power loss, 24h retention and formal performance. See `docs/writepath-concurrent-prepared-create-20261209.md`.
2026-12-09 BOUNDARY started-rollback × serving drain: applying the product `server drain begin` after the `owner_drained` checkpoint fails closed with `serving drain begin requires the contacted member to be the active stable leader`, because the migration fence already retires the target's serving generation. `/v1/control` migration administration (including target-stop) stays reachable through `metaServingControlBypass`, but `Status.Active=false`. The migration hold is therefore a stronger replicated serving barrier; composing a product drain with rollback needs a new protocol that carries the drain into the fence/hold, not a bypass of the `Active` check. The experiment was reverted; the unmodified PREPARE+FULL lifecycle still passes at HEAD (`leader=meta-3 term=5 checkpoint=closed`, PASS 11.20s). See `docs/started-rollback-serving-drain-boundary-20261209.md`.
2026-12-09 CLOSED scoped RAID/EC rebuild undeclared-member EIO: on real Local directories across raid1/5/6/10/50/60/ec, an EIO injected into the replacement member after its first repaired superblock stops `RunRebuild` with an EIO-carrying error and a persisted `failed/Failed=1` state; the undeclared member is not recorded as a skipped repair, committed reads still work, overlapping writes either fail closed with `ErrArrayUnavailable`+EIO or succeed and read back, and the same state directory converges after the fault clears. Single 1.15s, `-count=3` 3.268s, package 13.395s. Injected same-host only; physical EIO/hot-swap/torn write, cross-host, power loss and formal performance remain OPEN. See `docs/array-rebuild-member-eio-20261209.md`.
2026-12-09 CLOSED scoped HashiCorp serving-drain three-process lifecycle: the real HashiCorp engine serving cluster (three `hashicorp-raft` Meta with mTLS/peer pins + three RF3 Data) passes begin → leader SIGKILL → replacement activation → same-root restart applying a new replacement journal entry → second leader SIGKILL → exact End, `-count=3` PASS 6.74/7.56/5.61s. One run covered both legal outcomes: a drained winner self-released after 503 and served after activation; a standby winner cleared the drained follower's applied record and served new plus baseline/rejoin data. The drained follower remains unpublished by design (only serving leaders publish Files), and the test only retries the bounded fail-closed activation→publication window. OPEN: follower drain forwarding, external supervisor stop/restart, cross-host, power loss, 24h retention, formal performance. See `docs/authority-hashicorp-serving-drain-three-process-20261209.md`.
2026-12-09 CLOSED scoped product serving-drain three-process lifecycle (W6 third slice): the real product ELF runs three weighted Meta + three RF3 Data over owned loopback relays on disk4 and passes begin → leader SIGKILL → term-2 replacement → same-root restart → provable rejoin (new journal entry applied through the replacement, plus `LeaderID` binding) → replacement SIGKILL → drained member elected at term 3 with health 503 and Files unpublished → exact End → activation → new write/read plus baseline/rejoin readback. `-count=3` PASS 5.09/4.65/4.27s. Two real defects were fixed: the Files proof node `meta` and Authority member `meta-1` are different identity spaces, and the old `EndServingDrain` required `Active`, which a drained leader can never reach; End now allows only the contacted leader to release its own exact drain without activation while other members still require it (`TestServingDrainEndReleasesInactiveSelfLeader`). Also recorded as an operational constraint: with `Priority=0` voters never campaigning, a priority-0 voter holding the newest tail plus a stale only-campaigner yields a correctly refused election and no leader to replicate from; rotation must let an eligible campaigner rejoin before the leader is removed. OPEN: follower drain forwarding, external supervisor choreography, HashiCorp-engine three-process drain replay, cross-host, physical power loss, 24h retention, formal performance. See `docs/authority-serving-drain-three-process-20261209.md`.

2026-12-09 FEATURE scoped product serving-drain lifecycle (W6 second slice): `compactfs server drain begin` samples a real `Files.Quiesce`, canonicalizes the callback `QuiesceProof`, records the exact leader cut, and returns the applied drain; `status` is an applied local diagnostic and exact `end` requires node/id/epoch. The same Meta generation admission used by direct and create-with-lease returns `EBUSY` + `ErrServingDrained`; retirement and restart do not republish Files, so health remains 503 until exact End. This also fixes queued migration owner evidence by canonicalizing proof objects rather than relying on Go struct order. Real single-voter weighted Authority + real bolt/Memory Files and CLI tests pass; `cmd/server` 54.631s, authority 138.869s. OPEN: follower drain forwarding, real external-supervisor three-process stop/restart/re-activation, cross-host, power loss, 24h retention, formal performance. See `docs/authority-serving-drain-product-20261209.md`.

2026-12-09 FEATURE scoped serving-drain control record (W6 first slice): `compactfs-authority-serving-drain` v1 begin/end is dispatched before ordinary journal decode on both weighted and HashiCorp FSM paths, consumes no application sequence, binds node/incarnation/consensus-epoch/term/activation/applied/head-hash plus optional canonical owner evidence, and keeps a per-node monotonic epoch with exact idempotent end. `BeginServingDrain` is leader-self only; follower forwarding is explicitly absent. CPFSAIM1 v5 / CPFSAUS1 v6 carry the active set and all older versions reject it. Six focused tests PASS 0.351s; authority 138.569s, placement 10.030s, replica 17.305s. OPEN: product `server drain` with local Quiesce→backend drain→owner proof, activation/publish refusal, operator CLI, external supervisor stop/restart, real three-process, cross-host and power loss. See `docs/authority-serving-drain-control-20261209.md`.

2026-12-09 CLOSED scoped test-infra ephemeral port collision: `testTCPAddr` now scans 20000-31999 with a process-seeded atomic cursor, closing the probe-to-bind window the 2026-12-08 record left OPEN. Trigger: unfiltered `go test ./...` failed `TestStartRejectsRaftStateWithoutBootstrapMarker` at `127.0.0.1:40509: bind: address already in use`; 40509 is ephemeral. All 22 callers fixed at once; `-count=2` PASS 24.008s. Test-only; an explicit owner of a scanned port is skipped, not reserved; no cross-host/power-loss claim. See `docs/test-infra-parallel-port-retry-20261208.md`.

2026-12-09 CLOSED scoped real-netns Meta re-election re-activation (new): the opt-in iptables/netns gate now passes `-count=3` 7.71/8.74/8.77s. The previous wedge was a real product defect: after a former leader regained leadership at a new term/activation, `BindAuthorityIdentity` — itself a placement commit — was attempted while the placement store still held the retired generation's admission, so the strict generation gate returned `ESTALE` forever (2,716,857 identical retry lines in the diagnostic window) and `/healthz` stayed 503. `activateMetaPlacementIdentity` now installs the new publication/sweep admission before the bind, with a one-second retry backoff. New unit test reproduces the retired-gate rejection and successful bind; placement 9.109s, authority 135.788s. OPEN: cross-host, physical power loss, 24h retention, formal performance. See `docs/meta-reactivation-admission-20261209.md`.

2026-12-09 CLOSED scoped online GC sweep of the publish-before-commit crash orphan (W5): the three-process fence timeline first runs a real child writer through `direct.begin` → RF3 upload → `direct.publish` with no namespace mapping and SIGKILLs it. The orphan object and descriptor are asserted present right after the crash and again after the operator end, so the held sweep and leader change provably did not delete them. After writes resume, a real online GC on the replacement ends with `Deleted=3` (crash orphan plus the two EBUSY-attempt RF3 objects), the orphan is absent from all three Data roots, `fence:null` on all three Meta processes, the baseline/post-end/crashed-baseline mappings all read back, and a post-sweep write commits. `-count=3` PASS 3.56/2.92/3.14s, focused race 4.196s, disk4. The gated netns test keeps its retained-orphan negative. OPEN: cross-host, power loss, 24h retention, formal performance. See `docs/deletion-fence-three-process-20261209.md`.

2026-12-09 CLOSED scoped deletion fence across a real Meta leader change (W4b-3): while the online-GC sweep holds the replicated fence, the leader is SIGSTOPped, the remaining two voters elect a higher-term replacement, and the replacement returns the same applied fence and refuses a publication with `EBUSY: deletion fence is active`. The old leader rejoins, catches up to the replacement's cut, reports role != leader and retains the same fence; its own GC `EndDeletionFence` returns a hard `ErrNotLeader` and cannot clear it. The operator's exact end through the replacement clears the fence on all three and a write through the replacement commits and reads back. `-count=3` PASS 3.47/3.25/3.25s on disk4. OPEN: orphan RF3 sweep, cross-host, physical power loss, 24h retention, formal performance. See `docs/deletion-fence-three-process-20261209.md`.

2026-12-09 FIX scoped deletion-fence end / shutdown (W4b-3 prerequisite): `EndDeletionFence` now distinguishes `ErrNotLeader` (role lost), `ErrNotReady` (not activated/ready) and the new retryable `ErrUnstableCut` (pending or unstable applied cut); `endDeletionFenceWithRetry` retries only `ErrUnstableCut`. Previously a demoted Meta retried every `ErrNotReady` until the 30s cleanup deadline, serializing `RPCServer.Close` → `Authority.Close` → process exit (SIGQUIT-verified) so SIGTERM did not complete in 10s. Two-node follower and three-voter TCP tests plus the real three-process fence test (3/3 PASS in 3.2–3.5s) cover it. OPEN: leader isolation while a fence is held, orphan sweep, cross-host, power loss, 24h retention, formal performance. See `docs/deletion-fence-end-classification-20261209.md`.

2026-12-09 FEATURE scoped three-process deletion fence (W4b-2): real product ELF three weighted Meta + three RF3 Data, owned relays, baseline commit, SIGSTOP one Data to hold online-GC sweep, all three Meta processes return the same applied fence, new direct create `EBUSY` without commit, SIGCONT → GC exact end → all three `fence:null` → write/read resumes. `-count=3` 1.44/1.30/1.49s, race 2.792s, disk4. OPEN: leader isolation/re-election while a fence is held, orphan RF3 sweep, cross-host, power loss, 24h retention, formal performance. See `docs/deletion-fence-three-process-20261209.md`.

2026-12-09 FEATURE scoped online-GC startup gate (W4b-1): `--maintenance-gc` no longer refuses unconditionally. Startup requires a non-nil replicated Authority scope; a Meta without one fails explicitly, and the GC Freeze callback uses the same predicate. `cmd/server` 52.923s, build pass. OPEN: real three-process Meta partition/leader isolation, orphan RF3 sweep, 24h retention, cross-host and power loss. See `docs/online-gc-startup-fence-gate-20261209.md`.

2026-12-09 FEATURE scoped deletion-fence operator recovery (W4b-0): authenticated `authority.deletion_fence.status`/`end` and `compactfs server deletion-fence` expose the applied fence and clear only an exact id+epoch. The negative tests found that a mismatched `end` previously entered the Raft log, failed apply and closed the weighted node; `EndDeletionFence` now pre-checks the applied identity under the gate and returns `conflict` without proposing, keeping exact replay idempotent. Real single-node weighted RPC + real CLI pass (`-count=3` 0.843s/0.650s, race 1.387s/1.342s). OPEN: three-process partition/leader isolation, `--maintenance-gc` opening, orphan sweep, cross-host and power loss. See `docs/deletion-fence-operator-recovery-20261209.md`.

2026-12-09 FEATURE scoped deletion-fence GC freeze (W4a): `Store.GC`'s Freeze now begins the replicated fence, runs local `Files.Quiesce`, then ends the exact fence; End always runs under a bounded uncancelled cleanup context, retries only an unstable-cut `ErrNotReady`, and reports an active leftover fence as requiring explicit operator recovery. A Meta without the replicated Authority scope fails closed instead of using a local-only freeze. Real single-node weighted tests pass `-count=2` 1.360s / race 1.890s. OPEN: operator fence recovery command, `--maintenance-gc` opening, three-process partition, cross-host and power loss. See `docs/deletion-fence-gc-freeze-20261209.md`.

2026-12-09 FEATURE scoped deletion-fence publication gate (W3): the replicated fence is now checked inside the Authority Transact prepare (`metaServiceGeneration.Admit` returns definite EBUSY) and placement index publication is gated inside the same prepare via `Store.SetAdmission`; GC pruning uses `SetSweepAdmission` (generation-only, fail-closed fallback to the ordinary gate). Begin/End hold the Authority gate so a parked prepare is ordered before the begin. Real single-node weighted test proves the ordering, refusal, sweep admission, health gate and exact-end recovery; placement scalar/batch negatives pass. OPEN: three-process partition/leader isolation, `Store.GC` begin/end wiring, `--maintenance-gc`, cross-host and power loss. See `docs/deletion-fence-publication-gate-20261209.md`.

2026-12-09 FEATURE scoped configurable retention windows: GC grace/placement prepare/Data protection/minimum GC age can be explicitly configured with library defaults preserved at zero and 1ms..24h bounds. This unblocks same-host real-process combined GC evidence but is not production 24h retention rehearsal; cross-host/power loss remain OPEN.

2026-12-09 CLOSED scoped RAID/EC current-HEAD eight-layout matrix: `ec2981a3` clean detached source re-ran all layouts with 86 objects/117,747,172 bytes full SHA-256 readback, 8/8 matrix levels, EC FUSE+direct overlap, zero failures and terminal cleanup. This replaces the stale `9c9b16d` binding. Remaining RAID/EC OPEN: physical hot-swap/EIO/torn write, sustained writes during real rebuild, metadata-backup combinations, cross-host and power loss.

2026-12-09 CLOSED scoped write-path proposal attribution: `Authority.ProposalCount()` is read-only diagnostics. Scalar whole-file write = `3.062` proposals / `5.062` commands / `8.062` Authority Tx / `6.062` Raft Tx per file (67.9–72 files/s, 13.9–14.7 ms); K=8 = `0.383` / `2.383` / `2.758` per file (~3 proposals, 19 commands, 22 Txs per group; 190–196 files/s). Batch proposal merging works, but per-command journal/`DomainApplied` persistence caps Authority amortization at ~2.9x. OPEN: fuse scalar create+lease with begin+prepare (needs proof planning does not require Applied namespace), and cross-writer proposal group commit with per-caller confirmation. Do not coalesce per-entry applied state without crash-prefix proof. No Sync/RF3/Lease/format change; cross-host, power loss and formal performance remain OPEN. See `docs/writepath-proposal-attribution-20261209.md`.

2026-12-09 CLOSED scoped direct/session crash × real leader change: real child `direct.begin` → RF3 upload → `direct.publish` without mapping, durable witness + SIGKILL, then a veth-isolated HashiCorp leader change. Old session/handle `EBADF`, old plan `ESTALE`, fresh writer takes the same range at fence 2→3; orphan object+descriptor stay byte-present on all three Data roots and never replace the committed mapping. PASS 19.335s, `-count=2` 38.632s, race 19.858s. OPEN and now the explicit blocker for online GC: `--maintenance-gc=true` exits every Meta with `Raft online GC requires replicated deletion fencing` (403 without it), so online orphan deletion needs a replicated freeze/delete epoch in the Raft log. 24h retention, cross-host and power loss remain OPEN. See `docs/direct-session-crash-leader-change-20261209.md`.

2026-12-09 REVIEW at HEAD `e8cfcf52` (no new PASS): [multiwriter-five-track-review-e8cfcf52-20261209.md](../docs/multiwriter-five-track-review-e8cfcf52-20261209.md) confirms sidecar v2 and tolerant rebuild are closed scoped. Remaining code-adjacent gaps: direct/session composed Raft leader-change × publish-crash × test-only TTL × real `Store.GC`; batch lease/placement prepare protocol preserving per-file fence/epoch/CAS, crash determinism and RF3/Sync; physical RAID/EC EIO/hot-swap/torn-write and long-steady. HashiCorp engine/FSM/mTLS are wired; production supervisor drain, dynamic membership, cross-host, power loss, 24h retention and formal performance remain OPEN. started-rollback same-host full lifecycle and restarted fenced End are closed; >3 members/operator drain remain OPEN. See the review for order and non-forgeable boundaries.

2026-12-09 CLOSED scoped RAID/EC tolerant rebuild: only explicit real member IDs in `UnavailableMembers` are skipped for superblock/part/record writes; unknown IDs, RAID0 and all-unavailable sets are rejected. Skipped keys persist in `pending_repairs`, retryable pending behind the cursor is revisited, tombstones converge, and any undeclared member error remains fail closed. CLI exposes repeatable `--unavailable-member`. Focused 0.319s, backend 12.522s, cmd/array 2.293s, race 1.331s. OPEN: physical hot-swap/EIO/torn write, cross-host, power loss and formal performance. See `docs/array-tolerant-rebuild-20261209.md`.

2026-12-09 CLOSED scoped RAID/EC sidecar v2 format: `compactfs-array-rebuild-state` v2 persists `unavailable_members` and `pending_repairs` with canonical validation; v1 reads and resume-migrates to v2 preserving cursor; v1 carrying v2 fields and publication at a non-current version are rejected. Targeted PASS 0.228s, `fs/backend` PASS 12.577s. OPEN: physical hot-swap/EIO/torn write, cross-host, power loss and formal performance. See `docs/array-rebuild-sidecar-v2-format-20261209.md`.

2026-12-09 REVIEW at HEAD `6096181f` (no new PASS): [multiwriter-five-track-review-6096181f-20261209.md](../docs/multiwriter-five-track-review-6096181f-20261209.md) orders RAID/EC sidecar v2 format/compat, tolerant rebuild, direct/session leader-change×crash×test-TTL GC, then batch-prepare design. The new attribution shows the per-file begin/prepare plan, not the final range, is the remaining write-path cost. Production supervisor drain, dynamic membership, cross-host, power loss, 24h retention and formal performance remain OPEN.

2026-12-09 CLOSED scoped write-path persistent-Tx attribution: scalar median `8.031` Authority + `6.031` Raft + `1.031` placement Tx/file; K=8 `2.758` Authority + `0.762` Raft + `1.004` placement Tx/file, with median 13.95→5.01 ms/file (2.78x). Raft amortizes ~7.9x, Authority ~2.9x, placement not at all; the per-file begin/prepare plan is the remaining blocker. Test-only, same-host. OPEN: batch-prepare protocol, 8/32-writer attribution, product multi-process, cross-host, power loss and formal performance. See `docs/writepath-persistent-tx-attribution-20261209.md`.

2026-12-09 CLOSED scoped product-CLI started root-set rollback: the real three-process seeded target at `namespace=4` is stopped and passed to `server migration-authority-root-set rollback`; the CLI fails with `fresh Authority root contains authority.db` before any rename, creates no quarantine and leaves each `authority.db`/`hashicorp/raft.db` hash unchanged. Focused PASS 1.343s, race 21.021s. OPEN: production supervisor drain, dynamic membership/removal, cross-host, physical power loss and formal performance. See `docs/started-rollback-product-cli-three-member-20261209.md`.

2026-12-09 CLOSED scoped started HashiCorp member restart/rejoin and static-set removal: real three-process seeded target restart/catch-up at sequence 4 and a reduced-membership launch refused before `ready` with `target has 3 members but runtime has 2`; no dynamic removal was authorized. PASS 0.69s / `-count=3` 2.302s / race 16.82s / package 137.572s. OPEN: product CLI three-member started rollback drill, production supervisor drain, cross-host, physical power loss and formal performance.

2026-12-09 REVIEW at HEAD `4fb98462` (no new PASS): the refreshed five-track plan is [multiwriter-five-track-review-4fb98462-20261209.md](../docs/multiwriter-five-track-review-4fb98462-20261209.md). Closed scopes now include production 64-plan 8×K=8 admission, 8/32-writer matrix, rebuild-window reads/writes/member loss, real partial-marker started-rollback crash, three-member started rollback refusal, and the real-source HashiCorp serving/leader-kill chain. OPEN and ordered: started-group restart/rejoin plus removal refusal; product CLI three-member rollback negative; leader-change×crash×test-TTL GC; EC tolerant rebuild with explicit unavailable members; placement/raft attribution; then >64-plan capacity if justified. Production supervisor drain, cross-host, power loss, 24h retention and formal performance remain OPEN. The authority-engine2 worktree is clean at 7dd4e39d and superseded by main; do not cherry-pick.
2026-12-08 CLOSED scoped write-path production-plan admission: `direct.begin_prepare_batch` reserves the whole K-item batch in `pendingBatchSlots` (shared with leases/pendingBegins under `MaxPlans`) before item 1; per-item checks subtract only the batch's own unconsumed `batchReservedSlots`; waiting is ctx-bounded and expiry returns definite `EAGAIN`. First writes now adopt an exact create-with-lease cleanup permit instead of taking a second, removing the `MaxPlans+1` permit requirement. Production `MaxPlans=64` 8×K=8: all 64 `combined`/`durable_closed`, 0 scalar begin/prepare, counters zero; tests 0.16/0.85/0.72/1.09s, `-count=5` 10.836s, focused race 5.746s, package 115.558s. Same-host disk4 production-plan lane ×3: 204.7/221.6/219.9 files/s, median ~4.55 ms/file, 0.619 commits + 0.744 syncs/file. OPEN: non-FIFO/no starvation guarantee, 9+ batches, 32×K=8, placement.db/raft.db attribution, cross-host, power loss, formal performance. See `docs/writepath-batch-admission-20261208.md`.

2026-12-08 CLOSED scoped started-target multi-member rollback: real three-process seeded mTLS cluster commits at cut+1, all members applied, clean stop; legacy rollback refuses all three with "not at the source cut", no quarantine, durable state intact; never-started baseline rolls back. PASS 0.48s / `-count=3` 1.109s / race 9.588s. OPEN: member restart/removal, product CLI three-member drill, operator drain, cross-host, power loss. See `docs/authority-rollback-started-three-member-20261208.md`.

2026-12-08 CLOSED scoped started-rollback partial stopped-marker crash: real product ELF, one non-leader target stopped with its own marker, two targets still serving behind a test-owned non-forwarding listener, SIGKILL, resume without redial, second SIGKILL after all three markers and before proof, offline rebuild, full chain to `closed`. PASS 13.22s / `-count=2` 22.881s. OPEN: multi-member rollback of a started HashiCorp target, production operator drain, cross-host, physical power loss, formal performance. See `docs/started-rollback-partial-marker-crash-20261208.md`.

2026-12-08 CLOSED scoped test-infrastructure port race: `TestPrepareFreshStaticSnapshotThreeMemberGroup` now retries on a real `EADDRINUSE` with fresh addresses/identity/snapshots (max 5) instead of probing and hoping; other errors stay fatal. `-count=3` 0.451s, vet PASS. The remaining tiny `testTCPAddr` window in other callers is not claimed closed; see `docs/test-infra-parallel-port-retry-20261208.md`.

2026-12-08 CLOSED scoped rebuild-window degraded reads: real Local raid5/ec serve 1,152 byte-identical reads during a paused rebuild (zero failures), then complete and recover Stat/readback/reopen. OPEN: EC rebuild with a second missing member still fails closed at the unreadable member path even inside redundancy (resumable after restore); tolerant repair policy, degraded-write opt-in, physical EIO/hot-swap/torn write, cross-host/power loss. See `docs/array-rebuild-degraded-reads-20261208.md`.

2026-12-08 OPEN (reduced) write-path admission beyond 64 plans: production `MaxPlans=64` now admits 8 concurrent K=8 batches deterministically and 32×K=8 remains unqualified (`503` exhausted retries or `context deadline exceeded`). A 9th K=8 batch waits to its request deadline and gets a definite `EAGAIN`; there is no FIFO or starvation guarantee, and no capacity policy yet for >64 live plans. Next: a bounded queue/capacity design if required, plus placement.db/raft.db commit attribution. Do not relax Sync/RF3 or the volume format. See `docs/writepath-batch-admission-20261208.md`.

2026-12-08 PLAN at `a13de0da` (no new PASS): `docs/multiwriter-five-track-plan-a13de0da-20261208.md` fixes the order — 8/32-writer K=8 matrix, rebuild-window degraded reads, product partial-marker crash, started-target multi-member rollback, leader-change×crash×GC. OPEN: production supervisor drain, 24h retention, physical EIO/hot-swap, cross-host, power loss, formal performance. Do not shorten production TTLs or defaults to make a test pass; do not claim cross-host from loopback/netns.

2026-12-08 CLOSED scoped RAID/EC concurrent degraded reads (raid5 1 loss, ec 2 losses; 16×25 reads; Stat fail closed). OPEN: degraded reads during active rebuild with throughput/latency, degraded-write policy, physical EIO/short/torn write/hot-swap, retention rehearsal, cross-host/power-loss. Degraded writes must stay rejected by default.

2026-12-08 CLOSED scoped write-path batch commit attribution (2 commits + 3 syncs per 8-file batch; 2.728x). OPEN: placement.db/raft.db commit attribution, 8/32-writer batch matrix, Data fsync share, cross-host/power-loss/formal performance. `BoltEngine.CommitCount` is diagnostic only; do not branch production behavior on it.

2026-12-08 REVIEW at `d61bfea4` (no new PASS): remaining gaps are now grouped by track with explicit next actions in `docs/multiwriter-five-track-review-d61bfea4-20261208.md`. Still OPEN: production supervisor drain, cross-host, power loss, formal performance, product partial-marker crash, leader-change×crash×retention×GC, unreadable-member partial records, concurrent degraded reads, degraded-write policy, physical EIO/short/torn write/hot-swap, bbolt commit-per-object counts, 8/32-writer batch matrix, long-retention rehearsal. Same-host loopback/netns and in-process injection remain non-qualifying for cross-host or power loss.

2026-12-08 CLOSED scoped RAID/EC partial commit-record replication; OPEN: partial record combined with unreadable members, production retention rehearsal, physical EIO/torn write/hot-swap, concurrent degraded reads, cross-host/power-loss. Boundary found and retained: after a partial record, an identical `PutImmutable` returns `ErrExists`; clients must reconcile ambiguous failures with `Stat`/readback, not assume absence.

2026-12-08 CLOSED scoped write-path whole-file batch lane; OPEN: bbolt commits/object for K=8, an 8/32-writer batch matrix, cross-host/power-loss/formal performance. The benchmark is test-only and refuses to run without `CPFS_WHOLEFILE_BENCH_ROOT`; each fixture directory is created under that root and removed at the end, so it cannot silently write to an unapproved disk. The measured 2.83x is same-host loopback and must not be cited as cross-host or formal qualification.

2026-12-08 CLOSED scoped write-path grouping attribution: 32 goroutines × 20 synchronous `Update` calls on real bbolt produce 61–69 commits for 640 updates (0.095–0.108 commits/write), so the synchronous barrier already groups callers that arrive together. The matrix's ~1.09 `meta.db` commits/write is caused by per-write arrival order (each mapping commit follows its own placement commit and RPC round trips), not a missing batch window; adding a sync delay would only raise latency. No production, Sync, RF3, Lease or format change. OPEN: batch-lane matched A/B, scalar-floor attribution if batch results demand it, cross-host, formal performance. See `docs/writepath-sync-grouping-attribution-20261208.md`.

2026-12-08 CLOSED scoped RAID5 rebuild member loss: after an empty replacement member has initialized its superblock during a real four-member `backend.Local` RAID5 rebuild, members 1 and 2 are detached (tree moved aside, regular file left at the path so `Local` cannot recreate it). The resumed rebuild fails `ErrArrayUnavailable` at the first undecodable object, persists `failed` with `failed=1`, keeps the last success in `cursor` and does not count the failed object; restoring both trees resumes the same state directory to `complete` with `repaired = total - processed_at_failure` and a reopened array reads all 12 seeded payloads byte-identically. `-count=3` PASS 0.42s; focused race PASS 1.26s. OPEN: physical hot-swap/EIO/short/torn writes, concurrent degraded reads, commit-record replication after primary publish without automatic convergence, degraded writes, cross-host and power loss. See `docs/array-rebuild-member-loss-20261208.md`.

2026-12-08 CLOSED scoped started-rollback coordinator crash: after the real target-stop RPC stopped all three Meta targets and published target-owned stopped markers, the real product-ELF target-proof coordinator was SIGKILLed at `owner_drained` with no target proof and no `target_stopped` checkpoint. Offline recovery reads the byte-identical fence from every stopped HashiCorp target root, requires the checkpoint operation token and every marker, rebuilds stopped completions/post-stop inventory/target proof without Stop/Wait, and advances the checkpoint without reopening the weighted source bbolt; the chain then completes whole-root control copies, three control-only processes (`meta-2` term 5), proof-bound quarantine and `closed`. PASS 11.18s at `/srv/compactfs-xfs/disk4/mw-startrb-crash5-mOBd5tmP`; post-stop inventory `2e54332e…`. New fence-bound unit tests rename the weighted source directory away before recovery and reject a different fence, token, proof or completion inventory. OPEN: coordinator crash before any target marker exists, production operator drain, cross-host, physical power loss and formal performance. See `docs/started-rollback-target-proof-crash-recovery-20261208.md`.

2026-12-08 CLOSED scoped direct/session crash × replacement instance orphan sweep: a real child process commits a baseline, publishes one RF3 object without a namespace mapping, fsyncs the exact lease/session/handle witness and SIGKILLs itself. The parent reopens the identical `index.db`/`meta.db`/three real Local Data trees as a new service instance, reads the baseline, gets `ESTALE` for the old lease, and keeps the orphan placement. After `PrepareTTL=50ms` and `ProtectionTTL=50ms`, real `Store.GC` (`Grace=300ms`) prunes one placement, deletes 3 objects / 3×8192 bytes and removes the descriptor from every member; committed baseline replicas and readback survive. `-count=2` PASS 0.50–0.51s; focused race PASS 1.61s. OPEN: real three-Meta Raft leader change combined with this sweep, production 24h retention without shortened TTLs, cross-host and power loss. See `docs/direct-crash-publish-gc-20261208.md`.

2026-12-08 CLOSED scoped RAID/EC real-Local rebuild-window sustained writes: one member tree is replaced, a real background rebuild pauses after its superblock is initialized, and four writers concurrently write 12 new keys (six selecting the replacement, six independent) while the remaining rebuild runs. All writes succeed, all seed/concurrent payloads read back, and a reopened array reads everything; `-count=5` PASS 4.41s, backend PASS 9.05s, focused race PASS 4.83s. The test exposed a real false-busy defect: the 256-slot in-process mutation stripe returned `ErrArrayBusy` for unrelated keys on hash collision (raid50). `beginMutation` now returns same-object busy only when the exact persistent owner marker exists; otherwise it waits for the unrelated stripe holder. Cross-process same-object contention still busy; no TTL/steal/format change. OPEN: commit-record replication after primary publish with no convergence policy beyond fail-closed reads and manual `Repair`, degraded writes, torn write, physical hot-swap, cross-host and power loss. See `docs/array-rebuild-window-sustained-writes-20261208.md`.

2026-12-08 CLOSED scoped array partial-part-upload EIO: real `backend.Local` members for raid1/5/6/10/50/60/ec; one member returns `syscall.EIO` only after `width-1` sibling parts are durable, before any commit record. The write fails `ErrArrayUnavailable`, all selected members lack `objects/<hash>`, logical reads stay `ErrNotFound`, exactly `width-1` parts remain; clearing the fault and retrying the same `PutImmutable` validates/reuses parts, publishes records, and reads back byte-identically (same and reopened array). `-count=3` PASS 0.33s. OPEN: commit-record published but replication incomplete (policy beyond fail-closed read/`Repair`), sustained writes during real member rebuild/replacement recovery, degraded writes, torn write, physical hot-swap, cross-host and power loss. See `docs/array-partial-part-upload-eio-20261208.md`.

2026-12-08 CLOSED scoped write-path redundant meta fsync: `BoltEngine.Sync` skips the file sync when no successful commit happened since the previous successful sync; first boundary forced, failed sync retried, racing commit covered by the next boundary. New regression test plus paired A/B: `meta.db` fdatasync 63–64 → 36–37 per 25 direct 4 KiB writes; wall time unchanged within noise. OPEN: remaining meta fdatasync attribution (mapping commit + setup), prepared/batch lane A/B (needs replica-engine fixture), concurrent-writer latency matrix beyond the existing 1/8/32 measurement, cross-host and formal performance. See `docs/writepath-redundant-meta-fsync-20261208.md`.

2026-12-08 CLOSED scoped real-source serving leader SIGKILL: a paused writer (durable lease/handle + published-but-uncommitted RF3 object) survives on the served leader, the fixture SIGKILLs that real Meta process, and the replacement leader fences the old token before expiry (fence 2→3). Old session handle/lease mutations return `EBADF`, leases=0; a fresh handle commits and the killed member restarts and catches up. PASS 11.18s, `-count=2` PASS 22.005s; served `target-meta-1` term 2 → `target-meta-2` term 3; pre-cut/post-cut/failover readback verified. OPEN: cross-host network partition, physical power loss, formal performance, production operator drain, simultaneous Data failure during serving/rebuild, started-rollback real binding. See `docs/hashicorp-serving-leader-kill-20261208.md`.

2026-12-08 CLOSED scoped real-source serving: the activated target now produces a real whole-transition proof (leader sandwich, three member captures, seed/hold/restore/Complete binding, six rejected negatives), persists the verified serving release plan and publishes per-member authorization. Leader `/healthz` 200; direct RF3 client reads the migrated pre-cut entry (inode 2, size 8192) and writes/reads `after-cut-target.bin`. `-count=2` PASS 8.41s/8.65s; served leader `target-meta-2` term 2; proof `6066a5c8…`; plan `8de0492c…`. The capture needs an explicit owned-Data quiescence window plus in-flight-heartbeat drain; it is a test boundary, not busy-cluster availability. OPEN: serving leader SIGKILL/replacement, old-writer/handle rejection, killed-member restart catch-up, production operator drain, started-rollback real binding, cross-host, physical power loss and formal performance. See `docs/hashicorp-serving-from-real-source-20261208.md`.

2026-12-08 CLOSED scoped real-source activation: three empty target Data processes satisfy the activation RF gate; the real receipt/seed/restore/held state produce the activation transition intent, Resume publishes per-member conversion evidence and activation release, and the real three-process cluster writes attempt+complete and reaches `Active=true, Ready=true`. PASS 7.56s; leader `target-meta-2` term 2; business stays held (`Meta first-start serving authorization unavailable`). OPEN: serving release/authorization, pre-cut namespace readback, post-cut write, leader SIGKILL/replacement, old-writer rejection, production operator drain, cross-host, physical power loss and formal performance. See `docs/hashicorp-activation-from-real-source-20261208.md`.

2026-12-08 CLOSED scoped real-source held HashiCorp target: the actual three-weighted-Meta + three-RF3-Data product run now materializes and seeds three target Authority roots, publishes first-start restore sidecars/bundle and activation/serving holds, materializes the native roots, and starts three real `compactfs meta` processes with `hashicorp-raft` + mTLS/peer pins. PASS 7.68s; leader `target-meta-1` at term 2; business RPC and health returned non-serving while held; activation hold digest matched. OPEN: activation/release, target Data, pre-cut readback, post-cut write, leader SIGKILL/replacement, old-writer rejection, production operator drain, cross-host, physical power loss and formal performance. See `docs/hashicorp-target-from-real-source-20261208.md`.

2026-12-08 CLOSED scoped real-source conversion receipt: the real three-process weighted source chain now reaches a canonical receipt without a fixture manifest. After the stopped Authority/native plans reproduce the fence ID, the test publishes the captured membership sidecar, builds a real three-member HashiCorp target manifest with TLS pins, runs `PlanHashiCorpAuthorityConversion`, and re-runs `VerifyHashiCorpAuthorityConversion`. PASS 6.36s; receipt binds source fence/Authority/native IDs and target digest (`5fd7fb32…`, target `470b4701…`, native `3761ac8e…`, retained under `/srv/compactfs-xfs/disk2/mw-convert-ai6EUipL/meta-source-capture-3151415834`). OPEN: seed preparation/restore, first-start activation, three real HashiCorp Meta + Data processes, pre-cut readback, post-cut write, leader SIGKILL/replacement, old-writer rejection, production operator drain, cross-host, physical power loss and formal performance. See `docs/real-source-conversion-receipt-20261208.md`.

2026-12-08 CLOSED scoped live native-preview fence: the A3 ordering blocker has a working mechanism. The live Meta hashes already-materialized native files inside its `Files.Quiesce` owner barrier, installs a fence whose native ID is that previewed manifest ID, and after all processes stop the normal Authority plan plus the normal exclusively-locked native plan must reproduce the identical cut and ID. A real three-weighted-Meta + three-RF3-Data product-ELF run passed 5.84s (preview/native ID `c82edb44d19875b9e2b26c1cb10a37fd`, retained under `/srv/compactfs-xfs/disk2/mw-preview-Xikp0yF1/meta-source-capture-259832632`); the fenced business write was rejected and the stopped plans reproduced the fence identity. Source-cut equality, preview-service absence, manifest/cut/digest/domain drift and no-install-on-failure are covered by new tests. OPEN: continue the same chain through conversion receipt, seed/first-start and three-process HashiCorp serving with pre-cut readback, post-cut write, leader SIGKILL/replacement and old-writer rejection; production operator drain, cross-host, physical power loss and formal performance remain OPEN. The preview must not be exposed as a general offline plan substitute. See `docs/native-preview-fence-20261208.md`.

2026-12-08 CLOSED scoped conversion inspect: published receipts can now be independently revalidated offline before seed/first-start; payload or receipt tampering fails closed with no writes. OPEN: A3's structural blocker stands — the fence's native ID must equal the native plan ID, yet the fence needs a live Authority and the plan needs the native DB released; a production drain/fence ordering design is required before the real three-process chain. Cross-host and power loss remain OPEN.

2026-12-08 CLOSED scoped native-plan CLI: native manifests were only producible through the Go API. `server migration-native plan` now loads a bounded strict domain document, requires the stopped source's stable cut, locks every source file exclusively, records size/mode/SHA-256/applied and publishes the canonical `prepared` manifest no-replace. OPEN: the production ordering conflict is now explicit — the fence needs a native migration ID while native planning requires the DB to be stopped/released, so a live Authority cannot install a fence bound to a not-yet-planned native manifest. Real three-process chain, operator drain, cross-host and power loss remain OPEN. See `docs/native-migration-plan-cli-20261208.md`.

2026-12-08 CLOSED scoped conversion-receipt generation: no production code called `NewAuthorityConversionReceipt`; only fixtures built receipts. `server migration-authority-conversion plan` now loads the stopped source manifest/capture/membership/native/target/fence evidence, requires native `prepared` phase and domain watermarks equal to CPFSAIM1, publishes the image artifact and canonical receipt no-replace, and fails closed on drift without writing a receipt. OPEN: real three-process product capture→drain→native-plan→seed→HashiCorp serving chain; the fence needs a native ID that currently can only be planned after the native DB is stopped, so production drain ordering is unresolved; cross-host and power loss remain OPEN. See `docs/authority-conversion-receipt-cli-20261208.md`.

2026-12-08 CLOSED scoped bbolt writer matrix: real-bolt 1/8/32-writer benchmark shows placement merging (~1.02→0.58 commits/write) but namespace mapping commits stay ~1.26→1.09/write (ack path); 443.5→900.5→1221 writes/s. Conclusion recorded: widening a bbolt batch window is not the fix and no Sync/RF3 change was made. OPEN: meta-side extra-commit attribution, formal multi-process performance, cross-host, power loss.
2026-12-08 CLOSED scoped rebuild SIGKILL: real second process `SIGKILL` at a fsynced rebuild cursor; resume failed closed on the in-flight per-object owner marker (`ErrArrayBusy`, cursor unchanged, no TTL/steal), then product `lock inspect`/conditional `lock remove --fingerprint` allowed resuming to 162/162; 160 payloads read back identical; 1.88s and `-count=3` 5.58s PASS. Remaining OPEN: physical hot-swap, torn write, member loss during rebuild, partial-upload rollback, degraded writes, cross-host/power loss.
2026-12-08 CLOSED scoped RAID/EC online rebuild state machine: `Array.RunRebuild`/`ReadRebuildStatus` and `compactfs array rebuild --state-dir` now repair every object discoverable from a reachable member through the original `Repair`/owner marker, persist a versioned external sidecar after each key, resume after cancellation/failure, refuse RAID0 with a missing member, and keep completion terminal unless `--restart`. Selected-group writes still fail closed until the first repair initializes the replacement superblock; independent stripes keep writing. Seven layouts plus a real RAID5 TOML CLI test with the serving storage open pass. OPEN: rebuild SIGKILL, physical hot-swap/torn write, member loss during rebuild, partial-upload rollback, degraded writes, cross-host/power loss. See `docs/array-background-rebuild-20261208.md`.

2026-12-08 CLOSED scoped rollback-after-start: `TestRollbackAuthorityMigrationRejectsStartedHashiCorpDestination` starts a migrated single-node HashiCorp target, commits a post-cut entry, closes it, and requires `RollbackAuthorityMigration` to fail with `ErrMigrationMismatch` before creating quarantine; destination authority.db remains. Focused 1.43s, `-count=3` 4.600s and focused race 2.786s pass. OPEN: full multi-member CLI rollback, cross-host, power loss.

2026-12-08 CLOSED scoped multi-member offline migration prepare/rollback on real product weighted roots: `TestMetaWeightedOfflineMigrationPrepareRollbackProcess` drains three product Meta + three RF3 Data processes, then runs real ELF `server migration-authority prepare`/`rollback` for all three stopped Authority directories. Passed normal 2.73s, `-count=3` 7.919s and focused race 3.944s; repeated rollback fails closed and the restarted weighted cluster reads its pre-cut file. OPEN: live `migration-rollout step` plan/fence chain owns the source artifacts here only through the exported planner; a real three-process HashiCorp consumer of the prepared roots, production supervisor drain, cross-host, power loss and formal performance remain OPEN.

2026-12-08 CLOSED scoped orphan placement index reclaim: `TestDirectOrphanPlacementPrunedByRealGCAfterLeaseDrop` publishes an RF3 object through real Files/Data RPC without a mapping, drops the lease, expires placement `PrepareTTL`, and runs real `Store.GC`; `RemovedPlacements=1`, the orphan index is gone and the live placement/mapping remain. Data members are declared unavailable so only the index prune runs. OPEN: physical replica sweep (Data inventory + ProtectionTTL/24h grace), crash-leader-change composition, cross-host and power loss. Normal -count=3 and focused race pass.
2026-12-08 OPEN test-infrastructure port race: a second full parallel `go test ./... -count=1` run failed `TestPrepareFreshStaticSnapshotThreeMemberGroup` in `utils/hashicorpraft` at 0.02s with `listen tcp 127.0.0.1:37265: bind: address already in use`. The package passed `-count=3` in isolation (35.052s). The test reserves a free port and binds it after another parallel test can take it; the reservation helper needs to hold the listener or retry, not just probe. Not caused by this change and not ignored.
2026-12-08 OPEN test-infrastructure flake (second occurrence): the full parallel `go test ./... -count=1` run for this change failed `TestProductInitializationCaptureStrictProtocolAndBounds` in `fs/cluster/authority` with `unavailable: metadata authority is not the active leader` (0.51s) while the suite ran under load. The test passed `-count=3` in isolation (1.611s) and the whole authority package passed standalone (125.710s). No production code was touched by this change; the assertion must still be reproduced under load and fixed, not ignored.
2026-12-08 CLOSED scoped direct/session leader change: the old-session assertions now run inside both real-process isolation gates. After the old leader is fenced, its session/handle are rejected by the replacement leader with `EBADF` for `direct.begin`, `direct.commit` and `direct.publish_commit`; `session.close` is idempotent, leaves the mapping byte-identical and shows zero durable leases; a fresh open returns a new handle and begins/aborts successfully. Netns PASS 19.37s, iptables PASS 7.86s, product ELF `2e8dfdcd…`. OPEN: retention-GC deletion of the published-but-uncommitted object after a crash leader change (only lease clearing/no-resurrection is proven here), cross-host and power loss.
2026-12-08 direct/session gate inventory (no code change): `docs/direct-session-gate-inventory-20261208.md` now maps every remaining gate from trigger to durable evidence, failure semantics and existing tests. Finding: session/handle/read-pin/pendingBegin/writeEpoch are intentionally process-local authorization views; a new leader must reject old ids, while mutation safety comes from durable writer lease, service-generation plus `DirectCommitAdmission`, FenceAll and the committed metadata transaction. Closed predicates: close rotates epoch before draining; direct begin revalidates session/handle/writeEpoch after snapshot; window CAS stays independent; combined publish revalidates the durable lease inside the same transaction; post-commit proof skips only a duplicate Sync. OPEN: one same-host real-process leader-change case covering an old session's `direct.begin`, `direct.publish_commit` and `session.close` together, plus orphan cleanup after a published object without a mapping. Cross-host and power loss remain OPEN; no wire, volume or confirmation boundary changed.
2026-12-08 NOT ADOPTED write-path candidate: `syncfs` group commit for `backend.Local.Put` was 25.3% slower at 32 writers/2,000 ops on disk4 XFS/NVMe (100,020→125,364 ns/op) and was fully reverted. The single-writer generation still used one `file.Sync()`, so that delta is noise. See `docs/writepath-local-syncfs-screen-20261208.md`.

2026-12-08 PRODUCER-ONLY old/current row at `fba95e25`: 2×(1,000/10,000) completed in 1,896.377s with zero stage failures (10k write 120.023 vs 1,214.467 ops/s, stat 1,252.288 vs 798,136.439, list 73,100.254 vs 3,079,271.570). A 3×1k/10k declaration was refused before workload start because its 1,031,097 file/record floor exceeds the 1,000,000 per-matrix cap. The independent verifier refused the report because `--allow-nondetached` recorded `detached=false`; that FAIL is retained and no formal qualification is claimed. Same-host, three Data processes share `nvme0n1`; cross-host, power loss and formal performance remain OPEN. See `docs/old-singlewriter-fba95e25-2x2-producer-20261208.md`.

2026-12-08 CLOSED scoped full started-rollback lifecycle (same-host): real product ELF `TestMetaInitializationTransitionProductRolloutProcesses` now runs prepare→owner_drained→three target-stop RPC→target proof→whole-root control copies→three `--authority-control-only` processes→proof-bound quarantine→control-bound End→`closed` in 11.67s on disk4 loopback (binary `aa7b03f5…`, post-stop `70ed6610…`, proof `2f439cb0…`, leader meta-1 term=5). Fixed a real CLI status defect: after quarantine moved the target roots, `Status()` still re-read the retired initialization intent and failed `source state for "meta-1" is not a regular directory`; the new gate skips only when durable started rollback `HoldStarted`, and a focused negative keeps the non-rollback path strict. OPEN: cross-physical-host, physical power loss, production operator drain, multi-failure/split-brain beyond three control members, formal performance. See [record](../../docs/started-rollback-full-lifecycle-20261208.md).

2026-12-08 CLOSED scoped control-root retention (same-host): `started-rollback-control` copied only `<AuthorityRoot>/hashicorp`, but `server meta --authority-control-only` reopens the durable Authority journal and target manifest from the whole root before Raft starts, so the v1 copies could not resume the exact fence/hold. The copy unit is now the complete stopped Authority root; manifest v2 adds `control_root` with `destination == control_root/hashicorp`; `SourceRoots`+`ControlRoots` must match the target members exactly, be absolute symlink-free disjoint directories; post-copy inventory still proves the aggregate `hashicorp` digest. v1 is intentionally incompatible and must be rebuilt from untouched originals, not repaired in place. focused cmd/cluster/cmd/server normal/race pass. OPEN: the real product target-stop RPC/stopped markers→target-proof→control→quarantine→three control-only→End→`closed` chain, cross-host, power loss and formal performance.
2026-12-08 CLOSED scoped target-proof inventory binding (same-host): `BuildMigrationStartedRollbackTargetProofFromCompletions` published the post-stop inventory as a digest of its own evidence list, but the durable intent, per-member target-stop completions and `started-rollback-control`'s re-inspection all use the aggregate `cm.HashiCorpTargetStateInventorySHA256`. The builder now fails closed unless every completion carries the intent digest and all members agree, and publishes that exact digest; fixtures were rebound to the real intent value. cmd/cluster/cmd/server normal suites pass. OPEN: the real product target-stop RPC/stopped markers→target-proof→control→quarantine→three control-only→End→`closed` chain, cross-host, power loss and formal performance.


2026-12-08 CLOSED scoped quarantine control-binding (same-host): `started-rollback-quarantine` no longer requires the stopped original Authority endpoint when `--started-rollback-control-manifest` and `control_members` are provided; it shares End's offline binding and single-ready-leader resolution (exact hold). This removes the ordering contradiction discovered while assembling the real chain (target-proof stops every target, so only the copied control cluster can answer). Missing/extra control members fail before any RPC; legacy manifest-free path unchanged. OPEN: the complete product CLI chain target-stop RPC/stopped markers→target-proof→control→quarantine→three control-only→End→`closed`, cross-host, power loss and formal performance. See [record](../../docs/started-rollback-control-end-binding-20261208.md).


2026-12-08 CLOSED scoped control-copy + control-bound End productization (same-host): `started-rollback-control` now performs the stopped-root copy as a product CLI step (canonical no-replace manifest, real post-stop inventory digest, byte-identical idempotence, drift/overlap/symlink/tamper rejection), and `started-rollback-end --started-rollback-control-manifest` accepts a `control_members` runtime block that binds manifest×proof×operation×target offline and runs the exact End on the single ready HashiCorp leader (agreed term/leader/cluster, exact hold). Real three-process control-only test now asserts product leader resolution (meta-2, term=3, PASS 3.87s; disk4 loopback/mTLS). This supersedes the earlier "copy/manifest step is test code" OPEN line below. OPEN: the complete product CLI chain target-stop RPC/stopped markers→target-proof→control→quarantine→three control-only→End→`closed`, cross-host, power loss and formal performance. See [control copies](../../docs/started-rollback-control-copies-20261208.md) and [control-bound End](../../docs/started-rollback-control-end-binding-20261208.md).


2026-12-08 CLOSED scoped three-process control-only rehearsal (same-host, copy-in-test): three product Meta processes committed one fence+hold, each member confirmed apply, all stopped, exact roots were copied, and three control-only processes elected one ready leader from the copies, refused serving, resumed the exact hold through owner-drain Begin, rejected a foreign token and duplicate End, and released only the exact End while originals stayed byte-identical (PASS 3.24s). A real boundary was recorded: a leader's commit acknowledgement does not prove followers applied the hold, so target stop must wait for every member to report the exact operation. OPEN: the copy/manifest step is test code, not a product command; real target-stop RPC→stopped marker→target-proof→quarantine→End→`closed` CLI, cross-host and power loss remain OPEN. See [record](../../docs/meta-authority-control-three-process-20261208.md).
2026-12-08 OPEN lifecycle constraint: the implemented Authority control-only mode opens the selected Authority directory and starts Raft, which writes HashiCorp state. It therefore must not be pointed at the exact target root whose `hashicorp` inventory is later compared by `started-rollback-target-proof` unless the Raft state is proven byte-identical, which ordinary startup does not guarantee. The three-process rehearsal now uses explicitly copied control roots and proves the stopped originals stay unchanged; productizing that copy as a versioned manifest input, plus the complete target-stop/target-proof/quarantine/End/`closed` lifecycle, cross-host and power loss remain OPEN.

2026-12-08 CLOSED scoped restart/End row: after a real product-ELF prepare (`owner_drained`), all three target Meta processes were stopped and restarted from the same state roots. The fenced quorum stayed inactive, Files/health/node and serving RPCs were refused, and an authenticated exact-token End on the restarted Authority succeeded in 10.25s (term=5, cut=35). Two real fixes landed: cold startup may use an older HashiCorp snapshot only when the retained Raft tail proves the control chain reaches the durable terminal fence; Meta operation End may fall back to the exact durable Authority hold only when the in-memory registry has no operation, no Files service is published, and Authority is inactive. OPEN: the stop is still a parent Run cancellation rather than the real target-stop RPC marker; target-proof→quarantine→End→`closed`, cross-host and power loss remain OPEN. See [record](../../docs/started-rollback-restarted-fenced-end-20261208.md). The old `--authority-control-only` note below is a design option, not an implemented fact.

2026-12-08 CLOSED scoped (re-run): at source `cb5a13b0` with the pure-build ELF `51561407…`, the real product-ELF Meta first-start→HashiCorp lane plus `started-rollback-prepare` and offline `started-rollback-owner-proof` replay passed in 9.85s on disk4 (cut=35, term=4, checkpoint=owner_drained, proof `8cb801b7…`). OPEN: target stop→quarantine→End needs a non-monolithic Authority/target process layout; the fixture quiesce is not a production operator drain; cross-host, power loss and formal performance remain OPEN. See [record](../../docs/migration-started-rollback-product-cb5a13b0-20261208.md).

2026-12-08 CLOSED scoped: the v3 install-fence+hold+owner-evidence command now has a real SIGKILL submit-boundary regression. A weight=1 weighted Authority commits the command in a child process which the parent SIGKILLs; recovery runs in the parent process over the same directory, starts no Raft, observes the fenced runtime inactive by design, and reads back the byte-identical fence, operation and evidence. An exact retry is accepted and a later different evidence sample can never replace the original proof. The `before-command` stage proves a kill before the proposal leaves no fence/hold/evidence and a fresh same-identity install still succeeds. Normal -count=3 and focused race pass. OPEN: multi-voter simultaneous crash at the same boundary, target stop→quarantine→End lifecycle, cross-host, power loss and formal performance. See [record](../../docs/migration-fence-commit-sigkill-20261208.md).

2026-12-08 OPEN test-infrastructure note: one fresh parallel `go test -count=1 ./...` run failed `TestHashiCorpBootstrapWaitsForJournalBeforeRAMPrefix/bootstrap` with `metadata authority is not the active leader: leadership changed during verification` while `fs/cluster/authority` and `fs/cluster/files` ran concurrently. The test passed `-count=3` in isolation, the package passed a clean `-count=1` run (120.156s), and a fresh `go test -count=1 ./...` then passed 54 packages with 0 FAIL. This is a load-sensitive timing assertion, not caused by the device-mapper IO-error test; it must be reproduced under load and fixed rather than ignored.

2026-12-08 CLOSED scoped: array member real device IO errors are now exercised with device-mapper. One member sits on a mounted ext4 over `linear`; swapping that table to `error` while mounted makes the kernel return EIO/EROFS only to that member. raid1/5/6/10/50/60/ec (raid0 excluded) all pass: the selecting write fails `ErrArrayUnavailable` at the member's first write-side access (mutation-lock temp file or part-upload directory creation), no member publishes a record, seeded objects stay degraded-readable, independent stripes keep writing, and after unmount, restoring `linear`, `e2fsck -f -y` and remounting, `Repair` plus the same write succeed with per-member shards and reopen readback. Group PASS 2.15s on disk4, no mount/loop/dm residue. OPEN: physical hot-swap, torn write, background rebuild, degraded writes, rollback of a partially uploaded stripe, cross-host and power loss. See [record](../../docs/array-member-device-ioerror-20261208.md).

2026-12-08 CLOSED scoped: fence+hold+owner evidence are one v3 consensus command; control marker v2, CPFSAIM1 v3 and CPFSAUS1 v4 retain the bounded canonical proof across restart/snapshot, while old versions stay readable and evidence-free. Meta `authority.migration.fence.begin` resumes an exact durable fence/operation/evidence after its serving generation retired; token-only holds fail closed. Real product ELF prepare `probe13-LaAnZk` PASS 9.87s (cut=35, proof `e4511c63…`), all four affected packages and focused race pass. OPEN: target stop→quarantine→End real lifecycle, SIGKILL-at-commit regression, cross-host, power loss, formal performance. See [record](../../docs/migration-fence-owner-evidence-durability-20261208.md).

2026-12-08 CLOSED scoped: fence install and operation begin are now one versioned v2 consensus command; v1 records stay valid, and the FSM rejects a legacy fresh install carrying a token. Real product ELF prepare still passes (9.78s). OPEN: if the command commits but the Begin response/evidence is lost, a live Meta has already retired its serving generation, so the retry cannot sample evidence; retaining evidence in the same durable command is the next step. Target stop→quarantine→End, cross-host, power loss and formal performance remain OPEN. See [record](../../docs/migration-rollout-started-rollback-fenced-begin-20261208.md).

2026-12-08 CLOSED scoped: started-rollback prepare now installs the target-owned fence, captures owner evidence in the same Meta `Files.Quiesce` barrier, begins the exact token, and retains the owner proof plus `owner_drained` checkpoint; `started-rollback-owner-proof` replays offline. Real product ELF probe `probe11-kvc9lj` PASS in 9.24s (cut=35, proof `8c0274d3…`). Root causes fixed: BeginFence response dropped in-barrier evidence; struct-ordered proof JSON failed retention's canonical check (now canonicalized at capture with `UseNumber`, duplicate/object/size fail closed); prepare never published the owner proof envelope (now evidence→proof→checkpoint). OPEN: the fence and Begin remain two consensus commands, so a SIGKILL between them is not recovered; target stop→quarantine→End with surviving quorum is not covered; same-host loopback only, not cross-host/power-loss/formal performance. See [record](../../docs/migration-rollout-started-rollback-fenced-begin-20261208.md).

2026-12-08 CLOSED scoped: an owner-drain session may take a read barrier under its exact installed migration fence (`WithMigrationFenceRead`), observing the stable inactive leader cut while Transact/admission and all fence changes remain rejected. Unit evidence covers exact/foreign/unscoped views and a scoped write. The real started-rollback probe now stops at `migration owner drain generation is not registered` because the fence retires the serving generation; the next step is an install-fence+Begin action inside one Meta quiesce barrier with a service-supplied post-drain cut. OPEN: full lifecycle, cross-host, power loss. See [record](../../docs/authority-fenced-owner-drain-read-20261208.md).

2026-12-08 CLOSED scoped: initialization-transition config rejections now carry the field/path/member and endpoint/root-map counts, without changing accepted inputs. `cmd/cluster` tests pass. This exposed a missing `--hashicorp-source-membership` input in the started-rollback product-ELF probe. See [record](../../docs/migration-rollout-init-transition-diagnostics-20261208.md).

2026-12-08 CLOSED scoped: started-rollback preparation now falls back to the completed pre-start target inventory when no `.rollback` snapshot exists, preserving rollback-snapshot precedence and the manifest-bound CreatedAt-excluding digest. Unit coverage proves both paths. OPEN: the live product ELF rehearsal still stops at the target fence/owner-hold boundary (`conflict: authority migration fence is active`): a Meta owner-drain Quiesce attempts a metadata flush under an already-installed target fence. The next design step is an authenticated install-fence+Begin inside one native quiesce barrier (or equivalent fenced-quiesce proof), never a skipped flush or removed test. See [baseline record](../../docs/migration-rollout-started-rollback-target-baseline-20261208.md) and [blocker record](../../docs/migration-rollout-target-fence-hold-blocker-20261208.md).

2026-12-08 CLOSED scoped product-CLI conversion seam: `TestMetaInitializationTransitionProductRolloutProcesses` runs every mutating Meta first-start→HashiCorp Step as a separate current `compactfs` ELF invocation. Nine product processes reach prepared→fencing→starting→target_confirming→release_pending→serving with real stop/fence/start/confirm hooks; canonical CLI inputs and an admin-only identity file are materialized, and records carry `driver=product-elf`. OPEN: Auth-service conversion, real started-rollback CLI lifecycle, cross-host networking, physical power loss, complete operator drain and formal performance. See [record](../../docs/migration-rollout-product-elf-20261208.md).

2026-12-08 CLOSED scoped RAID/EC Local-directory replacement: real `backend.Local` member trees now pass the online replacement gate for raid1/5/6/10/50/60/ec in online and quiesced windows. The replaced tree is renamed aside, the member path returns empty, a write selecting it fails closed with no visible record, unaffected stripes continue, degraded reads work, foreground `Repair` restores superblock and shards, and reopening the same directories reads seed plus rebuilt objects. OPEN: physical hot-swap/device failure, real IO errors, torn writes, background rebuild/reshape, degraded writes, cross-host and power loss. See [record](../../docs/array-local-member-directory-replacement-20261208.md).

2026-12-08 NOTE (evidence scope correction, not a fix): the current 4 KiB direct-write micro (2.47 ms/op, 982 KB/op, 2,479 allocs/op) runs its three Data replicas on `backend.NewMemory()` over loopback RPC with only metadata in local bbolt, so it contains no data-disk fsync and must not be cited as a durability or group-commit baseline. CPU profile at this HEAD: JSON encode cum 16.58%, GC background mark cum 14.97%, `core.ExternalVersion` cum 9.63%, with at least three version hashes per commit. OPEN: real-disk Data variant, control-plane segmentation, group commit justification, formal performance. See [review](../../docs/multiwriter-five-track-review-563f5d75-20261208.md).

2026-12-08 CLOSED scoped availability defect: a replaced member tree that was removed underneath a live process no longer wedges rebuild on a stale durable-directory cache. `AcquireOwner` and `put` retry exactly once after `os.ErrNotExist` by dropping the cache entry, recreating and re-syncing the directory; other error classes are unchanged. Real Local regressions cover put, owner acquire/release, and a 4-member RAID5 tree wipe with fail-closed write, degraded read, Repair, successful retry and reopen. OPEN: physical hot-swap, real IO errors, torn writes, background rebuild, degraded writes and power loss. See [record](../../docs/local-directory-cache-member-replacement-20261208.md).

2026-12-08 CLOSED scoped RAID/EC rebuild-window write gate: with one member replaced online (array process keeps running, member returns empty), a write selecting that member fails with `ErrArrayUnavailable` and no member exposes a record; writes on stripes that exclude the member continue; pre-existing objects remain degraded-readable; after foreground `Repair` recreates the superblock the same write succeeds and every selected member holds its shard. Covered for raid1/5/6/10/50/60/ec; raid0 excluded as unrecoverable on single member loss. OPEN: physical device failure/hot-swap, real IO errors, torn writes, background rebuild/reshape, degraded writes and power loss. See [record](../../docs/array-online-member-rebuild-write-gate-20261208.md).

2026-12-07 CLOSED scoped: started-rollback End now recovers when Authority durably removed the exact operation token but the coordinator crashed before replacing a `quarantine_partial` checkpoint. Only an exact token-absent End result with the unchanged immutable fence digest advances `hold_ended`/`closed`; Begin/End and quarantine are not replayed. Completed member IDs must exactly equal the target proof member set at `quarantine_partial`, `hold_ended` and `closed`; the durable helper rejects an empty-member closed checkpoint. A validated `closed` checkpoint is rechecked locally against its retained target proof and durable rollout state before operation/runtime/credential loading or Authority access; drift still fails closed. OPEN: real product target-process CLI lifecycle, cross-host networking, physical power loss, cross-directory atomicity and formal performance. See [record](../../docs/migration-rollout-end-crash-recovery-20261207.md).
2026-12-08 CLOSED scoped: public state-8 activation readback no longer forces the historical activation cut to remain the live application cut forever. Exact matching before any grant still applies; an exact planned serving authorization then permits only a monotonic continuation with unchanged identity/bootstrap and no pending/regressed application or domain watermarks. Real three-process Auth/Meta tests, including Auth business advancement after a partial grant, pass. OPEN: cross-host networking, physical power loss, complete operator drain, production conversion, full started-rollback and formal performance. See [record](../../docs/migration-rollout-activation-readback-continuation-20261208.md).


2026-12-07 CLOSED scoped: `PersistStartedRollbackTargetProofCheckpoint` now treats `target_stopped` and later checkpoints as terminal without a live Authority Begin response, while binding the target proof IDs/token/fence/map digests to durable intent and requiring the retained canonical digest to match. `owner_drained` still requires live validation. OPEN: real product target-process CLI lifecycle, cross-host networking, physical power loss, cross-directory atomicity and formal performance. See [record](../../docs/migration-rollout-target-terminal-retry-20261207.md).

2026-12-07 CLOSED scoped: `PersistStartedRollbackOwnerProofCheckpoint` now treats `target_stopped` and later checkpoints as terminal without a live Authority Begin response, while still binding owner proof IDs/token/fence/service to durable intent. `owner_drained` retries still require live validation; malformed or foreign proofs fail closed. OPEN: real product target-process CLI lifecycle, cross-host networking, physical power loss, cross-directory atomicity and formal performance. See [record](../../docs/migration-rollout-owner-terminal-retry-20261207.md).

2026-12-07 CLOSED scoped old/current evidence: source `d06f8e03` completed 2×(1,000/10,000) on disk4 within the 687,398/1,000,000 conservative floor; producer and independent verifier passed 18 checks/26 artifacts with zero stage failures. OPEN: shared-host absolute throughput is not a formal performance target, and cross-host, physical power loss, multi-writer scaling, HashiCorp production hand-off and full started rollback remain unqualified. See [record](../../docs/old-singlewriter-d06f8e03-2x2-qualification-20261207.md).

2026-12-07 CLOSED scoped: started-rollback operation artifacts now require exact lower-case hex migration ID/token/fence identity before any remote call, with focused malformed-input negatives. OPEN: real product target-process CLI lifecycle, cross-host networking, physical power loss, cross-directory atomicity and formal performance.

2026-12-07 CLOSED scoped: `started-rollback-owner-proof` CLI preflight now requires `started-rollback-checkpoint` before any Authority RPC, with a focused missing-input negative test. OPEN: real product target-process CLI lifecycle, cross-host networking, physical power loss, cross-directory atomicity and formal performance.

2026-12-07 CLOSED scoped same-host network row: source `372a263f` rebuilt ELF passed Meta veth/iptables and Auth product netns normal/race on disk4. OPEN: cross-host networking, physical power loss, remote peer receipt, complete target-process started-rollback CLI and formal performance.

2026-12-07 CLOSED scoped: a target proof retained before its checkpoint write can be retried without target Stop/Wait only when current completion evidence and every inventory digest reproduce the exact retained proof. OPEN: real target-process CLI lifecycle, cross-host networking, physical power loss, cross-directory atomicity and formal performance.

2026-12-07 CLOSED scoped: validated `closed` started-rollback checkpoints are terminal and idempotent without a live Authority result; End helpers validate local state/checkpoint binding before remote observation. OPEN: real product CLI lifecycle, cross-host networking, physical power loss, cross-directory atomicity and formal performance.

2026-12-07 CLOSED scoped: staged started-rollback End can resume a retained `hold_ended` checkpoint to `closed` after exact token-absent validation, without repeating End or target/quarantine work. OPEN: real product CLI lifecycle, cross-host networking, physical power loss, cross-directory atomicity and formal performance.

2026-12-07 CLOSED scoped: `started-rollback-end` now requires complete quarantine coverage, executes authenticated End under the exact owner barrier, recovers only token-absent response loss, and persists hold_ended/closed. OPEN: real product CLI rehearsal, cross-host networking, physical power loss, cross-directory atomicity and formal performance.

2026-12-07 CLOSED scoped: `started-rollback-quarantine` now reloads exact target/Authority/inventory roots, quarantines pending target proof members under the active hold, and persists `quarantine_partial` without End. OPEN: End/EndStatus finalization, complete CLI rehearsal, cross-host networking, physical power loss and formal performance.

2026-12-07 CLOSED scoped: `started-rollback-target-proof` now requires active exact operation plus owner_drained proof, runs explicit target Stop/Wait/stopped-marker/inventory, checks completion inventory against durable intent, and persists target_stopped with no-replace proof. OPEN: quarantine, Authority End/EndStatus, complete CLI rehearsal, cross-host networking, physical power loss and formal performance.

2026-12-07 CLOSED scoped: `started-rollback-owner-proof` now re-enters an active Authority hold with the exact durable token, validates authenticated owner evidence and identity, retains no-replace proof/evidence artifacts, and persists the owner_drained checkpoint. OPEN: target stop, quarantine, Authority End/EndStatus, full CLI rehearsal, cross-host networking, physical power loss and formal performance.

2026-12-07 CLOSED scoped: current HEAD `2ee1c541` Meta/Auth product netns normal/race reruns passed with binary-bound evidence. OPEN: full owner/target/quarantine/End lifecycle, cross-host networking, physical power loss and formal performance.

2026-12-07 CLOSED scoped: product-owned preparation now binds live Authority fence/Begin and the rollback inventory digest into durable HoldStarted through an explicit action. OPEN: real owner proof, target stop helper, quarantine/End rehearsal, cross-host, power-loss and formal performance.

2026-12-07 CLOSED scoped: authenticated OwnerDrain status now detects an active durable operation and replays exact-token Begin, restoring the Meta/Auth owner barrier after coordinator restart; malformed token-without-operation status rejects. OPEN: product-owned full started-rollback lifecycle, cross-host networking, power-loss and formal performance.

2026-12-07 CLOSED scoped: Meta/Auth test waiters now reject multiple reachable active-ready leaders and Term/LeaderID disagreement while retaining excluded/unreachable census members; focused normal/race negatives pass. CLOSED scoped: source commit `ce2a05ca` real disk4 Meta veth/iptables and Auth product netns normal/race reruns passed. OPEN: complete owner/target rollback lifecycle, cross-host networking, physical power loss and formal performance.

2026-12-07 CLOSED scoped: operation/intent generator retains a canonical operation artifact across Begin response loss, retries the same token, and binds live Begin to durable HoldStarted. OPEN: owner-drain proof producer, real target helpers, complete CLI lifecycle, cross-directory atomicity, cross-host, power-loss and formal performance.

2026-12-07 CLOSED scoped: live Authority Begin responses can now bind exact operation/fence identity into durable started-rollback intent without offline bbolt reopening. OPEN: product-owned token/operation artifact generator, owner/target proof producers, full CLI lifecycle, cross-host, power-loss and formal performance.

2026-12-07 CLOSED scoped: started-rollback batch quarantine removes repeated per-member manifest/inventory scans within one attempt and retains fresh validation on every retry; per-member fallback remains. OPEN: product-owned artifact generation, cross-directory atomicity, complete CLI lifecycle, cross-host, power-loss and formal performance.

2026-12-07 CLOSED scoped: runtime-descriptor Cancel/Wait helpers are canonicalized and SHA-256 checked at load and before each invocation; missing or replaced files fail closed. OPEN: exec-FD pinning, product-owned owner/target artifact generation, complete CLI lifecycle, cross-host, power-loss and formal performance.

2026-12-07 CLOSED scoped: current HEAD Meta/Auth HashiCorp netns/veth product gates pass normal/race with majority/fencing/recovery and target-stop inventory. OPEN: cross-host, power-loss, complete started-rollback lifecycle and formal performance.

2026-12-07 OPEN BLOCKER: complete started-rollback CLI rehearsal cannot start until real durable intent/hold, owner proof, conversion receipt, Authority End/EndStatus, target admin/helper and quarantine artifacts exist. Existing fixtures are insufficient; synthetic no-op evidence is forbidden.

2026-12-07 OPEN: started-rollback CLI now overlaps independent target Stop/completion callbacks behind four workers, but complete product lifecycle evidence (real owner proof, Authority End, quarantine, cross-directory retry), cross-host, power-loss and formal performance remain open.

2026-12-07 CLOSED scoped: backup restore readiness test no longer lets race scheduling expire its 30ms-heartbeat fixture lease during the first mutation window; lease-expiry failover remains separately unqualified.

2026-12-07 CLOSED scoped: backup restore E2E waits for live Data health, self-consistent Meta leader/voting status and a 50ms stable term before its first mutation. This removes a local registry/lease startup race; it does not qualify cross-host, power-loss or formal performance.

2026-12-07 CLOSED scoped: continuous Data registration failures no longer flood stderr; one-second per-goroutine windows retain first/final diagnostics and report suppressed count. This is a diagnostic overhead fix only; formal performance and cross-host evidence remain open.

2026-12-07 Current-HEAD Meta product veth/iptables normal and race reruns pass, closing no new scope beyond same-host network isolation. Started-rollback product lifecycle, cross-host and power-loss remain open.

2026-12-07 已修复并待提交：Auth 产品三进程 target-stop 在 race 中曾因“响应入队后进程关闭 listener、writer 尚未写完”读到 EOF。新增 response-written 生命周期门槛后，disk4 normal/race 均通过；仍只算同宿主本机 writer 边界，不能替代跨机/掉电证据。

2026-12-07 CLOSED nested credential path gap: started-rollback admin config files reject symlink escape before loading. Full product lifecycle, cross-host and power-loss remain open.

2026-12-07 CLOSED credential identity gap: started-rollback CLI rejects Authority/target admin configs whose cluster ID differs from the target manifest before dialing. Full product lifecycle and cross-host/power-loss issues remain open.

2026-12-07 CLOSED scoped CLI assembly gap: `migration-rollout started-rollback` now composes the explicit runtime builder and quarantine adapter from canonical operation/proof files and complete per-member endpoint/admin/request/Cancel/Wait descriptors. Remaining issue is real product three-member CLI qualification and physical/cross-host evidence; old step/rollback behavior remains unchanged. See [record](../../docs/migration-rollout-started-rollback-cli-20261207.md).

2026-12-07 CLOSED scoped quarantine-adapter gap: started rollback can now bind exact HashiCorp target/Authority identity, durable rollback inventory and explicit root maps before validating each stopped zero-write non-serving member proof; the strict Authority helper performs complete preflight and idempotent partial retry. Remaining issue is production CLI lifecycle/End wiring; this same-host callback fixture is not cross-directory atomic, cross-host or power-loss evidence. See [record](../../docs/migration-rollout-hashicorp-quarantine-adapter-20261207.md).

2026-12-07 CLOSED scoped: explicit runtime builder target ordering is exercised through authenticated HTTP for three members with marker reloads and shared inventory. OPEN: product target process lifecycle, CLI assembly, quarantine/End integration, cross-directory, cross-host, power-loss and formal performance.

2026-12-07 CLOSED scoped: runtime builder refuses inferred or incomplete Authority/target lifecycle inputs before any dial. OPEN: server CLI assembly, owner proof/quarantine effects, cross-directory atomicity, cross-host, power-loss and formal performance.

2026-12-07 CLOSED scoped: factory `OwnerDrainSource` now binds OwnerDrain and End to one exact Begin/End source and refuses explicit callback mixing; Begin remains caller-supplied because executor API omits operation. OPEN: target Stop/inventory/quarantine, CLI assembly, cross-directory, cross-host, power-loss and formal performance.

2026-12-07 CLOSED scoped: `MigrationAuthorityOperationRPC.OwnerDrainCallback` validates exact operation identity and scopes the callback whose authenticated remote Begin/End retain Meta/Auth mutation barriers; normal/race ordering tests pass. OPEN: production command assembly, target lifecycle/readback/quarantine, cross-directory atomicity, cross-host, power-loss and formal performance.

2026-12-07 CLOSED scoped: current HEAD `cee6700d` has fresh normal and race same-host Authority, Auth product and Meta product netns/iptables isolation passes. OPEN: cross-host, power-loss, weighted conversion, owner drain/Authority End/quarantine and formal performance qualification.

2026-12-07 CLOSED scoped: `ParallelComplete` can overlap independent target completion publication behind four workers with deterministic join/error ordering and path-overlap refusal. OPEN: production CLI assembly, owner drain/quarantine/End, cross-host, power-loss and formal performance.

2026-12-07 CLOSED scoped: the transition-boundary refusal test matrix reuses one real weighted fixture through cloned configuration maps, preserving per-case refusal and no-side-effect checks. This does not close production lifecycle, cross-host, power-loss, or formal performance acceptance.

2026-12-06 CLOSED scoped: additive stop-all-then-inventory now separates target-owned Stop from caller-owned Complete and retries stopped members without redial. OPEN: production CLI assembly, inventory freshness, Authority End/quarantine, serving, cross-host, power-loss and formal performance.
2026-12-06 CLOSED scoped: valid stopped-marker recovery no longer requires live Cancel/Wait callbacks and still rejects accepted-only or mismatched state. OPEN: inventory freshness, quarantine/End, serving, cross-host and power-loss.
2026-12-06 CLOSED scoped: target-owned clean-Run-return stopped marker and accepted-digest recovery now fail closed on accepted-only, malformed or mismatched markers. OPEN: inventory freshness, full-member stop-all ordering, Authority End/quarantine, serving, cross-host, power-loss and formal performance.
2026-12-06 CLOSED scoped: accepted-marker publication rejects canonical intent paths from another target directory. OPEN: target-owned stopped marker/owner recovery, callback delivery, Stop/Wait, inventory, Authority End, cross-host and power-loss qualification.
2026-12-06 OPEN gate: accepted-only target-stop recovery must fail closed unless the target owns durable stopped evidence or the supervisor has a real `RecoverAccepted` query for the same target. Writing a coordinator receipt after `Wait` cannot remove the Wait→publish crash window; no receipt API or two-phase set was added.

2026-12-06 OPEN: a full-member stop-all-then-inventory path lacks a versioned durable accepted/stopped receipt. The discarded in-memory two-phase attempt could redial an already stopped target after a crash between wait and final completion publication; current `HashiCorpTargetStopInventorySet.Run` remains per-member stop→wait→inventory only.

2026-12-06 CLOSED scoped: the strict executor factory now accepts the typed manifest-bound stop/inventory set as exactly one evidence source and passes its canonical records to the proof adapter. OPEN: authenticated Meta/Auth/server lifecycle assembly, owner drain/quarantine/End integration, cross-directory atomicity, cross-host, power-loss and formal performance.

2026-12-06 CLOSED scoped: `HashiCorpTargetStopInventorySet` now requires an exact validated manifest supervisor set, strict inventory, canonical intent/completion bindings and deterministic member order; manifest mutation after construction no longer changes the set. OPEN: factory/product CLI wiring, owner/target quarantine/End assembly, cross-directory atomicity, cross-host, power-loss and formal performance.

2026-12-06 CLOSED scoped: Authority HashiCorp netns/veth partition tests now prove isolated processes remain alive before stale/rejected-operation interpretation. OPEN: cross-host network, physical power loss, production lifecycle and formal performance.

2026-12-06 OPEN production assembly blocker: prepublishing only `hashicorp-target.json` causes real Auth product startup to reject the directory because the Authority migration manifest is missing; no leader forms. Need the valid migration-manifest/target-manifest/engine-open chain before inventory. No PASS; cross-host, power-loss and formal performance remain OPEN.

2026-12-06 OPEN real product blocker: Auth three-member Stop→batch inventory reached strict local Inspect but ordinary shared `raft:<GroupID>` identities conflict with unique target-manifest `PeerNodeID` and strict state matching. No completion PASS; requires versioned identity binding or manifest-selected product startup. Cross-host, power-loss and formal performance remain OPEN.

2026-12-06 CLOSED scoped: an explicit generic set builder now binds caller-supplied state directories to the deferred batch reader without path inference. OPEN: opt-in authenticated Meta/Auth three-member assembly, live target post-stop readback, owner drain/quarantine/Authority End, cross-directory atomicity, cross-host, power-loss and formal performance.

2026-12-06 CLOSED scoped: batch inventory now performs one strict local target-state scan after all stopped markers and reuses its digest across completions; retries skip existing completions. OPEN: authenticated Meta/Auth reader assembly and live post-stop readback, owner drain/quarantine/Authority End, cross-directory atomicity, cross-host, power-loss and formal performance.

2026-12-06 CLOSED scoped: the typed started-rollback factory now enforces stop-all-before-inventory and rejects accepted-only/missing stopped markers even when completion files exist. OPEN: authenticated Meta/Auth inventory-reader and CLI assembly, owner drain/quarantine/Authority End integration, cross-directory atomicity, cross-host, power-loss and formal performance.

2026-12-06 CLOSED scoped: `NewHashiCorpStartedRollbackExecutor` now fail-closes missing lifecycle callbacks and non-exact HashiCorp manifest completion/intent maps, and runs the supplied target stop/inventory callback before canonical marker loading. OPEN: production callback assembly in Meta/Auth/server CLI, target lifecycle/readback semantics, quarantine/End integration, cross-directory atomicity, cross-host, power-loss and formal performance.

2026-12-06 CLOSED scoped: `StartedRollbackExecutor` now loads exact HashiCorp manifest-bound completion and intent directory maps and routes them through the existing completion proof adapter. Missing, extra, swapped, partial, ambiguous, and weighted-target map sources fail closed. OPEN: authenticated target stop/readback and inventory production, quarantine/End integration, cross-directory atomicity, cross-host, power-loss and formal performance.

2026-12-06 CLOSED scoped: started rollback executor now compares the completion-derived target member set with the durable HashiCorp manifest ID/digest before checkpointing. OPEN: per-member identity/readback, owner/target lifecycle, quarantine/End assembly, cross-directory atomicity, cross-host, power-loss and formal performance.

2026-12-06 CLOSED scoped: fixed per-member completion directories now load through symlink-safe canonical Authority markers before proof assembly. OPEN: authenticated live inventory production, owner/target lifecycle, quarantine/End assembly, cross-directory atomicity, cross-host, power-loss and formal performance.

2026-12-06 CLOSED scoped: `StartedRollbackExecutor` can consume exactly one strict target proof source, including canonical completion markers with caller-supplied inventory/frontier evidence, before checkpointing. OPEN: production owner/target lifecycle assembly, authenticated live readback, quarantine/End integration, cross-directory atomicity, cross-host, power-loss and formal performance.

2026-12-06 CLOSED scoped: completion markers can now be assembled into a canonical started-rollback target proof with exact member/intent bindings and deterministic aggregate inventory evidence. OPEN: production owner/target lifecycle assembly, authenticated live readback, quarantine/End integration, cross-directory atomicity, cross-host, power-loss and formal performance.

2026-12-06 CLOSED scoped: the offline materialization package now has a versioned no-replace checkpoint binding plan/checkpoint, seed, sidecar bundle and target identity. OPEN: weighted WAL/native conversion, real Node.Start/readback executor, owner fence/drain, serving promotion, cross-directory, cross-host, power-loss and formal performance.

2026-12-06 CLOSED scoped: MetaServer/AuthServer now expose an optional TargetStopHandler and pass it through Run to the authenticated migration-admin route; nil remains unavailable and focused normal/race forwarding passes. OPEN: external supervisor lifecycle, target stop/readback, Authority hold end, serving authorization, cross-host, power-loss and formal performance.

2026-12-06 CLOSED scoped: create-batch request/reply duplicate checks no longer allocate short-lived maps; K<=8 and strict error behavior are preserved. OPEN: end-to-end Files throughput gap, cross-host, power-loss and formal performance qualification.
2026-12-06 CLOSED scoped: `migration-authority-seed sidecar` now rejects a non-directory or unusable bundle parent before publishing member sidecars. OPEN: races after preflight, cross-directory atomicity, target lifecycle, cross-host, power-loss and formal performance.

2026-12-06 CLOSED scoped: StartedRollbackExecutor now finalizes a durable ended hold through authenticated EndStatus and advances a previously completed quarantine checkpoint to closed; closed retries are idempotent. OPEN: production owner drain/target Stop-readback integration, cross-directory atomicity, cross-host, power-loss and formal performance.

2026-12-05 OPEN: `MigrationStartedRollbackIntent` now provides a durable source-fence/token checkpoint and blocks legacy consumers, but no production executor exists for Meta/Auth owner drain, target member Stop/readback, partial-grant quarantine retry, or EndMigrationOperation. The caller-owned hold must remain active until that future executor completes; cross-directory atomicity, cross-host and power-loss qualification remain absent. See [record](../../docs/migration-rollout-started-rollback-intent-20261205.md).
2026-12-05 CLOSED scoped: Meta/Auth operation-hold begin/end RPC dispatch is now wired through authenticated product paths. OPEN remains the lifecycle proof gap: no owner drain lease, target stopped/accepted-writes proof, started rollback executor, cross-directory atomicity, cross-host or power-loss qualification. See [record](../../docs/authority-operation-hold-product-route-20261205.md).
2026-12-05 CLOSED scoped: started intent cannot self-claim or rebind an ended operation hold. OPEN: durable End ACK-loss observation/finalization and full owner/target rollback executor.
2026-12-05 CLOSED scoped: End ACK-loss observer proves only source token removal plus unchanged base fence digest and persists `hold_ended`; OPEN: owner drain, target stop/readback, per-member quarantine, final closed state, cross-directory atomicity, cross-host and power-loss.

2026-12-05 CLOSED scoped: current d54fde02 Auth HashiCorp and weighted netns/veth gates pass normal with minority writes rejected and exact cut/head unchanged before/after; OPEN cross-host, power-loss, operator drain/fence, WAL/native conversion, started rollback and formal performance. See [record](../../docs/auth-netns-minority-cut-d54fde02-20261205.md).

2026-12-05 CLOSED scoped: state8 release checks the durable source fence before each member grant and stops on drift without publishing later members or complete; prior grants remain durable. OPEN: check-to-publish is still a TOCTOU window; no Authority operation token/hold, started rollback, cross-directory atomicity, cross-host or power-loss qualification exists. See [record](../../docs/hashicorp-serving-release-fence-recheck-20261205.md).

2026-12-05 CLOSED scoped: whole-transition collector no longer fails a fixed leader solely for a transient explicit `CodeUnavailable`, and legal read-barrier-only history changes no longer create a false drift failure; application/history mutations still fail closed. OPEN: real production engine switch still lacks multi-member WAL/native materialization, operator drain/fence, serving/started rollback, cross-directory atomicity, cross-host and power-loss qualification. See [record](../../docs/hashicorp-whole-transition-read-window-retry-20261205.md).

2026-12-05 OPEN: pre-start source capture is now plan/checkpoint-bound and drift fail-closed, but production Authority switch still lacks the real multi-member WAL/native materialization and started fenced rollback path. Cross-directory atomicity, cross-host and power-loss remain unqualified. See docs/hashicorp-prestart-source-capture-20261205.md.

2026-12-05 OPEN: MigrationRollout v11 source-capture + scoped first-start/state8 binds immutable evidence and rejects drift, but it does not close production engine switch. Operator drain/fence, weighted WAL/native conversion, started fenced rollback, cross-directory atomicity, cross-host and power-loss remain unqualified. See docs/migration-rollout-source-capture-firststart-20261205.md.

2026-12-05 CLOSED scoped：pre-start rollback 不再因第一次 seed/root rename 或 parent Sync 后 destination 缺失而无法重试；选中 destination/quarantine 副本先做完整 immutable 校验，现有逐目录 helper 负责幂等恢复。OPEN：跨目录事务、started rollback、Node.Start、WAL/native conversion、operator drain/fence、serving grant、跨机、掉电和正式性能。

2026-12-05 CLOSED scoped：`migration-authority-first-start` CLI 已接入 prepare/inspect/rollback，严格加载 source/target/receipt/seed/bundle/member maps 并委托 Authority pre-start executor；命令只覆盖离线 package 边界。OPEN：root/seed materialization、WAL/native conversion、Node.Start、operator drain/fence、serving grant、跨目录事务、started rollback、跨机、掉电和正式性能。

2026-12-05 CLOSED scoped：Authority pre-start package plan/checkpoint 对已有 root/initializing seed/sidecar/bundle 做 exact source fence/membership、canonical digest 与 drift/fork fail-closed，未启动 rollback 在 rename 前拒绝 opened/completed/authorized marker，并按 nested seed→Authority root 顺序 quarantine。OPEN：它不创建 root/seed、不转换 weighted WAL/native、不执行 Node.Start、operator drain/fence、跨目录事务、started rollback、跨机、掉电或正式性能。见[记录](../../docs/hashicorp-prestart-package-executor-20261205.md)。

2026-12-05 CLOSED test-only：Authority HashiCorp fixture不再固定绑定23001，独立测试二进制不会在migration-fence行为前互相抢占端口。OPEN：仍是同宿主单voter fixture，不构成生产transport、跨机、掉电或性能证据。见[记录](../../docs/authority-fixture-ephemeral-port-20261205.md)。

2026-12-05 CLOSED scoped：Data transfer header在单请求内只decode一次，缓存绑定exact header，变化/损坏立即重解析。OPEN：6.15--6.93us→89.1ns只是局部micro；300次PUT profile 47.66%在syscall，端到端写入仍由持久化成本主导，不能据此关Sync或宣称正式性能/跨机/掉电。见[记录](../../docs/data-request-transfer-cache-20261205.md)。

2026-12-05 CLOSED scoped：request-scoped response secret 现在绑定 HeaderSignature、原始 request 与 exact target/operation/object scope，Data signer 还核对完整 transfer identity；已验证请求被改写或克隆时 signer fail closed，无 context 才走 fresh VerifyCredentials。OPEN：仅请求内认证重复工作与边界修复，不代表端到端吞吐、HashiCorp生产切换、跨机或掉电资格。见[记录](../../docs/request-auth-context-binding-20261205.md)。

2026-12-05 CLOSED scoped：Data request authorization now retains the verified temporary secret per HTTP request and reuses claims for revocation, with standalone signer fallback. Response MAC and transfer/RF3/Sync semantics are unchanged; focused server regression passes. OPEN：仅减少同请求重复 token 解析，不代表端到端吞吐或跨机/掉电资格。见[记录](../../docs/request-mac-direct-fields-20261205.md)。

2026-12-05 CLOSED scoped：`SignRequest` 复用已持有 request fields 与 canonical size text 生成 MAC；fs/cluster normal/race 和 exact-byte 回归通过。OPEN：仅约1.2us→1.0us认证 micro，不代表端到端 old/current、RF3/quorum/Sync 或跨机/掉电资格。见[记录](../../docs/request-mac-direct-fields-20261205.md)。

2026-12-05 CLOSED scoped：Files direct窗口复用immutable chunking policy，normal回归和3×micro通过；OPEN：仅局部CPU，不代表端到端old/current、正式性能、跨机或掉电，HashiCorp生产切换缺口不变。见[记录](../../docs/files-chunking-policy-cache-20261205.md)。

2026-12-05 CLOSED scoped：当前HEAD `e84d0a79` 的2×(1k,10k) old/current 矩阵在disk4完成，floor 687,398，producer/verifier PASS。OPEN：该结果只覆盖同宿主c=1，不能替代跨机/掉电/正式性能；默认3×(1k,10k,100k)仍按floor>1M拒绝。HashiCorp WAL/native、owner drain/fence和started rollback继续OPEN。见[记录](../../docs/old-singlewriter-e84d0a79-2x2-qualification-20261205.md)。

2026-12-05 OPEN：RPC frame encoder reuse 只减少连接 writer 的 JSON 临时分配，保留标准字节、HMAC、quorum/Sync/RF3 边界；523→236 B/op 的 micro 结果不能外推正式性能。HashiCorp production engine switch、operator drain、started rollback、跨机、掉电和正式 old/current 仍未闭合。

2026-12-05 OPEN：完整 production engine switch 仍缺多成员 WAL/native materialization、原子 fenced rollback、全 owner drain 和跨目录事务；RPC micro 优化不关闭端到端写入差距。远端 FSM busy、跨机、掉电和正式性能仍未闭合。
2026-12-05 OPEN：当前 HEAD 3×1,000 old/current 同宿主基线通过，但 write 仍约 0.07624× legacy；没有 encoder 前后端到端 A/B，不能把局部 allocation 改善写成正式吞吐提升。HashiCorp engine switch、跨机、掉电和正式性能仍未闭合。

2026-12-04 OPEN：MigrationRollout v9 source-capture bridge 仅覆盖 unscoped legacy weighted→HashiCorp；scoped service、conversion receipt、first-start/state8 尚未消费 capture，需要独立版本化协议。capture 校验仍是 read-only，未执行 owner drain、WAL/native conversion、serving grant；source fence reread 后副作用 TOCTOU 与 started fenced rollback 仍需 Authority 原子 fenced operation，不能用本地锁替代。

2026-12-04 CLOSED scoped source-capture artifact loading: public bounded loader and strict round-trip pass. OPEN versioned coordinator capture-path/state bridge, source operator lifecycle, started fenced rollback, cross-host, power-loss and formal performance. See[record](../../docs/migration-source-capture-loader-20261204.md).

2026-12-04 CLOSED scoped Authority source-capture binding primitive: exact capture/manifest/source cut, durable weighted membership/fence and native plan ID are checked read-only with real three-voter normal/race evidence. OPEN coordinator capture-path/state versioned bridge, complete source operator lifecycle, started fenced rollback, cross-host, power-loss and formal performance. See [record](../../docs/migration-source-capture-source-binding-20261204.md).

2026-12-04 CLOSED scoped target/release_pending source-fence clear window: durable weighted/HashiCorp fence is reread before Confirm, state8 activation or ResumeServing; real weighted negative normal/race and complete cmd/cluster normal/race pass. OPEN full production transition/readback, partial-grant rollback, operator drain, cross-host, power-loss and formal performance. See [record](../../docs/migration-rollout-target-source-fence-20261204.md).

2026-12-04 CLOSED scoped：当前 HEAD Meta HashiCorp 三 Meta+三 Data iptables/netns 多数派隔离 normal/race 重跑通过，保留旧 writer fencing、stale mutation 拒绝和恢复收敛原始日志。OPEN：完整 source operator/target state8/started fenced rollback、跨机/掉电和正式性能。见 `docs/meta-iptables-network-isolation-616d655a-20261204.md`。

2026-12-04 CLOSED: HashiCorp mTLS `verifyPeer` now exact-matches peer incarnation to local Authority generation before Raft handoff. Real socket and heterogeneous three-process mTLS regressions pass. OPEN items remain product-binary executor/rollback, external fencing, cross-host networking, power loss and default engine switch.
2026-12-04 state8 path binding 已实现：ConfigDigestVersion=2 覆盖恢复/回滚静态路径与三张 per-member map；旧无版本 state8 fail closed 且不自动重绑。见 [记录](../../docs/hashicorp-transition-path-binding-20261204.md)。

CLOSED scoped：Auth checkpoint可用authenticated capture与停止源只读比对 sequence/ReplicationDigest，真实三进程 normal/race通过。OPEN：完整source operator sidecar/target state8/started fenced rollback、正式每矩阵≤1M性能、在线RAID/EC、跨机/掉电。

CLOSED scoped：Meta aligned heartbeat复用已校验原始JSON，漂移/注册仍gate ACK并重编码；normal/race package通过。OPEN：完整source operator/target/rollback、正式每矩阵≤1M性能、在线RAID/EC、跨机/掉电。

CLOSED scoped：weighted Auth 旧 leader 存活的 veth隔离/replacement/stale mutation/水位边界 normal/race通过，重启追赶保持。OPEN：完整source operator/Hashi target/rollback、正式性能完整cap、在线RAID/EC、跨机掉电。

CLOSED scoped：当前Meta HashiCorp真实iptables/netns多数派隔离与恢复/fencing normal/race通过。OPEN：weighted Auth live-stale veth窗口、完整operator/target/rollback、正式性能/1M完整cap、在线RAID/EC、跨机掉电。

CLOSED scoped：old/current coordinator execute 的宽根/allow-any/symlink escape 会在任何 build/workload 前拒绝，57项脚本测试通过。OPEN：完整矩阵预算、正式性能、HashiCorp target/rollback、在线RAID/EC、跨机与掉电。

2026-12-04 CLOSED scoped：Auth原native snapshot→raw checkpoint、实际native ID绑定原cut fence、全三源停止后的native executor/bundle；normal/race/全门禁及资源审计通过。OPEN：完整Meta/Auth source operator/外部全owner drain/此capture启动Hashi目标和state8/started fenced rollback、实际remote FSM换主窗口、正式当前旧新性能完整预算、RAID/EC并发重建/剩余direct/session、跨机掉电。verifier参数化已存在，旧NEXT待办过时；矩阵下限小于100万不证明完整cap。 见[实现与实测](../../docs/auth-authority-source-checkpoint-20261204.md)。

2026-12-04 CLOSED scoped：native-held supported migration public fence/source capture对本地gate/Apply争用明确ErrNotReady/Unavailable，原Auth全callback Apply排空与proof保持；旧同字节5失败、新普通/race各9叶及完整门禁/实际串行产品通过。OPEN：真正远端FSM/换主繁忙窗口、完整source operator/全员native owner drain/raw Auth checkpoint/离线native计划、started fenced rollback、正式当前旧新性能、RAID/EC重建/剩余direct/session、跨物理机/物理掉电。generic RPC失败不能推断fence未提交；本步无性能矩阵。 见[修复与实测](../../docs/authority-migration-quiesce-lock-order-20261204.md)。

2026-12-04 CLOSED scoped：认证source capture+membership v2实际group绑定，生产CLI/3Meta+RF3/3Auth串行capture→业务推进→旧cut拒绝→fresh fence→停后fresh leader AtSource，1728输入五门禁和两组独审通过；原失败保留。OPEN：完整source operator/全员native drain/raw Auth checkpoint/离线native计划串接；Auth现有quiesce持native applyMu再进Authority与FSM反序仅静态风险，尚未复现或排除，不能称并发资格；busy availability、started fenced rollback、正式性能、在线重建/剩余门禁、跨物理机/掉电。100万限制用户已明确为每个独立基准矩阵，不能再用历史累计账本要求重复澄清；本步未跑基准。 见[实现与实测](../../docs/weighted-source-capture-20261204.md)。

2026-12-04 实际Files proof递归namespace RLock/queued writer死锁已复现并修复；主门禁与范围见报告。新scope只是local callback生命周期，不关闭session/handle/lease/cleanup；完整source capture/operator与membership cluster/group分离、started fenced rollback、正式性能与物理验收仍OPEN。source私稿未集成/执行，不可宣称生产捕获已完成。见[记录](../../docs/files-quiesce-proof-writer-lock-20261204.md)。

2026-12-04 已新增phase-boundary真实coordinator OS SIGKILL回归，测试范围仅public Step/Status返回及磁盘phase核对之后，不能闭合Step内/Sync/grant中途或物理故障。source真实operator仍OPEN：现Step先需prefenced receipt/seed再Stop/Fence；planner不能抢live bbolt/native锁，fence需预绑定最终native ID，Files.Quiesce不关闭所有session/handle。需实际认证capture→原cut fence→Stop/Wait的完整producer/consumer。started fenced rollback、busy capture、当前正式性能、跨物理机/掉电仍OPEN。 见[进程恢复与实测](../../docs/hashicorp-coordinator-process-recovery-20261204.md)。

2026-12-04 state8显式lane已用真实目标Meta/Auth公开Step越过原post-activation live inventory冲突，旧1..7不自动迁移；focused正常已通过，主门禁结果见本步记录。OPEN：Meta源service-quiesce夹具、stopped-source native drain、单leader grant前缀并非发布SIGKILL、coordinator未做进程kill、繁忙Meta采集、started fenced rollback、closed后源推进Status、正式当前ELF性能、跨物理机/物理掉电。 见[实现与实测范围](../../docs/hashicorp-rollout-initialization-transition-20261204.md)。

2026-12-04 CLOSED仅本地activation intent缺失：原inventory raw/semantic/hold时间固定、可见Sync失败/部分release原字节恢复及合法业务/换主/冷恢复。OPEN原MigrationRollout激活后全inventory读回冲突：本步未接state8/whole-proof serving/release_pending/fresh-fenced rollback，旧coordinator不能因此宣称已修复。正式性能、在线RAID故障、跨物理机/掉电仍OPEN。 见[实现与实测记录](../../docs/hashicorp-activation-transition-intent-20261204.md)。

2026-12-04 CLOSED scoped：authenticated whole-target初始化采集+原source/seed/全员identity/首leaderraw锚/末leader语义验证；修复fullretry再造barrier导致首follower Last=Commit+1的真实追赶循环。OPEN：生产coordinator原activation后raw-raft.db读回冲突、原inventory/activation intent/state8/proof5/release_pending、真实operator drain/fence与started fenced rollback、busy捕获、正式old/current文件性能、在线RAID/EC重建写入/剩余门禁、跨机与物理掉电。新proof尚未接授权，旧真实plan仍opaque fixture，不能提升整体完成状态。 见[实现与实测记录](../../docs/hashicorp-whole-initialization-transition-20261204.md)。

2026-12-04 CLOSED scoped 本地 leader/member 同窗effects+完整seed后控制历史+原rawtree+protocol2 no-attempt producer与actual RPC/CLI。首轮目录framing FAIL保留并修复，全部主门禁/真实产品/资源读回通过。OPEN authenticated whole-target proof consumer、原coordinator activation后raw raft.db readback冲突、新显式release_pending接线与fresh-fenced rollback；busy frontier保守拒绝、正式old/current性能、在线RAID/EC重建写入/剩余门禁、跨物理机/真实掉电未闭合。后seed历史不覆盖source之前control，configured producer/selfSHA不是签名，不能防特权整体删除/旧seed恢复。 见[实现与真实验证](../../docs/hashicorp-initialization-transition-capture-20261204.md)。

2026-12-04 本地seed-history最小控制缺口已新增严格入口，但尚未联到product/member DTO、RPC/CLI或whole-target consumer；retention导致seed/日志缺失时只能Unavailable。源之前clear/history、原staging文件未被替换及producer签名均不作保证；完整coordinator、性能/跨机掉电仍OPEN。 见[实现与真实回归](../../docs/hashicorp-seed-history-verification-20261204.md)。

2026-12-04 OPEN：注册cohort C1首轮wall实增12.156532%，仅符合预先≤15%的诊断界限；错峰/单例请求未证明收益。active Meta、默认5s/实际Data心跳、文件吞吐/正式old-current矩阵、whole-target控制历史与consumer、coordinator完整切换及fenced rollback、在线重建写入/剩余门禁和跨机/掉电仍OPEN。 见[实现与固定A/B记录](../../docs/meta-registration-cohort-20261204.md)。

2026-12-04 OPEN：完整控制历史与 whole-target verified consumer、原 coordinator raw raft.db readback、durable release_pending 串联及 started fenced rollback；busy capture、正式 old/new 性能、在线重建写入和物理资格仍未闭合。新增 origin/intent 仅覆盖受支持 publisher；特权删除全组文件、恢复旧 seed不在保证内。首次 capture 计数兼容 FAIL 原件必须保留。 见[实现与实测记录](../../docs/hashicorp-serving-authorization-history-20261204.md)。

2026-12-04 OPEN：真实Meta高频40ms×3 Data heartbeat约75Raft barrier/s，成员Last长期领先Commit/Applied一条，完整稳定frontier采集可保守拒绝；正面测试显式暂停仅自有Data心跳，不能授busy可用性或operator drain资格。另仍OPEN原coordinator raw-raft.db读回、全员语义proof/控制历史/serving consumer、v6完整迁移和fenced rollback、正式old/new性能/在线重建写入/剩余门禁与跨物理机/真实掉电。 见[接口与实测记录](../../docs/hashicorp-member-state-capture-20261204.md)。

2026-12-04 CLOSED scoped 本地 immutable release intent/partial grant retry：先 Sync完整plan，逐成员固定原grant并Sync，错误可留partial，业务/换主/冷恢复后Resume保持原proof/time/Complete；实际普通/race/全仓/vet/build及资源审计通过。OPEN 全员外部证明验证、原v6/coordinator读回接线、完整held/control历史与fenced rollback。新 API 信任operator的opaque proof验证声明，实际产品使用fixture，不能据此宣称完整HashiCorp生产切换或性能/跨机/掉电通过。 见[执行与实测记录](../../docs/hashicorp-serving-release-plan-20261204.md)。

2026-12-04 CLOSED 仅本地应用效应：Auth 零 tail；Meta 严格 markers/identity/fences。OPEN 全员/follower、控制/held 历史、原 coordinator target readback changed after confirm、durable release intent/部分授权恢复/fenced rollback、正式性能差距/在线 RAID rebuild 写入/物理资格。 见[实测记录](../../docs/hashicorp-initialization-application-effects-20261204.md)。

2026-12-04 Auth native snapshot fixture releases final parent listener copies after all runtime 3→5→6/revocation/digest assertions and before original 8s serial stop/join. Original integrated race join FAIL is retained; logs/source support a backlog path without a failure-time stack. Isolated parent plus 8 test lines normal/race/full/vet/purebuild pass on 1650 frozen inputs; production unchanged, pending effects feature excluded and needs requalification. See [record](../../docs/auth-native-final-listener-release-20261204.md).

2026-12-04 CLOSED scoped actual Meta/Auth active-owner capture, authenticated RPC/CLI and bounded evidence publication; all five main checks and actual product normal/race pass. OPEN all-member/follower producer, allowed-tail classification, original inventory transition consumer and coordinator readback-after-confirm, durable release intent/partial-grant retries/freshly fenced rollback, ordinary/formal performance/RAID rebuild writes/cross-host/power loss. Capture allows existing grants/business tails and cannot authorize serving. Original fixture/compile/race failures and withdrawn candidate remain archived. See [record](../../docs/hashicorp-product-initialization-capture-20261204.md).

2026-12-04 Gateway follower test now retains its replica endpoint before Gateway/Run startup using the existing listener owner; original bind-conflict race FAIL is retained, production unchanged. Isolated parent+one-test affected normal/race/full/vet/pure build pass on1639 frozen inputs. Pending initialization capture was archived and excluded, then must be restored/requalified. See [record](../../docs/metadata-replica-gateway-listener-20261204.md).

2026-12-03 CLOSED scoped scalar/proof/Bootstrap-shared and WAL-only definite preappend error classification: old4FAIL+1positive, fixed normal/race, full main gates0. Existing committed/unknown errors keep original retirement and exact Lease cleanup identities. Fatal unknown guard source-reviewed, no dedicated dynamic fatal fixture. OPEN ordinary/formal throughput gap, actual HashiCorp product-init/all-member transition/release intent/partial-grant retry/fenced rollback, RAID rebuild writes and physical qualifications. See [record](../../docs/authority-weighted-preappend-refusal-20261203.md).

2026-12-03 CLOSED scoped weighted leader lost-ACK/new follower snapshot forward-hint recovery and per-owner no-progress loop: old16 actual HTTP failures, fixed2 reply exact anchor then actual two-voter new quorum/Apply/full convergence/cold reopen,4 bad-hint controls, main normal/race/full/vet/build0. Original v1 timer-lifecycle risk and v2 election fixture FAIL retained. OPEN ordinary/formal throughput gap, Authority definite preappend classification, complete HashiCorp product-init/all-member serving transition/release intent/fenced rollback, RAID rebuild writes and physical qualification. No benchmark or throughput claim. See [record](../../docs/raft-snapshot-forward-floor-20261203.md).

2026-12-03 CLOSED scoped term-conflict scanning into a committed weighted snapshot: old actual16HTTP stuck loop, fixed normal/race catch-up/full FSM/cold reopen and main gates0. OPEN separate below-snapshot leader forward-hint recovery, ordinary/formal performance gap, complete production HashiCorp initdone/whole-member release proof/fenced rollback and physical qualifications. Preserve original unverified-compaction and extra-noop fixture failures; no new throughput or physical claim. See [record](../../docs/raft-snapshot-conflict-floor-20261203.md).

2026-12-03 CLOSED scoped reusable private launch-guard defect with9 Python synthetic controls: precheck check=True/timeout before driver, state-aware fail-closed scan, CLI exec preservesPID/session/signal ownership. No real CompactFS run through guard yet. Original external diagnostic orchestration FAILED: extra root Go scan failed on fuse.test, shell newline still started driver; postrun Z/PPid1/FD0 has no beforestate, so no quiet preflight/overall PASS. Single3989 SDK264 diagnostic integrity/RF3/traces/ownedcleanup verified, original error retained; no benchmark rerun/throughput improvement claim. Formal gap and full production HashiCorp/physical gates remain OPEN. See [record](../../docs/multiwriter-runtime-trace-20261203.md).

2026-12-03 CLOSED scoped linked durable Close waits on unrelated Create topology reader. Old actual2s gate FAIL, original fixed normal/race pass and invalid orphan-predicate move FAIL retained. No new ops/s claim; dirty Sync/orphan/queued topology writers still wait. OPEN ordinary/formal performance gap, complete HashiCorp product-init/whole-member release proof/fenced rollback and physical qualifications. See [record](../../docs/core-linked-close-topology-20261203.md).

2026-12-03 Fused Gate fold REJECTED, not pending integration:71normal/race and1584file/RF3 correctness pass but median+2.985007% below5%. Original Gate/all existing tests restored. OPEN ordinary gap/formal current comparison, safe critical-path optimization, HashiCorp initdone/whole-member proof/release intent/fenced rollback and physical qualifications. See [record](../../docs/files-create-prepare-gate-screen-20261203.md).

2026-12-03 CLOSED scoped weighted ReadBarrier lost wake on a previously skipped peer retiring before failed-round notification capture: real old timeout and fixed focused normal/race prove the scheduling repair, with ordinary-failure backoff retained. All five main gates PASS; preserve original long-TMPDIR full FAIL and unchanged-source recovery. OPEN ordinary throughput gap: clean1a79 small SDK216 profile is not old/new qualification or causal speedup. Whole-member HashiCorp init/release proof and physical blockers remain unchanged. See [record](../../docs/raft-read-peer-retirement-20261203.md).

2026-12-03 Scoped persisted Raft/snapshot/native recovery verification implemented; this does NOT close original production rollout. OPEN: real Meta/Auth initdone, all-member versioned transition proof/consumer, durable release intent/partial-grant retry/fenced rollback/operator route, formal current old/new performance, online RAID rebuild writes and physical qualifications. Local proof can fail for concurrency, limits, missing selected suffix or exact WM snapshot/config anchor; older snapshots only prove current native reconstruction. ControlLogMatched=false cannot prove the original compacted clear log. Preserve actual UTF8/fixture failures and interrupted run. See [record](../../docs/hashicorp-durable-state-verification-20261203.md). Also reject snapshot/FSM/control term regressions even when their individual Raft log anchors were compacted; the actual valid-CRC counterexample and minimal fix are retained.

2026-12-03 CLOSED scoped online native verification gap: full source+committed-tail reconstruction now compares complete current contents, including equal-watermark corruption, across four native owners. Mandatory≤65536record/64MiB predecode charge and zero-on-error/lifecycle tested. Initial canonical-only/abort-clearing candidates actually FAIL valid formats; both exact fixes and final main gates pass, old evidence retained. OPEN: configuration/snapshot FSM payload authenticity and persisted Raft coverage, complete product-ready/transition proof consumer, original coordinator inventory conflict, durable release-intent/partial-grant recovery/fenced rollback. No RPC/CLI exposes the new local verifier and no automatic grants are issued. Full performance/online RAID rebuild/cross-host/power loss remain unfinished. See [online verification](../../docs/hashicorp-online-native-verification-20261203.md).

2026-12-03 CLOSED scoped Meta v2 product mechanism qualification: committed core28+sole test6ff passes actual normal/race and all main gates, including original native-ahead cold recovery. v10 actual minority session.close EOF FAIL remains archived; precise typed EOF cleanup recognizes remote close as unconfirmed, preserves local join/survivor/health/full-cut/readback/authorization/child ownership assertions, and race-v12 repeats EOF then completes recovery. OPEN production blocker: fixture external ProofSet is not verified, original coordinator readback-after-activation remains unfixed, real initialization may legitimately advance cut after Complete, durable release intent before any grants and safe partial-release retry/fenced rollback are absent. Same-host fixture evidence does not close performance/cross-host/power-loss acceptance. See [record](../../docs/meta-hashicorp-first-start-serving-process-20261203.md).

2026-12-03 CLOSED scoped native-ahead cold restart defect: old88ef49b6 bbolt/native real3domain fails8>snapshot4; original actual Meta fails20>seed4. Final recovery retains complete durable history, verifies all4 built-in native participants, strictly replays historical control chains and rejects Capture before real FSM catch-up; exact SIGKILL positive and actual unsafe-rewind negative retained. Final9-package normal/race/fullrepo/vet/build all0. OPEN: selected tail must be continuous and≤65536 records/64MiB, journal≤existing1GiB and Auth image≤32MiB; oversize/missing/corrupt history remains fail-closed and active-fence/old-unfenced snapshot refusal is unchanged. Actual Meta overlay passes all final production source, but final full-source test integration/parent binding remains next. Original coordinator transition/release-intent/fenced rollback/operator, performance and physical qualifications remain OPEN. See [record](../../docs/hashicorp-native-cold-replay-20261203.md).

2026-12-03 CLOSED actual AuthServer.Run v2 held-init/Complete-still-held/operator-grant mechanism normal/race, including signing generation/native revocation, graceful failover, minority refusal and cold recovery. Initial target fixture lacked physical replica identity (actual FAIL); corrected config clones source identity map and supplies dedicated physical keys. OPEN: external whole-transition digest is still a fixture, source uses verified checkpoint-copy fence assembly instead of a full operator handoff, actual v2 Meta startup/post-activation fences are unqualified, and original coordinator activation/readback failure/release-intent/fenced rollback remain unresolved. No new performance/cross-host/power-loss qualification. See [record](../../docs/auth-hashicorp-first-start-serving-process-20261203.md).

2026-12-03 CLOSED source defect in same-live-process HashiCorp first-start re-election: old production real3mTLS case keeps PID772833, loses quorum then returns Leader/Ready term3→4 but Activefalse due Complete no-replace fork. Fix validates/reuses historical chain/bytes after all fresh barriers/callbacks, rejects future-term and missing evidence after prior successful activation, and rechecks tail state. Final focused/main results are in the record. OPEN original coordinator full-inventory activation/readback conflict, verified transition producer/consumer/release intent, full per-service rollout/fenced rollback, performance and physical qualification. This does not claim protection for every metadata-loss window. See [record](../../docs/hashicorp-first-start-live-reelection-20261203.md).

2026-12-03 CLOSED local separation of Authority initialization from product admission: explicit v2 required markers, full-sidecar identity, Meta/Auth/Files entry gates, opt-in v6 all-member staging/resume and rollback refusal are implemented. OPEN actual coordinator activation/readback conflict; operator publisher trusts the caller and does not verify proof-set contents. Current v6 deliberately cannot enter serving or offline-rollback after StartAttempted. Actual v2 product three-process startup, proof/release-pending consumer, fenced rollback, performance and physical qualification remain OPEN. See [record](../../docs/hashicorp-first-start-serving-hold-20261203.md).

2026-12-03 CLOSED Authority owner-observation integration only: real barrier joins FSM, one disk/RAM/head/FSM cut, all native watermark readers, Node store identity/bounds/ownership and complete main gates. OPEN actual activation/readback conflict and product producer/consumer: snapshot coverage/native content/precise initialization suffix/hold-receipt chain/service-ready gates are not supplied by this API. In particular Meta FenceAll/BindAuthorityIdentity run after activation; do not qualify a callback-only proof. See [record](../../docs/authority-hashicorp-runtime-observation-20261203.md).

2026-12-03 CLOSED necessary local consistent-store-observation primitive only: additive owner-side Store/Node API passes strict bounds/realMVCC/cancel/corruptschema/null/layout/owned/config/lifecycle tests and complete main normal/race/fullrepo/vet/build. OPEN actual coordinator activation/readback conflict: new API is not yet a runtime attestation or coordinator consumer, and excludes snapshots/FSM/quorum/serving. Need versioned authorized transition with real product effects and unchanged inventory/tamper/rollback gates. No performance/distributed/physical claim. See [record](../../docs/raftstore-consistent-observation-20261203.md).

2026-12-03 OPEN REPRODUCED first-start coordinator post-activation digest defect: real3process mTLS/public Step permits genuine leader completion then rejects authorized Raft barrier mutation with exact readback changed after confirm; same app/test-domain/static cut and term,phase target_confirming. Earlier native-cut failure is separately CLOSED; new proof is one actual v2 FAIL with strict normal cleanup. No production repair/serving qualification; require consistent owner observation and versioned transition, preserve full inventory/tamper/rollback, account for real product activation effects. See [record](../../docs/migration-rollout-real-activation-readback-20261203.md).

2026-12-03 NOT_ADOPTED prepared cleanup-turnover performance candidate: three-pair scalar median+2.688042%<frozen+5%,2positive; K8guard and complete real-cluster/full-read/RF3/single independent audit/budget PASS. It reduces observed standalone cleanup but does not prove per-file saved ranges or completed provenance. Main retains original scalar path and has no new candidate API. Overall scalar/export gap, new-HEAD formal comparison and full external per-service conversion/activation/rollback remain OPEN, as do cross-host/power loss. See [record](../../docs/files-prepared-turnover-screen-20261203.md).

2026-12-03 CLOSED local native planner rejection of actual32-character Authority journal heads: actual old weighted commit/public planner FAIL, fixed real native executor/readback, compatibility negatives and complete main normal/race/fullrepo/vet/build pass. Legacy64 remains accepted; SHA256/full source cut are unchanged. OPEN: full external per-service conversion/activation/rollback; suspected activation/inventory mismatch is NOT_REPRODUCED because first attempt stopped at this earlier gate, and its test-helper process ownership must be tightened before retry. Prepared-turnover passes isolated correctness but has no A/B result or adoption. No throughput/cross-host/power-loss claim. See [record](../../docs/native-migration-headhash-20261203.md).

2026-12-03 CLOSED scalar create panic permit/planned-token leak: three actual old-source FAIL windows, fixed focused normal/race and complete main Files normal/race/fullrepo/vet/build pass. Unified early ownership defer retains original fail-stop/unknown handling; no format/Sync/quorum/ACK change or new throughput claim. OPEN separate prepared-turnover performance candidate (archive31b/v2 only, not tested/adopted), overall scalar/export write gap and new-HEAD formal comparison. Existing dynamic old/current verifier is implemented; current3×(1k,10k) source budget floor exceeds per-matrix1M, so old qualifications cannot be relabeled current. Full external per-service rollout, half-open/detached recovery, cross-host and physical power loss remain OPEN. See [fix](../../docs/files-scalar-create-panic-ownership-20261203.md).

2026-12-03 CLOSED local redundant native Applied/WAL-suffix completion journal transaction: weighted Meta namespace→writerlease registration saves AuthorityTx3→2 while original nativeSync/quorum/RF3/Close and partial failure/replay boundaries pass real K1/K8 voters, domain failures, local5SIGKILL windows and all final main normal/race/full/vet/build. Fixed same-host scalar whole-file screen median+5.69246%,3/3positive; K8median+0.93210% is secondary. OPEN overall write gap, separate FUSE/Afero/NBD latency, formal old/current/current-ELF throughput and external operator/cross-host/power loss. Named observation budget967395 with full reserve is within990000; every page check ran, but overwritten/transient internal historical write upper remains UNPROVEN. The previous parallel-prepare NOT_ADOPTED and its over-reserve independent audit record are preserved, not retroactively repaired. See [record](../../docs/authority-native-wal-suffix-screen-20261203.md).

2026-12-03 OPEN performance gap: server begin/prepare parallel scheduler failed the original screen (median -0.93936%, 1/3 positive) and is NOT_ADOPTED. All correctness/RF3 checks pass without proving speedup. Frozen-case observation sum846060 plus100000 reserve=946060 excludes the independent terminal rescan: its extra280740 read observations raise the measured large-scan observation subtotal to1126800 (1226800 including reserve), exceeding the complete observation model before any uncounted control-file reads. Logical file events/produced records stay separate; no all-audit budget PASS is claimed, and all transient internal historical writes remain UNPROVEN. Current K8 already has one namespace command per create/final and WAL-only lease suffix batching; do not invent a remaining K→1 native-namespace saving. Separate create journal3→2 candidate is only being implemented, with no performance result.

2026-12-03 CLOSED local independent Meta/Auth Authority-cut scope seam: original real production-adapter consumer regression fails normal/race; one-service state v5/proof v4 and pre-RPC exact service routing now pass affected normal/complete race, main real producer-consumer normal/race, full repository normal, vet and build. This does not combine Meta/Auth groups into one transaction or qualify the full external lifecycle. OPEN performance gap: bounded parallel begin/prepare candidate remains isolated pending the fixed independent A/B; user clarified per-matrix 1M cap, so historical cumulative budget is no longer a new-matrix blocker. Half-open/detached-root recovery, conversion, cross-host and physical power loss remain open. See [record](../../docs/migration-rollout-authority-service-20261203.md).

2026-12-03 OPEN source-reviewed service-scope seam: generated Meta/Auth runtimes use independent Authority NodeID/group/log cuts, but MigrationRollout unconditionally validates both service fences against one bundle Authority.Source. Existing helpers synthesize the same cut for both. A real production-adapter regression is being built; no complete external lifecycle PASS is claimed and the stopped-source contract is unrelated. A repair must version an explicit single-service scope or coordinate distinct bundles, preserving complete source-cut checks.

2026-12-03 CLOSED completed opened-root whole-set rollback ordering defect: implementation, synthetic public proof/failure/partial-retry tests, real process/API normal/race, affected complete races, full repository normal, vet and build pass. Half-open roots lacking completed inventory and historical layouts whose nested state was detached by the old sequence deliberately refuse before further moves; automatic recovery is not implemented. Full external Meta/Auth/native lifecycle, conversion, cross-directory atomicity, cross-host and physical power loss remain OPEN. No new throughput result.

2026-12-03 CLOSED local Auth canonical-fence retry defect: the production handler now enters a narrowly scoped migration quiesce while ordinary admission remains fenced. Real weighted singleton/native state tests reject changed fences, non-admin/canceled calls, unstarted consensus and inactive followers; local durable fence alone is never renewed proof. OPEN: public post-start whole-root rollback and full external operator Meta/Auth/native lifecycle, conversion, cross-directory atomicity, cross-host and physical power loss. Source preflight expects an offline/stopped directory and is not an additional live-source bug.

2026-12-03 Source contract clarified: live-source preflight lock contention is not an established product bug. The public CLI requires a stopped source Authority directory and ValidateMigrationBundle is an offline prepared-bundle preflight; Stop/Fence commands must be idempotent for that already stopped/fenced migration. Earlier source-only speculation is superseded. Real Auth same-canonical-fence retry is separately reproduced as a failure; opened-root rollback remains open.

2026-12-03 CLOSED first-start proof digest ordering defect: the coordinator now validates evidence before promotion/release and retains the check before serving. Old public-Step/external-helper regression reproduces three failures; current negative cases publish no inventory/receipt/release/attempt/completion and remain target_confirming. The runtime/callback fixture is synthetic. OPEN: actual operator/cross-process lifecycle, source-reviewed Auth retry/opened-root rollback seams, weighted-WAL/native conversion, cross-directory atomicity, cross-host and physical power loss.

2026-12-03 Source-review follow-ups (not yet reproduced as full external failures): post-start fresh-root rollback currently moves nested HashiCorp state before the manifest-only root rollback, which rejects the opened DB/marker; replacing it with runtime validation alone would still lack nested state. Auth operator same-fence retry also encounters Quiesce.Check before the admin idempotent fence branch. Live-source Stop preflight may additionally block on the offline source bbolt reader before StopCommand while the source process owns its DB; this is a source inference awaiting a real-process regression. Add independent regressions and repair proof-bound lifecycle ordering; do not relax offline staging or use a direct test-only fence to claim the CLI seam.

2026-12-03 CLOSED local first-start phase/path defects: fresh sidecars now load from Authority roots; finalize uses opened runtime static validation and no longer rejects authority.db/engine marker created by Node.Start. Offline staging remains strict and static validation does not prove DB cut/native/process identity. OPEN safety defect discovered in review: Step validates proof.Evidence after finalize can release activation, so drifted evidence can be rejected too late. Fix before external full lifecycle qualification. Weighted-WAL/native conversion, cross-directory atomicity, cross-host and physical power loss remain OPEN.

2026-12-03 CLOSED receipt-backed source identity gap: new state reuses validated durable `SourceFenceID` and rejects fence/membership/native drift before state/external action; historical state IDs are not rewritten. OPEN: complete receipt artifact/WAL/native conversion, external full lifecycle, opened-root finalization, cross-directory atomicity, cross-host and power-loss qualification.

2026-12-03 CLOSED new rollout ID syntax incompatibility: public first-Step ID now passes actual weighted consensus fence and first-start hold APIs; old-code FAIL logs and v1-v4 historical-ID compatibility tests remain. OPEN: a new receipt-backed state still mints an ID different from its preinstalled receipt/source fence, and finalize still rejects real opened roots. These are separate integration blockers, not closed by this syntax fix.

2026-12-03 Historical finding (closed in `6fcc76b7` and the source-fence binding step): old `Step` IDs were not accepted by real MigrationFence/activation-hold APIs, and receipt-backed state minted a different identity. The remaining real-rollout blocker is first-start finalization reusing the offline fresh-root validator after Node.Start creates `authority.db`/engine marker; preserve strict offline staging and add phase-aware runtime identity/readback checks.

2026-12-03 CLOSED local MigrationRollout operator-entry gap: first-start bundle/seed flags are wired through `server migration-rollout`, and empty legacy primary Authority paths require complete per-member fresh-root destination/quarantine maps. OPEN: real external Stop/Fence/Start/confirm/rollback lifecycle, weighted-WAL/native conversion, operator drain/fence, cross-directory atomicity, cross-host and power-loss qualification.

2026-12-03 CLOSED Auth real-process root staging gap: the normal and wrong-generation Auth subprocess roots now come from canonical root-set staging/validation before seed materialization; no manual top-level manifest copy remains. OPEN: external full lifecycle, weighted-WAL/native conversion, operator drain/fence, cross-directory atomicity, cross-host and power-loss qualification.

2026-12-03 CLOSED local real-process root-set path gap: both Linux three-member seed regressions now use canonical root staging/validation before seed materialization, with no hand-written member manifests. OPEN: full external MigrationRollout lifecycle, weighted-WAL/native conversion, operator drain/fence, cross-directory atomicity, cross-host and power-loss qualification.

2026-12-03 CLOSED local operator-entry gap: `server migration-authority-root-set prepare|rollback` now wraps fresh root staging/recovery with canonical bounded maps, explicit target/source identity and `wal_converted:false`; no service start or conversion is claimed. OPEN: real full lifecycle receipt/native run, weighted-WAL/native conversion, external fence, cross-directory atomicity, cross-host and power-loss qualification.

2026-12-03 CLOSED local fresh-root rollback dispatch gap: `MigrationRollout` now obtains a surviving per-member manifest from destination/quarantine and calls `RollbackHashiCorpAuthorityRootSetToQuarantines`; exactly-one, manifest-only, source/overlap checks and partial retry are fail-closed with no deletion. OPEN: real weighted receipt/native manifest full lifecycle, cross-directory atomicity, operator drain/fence, weighted-WAL/native conversion, cross-host and power-loss qualification.

2026-12-03 CLOSED local rollout preflight gap: first-start with an explicit multi-member fresh Authority root map now validates the source stable cut without requiring a primary prepared `authority.db`, then checks every manifest-only root and forbidden local DB marker before external lifecycle commands. OPEN: per-member fresh-root rollback connection, weighted-WAL/native conversion, operator drain/fence, cross-host and power-loss qualification. See `docs/hashicorp-authority-root-set-20261203.md`.

2026-12-03 OPEN：新增 fresh first-start Authority root-set API 后，`MigrationRollout.validateBundleWithoutTarget`/rollback 仍沿用单 primary prepared Authority directory；尚未接入多成员 manifest-only roots。不能宣称多成员生产切换闭合。API 明确不复制 authority.db、不转换 weighted WAL/native、不提供跨目录原子性。

2026-12-03 修复后三轮 current-HEAD aggregate batchcmp 全部通过，timed median 1.727895x、exec median 1.410456x；harness 未单独统计 `direct.begin_prepare_batch`，因此该 ratio 不能作为单 RPC 因果或正式 old/current 资格。

2026-12-03 The first current-head `batchcmp-files=1000` attempt is FAILED/INCOMPLETE: after 56 batch files, all eight next begin/prepare items were explicit pre-Acquire busy because asynchronous cleanup permits filled `MaxPlans=64`; no plan was allocated, but the client misclassified the all-busy reply. `48f6cbe2` fixes bounded retry and a real 8-file cluster rerun passes. The retained 1000-file report is not a throughput or old/current qualification.

2026-12-03 `direct.begin_prepare_batch` is implemented at `2e185eeb` with same-host mechanism evidence only. It removes a client control round trip, not Authority ranges, native Sync or RF3 work; no A/B or throughput qualification exists. Cross-host, physical power loss, formal old/current and online rollback remain OPEN.

2026-12-03 HashiCorp replay startup I/O overhead is reduced by bounded read windows at `0ee4c2b0`; sequence/corrupt-entry and cancellation checks pass. No before/after throughput result exists. Multi-member weighted-WAL/native conversion, serving promotion, cross-host and power-loss remain OPEN.

2026-12-03 Current HashiCorp three-process Meta/Data failover is CLOSED for the same-host relay gate, but it kills the old leader before replacement and does not prove a live stale endpoint, cross-host partition, power loss, operator fence, weighted-WAL/native conversion or default engine cutover.

2026-12-02 The auditable offline `migration-authority prepare|rollback` CLI is now CLOSED in code at `80f47dac`, with strict flags, no-replace directory staging, manifest reread/digest, and rollback quarantine checks. Remaining OPEN work is the actual multi-member weighted-WAL/native conversion, engine-open/member/snapshot wiring, operator drain/fence, serving promotion, cross-host and power-loss qualification.

2026-12-02 Weighted live stale-leader endpoint rejection is now CLOSED for the same-host Linux netns/veth product gate at `814bfaea`; old process remains alive, stale authenticated mutation is rejected, and it catches up before SIGKILL/reopen readback. Cross-host, power-loss, operator fencing and weighted-WAL/native conversion remain OPEN.

2026-12-02 Historical weighted product veth gate at `2225bbc2` killed the old leader before replacement. The stale endpoint gap is closed at `814bfaea`; the multi-member weighted-WAL/native converter, engine wiring and production cutover remain OPEN.

2026-12-02 HashiCorp product iptables/netns majority-loss current gate passes at 2225bbc2, but it is same-host only. Authority production engine switch, offline weighted-WAL/native migration, operator drain/fence, rollback, cross-host and power-loss remain OPEN. NativeRange exact-ELF A/B remains INCOMPLETE after baseline cleanup fallback.

2026-12-02 Exact-ELF NativeRange A/B is INCOMPLETE: baseline case01-A K8 failed its all-combined gate after one create_lease_fallback; B never ran. This is expected bounded cleanup pressure by source inference, not logged branch proof or a NativeRange data error. No speed/qualification claim; see [stopped evidence](../../docs/native-range-ab-incomplete-20261202.md).

2026-12-02 NativeRange weighted production wiring passes main affected normal/race/full test/vet/pure-Go build after c990d38a fixed the actual old-lane ACK/SIGKILL pre-vote deadlock. Original main FAIL and complete cold artifacts remain. Kernel/native proofs pass privately; exact-ELF diagnostic, product-process partition, cross-host/power-loss and full migration/rollback remain OPEN. See [record](../../docs/meta-native-range-wiring-20261202.md).

2026-12-02 Confirmed weighted availability defect: remote-first pending plus Priority0 voting peers can leave sole candidate behind two longer uncommitted tails. Local-first qualification repair passes main affected normal/race and full test/vet/pure-Go build. Historical split WAL sets are not automatically repairable by this prevention and retained failed cold files must remain intact. Saved NativeRange wiring and A/B remain pending; see [record](../../docs/raft-pending-noncampaigner-recovery-20261202.md).

2026-12-02 NativeRange kernel mechanism implemented, production/performance OPEN. Explicit registration changes only that opted-in whole-range failure shape; automatic legacy coalescing remains prohibited. Current kernel native fixture DBs stay open across Authority/Raft reopen, so cold native/SIGKILL evidence is still required for the new path. Scope and original-source/mechanism negative controls are in [record](../../docs/authority-native-range-20261202.md).

2026-12-02 CLOSED four outer native batch/proof SIGKILL windows in one child with three network voters; complete cold original range/replay/RF3 accounting/new-write and post-kill race-negative checks exist. OPEN private native Tx-to-Sync, independently failing product processes, product migration/rollback, scalar/export performance, formal old/current, cross-host and physical power loss. Mixed-native grouping is only a reviewed candidate: automatically changing legacy partial failure Applied would break its contract, so any implementation needs explicit opt-in qualification.

2026-12-02 CLOSED source/target fence mismatch in code, full product migration still OPEN. Same-engine mixed advertisements work from a new leader; an old exact-gate leader may refuse extra advertisements. Snapshot owner/target compatibility alone authorizes neither import nor serving. Root race first run hit existing fixed port 127.0.0.1:23001 during overlapping suite processes; serialize these suites and retain the failure in the record. Default FUSE still has parent getattr/create/open/first-window/final control costs; create+open fusion is not implemented or measured yet.

2026-12-02 CLOSED normal integration only: production native placement ApplyBatch and exact whole-file batch proof now run jointly across three network voters, with real native Tx/readback/cut checks and nil fallback. OPEN: native transaction-to-Sync and outer SIGKILL/reopen windows, scalar/export performance, formal old/current, production rollout, cross-host/power loss. See [record](../../docs/files-native-batch-proof-integration-20261202.md).

2026-12-02 OPEN: validated K8/scalar diagnostic median 2.552213x applies to explicit SDK batches, not default scalar FUSE/Afero/NBD latency. No isolated member/proof speedup, formal historical 4KiB A/B, combined native-range/proof SIGKILL, cross-host or power-loss qualification. V1 clock-domain failure, rounds1/2 runtime-env unknown and incomplete cumulative-record bound are explicit in [report](../../docs/wholefile-k8-three-round-8b1de811-20261202.md); no raw was rewritten.

2026-12-02 OPEN throughput: request-local member snapshots remove duplicate registry work but have no isolated timing result. Batch/native/proof crash windows, historical old/current qualification, cross-host and power loss remain OPEN. K16 is withdrawn. See [snapshot record](../../docs/files-grant-members-snapshot-20261202.md).

2026-12-02 CLOSED harness gaps: scalar full readback, missing batch capability before mutation, K/file/request accounting, actual matrix/order and disk2/disk4 root checks now fail closed. OPEN exact-ELF multi-round performance result and total native/Raft/RF3 record-budget audit; logical-operation counters alone are insufficient. See [record](../../docs/wholefile-batch-evidence-harness-20261202.md).

2026-12-02 OPEN performance/evidence: restored-K=8 proof follow-up full tests/race/vet/build now pass; initial capacity-fixture and long-TMPDIR socket failures remain recorded. K=16/cleanup expansion are withdrawn and dirty single runs do not prove proof-only gain or close the old/current gap. Benchmark scalar full readback/actual K/capability/root admission is being fixed. Files three-voter proof fixture still uses scalar native placement registration; combined production native-range/proof crash-window qualification remains OPEN, as do cross-host and physical power loss. See [record](../../docs/files-wholefile-postcommit-proof-batch-20261202.md).

2026-12-02 HARNESS FIXED, RERUN PENDING: benchmark subprocesses retain an isolated HOME/GOCACHE but now reuse the parent `GOMODCACHE`; the prior `cpfs-multiwriter-benchmark-2xf_jdri` run failed before cluster startup while downloading modules and is INVALID. Regression test passes; workload, K=8, Sync, RF3, quorum and qualification rules are unchanged. Exact-ELF A/B remains OPEN. See `docs/benchmark-module-cache-20261202.md`.

2026-12-02 NATIVE RANGE IMPLEMENTED, PERFORMANCE OPEN: `placement.Store.ApplyBatch` is wired through `Authority.RegisterNativeBatch`; a fresh contiguous weighted placement range now uses one native bbolt transaction and one explicit Sync while journal entries and `DomainApplied` remain per-command. Same-domain predecessor mismatches, zero sequences, over-width/non-contiguous/invalid payloads are rejected before native mutation; global numbering may contain other-domain gaps; exact/partial replay is idempotent; Sync failure fails routing closed and scalar replay converges without double accounting. Review also fixed rejection of non-fresh Authority status before journal publication and removed the duplicated range-width constant. Focused normal/race pass; exact-ELF A/B, full gate, cross-host, SIGKILL/reopen and physical power loss remain OPEN. See `docs/placement-native-batch-20261202.md`.

2026-12-02 MEASURED 2.16x, 7.15x GAP OPEN: concurrent K-file preparation in `CreateDataWriteCloseBatch` raised exact-ELF same-host c=1 write from 143.318 scalar to 309.463 files/s (p50 6.716 -> 3.102 ms/file) on 4,000+4,000 files with zero failures, full readback, RF3 content correlation and cleanup PASS. The batch still carries two serial Authority ranges and per-command native Apply/Sync; the 2,211.629 legacy comparison remains ~7.15x, and cross-host/power loss are OPEN. See `docs/wholefile-batch-concurrency-ab-20261202.md`.
2026-12-02 IMPLEMENTED, A/B NEXT: K=1..8 `CreateDataWriteCloseBatch` now commits K whole-file objects plus K namespace mappings in one ordered Authority range after a shared create/lease range. Meta/Core batch preparation owns one namespace reservation and all K file gates in stable inode order, closing the draft K>=2 `mutationMu` deadlock and the panic lock-release gap. Client sends only lease-bearing items, preserves scalar fallback results, checks the create generation before the final RPC and never replays an unknown ACK. Focused tests cover K=1/3/8, malformed and over-limit requests, malformed reply count, `TryLock` contention, unknown session/handle, principal mismatch and ACK loss. OPEN: full gate/commit, exact-ELF K=8 vs eight-scalar c=1 A/B, the ~15.50x current/legacy gap, cross-host and power loss. See `docs/files-wholefile-close-batch-20261202.md`.
2026-12-02 OPEN, IMPROVED BOUND: commit `71a58ee1` (full repo test/vet/build pass; batch feature committed) measured exact-ELF smoke write c=1 `142.691 ops/s`, p50 6.716 ms, 0 failures, 1000/1000 combined durable-closed; c=2 180.070 stage ops/s. The measured single-file path does not consume `CreateDataWithLeaseBatch`, so the historical 107.676-vs-2211.629 (~20.54x) ratio is now ~15.50x, still OPEN. Next structural reduction: batch K files' final placement+namespace range. See `docs/multiwriter-writepath-71a58ee1-smoke-20261202.md`.
2026-12-02 REVIEW-CLOSED, A/B PENDING: create+writerlease batch release review found three blockers and all are fixed before commit. Scalar fallback now stops on EACCES/EAGAIN/EBADF/EINVAL because they are also returned after a durable create (session-close epoch rotation, first-window mismatch, invalid core image); core and meta batch Publish release topology/quota/namespace/dir/mutation locks through deferred unlocks on an injected durability panic, conserve quota and enter sticky namespace recovery; the method-specific decoder recursively rejects duplicate keys and requires exact schema keys, closing case and escaped aliases. The install wait observes cancellation and server shutdown. Focused normal/race pass. OPEN: full repository gate, exact-ELF K=8 vs scalar create A/B binding the committed HEAD, cross-host and power loss. See `docs/files-create-writerlease-batch-20261202.md`.
2026-12-02 FUSION IMPLEMENTED, A/B OPEN: optional mutation-classified `CreatePrepare` removes one whole-file control RPC while retaining two Authority ranges, four application commands, three native Apply/Sync, three RF3 PUTs, Lease/Fencing/CAS and original final Close. A fused response may fall back only before mutation with a clean ownership-free ACK; after create it always returns the exact handle, including prepare busy or definite failure. Busy/fallback objects and malformed plans fail closed. Post-send transport/malformed/indeterminate outcomes never replay and never create a second name. A committed lost ACK leaves no invented direct handle; session Close drains the installed handle/lease. Focused normal/race, full Files, full-repository test/vet/build pass. OPEN: exact-ELF A/B, cross-host, SIGKILL/reopen, physical power loss and the approximately 20.54x gap. See `docs/files-create-prepare-fusion-20261202.md`.
2026-12-02 CLOSED review race before commit: a namespace name is visible before the creating caller registers the shared Handle, so a concurrent open can write and a late create mark must not classify that generation durable. The proof now requires a newly allocated Handle, generation zero, stores generation+1, and rechecks it under `opMu`; tests cover write-before-late-mark, non-fresh Handle, single use, mutation, non-durable engine and cancellation. OPEN: exact-ELF A/B, real SIGKILL/reopen, cross-host, power loss and 20.54x. See `docs/files-created-direct-snapshot-20261202.md`.

2026-12-02 INVALID measurement contract: the create/prepare A/B stopped after pair1-baseline because the verifier treated 13 legal c2 `create_lease_fallback` rows (with no later create/prepare/final calls) as invalid signatures. All 2000 baseline c1/c2 writes were durable-closed with zero failures; candidate never ran. Do not reuse that root as a result. A later A/B must make fallback accounting explicit while preserving c1 per-write evidence; official verifier still refuses smoke profiles.


2026-12-02 COMMITTED `9f99f424`, PERFORMANCE OPEN: whole-file exact post-commit proof wiring passes affected-package normal tests, focused race, full repository `go test ./...`, `go vet ./...`, pure-Go build, and an Authority runtime-reopen negative. Exact path has zero duplicate post-Publish metadata read/Sync; stale, missing, consumed, foreign, revoked, cancellation/error, `orphansPending`, canonical-hit, old-peer/HashiCorp/scalar/history/CDC route to the original path. OPEN: exact-ELF proof-consumer A/B bound to this commit, cross-host, SIGKILL/reopen and physical power loss. No throughput or physical qualification is claimed. See `docs/files-whole-file-postcommit-proof-20261202.md`.

2026-12-02 ADOPTED, 20.54x OPEN: whole-file entry-gate fold at `4d3fec93` passed the exact-ELF three-pair c=1 smoke gate at +7.890580%/+6.071698%/+6.238937%, median +6.238937%, 3/3 positive, 12,000 measured writes durable-closed, zero stage failures, RF3 and cleanup pass. The local frozen verifier PASS and official smoke-profile refusal remain separately labeled. It removes admission reads only, not Raft ranges/RF3/native Sync; cross-host and physical power loss stay OPEN. See `docs/files-entry-gate-fold-ab-20261202.md`.

2026-12-02 MEASURED BELOW_GATE: begin/prepare generation-bound Gate reuse at `11f2ed84` produced +1.146559%/+2.780573%/+1.481398% across three valid c=1 exact-ELF smoke pairs, median +1.481398%, versus the predeclared 5% gate. All 12,000 measured writes were durable-closed with zero stage failures, RF3 checkpoints and cleanup pass; the frozen local verifier passes while the official verifier's retained smoke-profile refusal is not treated as PASS. OPEN: it removes one read admission only, not Raft ranges/RF3/native Sync; the approximately 20.54x gap, next structural optimization, cross-host, SIGKILL/reopen and physical power loss remain OPEN. See `docs/direct-begin-prepare-gate-reuse-ab-20261202.md`.

2026-12-02 CLOSED IN CODE, A/B PENDING: the combined begin/prepare middle Gate is reused only through `IssueBatchAtGeneration`, which proves the captured Files generation in the same fresh Authority view that signs RF3 credentials. Canonical hits take an explicit post-prepare Gate, plain/nil issuers retain the old Gate, and final publication remains independently gated. Focused normal/race, affected packages and full repository test/vet/build gates pass. OPEN: a separately bound three-pair c=1 exact-ELF A/B; historical old/current ~20.54x, cross-host and power loss stay OPEN.

2026-12-02 CLOSED whole-file benchmark adoption/accounting gap: measured `write` times one complete `CreateDataWriteClose`, records actual path/outcome evidence, and the producer/verifier reject missing, mixed, unknown or non-durable counts. OPEN: exact-ELF three-pair c=1 A/B, SIGKILL/reopen, cross-host and physical power loss. See `docs/whole-file-benchmark-path-20261202.md`.

2026-12-02 CLOSED whole-file path observability gap: `WholeFileCloseResult.Path` now reports combined, ordinary fallback or create-lease fallback from the executed branch, with tests for all three. OPEN: benchmark adoption, formal A/B, SIGKILL/reopen, cross-host and power loss. See `docs/files-whole-file-close-20261202.md`.

2026-12-02 WHOLE-FILE CLOSE COMMITTED: fixed/raw first-window create/prepare/RF3/final-close path has locked recovery, one-shot unknown ACK handling, exact bounded completed-handle tombstones for ordinary and whole-file closes, explicit pre-handler/admission outcomes, reconnect capability and NamespaceID snapshot fixes. Focused Files race, full `go test ./...`, `go vet ./...` and pure-Go build pass. OPEN: SIGKILL/reopen, cross-host, physical power loss, formal performance/A-B, and proof that close-pending handles recover under process restart. Existing tests are same-host mechanism evidence only. See `docs/files-whole-file-close-20261202.md`.

2026-12-02 MEASURED/BELOW_GATE create-with-lease: three valid c1 pairs +3.710304%/+3.340669%/+1.601430%, median +3.340669% below 5%; 3/3 positive, 0 failures, RF3/cleanup pass. Actual candidate c1 path is 1000 lease/0 scalar; c2 has 995/5 per case. Durable Raft ranges fall about 3->2, application-domain payloads stay 5. Earlier seed/c2 EAGAIN rounds remain INVALID and pair2 infrastructure retry is recorded. OPEN: next wholefile path, formal old/current 20.54x, cross-host and power loss. See `docs/create-lease-c1-ab-20261202.md`.

2026-12-02 CLOSED actual-path evidence gap: capability negotiation alone did not prove that a file received the optional create lease. `File.HasFirstWriteLease` plus raw `create_data_with_lease_files`/`scalar_create_data_files` counters now distinguish actual responses, including fallback and failure. OPEN: valid exact-ELF three-pair A/B, cleanup-fallback frequency, 20.54x gap, cross-host and power loss. See `docs/create-lease-path-counters-20261202.md`.

2026-12-02 CLOSED create-with-lease cleanup-pressure failure: with all 64 cleanup permits temporarily occupied, the optional path returned EAGAIN even though it had no durable create, inode or lease result. It now returns explicit fallback before proposal and the client uses scalar create; a real-capacity test verifies the boundary and no leaked writerlease. This does not qualify throughput. OPEN: a valid exact-ELF three-pair A/B, cleanup-pressure frequency, 20.54x gap, cross-host and power loss. See `docs/create-lease-cleanup-fallback-20261202.md`.

2026-12-02 CLOSED benchmark selection gap: the c=1 smoke client called only scalar `CreateData`, so the candidate was not exercised. Measured `write` now calls `CreateDataWithLease`; old servers fall back before proposals and capable writes publish `create_data_path`. A first run also routed 32-way `seed_data` through it and correctly failed with EAGAIN in 16 workers; the run is INVALID, and setup now stays scalar. The mechanism reduces durable Raft ranges/proposals, not Authority application commands. OPEN: a valid exact-ELF three-pair result, the 20.54x old/current gap, cross-host and power loss. See `docs/create-lease-benchmark-path-20261202.md`.

2026-12-02 CLOSED same-host operator-shaped migration-fence CLI gate: real product gateway, three weighted Meta, and three RF3 Data processes run in owned netns/veth members while fence/status/clear/control commands are separate product subprocesses. Authenticated mode-0600 evidence, live-majority rejected file/create/writerlease mutations with unchanged Authority cut, stale-cut/wrong-ID refusal, and exact-ID clear plus a new backend-synced write all pass. Normal/race-harness and affected tests passed on disk4. OPEN: cross-physical-host networking, power loss, external operator drain, Auth migration-fence control, and weighted WAL/native conversion.

2026-12-02 create+writerlease 单 range 候选 **REJECTED**：独立 worktree 完成 ordered batch、prepared create/acquire、capability 与首写复用，但 indeterminate 后已通过 admission 的同名 create 仍可在 namespace 锁释放后覆盖新 dentry；sticky 仅拦新请求，不能停止在途 mutation。复现测试真实 FAIL，未提交、未改主树。安全闭合需要 namespace 级 poison/fail-stop 并统一所有 admission 路径，故本轮不采用。见[拒绝记录](../../docs/create-lease-batch-rejected-20261202.md)。

2026-12-02 只读审查 `/root/compactfs-authority-engine2`：HEAD `7dd4e39d`、工作树干净、基于 `ed574fa`；engine identity/FSM/snapshot/mTLS/manifest 已有实现，但生产 Meta/Auth 仍 weighted，无 CLI/TOML 切换、证书加载、离线 executor 或回滚。相对基点 35/42 个路径已被主仓库后续修改，**没有可安全 cherry-pick 的提交**；旧提交会回退现有迁移/恢复门禁。主仓库继续推进只读预检与离线转换。全仓编译、两个目标包测试和 vet 通过。见[审查](../../docs/authority-engine2-review-20261202.md)。

2026-12-02 MEASURED, 20x OPEN: full-window raw `direct.begin_prepare` merged begin snapshot/Gates, durable writerlease Acquire, placement reservation and Data grants into one optional control request; old peers, partial/growing windows, CDC, append, history and compressed encoding stay scalar, and only explicit busy/fallback retry or fall back. Three c=1 smoke pairs measured +6.56%/+4.59%/+6.11%, median +6.11%, 3/3 positive, meeting the predeclared 5% gate with zero failures and successful RF3/cleanup. This removes a control round trip, not Authority commands/native Sync: the 20.54× gap, app-commands/file reduction, formal 10k/100k, cross-host and power loss remain OPEN. See ../../docs/direct-begin-prepare-rebase-20261201.md.

2026-12-01 MEASURED BELOW THRESHOLD, 20× OPEN: fixed/raw 单窗口 `direct.publish_commit` 现可在 weighted Authority 下把 placement publication 与 namespace mapping 合并为一条有序 Raft range，placement/namespace 两个 native 域仍各自 Apply+Sync，RF3 receipts/Lease/Fencing/CAS/admission 与“确认即持久”边界不变。真实三 voter 机制测试证明一个 range 两条原命令、mapping 序号=placement+1，admission 拒绝时零提案且对象未发布。绑定 `fa341224` 的三配对 c=1 smoke（1000×64 KiB）提升 +3.15%/+2.65%/+2.08%，中位 +2.65%，低于 5% 门槛；机制保留，但不宣称性能关闭。OPEN: 每文件仍有约四条 Authority 命令，须继续实现真实命令/轮次减少并用当前 HEAD 的 c=1 A/B 证明；append/CDC/history/HashiCorp 覆盖、跨机与掉电继续 OPEN。见 [记录](../../docs/multiwriter-placement-namespace-range-20261201.md)。

2026-12-01 CLOSED stop/fence resume sidecar preflight: `ready`, resumed `stopping` and resumed `fencing` share `validateExternalCommandPreflight`, which revalidates source target/membership plus conversion receipt, native manifest, seed inventory, per-member restore sidecars and restore bundle before any external Stop/Fence. Later drift now fails closed before the outage command. No format or command-contract change; local coordinator evidence only. OPEN: post-start rollback with an opened target, product-ELF rollout, weighted WAL/native conversion, cross-host and physical power loss. See `docs/migration-rollout-resume-preflight-20261201.md`.

2026-12-01 CLOSED first-start activation hold deadlock: materialization/finalization no longer rebuild the hold from mutable `state.UpdatedAt`; they load per-member holds, require byte-identical rollout/Authority/target/bundle/seed binding, complete partial sets with the existing hold and release with its stable `CreatedAt`. Missing/drifted holds fail closed. Disk format unchanged; local coordinator evidence only. OPEN: post-start rollback with an opened target, stop/fence resume sidecar preflight, product-ELF rollout, weighted WAL/native conversion, cross-host and power loss. See `docs/migration-rollout-first-start-hold-reuse-20261201.md`.

2026-12-01 OPEN: 写性能仍是 10k write 107.676 vs 2211.629289 ops/s（约 20.54×）。实测 weighted Raft fdatasync 减半无端到端收益，且客户端跳过 `file.sync` 会隐藏其它 session 的共享 inode 变更，均不可用。下一步必须减少每文件串行共识轮次（begin/prepare、placement/namespace 有序合并），以真实 app commands per completed file 下降和预声明 c=1 A/B 为准；跨机、掉电、Hashi 生产 rollout 继续 OPEN。见[诊断](../../docs/multiwriter-writepath-latency-diagnosis-20261201.md)。

2026-12-01 CLOSED: weighted and HashiCorp Raft now have explicit all-voter capability gates for migration fences; HashiCorp probes every static voter with authenticated canonical `CPFS-CAP1` frames after the unchanged mTLS hello. Product-ELF rollout, offline executor/rollback, cross-host networking and physical power-loss evidence remain open.

2026-12-01 CLOSED snapshot fence payload gap: CPFSAIM1 v2 and CPFSAUS1 v3 carry the exact MigrationFence and canonical durable control marker; HashiCorp cut/FSM/fence restore is transactional and weighted restore remains fenced. Old no-fence v1/v2 payloads remain readable. Mixed-version voter capability, product-binary rollout, cross-host and power-loss qualification remain OPEN.

2026-12-01 CLOSED snapshot error-contract gap: durable migration fences are surfaced as `ErrMigrationFenced` by both public snapshot APIs before runtime inactive/leader errors; the existing payload gate remains. OPEN snapshot-v2 fence metadata/restore compatibility, mixed-version capability, product-binary rollout, operator drain/fence, cross-host and power-loss. See `docs/authority-migration-fence-snapshot-gate-20261201.md`.

2026-12-01 CLOSED current-head replicated fence failover evidence: `2f324582` normal/race real netns/veth leader SIGKILL, replacement rejection, quorum clear and post-clear commit pass on disk4. OPEN snapshot-v2 fence state, mixed-version capability gate, product-binary rollout rehearsal, cross-host and physical power loss.

2026-12-01 CLOSED local durable-fence retry gap: identical `InstallMigrationFence` retries now require fresh consensus quorum, leader identity, exact source cut and native watermarks; isolated/closed runtime and cut drift are rejected. This does not close external operator drain/fence, weighted WAL/native conversion, cross-host or power-loss qualification.

2026-12-01 CLOSED public coordinator coverage for first-start seed rollback: durable proof/evidence validation now reaches `closed` and quarantines all initializing members. OPEN external operator drain/fence, weighted WAL/native conversion, cross-host and power-loss; the receipt in this test is synthetic. See `docs/migration-rollout-public-first-start-rollback-20261201.md`.

2026-12-01 CLOSED a netns evidence gap: recovery subset convergence now checks exact `DomainApplied` maps as well as `Last/Committed/Applied/HeadHash`; normal/race MajorityIsolation and ReadAdmissionBeforeLeaseExpiry pass on disk4. OPEN cross-host, power-loss, operator drain/fence and weighted WAL/native conversion remain unchanged.

2026-12-01 The FastCDC publication page preflight now avoids repeated JSON marshal of the fixed Lease/Session/Handle envelope. Focused normal/race tests pass, but no throughput qualification was run and the historical old/current write gap remains OPEN. The optimization does not bypass RF3, Lease/Fencing, CAS, mapping `direct.commit` or Sync/quorum. See `docs/files-publication-batch-envelope-cache-20261201.md`.

2026-12-01 Network gate CLOSED only for same-host Linux Authority majority/read admission at `520495a0`; cross-physical-host partition, power-loss, operator drain/fence and weighted WAL/native conversion remain OPEN. Evidence: docs/authority-hashicorp-netns-current-520495a0.md.

2026-12-01 OPEN rollout completion scope: target confirmation now waits for one valid leader-only activation-completion marker after hold release, but follower activation, operator drain/fence/rollback, weighted WAL/native conversion, cross-host networking and power-loss remain unqualified. If no valid leader completion exists, missing completion times out fail-closed; marker drift fails immediately. See docs/migration-rollout-first-start-completion-gate-20261201.md.

2026-12-01 CLOSED local first-start crash window: a completed bootstrap marker or prepublished release no longer bypasses the hold. Attempt/completion markers are bound to hold/release/inventory; malformed/orphan/drifted evidence, sidecar NodeID/seed identity drift and incomplete post-cut prefixes fail closed. OPEN receipt-aware native restore, operator drain/fence/rollback, weighted WAL conversion, formal throughput, cross-host and power loss.

2026-12-01 CLOSED startup phase bug: completed HashiCorp members no longer compare an advanced live journal to the historical conversion receipt on every restart; only initializing sidecar state takes that cut gate. Post-cut append, member cold reopen and failover pass in the real three-process seed test. OPEN remains receipt-aware native restore, operator drain/fence, weighted WAL conversion, formal throughput, cross-host and power loss.

2026-11-30 CLOSED local first-start activation hold: sidecar-marked initializing state requires a canonical hold before `Node.Start`, and the activation loop requires a matching no-replace release plus promoted receipt/inventory evidence. This is local durable gating only; operator drain/fence, weighted WAL/native conversion, cross-host and power-loss qualification remain OPEN.

2026-11-30 CLOSED: conversion startup now fails closed if the opened Authority cut or native watermarks differ from the receipt before first activation; the check is latched after successful activation so normal post-cut writes do not make re-election fail forever.

2026-11-30 OPEN production conversion restore: target/inventory preflight now fails closed on explicit receipt, but no receipt-aware Node.Start restore, native participant transaction, operator drain/fence or rollback rehearsal exists. Cross-host and power-loss remain unqualified.
2026-11-30 OPEN production conversion: receipt validation now exists, but there is no receipt-aware Node.Start restore, per-member native/Authority materialization, operator drain/fence, rollback rehearsal, cross-host networking or power-loss evidence.
2026-11-30 OPEN same-host-only boundary: the new HashiCorp iptables gate proves namespace-level port isolation and fail-closed recovery, but cannot qualify cross-physical-host partitions or power loss. Weighted and HTTP share `--listen`, so no weighted Raft-only port test was claimed.
2026-11-30 OPEN performance qualification: Files FastCDC publication batching now has correctness/race evidence but no measured throughput gain. The conservative three-pair c1/c8 plan was fail-closed at 1,032,196 cumulative records against the 1,000,000 limit. Do not call page batching a fix for the historical ~20.5397x old/current write gap.
2026-11-30 OPEN environment limitation: full Go with a long disk4 TMPDIR made the existing Unix socket test path exceed the platform bind limit; the short disk4 TMPDIR rerun passed. Keep test temporary roots short.

2026-11-30 CLOSED explicit placement batch kernel/weighted constructor and local prefix-recovery tests. OPEN default Files CDC consumer and actual throughput: new3command RaftTx1 retains nativeSync3 and does not reduce single-leaf4KiB four classes. Historical20.5397× gap, formal current-HEAD budget, complete migration/operator fence/rollback, online rebuild writes, cross-host/physical loss remain OPEN. No new performance workload; carry prior820180. See [publication batch](../../docs/placement-publication-batch-20261130.md).

2026-11-30 OPEN historical20.5397× durable write gap: CPU diagnostic36/36 establishes full windows but not causal/off-CPU attribution; Meta65/63 events and Data7 per stage are limited samples from frozen6a020de3. Mixed TransactBatch has no default Files consumer/per-file reduction. Future cumulative prior820180, cap1M. Formal current-HEAD comparison, complete migration/operator fence/rollback, online rebuild writes, cross-host and physical power loss remain OPEN. See [CPU evidence](../../docs/multiwriter-cpu-diagnostic-20261130.md).

2026-11-30 OPEN historical ~20× gap and production batching: explicit weighted mixed-domain kernel now exists, but no automatic Files consumer or per-file proposal reduction. Strace64/c1+c8 diagnostic has34/34 correctness checks and21.72%/28.21% union under ptrace; this is not causal wall share, CPU attribution or throughput qualification. Its69 unmapped startup Sync events are outside measured windows, preserved. Complete per-service migration/fence/rollback, formal comparison, online rebuild writes and cross-host/power-loss remain OPEN. Carry new conservative786144, not older758407/747284 cuts.

2026-11-30 OPEN ~20× historical write gap: RPC encoder passed correctness and 712/712 fixed-screen integrity checks but c1 median+3.6764% missed5%; no production change/adoption or extra samples. Four durable command classes remain; explicit mixed-domain batching is a next kernel step, with production ownership/consumer still required. Formal current-HEAD comparison, operator migration/rollback, online rebuild writes, cross-host and physical power loss remain OPEN. See docs/rpc-frame-encoder-screen-20261130.md.

2026-11-30 OPEN ~20× write gap: external single-check candidate passed correctness but failed fixed c1 adoption (1.1052%<5), so not merged; do not recycle near-threshold or add samples. Four durable command classes remain. Formal cumulative requalification, operator lifecycle/migration, online rebuild, cross-host and physical power loss remain open. See docs/core-external-single-check-screen-20261130.md.

2026-11-30 CLOSED local Auth missing native snapshot participant and same-generation native recovery coverage: real source/three targets/startup/tail/runtime normal/race pass with original markers/revocations preserved. Missing-tail test actually exercises existing durable-log preflight. OPEN per-service source-cut/fence operator lifecycle, complete WAL/native migration/rollback, online rebuild writes, ~20× gap/formal requalification, cross-host and physical power loss. See docs/auth-native-authority-snapshot-20261130.md.

2026-11-30 CLOSED HashiCorp target runtime producer-peer mismatch: complete manifest mapping validates sender provenance without relaxing group identity/local markers. Actual mTLS three-process install and cold restart pass after sparse-WAL fix. OPEN Auth native combination, full operator migration, formal performance/~20× gap, cross-host and power loss. See docs/hashicorp-snapshot-producer-binding-20261130.md.

2026-11-30 CLOSED local snapshot-covered WAL-gap false refusal and unbounded-by-index scan risk: fully validated first usable snapshot cut plus actual-record traversal preserves all existing static-config checks. OPEN producer-map runtime+cold reopen combination, native Auth, operator migration, ~20× write gap and physical qualifications. See docs/hashicorp-snapshot-covered-wal-gap-20261130.md.

2026-11-30 CLOSED valid long-Incarnation Meta activation failure: old reason exceeded512 bytes before Authority.Transact, leaving Active without Files and rapid local retries. Bound only audit text; full generation preserved. No CPU/performance improvement measured. Other migration/performance/physical OPEN items remain. See docs/meta-long-incarnation-activation-20261130.md.

2026-11-30 CLOSED Auth first-namespace admission window: persisted-page Stats omitted pending namespace and left MultiUser=false until next mutation. Same-Tx cursor and header-only legacy reopen repair preserve original marker/catalog/feed bytes. Native snapshot/complete migration and ~20× performance gap remain OPEN. See docs/auth-first-namespace-policy-20261130.md.

2026-11-30 OPEN current-HEAD formal old/current requalification: original3×(1k,10k) has mandatory cumulative file/record floor1,031,097>1M. Coordinator now rejects known excess before build/workload. Historical PASS retains its old per-stage/per-domain scope; no new run or performance result. Approx20× gap, complete migration/operator fence, online rebuild, cross-host and physical power loss remain OPEN. See docs/old-singlewriter-cumulative-budget-20261130.md.

2026-11-29 CLOSED bounded Files cleanup/acquire ownership integration and fixed local A/B: c1/c8 +10.7448%/+14.0008%, actual commands reduced with all final leases empty. OPEN: formal old/current requalification at the new commit, historical ~20× gap, current million-file qualification, migration operator drain/fence/WAL-native, online rebuild, cross-host and physical power loss. Local screen is not a substitute for those.

2026-11-29 OPEN performance: bounded atomic release/acquire kernel is implemented, but Files ownership integration, actual fewer commands per file and matched A/B remain unproven. The formal ~20× gap remains OPEN. Existing v1 reader compatibility does not grant cross-host, power-loss or complete migration qualification.

2026-11-29 CLOSED local TLS preflight gap: malformed certificate DER and missing/mismatched local signer keys fail before Authority marker/database publication. OPEN remains the ~20× write gap, Files release/acquire coalescing and A/B, migration drain/fence/WAL/native, cross-host and physical power loss.

2026-11-29 CLOSED regression correction: the missing-manifest multi-member guard was too strict because static member NodeID already provides Raft uniqueness. It caused a retained 45.57s Auth no-leader run and was removed; current Auth/Meta product gates pass normal/race. OPEN remains weighted WAL/native conversion, operator drain/fence, per-member serving proof, cross-host, power-loss and formal performance.

2026-11-29 CLOSED current-HEAD evidence rebinding: Authority HashiCorp netns/veth MajorityIsolation and ReadAdmissionBeforeLeaseExpiry passed normal/race at `917ee031`, including live stale rejoin rejection. This remains same-host evidence; operator drain/fence, weighted WAL/native conversion, cross-host, power-loss and formal performance remain OPEN.

2026-11-29 CLOSED false-positive identity guard: static HashiCorp NodeID already supplies per-member Raft uniqueness, so ordinary multi-member runtimes without a target manifest retain shared `raft:<GroupID>` PeerNodeID; migration target manifests remain authoritative when present. The over-strict guard caused an Auth quorum regression and was removed. OPEN remains weighted WAL/native conversion, operator drain/fence, per-member serving proof, cross-host, power-loss and formal performance.

2026-11-29 CLOSED same-host Auth stale-writer gap: a live old HashiCorp Auth leader reconnects after replacement, its first namespace mutation is rejected, and its watermarks do not pass the replacement cut before catch-up. OPEN remains cross-host networking, physical power loss, operator drain/fence, weighted WAL/native conversion and formal performance.
2026-11-29 CLOSED local duplicate-Start crash window and state fail-open: state v3 records `start_attempted` before StartCommand, rejects impossible phase/marker combinations, and resumes at target confirmation without rerun; v1/v2 target/serving compatibility infers the historical marker before write upgrade. OPEN: operator drain/fence, weighted WAL/native conversion, per-member serving proof, cross-host, power-loss and formal performance.
2026-11-29 CLOSED local rollout evidence gap: canonical Meta/Auth fence envelopes now reject opaque, stale, cross-service, replayed and in-flight quiesce payloads by decoding Files/Auth proof types and binding Auth sequence to `DomainApplied["auth"]`. OPEN: operator drain/fence, weighted WAL/native conversion, per-member production start/readback, cross-host, power-loss and formal performance.

2026-11-29 CLOSED same-host product stale-writer gap: Meta HashiCorp netns now exercises a live old leader that reconnects after replacement; its first direct mutation is rejected and no sequence passes the replacement cut before catch-up. Normal/race opt-in runs pass on disk4. OPEN remains cross-host networking, physical power loss, operator drain/fence, weighted WAL/native conversion and the ~20x write gap. See `docs/meta-hashicorp-live-stale-netns-20261129.md`.

2026-11-29 OPEN performance: current `c4084307` disk4 direct fixed/raw profile shows RPC/JSON, syscall, ExternalVersion and GC costs, but no safe production bypass was found. `direct.publish_commit` lock splitting requires a full owner/Lease/CAS/Close proof; formal old/current ~20× write gap remains OPEN. See `docs/multiwriter-writepath-hotpath-audit-20261129.md`.

2026-11-29 CLOSED local rollout readback gap: HashiCorp `target_confirming` now accepts the `raft.db` mutation expected from `Node.Start` only when proof v3 matches a fresh inventory and identity/bootstrap/snapshots still match pre-start records. Missing/tampered readback fails closed. OPEN: operator drain/fence, weighted WAL/native conversion, cross-host, power-loss and the 20x write gap.

2026-11-29 CLOSED local HashiCorp target identity gap: runtime preflight now verifies every static member certificate fingerprint against local mTLS pins, with a remote-pin drift negative test. This does not provide WAL/native conversion, operator drain/fence, cross-host or power-loss qualification.

2026-11-29 CLOSED test harness extension: Meta product netns bridge/namespace/veth names were also PID-only; the per-run token now covers this fixture, and current normal/race product gates pass. This does not close cross-host, power-loss, operator fence or WAL/native conversion.

2026-11-29 CLOSED test-only blocker: PID-only names in Authority/Auth opt-in netns fixtures could collide after an interrupted run and caused a false `RTNETLINK File exists` failure. Per-run tokens and combined normal/race reruns pass. Same-host limitation and operator fence/WAL/native/cross-host/power-loss OPEN items remain. See `docs/netns-harness-unique-names-20261129.md`.

2026-11-29 OPEN: direct snapshot version reuse only removes a duplicate `ExternalVersion` hash and showed ~7.8% on one matched 4KiB raw-write-miss screen; it does not close the formal 20x write gap or justify changing any confirmation boundary. Remaining bottleneck and qualification work must use server-side evidence. See `docs/direct-snapshot-version-reuse-20261129.md`.

2026-11-29 CLOSED local rollout fail-open: `MigrationRollout` now revalidates Meta/Auth fence evidence when resuming durable `starting` before transfer/materialize/Start; tampering preserves phase and emits no target-start command. OPEN remains live operator drain/fence, weighted WAL/native conversion, per-member production start, cross-host, power-loss, and the 20x write gap.

2026-11-29 CLOSED evidence rebinding: four current-HEAD Authority netns/veth normal/race runs pass on disk4; cross-host, physical power-loss, WAL/native conversion and operator fence remain OPEN.

2026-11-29 CLOSED/withdrawn: `90f76935`, `106587da`, and `95bc23a9` attempted client-local direct durable Sync/Fsync elision, but shared inode `core.Handle` generations make it unsafe across sessions. The active tree keeps server barriers; future work requires a linearizable server-side proof. The 20× gap and formal matched A/B remain OPEN.

2026-11-29 Current-head Authority netns evidence is rebound and passing (normal/race: majority 1.47/1.15s, read admission 17.05/16.89s); the 20x durable write gap and HashiCorp WAL/native, operator-fence, cross-host and power-loss qualifications remain OPEN.

2026-11-29 live weighted source→three-member HashiCorp Node.Start/readback/failover 组合已通过并关闭本机证据缺口；仍 OPEN：weighted WAL/native conversion、operator drain/fence、跨物理机、掉电及 20× write gap 的安全端到端优化。

2026-11-29 已关闭一个同宿主网络回归缺口：live stale leader 重连后的第一笔写现在有真实 veth 负控，必须 fail-closed 且不得超 replacement cut。跨物理机、物理掉电、operator drain/fence、weighted WAL/native conversion 仍 OPEN；20× write gap 仍需安全的端到端 A/B。

2026-11-29 current-head old/current 3×(1k,10k) verifier PASS 但 10k write 仍 0.049586× legacy，真实 20× gap 未修复；仍 OPEN：安全 server-phase A/B、HashiCorp WAL/native conversion、operator drain/fence、逐成员 Node.Start、跨机/掉电。

2026-11-29 真实 weighted rollout membership gate 正负向 Step 回归已闭合本机状态/Stop-Fence 顺序；仍 OPEN：真实 operator rollout lifecycle、逐成员 Node.Start readback、WAL/native conversion、drain/fence、跨机/掉电及 20.5397× 写差距。
2026-11-29 seed CLI public positive/negative 已闭合本机组合回归；仍 OPEN：真实 operator rollout positive/negative、source fence 后逐成员 Authority/native bundle 与 Node.Start readback、WAL/native conversion、operator drain/fence、跨机/掉电及 20.5397× 写差距。

2026-11-29 已关闭一个 manifest 规划阻塞：真实 weighted source 的 `raft/` 不再被 migration planner 当作 HashiCorp foreign state；仍 OPEN：CLI/rollout operator positive/negative、WAL/native conversion、逐成员启动 readback、operator drain/fence、跨机/掉电及 20.5397× 写差距。

2026-11-29 OPEN：CLI 目前已接入离线 fresh-seed executor，MigrationRollout 已有 source membership fail-closed gate，但尚缺真实 operator CLI positive/negative rollout、source fence 后逐成员 bundle 与 Node.Start readback；WAL/native conversion、operator drain/fence、跨物理机/掉电及 20.5397× 写差距仍未闭合。
2026-11-29 OPEN：`PrepareHashiCorpAuthoritySeed` 已读取并绑定 source durable MigrationFence（安装路径含 quorum barrier），但不读取或转换 weighted WAL，也没有 source 成员集合证据。仍缺逐成员 native/Authority 切换编排、operator drain/fence、启动后真实三成员 readback，以及跨物理机/掉电证据。

2026-11-29 OPEN：T 诊断热点不能直接旁路。Gate 缓存/TTL 会削弱 fresh quorum/fencing，publish 的微优化不足以解释20.5397倍差距；正式性能仍 OPEN，HashiCorp engine切换、离线迁移/rollback、跨机/掉电也 OPEN。

2026-11-29 OPEN：T 阶段诊断显示 sampled leader 的 proposal_complete 与 files.gate_wait 区间占主要部分，但区间含 RPC/调度/服务等待，不能直接归因 CPU/磁盘 syscall；20.5397 倍差距、正式性能、跨机/掉电、HashiCorp 生产切换仍 OPEN。

2026-11-29 OPEN：piggyback真实机制和候选完整QA通过仍未达到c1原5%性能门槛，主树从未引入。20.5397倍差距、当前正式/百万复验、Hashi转换/operator fence、在线重建写、跨机/掉电不闭合；netns later资源单cut不作持续证明。 见[拒绝记录](../../docs/raft-commit-piggyback-screen-20261129.md)。

2026-11-29 OPEN：D两例已定位RPC调用区间占主要墙时，但未拆分服务端queue/lock/Raft/Sync/网络，未修复20.5397倍差距。原v1 verifier FAIL保留且v2不重跑c1；38k全ok、RF3 checkpoint/全读、停止态reader及单cut清理不授正式/跨机/掉电资格。本步主树六QA已实测全部退出0，见[报告](../../docs/multiwriter-writepath-phase-diagnostic-20261129.md)。

2026-11-29 scalar Tx精确模型会误拒合法WAL-only range，新增离线工具改核完整链与native marker；既有8782观察不能定位实际分组，原A screen FAIL仍保留。活服务/Hashi/compacted/envelope v2不支持，正式/性能/迁移/物理OPEN保持，见[报告](../../docs/multiwriter-offline-journal-verifier-20261129.md)。

2026-11-29 OPEN：native checkpoint真实减少Authority事务仍仅c1中位+2.6747598814%，未达原5%而撤回；没有解决20.5397倍写差距。N restored-v1 full FAIL保留，独立core夹具修复0e27357已过隔离六QA，不能回填原FAIL；主树最终1417/0a746538恢复六QA全部通过。Tx.ID不是固定scalar公式/合批或timed阶段归因。当前正式/百万复验、Hashi WAL/native conversion/operator fence、在线重建写、跨物理机/掉电保持OPEN。 见[拒绝记录](../../docs/authority-native-checkpoint-screen-20261129.md)。

2026-11-29 CreateFile 原测试把 Engine commit 当作 RAM publication 的夹具窗口已修，生产未改；原恢复full FAIL留存，新隔离树六QA另绑来源。native checkpoint screen拒绝与20.5397倍差距/正式/迁移/在线重建/跨机/掉电OPEN保持，见[报告](../../docs/core-create-publication-fixture-20261129.md)。

2026-11-29 Acquire借用规划未过c1门槛并撤回；原screen TxExact失败、首轮acdf恢复fullFAIL保持历史cut，f9后六QA不覆盖它们。累计逻辑预算662464（Authority physical替代793384）未超1M，不授百万级资格；20.5397倍差距/正式/迁移/在线重建/跨机/掉电仍OPEN，见[报告](../../docs/writerlease-acquire-borrow-screen-20261129.md)。

2026-11-29 RPC 终端响应早于 active 退休的窗口已由确定性旧负控暴露并实现修复，定向验证通过，完整17QA与独立审核已完成。原恢复full失败的具体内部调度未直接跟踪；Acquire NOT_ADOPTED/原screen FAIL、20.5397倍差距与正式/迁移/在线重建/跨机/掉电继续OPEN，见[报告](../../docs/rpc-response-retirement-20261129.md)。

2026-11-29 Files旧测试缺少namespace读取晚于删除的顺序约束，已以纯夹具事件门修复并通过六QA；不据此修改生产。Acquire候选原完整QA FAIL、E2E零case，须提交后新基线重绑；20.5397倍历史写差距、正式当前/百万复验、迁移/在线重建/跨机/掉电仍OPEN，见[报告](../../docs/read-unlink-fixture-order-20261129.md)。

2026-11-28 OPEN：20.5397倍写差距未解决。HashiCorp Bootstrap 改等真实 ReadBarrier/FSM future并在等待后复核ctx/poison，普通写仍VerifyLeader，原term/quorum/native Sync/格式保持。旧四失败叶由离线WAL两条不同seq1证实；五case×20 normal/race各100叶PASS、三overlay负控真实FAIL，完整17QA/四实际ELF/八normal-race网络门禁通过。1415输入110d4d38…冻结，无文件吞吐A/B，不修已有poison WAL，20.5397倍写差距与迁移/在线重建/跨机掉电继续OPEN。 见[实现与证据](../../docs/authority-hashicorp-bootstrap-prefix-20261128.md)。

2026-11-28 weighted Bootstrap fresh-zero三个静态风险已在unfixed parent真实复现并实现准入修复；focused normal/race及三机制负控完成，完整17QA/八项真实网络门禁通过，18项/47引用审计已完成（原after多6veth，后来先余1再恢复7baseline，只限不同cut）。此修复不修已有poison WAL，Last>0 no-op不是同步读证明；20.5397倍写差距、weighted串行同步成本、Hashi转换/operator fence、在线RAID/EC重建写、current1M/跨物理机/掉电仍OPEN。 见[记录](../../docs/authority-bootstrap-cut-20261128.md)。

2026-11-28 OPEN：weighted flat Entry单遍decoder通过兼容/QA/micro但真实c1中位−0.2922779556%/1正未过原门槛，已撤回生产并保留5tests+Fuzz；20.5397倍单Writer差距、串行同步事务成本未闭合。Bootstrap admission仅静态三case风险待真实复现，不称已确认运行故障；Hashi转换/operator fence、在线RAID/EC重建写、current-HEAD 1M、跨物理机/掉电仍OPEN。 见[记录](../../docs/weighted-entry-decode-screen-20261128.md)。

2026-11-28 OPEN：Hashi读准入省重复Verify已通过完整QA/真实ordinary及actual-race Meta/Auth，但未做吞吐A/B，默认weighted正式10k写107.676 vs2211.629289 ops/s（20.5397倍）不受本步影响。Hashi WAL/native转换/operator fence、在线RAID/EC重建写、current-HEAD 1M、跨物理机/掉电仍未闭合。取消可留下晚commit空Barrier；不能扩大为新取消或持久保证。 见[实现与真实验证](../../docs/hashicorp-read-admission-20261128.md)。

2026-11-28 OPEN：8cd3639正式3×(1k/10k)18检查通过，但10k写107.676 vs2211.629289 ops/s仍慢20.5397倍；读391.996 vs71188.052931，不能宣称性能达标。current-HEAD 1M、Hashi WAL/native转换/operator fence、在线重建写、跨物理机/掉电仍未完成。本批RF3全内容hash未跑；verifier.limitations旧固定18raw文字与本次实际12raw不符，原件保留、标签待独立修复。 见[正式对比记录](../../docs/old-singlewriter-qualification-8cd3639.md)。

2026-11-28 OPEN：fresh Gate cohort虽通过3对c8+10.3548865741%筛选和真实race产品netns，c1中位−0.2645906961%且Authority Tx完全未减少，历史约20.6×单Writer写差距未闭合；新HEAD正式旧/新及百万复验、Hashi WAL/native转换/operator fence、在线RAID/EC重建写、跨物理机与掉电仍未完成。 见[实现与实测](../../docs/meta-files-gate-cohort-screen-20261128.md)。

2026-11-28 OPEN：8986159显式range内核保留，但Files collector真实筛选c8中位4.9902600961%<原5%，已撤回。整case少2,994 Authority Tx/3对正向不能授性能PASS；历史约20.6倍单Writer写差距与当前资格仍OPEN。Hashi conversion/operator fence、RAID/EC在线重建写、跨物理机/掉电仍未闭合。 见[筛选记录](../../docs/files-acquire-range-screen-20261128.md)。

2026-11-28 OPEN：weighted WAL-only显式应用合批已实现，但Files仍单条Acquire，尚无实际写路径合批/新A-B吞吐结论；约20.6倍历史写差距保持。原旧cohort候选未恢复；Hashi migration/operator fencing、RAID/EC在线重建、跨物理机及掉电仍未闭合。参见 docs/authority-wal-range-apply-20261128.md。

2026-11-28 OPEN：具体FD已定位Authority/WAL主写流（80.712%选中pwrite、99,318 fdatasync），未证明wall瓶颈比例或减少确认成本。真正多command合批/安全prepare与stage owner仍未接生产；显式Sync新I/O错误检查不能缓存跳过。历史20.6×写差距及原migration/operator/RAID/跨机/掉电项仍OPEN。

2026-11-28 OPEN：本轮逐PID证据定位Meta占sampled write_bytes约94%，具体DB/Sync次数与端到端主成本仍需实测；没有新提速结论，历史20.6×写差距未闭合。采样worker被reap会漏尾，Linux计数非物理流量；新sidecar不追授历史raw。文档检查另记录4个既有历史坏链接（artifact local-link-review.json），新增链接无坏链；后续单独维护。HashiCorp转换/operator fence/在线重建写/跨机/掉电仍OPEN。

2026-11-28 OPEN：NoFreelistSync局部少写15.99%未转化为真实三对c1吞吐（中位−0.0615%）且已撤回；历史10k写20.6×差距继续OPEN。旧ProcSampler.finish只保留聚合，2.313GB写计数不能归Meta/Data/Auth；已只读排除32MiB实体预分配/placement全map。HashiCorp转换/operator fence/跨机/掉电仍OPEN。

2026-11-28 OPEN：begin+prepare同RPC候选未达原5%门槛已撤回，c1中位4.9929637955%不能round成PASS。历史10k写20.6×差距未闭合；共识freelist重复写仅是待测线索，HashiCorp转换/operator fence/跨机/掉电仍OPEN。

2026-11-28 读取漏接批签已修，3对256文件同机诊断c1中位观察+23.715%，不能外推10k/1M或跨机。OPEN：旧/新10k write历史仍约20.6倍慢；两次Authority/native durable事务与额外控制往返仍需真实写A/B修复，禁止关Sync/quorum/Apply。HashiCorp转换/operator fence/物理资格仍未完成。

2026-11-28 OPEN：`ValidateFreshStaticSnapshot` 只证明单个新建 HashiCorp staging 的本地字节完整性与静态身份；没有 weighted WAL→HashiCorp native 转换、source quorum 等价证明、per-member durable publish/rollback、operator fence/drain、跨物理机或掉电证据。
2026-11-28 FreshSnapshot staging 已可绑定可选 payload SHA（待 gate/commit），但仍只是 initializing term/index-1 primitive；WAL/native conversion、source membership/quorum proof、逐成员 phase、rollback、operator fence、跨机与掉电继续 OPEN。

2026-11-28 rollout executable replacement window 已收紧（待 gate/commit），但 check-to-exec race/exec-FD pin、外部 service drain/shared-block fence、WAL/native conversion、跨机和掉电仍 OPEN。

2026-11-28 Authority 现在能在 live barrier 下导出 canonical CPFSAIM1；这仍不是 source membership/quorum proof。OPEN 继续包括 HashiCorp 多成员 WAL/native conversion、逐成员 durable phase、rollback、operator drain/fence、跨机与掉电。

2026-11-28 prepared migration 现在可只读绑定 CPFSAIM1 artifact；OPEN 仍是 source weighted membership/quorum proof、HashiCorp 多成员 WAL/native executor、逐成员 durable phase、rollback、operator drain/fence、跨机与掉电。

2026-11-28 MigrationRollout 已增加 FenceCommand 后的 Meta/Auth evidence fail-closed gate（待本步 gate/commit）；OPEN 仍是外部服务实际 drain/shared-block fencing、source weighted membership/quorum proof、HashiCorp 多成员 WAL/native conversion、rollback、跨机与掉电。

2026-11-28 CPFSAIM1 artifact binding 已补齐 source image digest/cut 的持久证据（待本步 gate/commit）；OPEN 仍是 source weighted membership/quorum proof、HashiCorp 多成员 WAL/native executor、逐成员 durable phase、rollback、operator drain/fence、跨物理机与掉电。

2026-11-28 fencing resume 现在在重复外部 Fence 前重验 HashiCorp source/member state，漂移时 fail closed；仍 OPEN：真实 operator drain/fence、target lifecycle、WAL/native conversion、跨物理机、掉电和默认 HashiCorp engine 切换。target_confirming 的运行态 `raft.db` 可能合法变化，未贸然添加同样前置检查。

2026-11-28 current detached `4e75209` old/current 3×(1k/10k) report and independent verifier are PASS, but 10k write is only 0.04853× legacy and random_read 0.00467×. This is a same-host single-writer durability comparison; formal 1M, multi-writer scaling, cross-host, power-loss, HashiCorp WAL/native conversion and operator fence remain OPEN. See `docs/old-singlewriter-qualification-4e75209.md`.

2026-11-28 `090bc4a` 的真实 disk4 pprof smoke 只定位到 durable bbolt/Raft commit、fdatasync、RPC/JSON 和 GC 样本；Data CPU 样本不足，mutex/block 未启用运行期采样。当前没有可安全宣称的端到端优化，正式性能、HashiCorp 多成员 WAL/native conversion、operator drain/fence、跨机和掉电仍 OPEN。见 `docs/multiwriter-pprof-diagnostic-20261128.md`。

2026-11-28 durable fence 后 evidence crash-resume 已有同 fence/不同 fence 回归；OPEN 仍是完整 operator drain/fence/start/rollback lifecycle、跨机/shared-block fencing、WAL/native conversion、掉电和默认 engine switch。

2026-11-28 stopping-resume source preflight 已实现并有 inventory-不变/成员漂移负控；待本步完整门禁后仍仅 local fail-closed，operator drain/fence、WAL/native conversion、跨机和掉电继续 OPEN。

2026-11-28 RAID5/EC per-object Repair/different-key 写入回归已通过；OPEN 仍是后台 all-object rebuild、reshape、进度/代际协议、物理故障和重建期间正式性能资格。

2026-11-28 weighted Raft commit probe 的单 read transaction 优化已通过 normal/race，但没有端到端资格；bbolt fsync、RPC 编解码、Authority FSM/native durable command 与正式旧/新性能差距仍 OPEN。

2026-11-28 weighted AuthServer 的真实同宿主 netns/veth 多数派门禁已通过；OPEN 仍包括跨物理机、物理掉电、operator drain/fence、weighted→HashiCorp 多成员 WAL/native conversion、默认 HashiCorp engine 切换和在线 RAID/EC。

2026-11-28 HashiCorp target-manifest publication now fails closed on
final/ancestor symlink paths. Remaining blockers are multi-member
weighted→HashiCorp WAL/native conversion, operator drain/fence, cross-host
networking, power-loss and default-engine cutover.

2026-11-28 HashiCorp quarantine now fails closed on final/ancestor symlink
roots, preserving destination members on rejection. The actual blockers remain
multi-member weighted→HashiCorp WAL/native conversion, operator drain/fence,
cross-host networking, power-loss and default-engine cutover.

2026-11-28 HashiCorp source-transfer preflight closes the avoidable case where
an already stale source inventory caused stop/fence before failure. It does
not close the actual multi-member weighted→HashiCorp WAL/native conversion,
operator drain/fence, cross-host networking, power-loss, or default-engine
switch blockers; the post-fence source race remains intentionally checked.

2026-11-28 `1c7050e` pure-Go product 的 HashiCorp/weighted Meta netns normal/race
四次通过并清理完成；race 仅 harness，spawned product 仍纯 Go。跨物理机、共享块
fencing、掉电、WAL/native conversion 和 operator drain/fence 仍 OPEN。

2026-11-28 `fdfa36b` HashiCorp Authority netns/veth normal/race 通过并清理完成，
闭合当前 HEAD 的同宿主多数派丢失/旧 leader 失活/替代追赶证据；跨物理机、共享块
fencing、掉电、WAL/native conversion 和 operator drain/fence 仍 OPEN。

2026-11-28 `9a78c5c` target-state rehearsal normal/race 通过且清理完成；它只
证明同宿主三成员 mTLS materialize/failover/rollback lifecycle。多成员
weighted→HashiCorp WAL/native conversion、统一 operator drain/fence、跨机和
掉电仍 OPEN。

2026-11-28 rollback 现对存在的 HashiCorp target manifest 做 Authority 绑定和
durable target ID/digest 校验，篡改/错配 fail closed；旧的 publication 前
rollback 若没有 reserved file 仍兼容。剩余多成员 WAL/native conversion、
operator drain/fence、跨物理机和掉电阻塞不变。

2026-11-28 HashiCorp target manifest external-path gap 已修复：rollout 在
`start` 前将已校验 manifest 原子 no-replace 发布到目标 Authority 固定路径，
因此 `AuthorityConfigChecked` 的精确 per-member `PeerNodeID` 在真实目标目录
可达。剩余阻塞仍是多成员 WAL/native durable state conversion、operator
drain/fence、跨物理机和掉电；manifest/transfer 不得冒充这些证据。

2026-11-28 migration-fence evidence ancestor-symlink guard 修复 standalone 输出重定向缺口；只关闭本机路径风险，没有新增跨机/掉电/服务 drain/fence 或性能资格。HashiCorp identity/WAL migration、默认 engine 与在线 RAID/EC 仍 OPEN。

2026-11-28 HashiCorp command assembly now consumes the version-1 target manifest's exact per-member PeerNodeID and retains shared legacy fallback only without a target manifest. No multi-member WAL/native conversion or rollback executor exists yet; cross-host, power-loss, default engine switch and online RAID/EC remain OPEN.

2026-11-28 duplicate ACK gate 只减少无状态变化时的本机 commit-tail 扫描；没有端到端性能资格，真正 Authority durable 串行/group commit、HashiCorp 默认切换、跨机/掉电和在线 RAID/EC 仍 OPEN。

2026-11-28 修复 HashiCorp rollback 在 inventory 与全部 member 目录被删光时误报成功的 fail-open：durable transfer intent/origin phase 现在约束空目标 no-op，目标已 materialize 或状态含糊时拒绝。rollout state 的新增字段已进入 v2 迁移，v1 读后下次写升级，旧 rollback 无 origin fail closed。仍未闭合 service drain/fence、native/WAL conversion、默认 HashiCorp engine、跨物理机、物理掉电、真正 group commit 与在线 RAID/EC。

2026-11-28 `commitDirect` 单对象 map fast path 的 files/root 全量、race、vet、纯 Go build 已通过；它只减少常见 fixed-window 的本机临时分配，Authority durable command 串行、完整 HashiCorp rollout、跨机/掉电与在线 RAID/EC 仍 OPEN。

2026-11-28 timer reuse 的 files normal/race、root full test、vet、纯 Go build 已通过；它只减少高冲突 EAGAIN loop 的 timer allocation，Authority durable command 串行、完整 HashiCorp rollout、跨机/掉电与在线 RAID/EC 仍 OPEN。

2026-11-28 当前 HEAD 的 local migration guards、target-state rehearsal、netns gates 和 bounded apply prefetch 均有真实门禁；正式 HashiCorp 默认切换、外部 drain/fence、WAL/native conversion、跨物理机、物理掉电、真正 group commit、在线 RAID/EC 和严格当前旧/新资格仍 OPEN。

2026-11-28 `SecureTransport.Validate` 曾只检查非本地成员间的重复 fingerprint，导致另一 voter 复用本地证书时错误通过；本步将本地 leaf fingerprint 纳入 `seen` 并补负控。该修复只收紧同机认证配置，未证明证书轮换/吊销、跨机网络或物理掉电。

2026-11-28 `c347b72` weighted/HashiCorp 四次真实 netns/veth 门禁通过并清理，但只关闭当前 HEAD 的同宿主多数派/追赶证据；跨物理机网络、物理掉电、shared-block fencing、默认 HashiCorp engine、native/WAL migration、operator rollback 和在线 RAID/EC 仍 OPEN。

2026-11-28 `fc29951` current smoke 全部成功但只能作同宿主回归观察（write c1/c2 99.430/121.689 ops/s）；正式 old/current、百万级、Hashi 默认切换、group commit、跨机/掉电和在线 RAID/EC 仍 OPEN。

2026-11-28 durable Create 曾让 `CommitExternal` 跳过显式 pre-drain，已通过 handle durability invalidation 修复并恢复 failure/retry/History 边界；真正 group commit、默认 Hashi engine、migration/rollback、跨机/掉电和在线 RAID/EC 仍 OPEN。

2026-11-28 HashiCorp write/read admission 只减少重复 `Node.Status` 读取，VerifyLeader/ReadBarrier、expected-term、Apply、native Sync 和最终状态复核继续保留；没有默认 weighted、跨机、掉电或正式性能资格增量。真正 durable command 串行/group commit、默认 Hashi engine、migration/rollback、在线 RAID/EC 仍 OPEN。

2026-11-27 `243277f` 关闭严格 Create 后重复 metadata Sync 的 generation 状态浪费；disk4 单对成功 smoke 只显示 write c1/c2 wall -4.84%/-4.04% 观察，候选首跑 503 失败保留，正式旧/新、百万级、跨机、掉电、HashiCorp 默认切换、migration/rollback、group commit 和在线 RAID/EC 仍 OPEN。

2026-11-27 `5264885` product netns gates 全部 normal/race 通过并绑定 disk4 ELF；证据仍仅同宿主 Linux veth，多物理机网络、物理掉电、shared-block fencing、默认 HashiCorp engine、native/WAL migration 与在线 RAID/EC 继续 OPEN。

2026-11-27 HashiCorp adapter `Node.Start` 现拒绝 snapshots final/ancestor symlink，避免 snapshot store 跟随 redirect 写外部树；该步只关闭本机路径风险，默认 engine、native/WAL migration、operator fence、跨机、掉电与在线 RAID/EC 仍 OPEN。

2026-11-27 Authority.Close 现在先取 gate 并标记 closed 后才 stop runtime，关闭 Start 发布窗口的 DB-close/Raft-live 竞态；不改变确认边界。默认 HashiCorp engine、native/WAL migration、完整 operator fence、跨物理机、掉电与在线 RAID/EC 仍 OPEN。

2026-11-27 `StartHashiCorpRaft` fresh `Last==0` state path 已拒绝 final/ancestor symlink，避免 `MkdirAll` 跟随 redirect 创建 identity/raft/snapshot；只关闭本机路径风险，默认 HashiCorp engine、native/WAL migration、operator fence、跨物理机、掉电与在线 RAID/EC 仍 OPEN。

2026-11-27 native migration executor 现拒绝 source/destination 的 lexical overlap、所有相关 ancestor symlink，以及 rollback 的双向 overlap/quarantine parent redirect；source 检查先于 lock/open，manifest path 也受保护。该步只关闭本机路径重定向/嵌套写入风险，不关闭 native/WAL 转换、operator fence、默认 HashiCorp engine、跨物理机、掉电或在线 RAID/EC。

2026-11-27 `8d619a6` HashiCorp Meta/Auth netns normal/race 已重绑通过；仅确认同宿主真实 namespace/veth 多数派路径。跨物理机网络、掉电、shared-block fencing、默认 engine switch、native/WAL migration 与在线 RAID/EC 仍 OPEN。

2026-11-27 weighted Meta netns/veth gate 已在 `8d619a6` normal/race 重绑通过，确认同宿主多数派丢失和替代选主路径；跨物理机网络、物理掉电、shared-block fencing、默认 HashiCorp engine、native/WAL migration 与在线 RAID/EC 仍 OPEN。

2026-11-27 Authority migration executor 现拒绝 source/destination/quarantine overlap 和 ancestor symlink，关闭 nested staging/parent redirect 风险；这不提供跨物理机、掉电或 operator fence/switch 证明，HashiCorp 默认切换与 native/WAL migration 仍 OPEN。

2026-11-27 显式 batch 的本机 durable 复核已减少为一个有界 read transaction，逐项 index/Entry/checksum、Sync/quorum/Apply 仍保持；未取得端到端收益数据，正式旧新/百万资格、HashiCorp 默认切换、migration/rollout、跨物理机/掉电和在线 RAID/EC 仍 OPEN。

2026-11-27 已补齐 `persistStateLocked` hard-state-only tail 的 key/index、Entry 语义和 checksum 校验；合法 JSON corruption 现 fail-closed 并回滚 hard state。该步未改变确认边界，也没有端到端性能收益数据；正式旧新/百万资格、HashiCorp 默认切换、migration/rollout、跨物理机/掉电和在线 RAID/EC 仍 OPEN。

2026-11-27 `ReadBarrier` exact `last==Commit` 已复用同一成功 term lookup，减少一处本地 bbolt read；不改变 fresh quorum/ReadID/Sync/Apply。该修复没有端到端收益实测，正式旧新/百万资格、HashiCorp 默认切换、migration/rollout、跨物理机/掉电和在线 RAID/EC 仍 OPEN。

2026-11-27 `faf8138` 后 HashiCorp Auth/Meta netns/veth normal/race 仍通过，但只属于同宿主证据；默认生产 engine、native/WAL migration、operator drain/fence、跨物理机网络、物理掉电与在线 RAID/EC 故障写入仍 OPEN。

2026-11-27 已关闭一个启动前配置缺口：显式 HashiCorp static voter 现在要求等正权、正 priority、精确成员/pin 集合和本地 Advertise 映射。仍 OPEN：默认生产 engine 切换、三节点 Authority native WAL/snapshot 迁移与回滚、operator drain/fence、跨物理机网络、物理掉电、在线 RAID/EC 故障写入；同宿主 netns 仅是局部证据。

2026-11-27 HashiCorp current netns gate 通过但仍未完成默认生产 engine 切换、三物理节点、离线迁移回滚、跨物理机和掉电证据；不得以同宿主 netns 结论覆盖这些项。

2026-11-27 RPC payload fast path 尚无正式吞吐资格；只证明本地 Marshal 来源不重复做 fitsFrame 语法扫描，writer 最终 Marshal/HMAC/Sync/quorum/RF3 边界未改变。

2026-11-27 direct.prepare 读证明候选因正式screen NOT_MET撤回：c8中位仅+0.138715%且1/3正向，不能把局部稳定卷2→1轮说成吞吐收益。Root/产品/真实race均PASS但不授正式性能资格；完整跨机/掉电/生产Authority切换仍OPEN。见[报告](../../docs/direct-prepare-read-proof-screen-20261127.md)。

2026-11-27 验收措辞澄清：709218d历史百万级与dcdfbae历史旧/新PASS保持各自原范围；OPEN仅指尚未绑定当前HEAD的复验及原未闭合项，不撤销历史证据，不为本次短screen重授资格。 见[范围澄清](../../docs/writerlease-acquire-cohort-screen-20261127.md)。

2026-11-27 A候选正确性/产品/首审PASS不关闭性能差距：c8+0.518242%<5%，实际36DB未证多Acquire cohort或整轮事务减少。主树未引入新Authority/Acquire接口；通用groupcommit、正式新HEAD旧新/百万、rollout/全局退役/在线RAID/跨机掉电继续OPEN。 见[筛选](../../docs/writerlease-acquire-cohort-screen-20261127.md)。

2026-11-27 B只关闭显式Raft多opaque-command一次本机同步Tx原语；当前文件生产写未使用新batch，性能差距仍OPEN。Authority planner/跨域fencing/StageBatch及真正生产资格、rollout/全局代际/在线RAID/跨机掉电均未闭合。 见[实现](../../docs/weighted-durable-batch-20261127.md)。

2026-11-27 C正确性/产品/首审PASS不关闭性能差距；实际E2E无多token合批，c8+1.944%低于5%而未采纳。当前正式旧新/百万、通用groupcommit、rollout/全局代际/在线RAID/跨机掉电继续OPEN。 见[筛选](../../docs/cleanup-gate-cohort-screen-20261127.md)。

2026-11-27 Dwait实际同步调用已测，但不能由其区间并集直接解释全RPC/FSM/调度等待；schedstats/delayacct不可用不是零等待，其他两Data未trace。性能、真正groupcommit/正式新HEAD对比和既有Multi-Writer OPEN仍未闭合；下一cleanup cohort仅待验证候选，见[报告](../../docs/multiwriter-sync-wait-diagnostic-20261127.md)。

2026-11-27 性能差距仍 OPEN：same-cut ACK 候选局部真实 Call 去重成立，但三对 c1/c8 观察 −2.580%/−7.097%，未采纳并恢复 H。事务/调用次数下降、QA 和首审 PASS 都不能证明整体提速；三样本也不证稳定回退或单一因果。实际 Meta 持久调用 wall 成本尚待诊断，见[记录](../../docs/raft-samecut-ack-screen-20261127.md)。

2026-11-27 原TLS失败的具体随机指纹/被探端口owner未知，不能倒填归因；fixture修复只关闭已证可达的输入/目标/接纳观测缺陷。K性能候选未采纳，性能差距和原Multi-Writer OPEN边界保持，见[记录](../../docs/hashicorp-tls-rejection-fixtures-20261127.md)。

2026-11-27 H确定性park-run复现只关闭复制交接丢即时kick，原生产heartbeat可兜底；未证它是当前吞吐差距主因；三对c8各侧中位−3.313%/配对中位−4.101%，成本待优化，不能称无回退。fault idle+park测试未动态组合pending达quorum/真实run消费commit通知/另一peer错误，该范围限制保留。正式旧新/百万当前资格、长锁convoy、真正groupcommit、完整rollout、全局dirty退役、在线RAID与跨机/掉电仍OPEN，见[报告](../../docs/raft-replication-handoff-20261127.md)。

2026-11-27 U候选正确性和真实产品门禁PASS仍未解决性能差距：c8中位−0.043%、1/3正向，已按原门槛拒绝；namespace仍原生产两事务。整轮Tx核账不是timed fsync采样。当前HEAD正式旧新/百万资格、长锁convoy、完整rollout、全局dirty退役、在线RAID、跨物理机和掉电继续OPEN，见[证据与限制](../../docs/namespace-native-atomic-screen-20261127.md)。

2026-11-27 闭合本次eventual/bbolt重开EADDRINUSE的fixture端口所有权空窗及新test readiness无timeout/端口分配顺序风险；不是全部fixture端口资格。U原fullFAIL仍INCOMPLETE，namespace优化未采纳/未计时。整体性能差距、全局退役、完整rollout、在线RAID、跨机掉电仍OPEN。 见[端口所有权修复](../../docs/metadata-replica-listener-ownership-20261127.md)。

2026-11-27 已闭合普通weighted Transact的stale journal cut→same-term reactivation→重复应用seq提交故障：clean17c原journal同步Tx→RAM前真实FAIL、guard-onlyFAIL，修复提前ErrNotReady且fresh调用成功，完整root/实际产品门禁通过。Bootstrap任意外部并发仍是独立未证风险OPEN；已有diverged committedWAL不自动修复。R native-first候选c8+3.80%未达5%且暴露此边界，已撤回；整体性能差距、当前HEAD正式旧新/百万新资格、namespace convoy、全局退役、完整rollout、在线RAID、跨物理机与掉电仍OPEN。 见[准入修复](../../docs/authority-admission-cut-20261127.md)与[拒绝筛选](../../docs/placement-native-atomic-screen-20261127.md)。

2026-11-27 P候选NOT_ADOPTED：c1−0.3169277%、c8−4.5500876%，c8三对全负；3样本无CI，不称稳定生产回退。候选namespace进展回归通过但未保留于主树，当前长publish/append状态锁、convoy、正式旧/current差距继续OPEN。v1旧取消test state锁不再等于join已在私有v2精确适配；原件保留。真正groupcommit、全局dirty退役、rollout、RAID在线写、跨机/掉电未闭合；下一native Authority合并仍仅审查。见[记录](../../docs/direct-publish-commit-lock-screen-20261127.md)。

2026-11-27 通知唤醒不是当前吞吐修复：三对c1/c8中位−2.157%/−1.124%，预声明c8≥5%未达，候选已撤回。W c8 lockContext16.26283s/Authority.acquire13.95109s为重叠累计，不能当原9ms写入或正式约24.5倍差距的因果份额。current长publish/append与Authority串行成本仍open；P owner接线尚未验收。真正groupcommit、全局dirty退役、完整rollout、RAID在线写、跨物理机/掉电继续open。见[完整失败筛选](../../docs/files-state-wakeup-screen-20261127.md)。

2026-11-27 [direct.begin](../../docs/direct-begin-lock-boundary-20261127.md)已修namespace等待远端Acquire/签票的响应阻塞，原路由负控精确失败；完整门禁/实际产品/race通过。但4800写诊断c1中位111.419→110.522(−0.805%)、c8 136.452→137.072(+0.454%)，没有整体/稳定收益，正式旧/current主要差距仍OPEN。publish_commit/append长路径、真正groupcommit、generic/HTTP/background dirty owner退役、完整生产Hashi/native WAL rollout、RAID在线故障重建写及跨物理机/掉电未完成。

2026-11-27 RPC per-loop HMAC只有低分配确定收益，三对真实写c1 +2.10%、c8 −1.71%无整体/稳定吞吐结论；Q/T profile12项9strict contained、c8前导最大6.278ms和trace首调用早0.295ms，严格窗口INCOMPLETE。ReadInode是bbolt页解析，实际body256B不补齐1MiB；未证正常路径O(total files)扫描或固定heartbeat等待。现存direct fallback持s.mu→f.mu跨Acquire/Publish/Commit/Sync使同namespace c8串行，尚无wall占比，不足以解释全部c1旧新差距；下一步先拆begin且保留provisional ownership/quiesce/persistLease，proof不放宽。主要性能/真正groupcommit/全局dirty/完整rollout/在线RAID/物理资格继续open。

2026-11-27 RPC优化验证因原 HashiCorp 三进程 fixture 预选端口后 close→child bind 空窗失败，原占用者未观测。独立 retained-listener/FD handoff 修复不降低 mTLS 或 quorum，但父 backlog 跨kill仍存在，不能将其称 TCP endpoint 死亡测试。RPC实现仅有局部低分配证据、AB0build/0timed；正式性能差距与 group commit/全局退役/rollout/RAID在线/跨机掉电仍 open，完整门禁见 docs/hashicorp-listener-handoff-20261127.json。

2026-11-27 性能仍未闭合：同RPC proof机械减少至多一次读quorum，但真实四case c1 −1.85%、c8 +3.78%，只有2样本/variant，不证明整体或稳定收益/生产命中率。原Hashi race file.sync EOF仍缺唯一归因（独立5027580已修已证dispatch机制）；History全部原路。stage RF3只保留producer计数/方法，最终19200对象独立复核不能升格perACK/mapping coverage。根完整/实际weighted和Hashi普通及race通过只关闭本步范围；下一步热写profile、正式性能差距与其他全局/物理验收保持open。

2026-11-26 同代Hashi dispatch backlog误退役机制已有真实129barriers负控、最小修复与三Meta三RF3 netns普通/实际race验证；不把原无retirement日志的file.sync EOF唯一归因，单次诊断另在create捕获同term/activation Readyfalse退役。proof仍parked未提交且AB0；正式吞吐差距、真正groupcommit、全局dirty退役、完整rollout、在线RAID/EC故障写与跨物理机/掉电仍open。见docs/hashicorp-dispatch-readiness-20261126.md。

2026-11-26 709百万权重误报的独立sidecar已闭合，原始20PASS和性能数据保持，元数据完整资格按warning撤回；配置路径不是exec当刻签证，未重验旧worktree/binary/sidecar。当前性能仍open：1d92528小矩阵没有整体收益；新post-commit proof隔离实现尚无PASS/性能结论，不能用纯Status证明远端没有新leader，必须依赖同RPC内成功quorum proposal且保留真实Sync。原403无AuthCode、真正groupcommit/全局dirty退役/rollout/在线RAID/物理资格仍open。

2026-11-26 WAL-only每条Lease Apply从2事务变1但没有端到端整体收益：同fac94af四case c1 +0.76%、c8 -1.69%，每侧2样本无稳定gain/CI，不累计不同commit诊断百分比。五application commands/串行quorum瓶颈仍在，Acquire prepare仍clone与Stage扫描，持mu跨Tx尾延迟需关注。最终root和weighted/Hashi真实产品全过不关闭原无AuthCode403历史归因、百万权重勘误、全局代际退役、完整rollout、在线RAID故障写及物理资格。

2026-11-26 registerNode短心跳固定1s退避缺陷有真实barrier/RPC/HEAD旧代码负控与修复，过期无ACK仍拒绝；这不能精确归因原root七包race backup后team-b写403（日志无AuthCode）。WAL-only最终root/product/AB仍需重绑本步nodefix，未计时不能报收益；709百万权重误报另有108输入/62检查补审待独立errata，正式吞吐差距/全局退役/rollout/物理故障仍open。

2026-11-26 writerlease普通Apply重复旧seq使Hashi committed Pending重启无法就绪的缺口已独立修复；同一真实旧API fixture原代码FAIL、修后普通/race和完整门禁通过。纯WAL staged优化尚未提交/性能AB尚未执行，不能将其第一版现有产品gate通过当新增取消断点已验；_banc含原失败与修后v2各份证据。709218d百万资格原md:95及raw/summary另有Meta权重误报，实际1/1/1 priority100/80/60，需独立勘误，性能数值未重算。正式旧新吞吐差距、generic/HTTP/background/dirty retirement、完整rollout/RAID在线故障写/跨机/掉电仍open。

2026-11-26 benchmark producer/两个consumer权重错误已修，三报告族14current raw/14summary的实际42Meta等权经独立只读审计确认；历史拓扑元数据完整资格撤回，不能沿用旧verifier PASS宣称真实配置权重已验。200次新smoke只证明新报告/配置一致；旧10k约24.5倍吞吐差距仍open。不要为合批lease释放人为等下一Acquire，成功mapping后的token必须保持真实持久释放语义；后续优化仍需保留Sync/quorum/RF3与原错误不重放契约。

2026-11-26 新审计确认benchmark脚本把configuration.meta.voter_weights硬编码为[120,100,80]，当前四case实际12份Meta均[1,1,1]、priorities[100,80,60]，Auth单voter1且Data无该误报；raw保留、真实config SHA绑定，脚本/历史报告权重维度待独立修复复核。pending缩至1笔本地事务与小矩阵+10.88%/+5.41%不消除约24.5倍正式差距，不是多command groupcommit。WAL crash fixture的Apply是RAM map，真实native组装由产品门禁另验；跨机/掉电/完整rollout、generic/HTTP/background/dirty retirement仍open。

2026-11-26 旧Files借新Authority代际的入口/health与direct mapping prepare窗口已修复；精确skip-callback负控证明原durable Validate仍成功时旧请求会改变mapping。剩余generic metadata/兼容HTTP/background（含direct前置flush混用路径）尚未代际fence；namespaceServices.Close在Files失败后仍关Runtime且Runtime/core sync.Once可能固化首次错误，dirty/staging/history/orphan owner不能靠永久Engine.Update guard或统一关闭豁免解决。底层Hashi dispatch Ready短窗也保留。完整门禁通过不等于吞吐差距已解或跨机/掉电/完整生产迁移合格。

2026-11-26 publish_commit 仍为placement+namespace两次原事务与原有应用命令边界（cleanup保留既有合批）；最后续租移至Publish前，慢Publish可耗尽期限并拒绝后续commit，未引入隐式server续租。首次race EOF没有逐次retirement trace，已确定修复正常Pending生命周期bug并保留其余dispatch/generation边界。两组交错诊断 3200 writes/0 failure，中位 c1/c8 观察 +3.80%/+4.31%，仅同宿主小矩阵，未关闭正式性能差距；不能把单decoder/少RPC升级成正式吞吐或旧/current差距已关闭。

2026-11-26 新候选实际 race product 在多数派恢复后 direct.publish_commit baseline WriteAt 收到 EOF；原失败保留，未进行 A/B或提交该功能。确定性负控与完整门禁确认并修复 HashiCorp 正常 Pending 被 decorate 误作 Active=false 的确定性缺口，但缺逐次 retirement 事件，不能声称这次 EOF 已动态归因。底层 node Ready 的 commit→FSM dispatch 短窗、health/Files 服务代际绑定仍未关闭；修复不减少确认边界。

2026-11-26 原 full-suite starting-resume 失败已定位：target inventory JSON 的 CreatedAt 被误当 state 身份，跨秒同数据误拒。独立修复、确定性旧源码负控与完整门禁已完成。native readiness 主树变更暂存 NnL6NUw0/suspended-main，候选 publish_commit 暂存 wb3alq0r/suspended-feature；原 actual race EOF 与剩余底层 dispatch/generation 绑定边界仍保留，性能差距未关闭。

2026-11-26 原live plan HashiCorp native CommitAdmission因果回归已关闭：固定5f82ad6真实产品普通/race通过，仅跳过Engine admission使旧commit成功并改变mapping的负控精确失败。仍不覆盖拟新增publish_commit真实Hashi产品、跨物理机、物理掉电、完整operator stop/fence/start/confirm/rollback/native drain。生产默认weighted未改；正式10k write24.5倍差距仍未解决，codec小矩阵不构成稳定整体收益。

2026-11-26 codec微基准改善不能等同数据写性能解决：真实c1/c8只观察+0.70%/+2.51%且每侧两样本，无稳定总体收益结论；正式dcdfbae 10k write91.898 vslegacy2250.352 ops/s差距仍存在。两次SDK准备超时（无产品/操作）原报告保留，第三次完整缓存复用通过，不能删失败记录。native admission同live plan证据已隔离验证、待独立整合；完整生产rollout/外部故障边界仍未闭合。

2026-11-26 dcdfbae正式3×2旧/current来源、正确性、数值、runtime资格已PASS，关闭该声明矩阵的对照缺口；历史3×3 INCOMPLETE及未覆盖100k/1M对照保留。性能仍未闭合：10k current write91.898、legacy2250.352 ops/s（约24.5倍差距），不能把资格PASS说成无性能回归。HashiCorp native admission、完整operator rollout/native drain、RAID/EC故障中写入、跨物理机及物理掉电仍分别待验。

2026-11-26 HashiCorp paused-writer组合已具备同宿主真实netns普通及实际race产品证据和FenceAll负控；旧commit使用replacement本地handle+旧token，ESTALE不是native Manager.Validate执行证据，不能据此关闭native admission独立注入或完整生产rollout。Authority.Active早于Files activation，门禁必须等产品health后再一次fresh List；旧Expires前严格Fence推进/旧record消失/同range新提交均已验证。跨物理机、物理掉电、native/WAL迁移、生产默认HashiCorp与正式old/current资格仍未闭合；性能诊断+14.56%/+17.68%仍只绑定e7749eb前后小矩阵。

2026-11-26 cache诊断+14.56%/+17.68%不是正式old/current资格；仅weighted read解码优化，HashiCorp未变，五个application command/持久屏障仍在。cold周期读耗时+3.94%–7.90%且19→21alloc，顺序重放可能承担成本；20s CPU GC反而4.86→5.72s，不能宣称整体分配/GC下降。正式当前HEAD比较、HashiCorp paused writer/native admission与完整rollout、RAID/EC在线故障、跨机及物理掉电仍未闭合。

2026-11-26 direct.prepare移出状态锁只修复慢Store/签票阻塞无关请求；两组400×c1/c8 wall中位数观察+0.91%/+1.10%，没有可辨识吞吐收益。取消后的pending/mutation归还仍需短s.mu，剩余generic direct.begin/publish/renew/commit仍可持锁等待底层。五条application command与持久屏障保留，不能靠关Sync/RF3提前ACK。后续Raft解码优化必须逐字节复核当前WAL，正式当前HEAD旧/新、跨机/掉电和生产rollout仍未闭合。

2026-11-26 cleanup batch不解决常规小写吞吐：四轮×三Meta均800释放命令/800目标，约1%的wall差异不构成收益。32-plan真实session.close合成1条只证明积压路径；MaxPlans现在同时覆盖active/queued/in-flight，慢清理会在Acquire前EAGAIN。最佳努力错误/超时不证明durable lease撤销。direct.prepare仍持全局状态锁等待Store/签票，后续需安全分阶段并重验epoch/期限/所有权；跨机、物理掉电、正式old/current及生产rollout仍未闭合。

2026-11-26 Close不再持s.mu裸等releaseWG，短deadline可返回并保留资源；但ReleasePrepared/reference.Close/CloseLocal的底层不可取消边界仍存在。负控使用真实direct RPC和可控WriterLeases替身，不是真实Raft多数派/网络故障；本步不改变5个Authority command性能瓶颈、RF3或持久确认边界。

2026-11-26 Auth batch仅在一个Auth voter的同宿主诊断上观察3.87%/5.46% wall缩短，不能外推三Auth quorum/跨机或正式old-current资格。新Raft Meta要求先升级Auth；旧Auth未知方法fail closed而不降级。每小写5个Authority command与持久事务仍在，create/post-publication Sync未跳过；跨机、物理掉电和完整生产rollout仍未闭合。

2026-11-26 Meta批量签票同机两组交错仅观察c1/c8 wall缩短1.27%/3.31%，样本无置信区间且非正式old/current资格。external Auth仍3次RPC及各自门禁；每小写仍5个Authority application command（含异步release）。create与post-publication Sync保留健康/领导权意义，不能用durable capability直接跳过。47次历史leader固定fsync推导不含Data，当前对应45，不能称端到端总数。跨物理机、掉电与正式对比仍未闭合。

2026-11-26 Data inventory 单条快路径只去掉“队列为空仍等待 1 ms”的固定延迟，同 harness 端到端无可辨识收益；group commit、同步 receipt 和 payload/RF3/quorum 边界未变。

2026-11-26 性能归因已定位到 5 个串行 Authority/Raft command 和每 command 2+2 次 bbolt transaction；当前 c=1/c=8 P50 仍是 15.4/88 ms。优化必须减少命令或安全共享落盘屏障，不能用异步确认或关闭 Sync。

2026-11-26 rollout quarantine resume 只证明本机 durable 状态可恢复：两个 directory rename、manifest phase 改写和 terminal state 写仍是独立操作，没有跨目录原子性；崩溃仍可能留下一个已 quarantine 一个未 quarantine 的中间态。测试使用 fixture 的本地进程和文件，不含真实 operator quiesce、native drain producer、旧 writer 跨节点 fencing、跨物理机网络、物理掉电或生产默认 engine 切换。

2026-11-26 Placement 单屏障只删除本机索引冗余 fsync；真实 100 次 A/B 显示 c=8 1.266681→1.316 s 的轻微差异，不能写成吞吐收益。真实 leader trace 约 49.5 fsync/op，Authority 与 weighted Raft 各约 21.8/op，Namespace 4.7/op，Placement 仅 1.3/op；逐逻辑写仍串行执行 `writer-lease acquire`、`placement publish`、`namespace commit`、异步 `writer-lease release`。后续必须缩短这些 Authority/Raft 持久事务或安全 group commit，不能用 TTL、内存锁或关闭 Sync/副本替代。

2026-11-26 rollout source cut 已绑定 canonical Authority.Source；当前 command environment 仍需保证继承的旧 `CPFS_MIGRATION_*` 不会 shadow durable state。真实 native drain producer、HashiCorp paused writer/FenceAll/ESTALE、跨物理机网络、物理掉电和生产默认 HashiCorp 切换仍未证明.

2026-11-26 evidence envelope 已绑定三类 ID/kind/phase/destination；source cut binding 将进一步绑定 canonical Authority.Source。真实 native drain producer、HashiCorp paused writer/FenceAll/ESTALE、跨物理机网络、物理掉电和生产默认 HashiCorp 切换仍未证明。

2026-11-26 本步提交 已修复 rollout evidence replay gap：Meta/Auth 使用带 kind/phase/三类 ID/destination 的 `MigrationFenceEvidence` v1，native 使用 `MigrationDrainEvidence` v1；语义校验后才比较 SHA，任意字节、旧 migration、Meta/Auth 互换不能进入 serving/quarantine。仍未闭合：evidence source cut 对 canonical bundle 的复核、真实 native drain producer、HashiCorp paused writer/FenceAll/ESTALE、跨物理机网络、物理掉电和生产默认 HashiCorp 切换。

2026-11-26 `953e70b` rollout binding rerun 仅覆盖 disk4 同宿主外部 argv helper 与本地 Auth HTTP；真实服务生命周期、native drain、旧 writer 跨节点 fencing、跨物理机网络、掉电和生产切换仍未证明。

2026-11-26 migration-fence 已 fail-closed 绑定 rollout fencing phase、evidence path 和三类 migration ID，但只验证本地响应字节；native drain 内容、旧 writer 跨节点 fencing、服务 stop/start、跨机网络、掉电和生产切换仍未证明。

2026-11-26 `dac78fe` Auth/Meta netns/veth 普通/race gate 通过，但只证明同宿主 Linux 多进程网络；Meta 的 race harness 仍启动纯 Go product binary。跨物理机交换机/防火墙、掉电、native/WAL target-state 和完整 operator rollout 仍未证明。

2026-11-26 `migration-fence --evidence-file` 只持久化已认证的 Meta/Auth fence response；quiesce 字段必须由真实服务 callback 提供，CLI 不会伪造。native drain、旧 writer 跨节点 fencing、跨目录原子性、跨物理机网络、掉电恢复和生产默认引擎切换仍未证明。

2026-11-26 `migration-fence --service auth` 现在能通过 `/v1/auth/control` 以 NodeID `auth` 发送 admin RPC；测试证明路径和身份接线，未证明服务实际 quiesce、跨节点旧 writer fencing、跨物理机网络、掉电恢复、native/WAL 转换或生产切换。

2026-11-26 Authority entry-hash A/B only compares checked versus already-validated local bbolt journal stores for 128 B/1 MiB payloads (the 64 MiB sub-benchmark is explicit one-shot). It does not qualify end-to-end Raft, RF3, cross-host or crash performance; ordinary untrusted wrappers remain checked.

2026-11-26 `6e25b31` target-state rehearsal rerun passed on isolated disk4 (1.166s pure Go, 2.223s race), but it remains same-host loopback/mTLS evidence; Meta/Auth/native operator drain/fence, cross-host networking, power loss, native/WAL conversion and production default-engine cutover are unproven.

2026-11-26 rollback retry now rejects an existing partial-quarantine member whose complete inventory record changed; it still cannot make per-member renames atomic, and post-completion external tampering is only detected on a later retry. Native/WAL conversion, operator drain/fence, cross-host networking and power-loss recovery remain unproven.

2026-11-26 native migration source inspection/hash/copy now bind stable descriptors locally; native/WAL conversion, source content semantics, operator drain/fence, cross-directory publication, cross-host networking and power-loss recovery remain unproven.

2026-11-26 migration-fence input now binds its final file descriptor locally; file content semantics, operator drain, cross-node writer fencing, cross-directory publication, cross-host networking and power-loss recovery remain unproven.

2026-11-26 server target-state directory map reads now bind the final file descriptor locally; parent-directory replacement, input semantics, operator drain/fence, cross-directory publication, cross-host networking and power-loss recovery remain unproven.

2026-11-26 Data transfer buffer-pool A/B only measures same-host `BenchmarkClientLocalHTTPGet` allocation/latency for a 512 KiB object. `sync.Pool` reuse is opportunistic and its backing slice may retain scratch bytes; it does not prove Data/RF3, cross-host, crash or formal performance qualification; client-owned result buffers remain unpooled.

2026-11-26 rollout rollback now requires a matching post-run target inventory digest when opened HashiCorp state differs from the pre-start transfer record; the separate `.rollback` inventory preserves both records. Operator proof still owns zero writes/target fencing, and cross-host, power-loss, native/WAL conversion, and production cutover remain open.
2026-11-26 target-state lifecycle rehearsal now covers real same-host mTLS materialize/restart/leader-kill/replacement/quarantine with inventory binding. It still leaves per-directory publication non-atomic, native/WAL conversion and operator Meta/Auth drain/fence outside the executor; cross-physical-host networking, whole-machine power loss, and production default-engine cutover remain open.
2026-11-26 Materializer source copy now binds each regular file locally; per-directory publication remains non-atomic across members and WAL/native conversion, operator fencing, cross-host, and power-loss evidence remain open.
2026-11-26 HashiCorp bootstrap marker path binding is hardened locally; state materializer copy and operator lifecycle evidence remain open, as do cross-host and power-loss qualifications.
2026-11-26 Native migration manifest path binding is hardened locally; HashiCorp bootstrap marker/materializer copy and operator lifecycle semantics remain separate, with cross-host/power evidence open.
2026-11-26 Durable rollout state path binding is hardened locally; native migration manifest and operator lifecycle semantics remain separate gaps, and this does not close cross-host/power evidence.
2026-11-26 Source inventory digest no longer reopens the path after validation; remaining rollout/native manifest state readers still require equivalent stable-FD treatment. This is local path binding only and does not close production lifecycle or cross-host/power gaps.
old-singlewriter formal verifier 的 2×2 fixture 现在在调用 `verify()` 前恢复默认 3×3 全局，修复测试状态污染风险；这不改变历史 3×3 报告的 `INCOMPLETE` 结论，也不提供新的性能结果。

RPC `frameMAC` 小 payload 的约 36→8 alloc、约 2.1→1.3us 结果只来自本机纯 Go HMAC microbenchmark；大于 64 KiB 仍走旧流式路径。虽有旧 `macFields` 逐字节等价测试，仍未证明 Meta/Data 端到端吞吐、Raft/barrier、RF3 或 fsync 改善。

rollout 现在在 Linux 取消外部命令时终止自有 process group，修复派生 helper 残留窗口；非 Linux 仍使用便携单进程取消。该测试不证明 operator 服务 drain、旧 writer 跨节点 fencing、native/WAL 转换、跨物理机网络或掉电恢复。

rollout evidence reader 现在 Linux 使用 O_NOFOLLOW 和稳定 fd，减少 path replacement 竞态；非 Linux 仍只有 lstat 前置检查，且文件内容语义、operator drain/fence、跨机和掉电仍未证明。

2026-11-26 placement Publish A/B 只去掉一次本地 bbolt readback，仍保留 RF3 receipt、payload/file Sync、Meta quorum、fencing 和 authority 提交；1.7% wall 与 4.1% allocations 仅来自同机 32 KiB RF3 Local HTTP 微基准，不能当正式性能资格。若自定义 Committer 违反“mutation 应用精确 Prepared record”的契约则不在支持范围；正常 SetCommitter/Apply 路径已由真实回归覆盖。

Auth netns gate 只证明同宿主 veth 隔离和三节点 HashiCorp majority/failover；它不证明跨物理机交换机/iptables 故障、整机掉电、native/WAL target-state executor、跨目录原子 rollout 或生产默认引擎切换。真实 Meta/Auth/native operator evidence 仍未闭合。

`9071aae` 的 33-stage smoke 只证明同宿主 loopback 组合路径；报告绑定的二进制和清理 SHA 不扩大为跨物理机、掉电、native/WAL executor、HashiCorp 默认生产切换或正式 old/current 性能资格。

2026-11-26 `6b5fe12` Data 变更后的 product netns/veth gate 13.766s PASS 仍只是同宿主 Linux；跨物理机网络、整机
掉电、native/WAL target-state executor、HashiCorp 默认生产切换和正式 old/current 对比未闭合。

2026-11-26 `6b5fe12` smoke 33 stages/0 failures 仅证明同宿主 disk4 loopback 的正确性/清理；write/append wall time
不能与旧提交构成正式 A/B，也不能隔离 inventory batching、payload fsync、RF3 receipt、Meta quorum 或宿主负载。
跨物理机、掉电、HashiCorp native/WAL target-state executor 和正式 old/current 对比仍未闭合。

2026-11-26 Data inventory group commit 只合并单个 Data 进程内的 bbolt catalog Update；每个调用等待事务完成后
才返回，payload 文件/目录 fsync、RF3 receipt、Meta quorum 和 fencing 未减少。2.096512ms/op 对父 2.496699ms/op
仅来自 32 并发 catalog microbenchmark，不是端到端性能资格；跨进程、跨物理机和正式 old/current 对比仍未闭合。

2026-11-26 rollout proof 现在会重算三份 evidence 文件 SHA-256，但文件内容的 Meta/Auth/native 语义仍由外部 operator
负责；它不证明三节点统一 drain、旧 writer 外部 fencing、WAL/native 转换、跨目录原子性、跨物理机网络或掉电。

2026-11-26 current `48992ca` netns/veth 复跑通过 1.456s/11.991s，race harness 2.671s/13.112s，但证据仅是同一宿主 Linux namespace/veth；跨物理机
网络、整机掉电、native/WAL target-state executor 和 HashiCorp 生产切换仍未闭合。测试自有资源已清理，不能把该 gate
写成跨机或掉电 PASS。

2026-11-26 credential verify fast path 只减少常见小 grant 的一项 map/切片分配，JSON/HMAC/Grant 校验和 Data/Meta
主要成本仍在；单机微基准不构成端到端性能资格，不能把它写成撤销或分布式一致性缓存。

2026-11-26 `83d1415` Local sync smoke 33 stages/0 failures 只是一轮 disk4 loopback 诊断，未形成 clean before/after
端到端性能资格；目录 barrier 仅合并单进程同目录的 `SyncDir`，文件 `Sync`、RF3/quorum/receipt/fencing 仍在。
跨物理机、掉电、HashiCorp native/WAL target-state executor 和正式旧/新对比继续未完成。

2026-11-26 Local directory barrier 只在单个 Local 进程、同一对象目录中合并已发布目录项；跨进程/实例仍各自
`SyncDir`，目录 syscall A/B 不是 Data/RF3/端到端性能资格。文件 `Sync`、quorum、receipt 和 fencing 未减少；
需在完整门禁及当前 Data smoke 中继续核对持久读回。

2026-11-26 requestMAC text buffer 的微基准改善仅覆盖本机签票 CPU；`VerifyCredentials` 的 JSON/HMAC/Grant 校验和
Data `Syscall6`/native Sync、Meta quorum/bbolt 仍是主要成本，尚无端到端性能资格。协议字节等价性和全仓门禁完成前
不得宣称收益。

2026-11-26 `815dde1` disk4 smoke 真实跑完 33 stages、0 failures，但只有单宿主 loopback 一轮，不能与旧提交构成
正式 before/after，不能解释为端到端性能 PASS；report/summary 只保留在 disk4。跨物理机网络、掉电、HashiCorp
三成员 native/WAL target-state executor 和旧/current 正式对比仍未完成。

2026-11-26 ApplyReplication 新序列少一次本机 bbolt View，但 payload 解码现在发生在同一 Update callback 内，会延长写事务持锁时间；当前仍有 1<<20 操作上限，需以受控 A/B 验证净收益。旧序号坏 payload、Sync failure/retry 和持久确认边界保持，不能宣称 group commit 或跨机性能资格。

2026-11-26 weighted `ProposeInTermProof` 只把 proposal 完成时的 leader/term/ready/applied 观察与 gate 绑定，删除一次本地 Status 锁/快照；它不减少 quorum、native Sync、RF3 或端到端网络成本，也不是跨进程 fencing/吞吐资格。HashiCorp proposal 的 quorum VerifyLeader 仍保留。

2026-11-25 placement `preferRegion` 仅优化本机 RF3 读取排序控制面：同区有效副本身份精确匹配后稳定分区，未改变持久映射、Data 校验或 fallback。合成基准约 445ns→150ns、5→1 alloc，不是跨物理机/网络吞吐资格；Authority/Raft/bbolt/native Sync 逐操作成本仍未闭合。

2026-11-25 placement `validateRecord` 的 RF3 重复检查改为有界线性比较，合成校验约快 9%，但总分配仍为 337B/3 alloc；它不改变身份/副本校验，也不是 RF3 网络吞吐资格。Meta/Raft/bbolt/native Sync 逐操作成本仍是主瓶颈。

2026-11-25 Data Client 单入口 GET 直通只减少单机 HTTP 读取控制面分配；不改变 Data PUT、对象 fsync、RF3、receipt 或跨物理机网络语义。当前 440–445µs/op 对比旧 449–451µs/op 是 local httptest microbenchmark，不是端到端吞吐或正式资格；Meta/Raft/bbolt/Sync 逐操作成本仍未闭合。

2026-11-25 durable rollout source inventory SHA-256 绑定已提交；它只防止 resume 时替换 canonical source inventory，
不证明 source member WAL、native domain、Meta/Auth drain、跨物理机网络或掉电。

2026-11-25 engine2 worktree 只读审查结果：`feat/authority-hashicorp-engine` clean at `7dd4e39`，其 HashiCorp
runtime 分支尚未包含当前 target-state transfer/rollout 接线；保持隔离，不 cherry-pick 半成品。

2026-11-25 current `87de481` 的 Authority-only/product netns/veth 复跑通过 1.45s/10.03s，但证据仍限同一宿主机
Linux namespace/bridge；target-state transfer 与 native/service 统一 drain 未在该 gate 中执行，跨物理机、掉电和
正式生产切换仍未闭合。

2026-11-25 durable rollout 现在可在 stop/fence 后 transfer 已 materialized 的 HashiCorp 三成员 state，并在
rollback proof 后 quarantine target members；操作通过同一 rollout state 重试，但逐成员 rename 仍无跨目录事务。
它尚未证明 Meta/Auth/native 统一 drain、跨物理机网络、掉电或完整生产切换，source inventory 也不等于 WAL 转换。

2026-11-25 `migration-target-state transfer|rollback` CLI 已接线并仅覆盖离线逐成员 materialize/quarantine；
它不拥有 stop/fence/start 生命周期，不导入 WAL/snapshot 或 native domain，partial publish 仍可能留下已完成成员。
真实三节点 operator executor、跨目录一致性、跨物理机网络和掉电证据仍未闭合。

2026-11-25 target-state transfer wrapper 仍是离线逐目录操作：partial publish 可能留下已完成成员，rollback
只逐成员 quarantine 并保留 inventory；没有跨目录事务、WAL/snapshot 转换、native domain copy、旧 writer fence、
跨物理机网络或掉电保证，真实三节点 operator executor 演练仍未完成。

2026-11-25 本步新增的 target preflight 只收紧 rollout 输入：它验证已 materialized state 的摘要和 target identity，
但仍没有跨成员 WAL/snapshot 导入、native domain 复制、跨目录事务、旧 writer 外部 fence 或真实跨物理机 executor。
HashiCorp 生产切换继续标为未完成；不得把 canonical inventory 或 singleton bootstrap 写成三节点迁移 PASS。

2026-11-25 `7ae727a` 完整 HashiCorp 产品 netns/veth gate 通过 10.17s，三 Meta/三 Data 的多数派、少数派拒写、
替代选主和追赶均通过并清理干净；该证据仍限同一宿主机 Linux，跨物理机网络、掉电和生产迁移未闭合。

2026-11-25 `7ae727a` RPC frame-size disk4 smoke 33 stages/0 failure/12 profile，代表 write/append/randomwrite
与旧 smoke 相邻但未证明端到端收益；主要瓶颈仍是 JSON decode、syscall、Raft/bbolt、native Sync/RF3。
该优化没有改变确认边界，正式性能资格和跨物理机结论仍未闭合。

2026-11-25 RPC frame size 优化只减少入队前重复 JSON 预检，不能降低最终 marshal、
HMAC、网络、Raft/bbolt、native Sync 或 RF3 确认成本；当前只有微基准和 cluster
回归，尚无真实端到端吞吐资格。特殊转义字段回退标准库，协议兼容边界待 disk4 A/B。

2026-11-25 current netns boundary

`07f882a` Authority-only HashiCorp netns/veth gate 在 disk4 隔离根通过普通
1.441s 和 race 2.502s，owned namespace/bridge/临时状态已清理。该测试只证明
同一宿主机 Linux 网络隔离下的多数派与恢复行为；跨物理机网络、物理掉电、
native domain 与 Authority 统一迁移仍未闭合。

2026-11-25 当前 HEAD 的 disk4 smoke pprof 只证明热点候选，不形成吞吐资格：Data 的同步系统调用与 Meta 的 JSON/Raft/bbolt/GC 样本占比较高；单轮、共享宿主和采样扰动不能外推跨机或正式性能。HashiCorp per-node WAL/snapshot materialization 仍无安全导入 API，不能把 inventory 或 singleton bootstrap 当三节点迁移。

2026-11-25 Auth `Server.Quiesce` 已修复 callback 内并发 Apply 推进 proof sequence 的窗口：按 `mutationMu → applyMu` 排空并持有本地 Apply barrier，并在等待后复核 context。该修复只覆盖当前进程的排空与序列稳定；Authority 其他成员、Meta/Auth 统一 fence、跨物理机网络和掉电仍未闭合。

2026-11-25 rollout `rollback_in_progress` 的崩溃窗口已收紧：后续 `Step` 会重放 rollback proof 并补齐两个 quarantine，再写 `rolled_back`；测试只覆盖本机 durable 文件和辅助进程，未证明跨目录原子性、跨物理机网络或掉电。统一 stop/fence/start 与真实三节点 rollback 仍未闭合。

2026-11-25 非空 cut→HashiCorp 的 executor 仍只复制 Authority DB；本步新增 guard，拒绝无 durable target state 的 2+ 成员 fresh bootstrap。真实三节点 target member identity/WAL/snapshot/import 与 rollback 仍未闭合，不能以 singleton 测试代替。

2026-11-25 `cpfs server migration-fence` 只封装 authenticated Authority RPC：它严格校验 operator fence JSON，并能在 Files 退休后访问 clear/status；它不停止服务、不执行 native/Authority 目录迁移、不证明旧 writer 已外部 fencing，也不覆盖跨物理机网络、宿主掉电或正式 HashiCorp 生产切换。统一 lifecycle executor 和真实三节点演练仍是未完成项。

2026-11-25 HashiCorp post-proposal 重复 read 已由 FSM `HeadHash` proof 取代并提交 `ddc1f5f`；普通/race/整仓 test-vet-build 通过。默认 weighted disk4 smoke 前后 33 阶段均成功且无可辨识写类收益；HashiCorp 专属端到端性能仍无资格数字，逐操作 quorum/Raft、native Sync、RF3/backend 仍是主瓶颈。不能把本地 hot-path 删除写成正式吞吐资格。

2026-11-25 Auth `authority.migration.*` 已接线并有 admin RPC 负控；`Server.Quiesce` 现在能证明本进程 catalog mutation admission 已排空，并返回 generation/sequence evidence。它仍不证明其他 Auth/Meta 成员、完整 target-before-write、旧 writer 外部 fence、跨物理机和掉电。

2026-11-25 Meta admin migration RPC 已真实接入 Files.Quiesce/local evidence 与 Authority fence，Auth 也接入本地 catalog quiesce/generation evidence；两侧仍不能证明统一 target-before-write、其他成员、跨物理机或掉电迁移资格。

2026-11-25 fence 现在绑定 quorum barrier 加本地 registered native watermarks，但 Auth 尚无等价 Files.Quiesce/drain admin path，Meta-only proof 不能升级为 Meta/Auth 全套生产切换。

2026-11-25 durable fence 安装/清除现均要求当前 term quorum read barrier，但仍只覆盖 Authority 本身；native domain、其他成员、旧 writer 外部 fence、跨物理机和掉电资格仍未闭合。

2026-11-25 Files 已能在 Quiesce callback 内报告本地所有 namespace mutation 已排空，但该观察不能证明其他 Meta/Auth 成员、旧 writer 外部 fence、跨物理机网络或掉电；authenticated handler 仍需绑定 durable Authority fence 与独立 native proof。

2026-11-25 Authority 已有 `authority-migration-fence-v1` durable target-side gate：重启、新 term 和不同 migration ID 都 fail closed，clear 需 exact ID+quorum barrier；测试覆盖 HashiCorp restart、canonical tamper 与 weighted activation。它尚未接 authenticated Meta/Auth Files.Quiesce、native domain watermark/proof、旧 writer 外部 fence 或统一 stop/fence/start，因此生产切换、跨物理机网络和掉电仍未闭合。

2026-11-25 `121d3d2` apply snapshot reuse fresh disk4 A/B 两侧 33 阶段成功、0 failure、owned 进程清零，
write/randomwrite/append 差异在单轮噪声内；仅证明无回归。逐操作 quorum/RF3/sync 仍是慢点，不能用
该结果宣称性能 PASS。

2026-11-25 serialized apply snapshot reuse 的首版在 race 中暴露了 commit 后 `DomainApplied` map 与
诊断读共享；现已在 apply 写入前 clone 并通过 authority race。该步仍只减少本机 map/锁工作，fresh A/B
与正式 old/current 资格未完成。

2026-11-25 `cf4c332` 的 `journalStatus()` apply 快路径已完成 fresh disk4 before/after smoke：两侧
33 阶段成功、0 failure、owned 进程清零；write/randomwrite/append 差异在单轮噪声内，不能写成性能 PASS。
逐操作 quorum/RF3/sync 仍是慢点，批处理必须另证确认即持久边界。

2026-11-25 FSM apply 已去掉动态 `Status()` 的 Raft status lock 读取，改用 `journalStatus()`；该步只
减少本机 apply 检查开销，不能假设会降低逐操作 quorum/RF3/sync 延迟。普通/race 与 fresh disk4 A/B
已通过，但 A/B 仅显示无回归，完整 old/current 资格仍未完成。

2026-11-25 `e46363c` 删除 weighted 写事务前一次重复 `Status()` 后，fresh disk4 smoke before/after
（`cb592c3`→`e46363c`）两侧均 33 阶段成功、0 failure、owned 进程清零，但 write/randomwrite/append
端到端延迟基本不变；这不是性能 PASS。该条后续的 apply 动态状态读取已由 `cf4c332` 改为持久水位
快照，准入/诊断动态状态和完整性校验保持不变。

2026-11-25 compare 工具此前在隔离 HOME 下重复下载 Go module，因 `goproxy.cn` SYN-SENT 造成冷启动假性变慢；现已通过 child-only
`GOMODCACHE` 复用修复，不能把旧卡顿归因于产品。当前 HEAD old/current 短矩阵仍因 detached provenance 不足未获 formal qualification。

2026-11-25 old/current 2×(1k,10k) producer 报告成功但未取得 formal qualification：当前 source 使用 `--allow-nondetached`，
独立 verifier 明确返回 `FormalVerificationError: current source must be detached`。原始报告和 SHA 保留，不得修改字段伪造 detached；
要闭合第 2/19 项必须从 clean detached current checkout 重跑。写类 current 约 66–82 ops/s、p50 12–15ms 的慢点仍是逐操作
Authority/RF3/backend 确认，group commit 的确认边界尚未解决。

2026-11-25 迁移 bundle preflight 已闭合离线 Authority/native 目标之间的 cut、stamp、清单和摘要绑定，但仍未闭合生产切换：
没有统一的 stop/fence/target-before-write executor，也没有跨目录原子切换；真实跨物理机网络、物理掉电和正式 old/current 对比仍是未完成项。

- 2026-11-25 HashiCorp Meta 独立进程 gate 已覆盖每成员 mTLS TCP relay 的单 follower 隔离、双 peer 无多数派、恢复选主、
真实 Data 写回和同一 state/relay 的旧节点持久重启；HTTP endpoint 保持直连仅作控制面。该结果不覆盖 native
snapshot/migration、跨机网络或掉电。

- 2026-11-25 发现并修复测试夹具控制面瓶颈：`metaPartitionRelay.handle` 原先持状态锁执行 backend `DialTimeout`，慢拨号会阻塞 `SetBlocked/Close`；现改为锁外拨号、锁内复核状态并关闭竞态连接。该修复只作用测试夹具，尚未提供跨机或内核网络资格。

- 2026-11-25 native domain bundle 只把 operator-owned 文件复制/摘要/回滚流程固化为可审计 API；它不证明 native DB 逻辑等价、Authority/FSM cut、跨物理机隔离、动态成员、证书轮换或掉电。生产 HashiCorp rollout 仍未闭合。
- 2026-11-25 Authority migration stability gate 已修复：Plan/Execute、destination 校验和 engine gate
拒绝 `Pending` 或 `Last!=Committed!=Applied` 的 source cut。native domain bundle 与 Authority DB
仍无统一 operator-owned 停机/fence 编排，生产切换、跨物理机和掉电仍未闭合。
- 2026-11-25 native bundle 也已拒绝 `Last!=Committed` 或 `Committed!=Applied` 的 cut；Authority
与 native 文件仍没有共同 migration orchestrator、旧 writer fence 或 target-before-write 证明。
- 2026-11-24 迁移清单的 head-hash 形状漏洞已修复候选：`Last>0` 缺 hash 与 `Last==0` 带 hash 现在都 fail closed，并有负例测试；native domain 停机复制/恢复仍缺统一 operator-owned bundle，生产切换、跨物理机和掉电仍未闭合。
- 2026-11-24 Meta 命令层 HashiCorp gate 已通过显式环境变量下的三 `MetaServer.Run`、Gateway/Auth/Data、mTLS 选主、leader 故障转移、少数派 mutation 拒绝和旧节点恢复；普通/race 均通过。它只覆盖同机 loopback，Meta/Auth 默认仍 weighted；native domain 停机迁移、动态成员、证书轮换/吊销、真实端口/跨物理机网络和物理掉电仍未闭合。
2026-11-25 durable rollout controller 已提供 operator-owned 状态机和 canonical target/rollback proof，但它只
协调外部 argv，不拥有 Meta/Auth stop、旧 writer fencing、配置发布或跨目录事务；命令幂等性、目标服务的实际
fence/quiesce 仍由部署者负责。测试是同机隔离临时目录和辅助子进程，不能证明跨物理机网络、宿主掉电、正式
生产切换或跨目录原子回滚。生产切换前必须在真实三节点环境执行并保留原始 proof/argv/状态文件。

2026-12-02 CODE READY, A/B PENDING: weighted whole-file `create_data_with_lease` and `direct.publish_commit_close` fold their dispatcher entry Gate into the already-required Authority write range through an explicit internal capability. Create repeats captured-generation admission inside its two-payload batch before encoding/proposal; final close retains strict generation plus durable lease/CAS in its placement+namespace range. Stale paths have zero proposal/mapping/placement/lease evidence, and nil/old/non-weighted/HashiCorp assemblies retain the old Gate. OPEN: exact-ELF three-pair c=1 A/B; the theoretical fresh-read count is 6->4 while Raft ranges, four payloads, RF3, native Sync, quorum and confirmation boundaries are unchanged. The approximately 20.54x gap, cross-host, SIGKILL/reopen and physical power loss remain OPEN. See `docs/files-entry-gate-fold-20261202.md`.

2026-12-02 CODE READY, CONSUMER PENDING: weighted `TransactBatchWithPostCommitProof` mints an exact one-use applied-range proof only under the successful batch cut; `TryViewAfterCommit` has no implicit fallback and the original `ViewAfterCommit` preserves it. Follow-up commits make batch proofs stale. OPEN: placement/replica/core/Files integration for the final whole-file range, stale/orphan/panic/crash tests, and endpoint A/B. No Sync/RF3/Raft reduction or throughput claim yet. See `docs/authority-batch-postcommit-proof-20261202.md`.

2026-12-02 META BATCH IMPLEMENTED, END-TO-END OPEN: bounded same-parent prepared create now exists in Meta with one deterministic namespace payload, one exact native command sequence and all-or-nothing RAM publication. Admission failures roll completed provisional ownership back; mismatch/indeterminate conserves admissions and skips the complete inode range into recovery. Change-journal publication remains one logical event. OPEN: core quota/Handle group plan, Files create+lease+prepare API, final mapping batching, real multi-process tests, exact-ELF A/B, cross-host and power loss. See `docs/files-create-batch-namespace-20261202.md`.

2026-12-02 CORE BATCH IMPLEMENTED, FILES WIRING OPEN: `PrepareCreateFileBatch` holds one topology/quota reservation for 1..8 same-parent files, delegates reverse rollback/conservative quota outcomes to Meta admissions, exposes no Handle before one exact namespace command publishes, and releases terminal gates exactly once. OPEN: Files batch endpoint, RF3/lease batching, per-file final mapping/Close accounting, real multi-process workload, exact-ELF A/B, cross-host and power loss. See `docs/core-create-batch-20261202.md`.

# # 未完成验收

- 2026-11-25 Authority 迁移已提供公开 `PlanAuthorityMigrationTo` 规划入口；它只生成 canonical manifest，不执行生产切换、旧 writer fence 或 native domain 复制，统一 operator-owned rollout 仍未闭合。

- 2026-11-25 native bundle 的 AuthorityDigest 绑定已修复：strict 入口读取 canonical Authority manifest，比较 source cut、SourceDigest 与 destination engine；底层文件复制仍不提供旧 writer fence、target 未写入或生产切换证明。

- 2026-11-25 产品层 netns/veth gate 已补齐并通过，但它只覆盖同一宿主机的 Linux bridge/veth/network namespace；跨物理机交换机/路由隔离、宿主掉电、生产 native domain migration/fence 编排仍未闭合，不能把该 PASS 外推为正式跨机或掉电资格。

- 2026-11-24 weighted 写屏障优化已完成普通/race、leader/无多数派/Apply 回归及 disk4 1k 后测；该后测只有单轮 current-only，正式 old/current、跨物理机网络、HashiCorp Meta rollout 与物理掉电仍未闭合。

- 2026-11-24 Auth 命令层 HashiCorp gate 只在显式环境变量下运行，覆盖同机 TCP/mTLS、typed native 提交、leader 故障转移和 minority 拒写；Meta 命令层、跨物理机网络、动态成员、证书轮换与掉电仍未闭合。

- 2026-11-24 HashiCorp 写路径性能修复尚待后测：当前仅有源码/集成回归，尚未证明真实三 Meta/RF3 Data 在同参数下的吞吐变化；旧/当前确认边界不同，任何后测仍是诊断，不能外推正式资格。

- 2026-11-24 `e04a3a2` Authority committed apply transaction 已通过事务计数、Apply 失败重开重放、整仓 test/vet/build、race、三进程 HashiCorp 与 netns smoke；disk4 只有单轮 n=1000 old/current 配对，不能升级为正式资格。current random_write/append/write 观察到较上一份配对约 +4.7%/+4.6%/+7.6%，但仍受共享宿主与语义差异限制。它只把已由 Raft quorum 持久提交的 command/decision/journal 状态从两次 bbolt 写合并为一次，native Applied watermark 仍单独写入；Raft WAL、RPC、RF3、跨物理机和掉电边界未改变。

- 2026-11-24 `67490fe` durable-generation 优化已提交并完成 1×1000 disk4 配对诊断；它只复用同一代已成功确认的 barrier，不能降低 `CommitExternal` 的 pre/post publish 边界，也不能证明 Raft/bbolt/RF3/RPC 主瓶颈已消失。该样本不替代正式 2×(1k,10k) 或历史 3×3 资格，失败同步与受影响 inode 的旁路 mutation 仍必须重试。
- 2026-11-24 离线 executor 现只在独立 destination 目录复制 Authority bbolt、写 applied stamp 并支持 quarantine rollback；它不复制 native metadata/index/placement、不会把 weighted `raft/` 转成 HashiCorp `raft.db`，也不自动切换生产配置。跨物理机 rollout、动态成员、证书轮换/吊销、网络隔离和物理掉电仍未证实。
- 2026-11-24 `c354851` 的 netns/veth 测试只覆盖同一 Linux 主机内的三 named netns、接口 down/up 和多数派行为；guardian 清理已实测，但跨物理机网络、宿主掉电、真实交换机/路由故障仍未证实。
- 2026-11-24 old/current verifier 已能显式绑定当前 Git commit/tree，但新的 clean-HEAD 2轮×(1k,10k) 正式 benchmark 尚未运行；历史 100k/3×3 结论仍是 `INCOMPLETE`，不引用未跑数据。
- 2026-11-24 Meta/Auth 的 TOML/CLI engine override 只在启动组装阶段选择完整 HashiCorp 配置并重新校验；它不复制 native domain、替换 marker 或转换 weighted `raft/`，因此不能代替离线 migration executor/停机 rollout。
- 2026-11-24 Meta/Auth 已接入显式 cluster JSON 与 TOML/CLI 的 `hashicorp-raft` engine 分支：启动前加载 mTLS CA/证书/私钥与每成员 pin，注册 participants 后调用 `StartHashiCorpRaft`；空 engine 仍 weighted。独立 migration executor 已能复制 Authority bbolt、写 applied stamp 并 quarantine rollback，但不复制 native domain、不自动切换服务配置；真实三进程证据仍是本机 loopback，不能外推跨物理机网络或掉电。

- 2026-11-24 HashiCorp Authority 已从仅 adapter/FSM 进入显式 `StartHashiCorpRaft` API：engine marker、静态成员、mTLS、term barrier、snapshot/startup prefix、poison 和真实三子进程 loopback 证据已闭合；生产 Meta/Auth 的 cluster JSON 与 TOML/CLI engine 分支已接线，但默认仍 weighted。executor 只覆盖独立 Authority destination staging/rollback；native domain copy、dynamic membership、证书轮换/吊销、跨物理机网络分区、物理掉电和 torn-write 仍未证实。

- 2026-11-24 core `CreateFile` 的 `quotaSync → topologyMu` 死锁风险已关闭并提交 （`fix(core): take topology gate before quota barrier in create`）：固定为 `topologyMu → quotaSync`，与 reaper/写回链同向；gate 测试旧序负控 3.16 s 超时、新序 `-count=5` 通过。此前 durability review 提到的 write-growth 记账竞态已由 `903b366` 的 epoch + `max(snapshot,current)` 覆盖 `Grow`/`Set`/`Remove`；配额仍是单 core 进程内记账，没有跨节点共识。

- 2026-11-24 普通 `Write` 的 `quota.Grow` 与陈旧 `Reconcile` 丢失更新已由 epoch 拒绝 + `max(snapshot, current)` 修复（`903b366`），并发回归与负控通过；配额在跨节点仍是单 core 进程内记账，没有分布式配额共识，暂时 over-count 是有意保守行为。该 A/B 仅为同机 loopback、2,000×256 B 的诊断证据，不是 100k/1M 正式资格或跨机扩展性结论。

- 2026-11-24 Authority 迁移清单只是审计与门禁记录，不认证执行者（能伪造 stamp 等同能伪造数据库）；只读 bolt 检查要求目录离线；没有 executor、回滚编排、第二次迁移/sequence 递增、跨主机目录或物理掉电证据。该条目记录清单提交时的状态；随后 `hashicorp-raft` engine 已有可打开的 Authority runtime，但生产切换仍未完成。

- 2026-11-24 HashiCorp 认证传输只有本机 loopback 真实子进程证据：生产 Meta/Auth 仍 weighted，启动配置未强制 `SecureTransport`，没有持久 migration manifest、动态成员变更、证书轮换/吊销、跨物理机网络分区或物理掉电证明。同 CA 非成员冒用、foreign cluster/group 与明文探测已拒绝并有负控，但威胁模型不含被攻陷的成员主机。

- 2026-11-24 Authority FSM adapter 已有真实 bbolt/`raft.Log` 单元与幂等/水位/restore 回归；当前 runtime 另有 authenticated transport 和三子进程 loopback Authority 证据，但生产 Meta/Auth 仍用 weighted 引擎。没有离线 migration executor、成员变更、跨物理机分区或物理掉电证明。Restore 持 apply 锁调用 participant，participant 不得回调 Authority；domain restore 失败后 native 可能部分替换，依赖 adapter poison 与外部停机恢复。

- 2026-11-24 普通 `rename`（inode 路径）已移出长 `Server.mu` 并有真实 WebSocket/Local 回归；短锁仍包含目标 `Lookup` 与 retiring/lease 探测，源 `Sync(ctx,true)` 和 `core.Rename` 在锁外但源 `f.mu` 保持到提交结束。目标 close 失败只回滚 cache/retiring，源 Sync 失败发生在目标 cache 已关闭之后（namespace 未变）。准入后新到 direct lease 不在本步全程 fence；没有跨主机、网络分区、Raft fencing、Leader kill 或掉电证据。见[rename 锁边界](../../docs/server-rename-lock-boundary-20261124.md)。

- 2026-11-24 `rename_entry` 已移出长 `Server.mu` 并有真实 WebSocket/Local 回归；短锁仍包含源/目标 `Lookup`、rename flag/capability 与两个 dentry 的版本预检，源 `Sync(ctx,true)` 和 core `RenameEntryFlags`/CAS 在锁外但源 `f.mu` 保持到提交结束。目标 close 失败只回滚 cache/retiring，源 Sync 失败发生在目标 cache 已关闭之后（namespace 未变）。准入后新到 direct lease 不在本步全程 fence；没有跨主机、网络分区、Raft fencing、Leader kill 或掉电证据。普通 `rename` 仍是原状态门禁。见[rename_entry 锁边界](../../docs/server-rename-entry-lock-boundary-20261124.md)。

- 2026-11-24 `remove`、`unlink` 与 idle shared-file close 已移出长 `Server.mu` 并有真实 WebSocket/Local 回归；短锁仍包含 `GetAttr`/`Lookup`、typed kind 和 lease 探测。inode-only remove 只删除 core 提交时的 canonical link，丢失响应不可重放；unlink 的普通删除线性化点是 core 提交时的当前名字，准入 kind/条件版本预检不是身份证明，条件 CAS 失败保留新 entry，idle cache 的 retired inode 与提交时名字可能已不同。准入后新到 direct lease 都不在本步全程 fence，打开 handle 按既有 orphan 规则保留数据。`rename`/`rename_entry` 仍可能持 `s.mu` 跨 core/Store/Authority 或 `CloseLocal`，direct begin/append/commit、session close/Quiesce、全局同步和 Store/Raft 提交仍保留原门禁。并发 remove/unlink 的单机测试不等于跨主机、网络分区、Raft fencing 或掉电证据。

- 2026-11-24 `create_data` 已移出长 `Server.mu` 并有真实 WebSocket/Local 回归；这只关闭创建路径的状态锁边界。`remove` 已由顶部新条目接手；`rename`/`rename_entry`/`unlink`、direct begin/append/commit、session close/Quiesce、全局同步和 Store/Raft 提交仍保留原门禁。并发 open/create_data 共用 shared file 的单机测试也不等于跨主机、网络分区、Raft fencing 或掉电证据。core create+open 回归已用移除 topology read gate 的反向实验证明非假 PASS；仍是 memory engine，不是端到端 WebSocket 故障矩阵。post-core 取消或迟到发布若 `CloseLocal` 失败，服务端不伪成功且预算/表项归零，但未发布 DataFile 没有可重试/持久化清理所有权，适配器底层句柄可能保留；调用方不能自动重放 create。

- 2026-11-24 `/data1/models` 已迁移为指向 disk2 归档的 symlink，不是物理擦除；disk2 故障会使该路径不可用，archive 与 restore 各自都是数据所有者。当前扫描只证明当前 PID namespace 与挂载视图中没有可见引用，且此前普通 `find`/`du` 可能改变 atime；不能把这些边界扩大成“无活动写者”或“全程零元数据影响”。恢复必须先停写并重验固定清单 SHA `3fc5892c…` 与 manifest SHA `2f492011…`。详见[迁移记录](../../docs/data1-cleanup-20261124e-report.md)。

- 2026-11-24 `direct.read` 与缓存 inode 的 `setattr` 已证明核心读快照/引用解析/签名和属性修改不再阻塞 `Server.mu`；这只解决两个读取或单文件等待边界，不代表无缓存 `setattr`、`direct.begin/append/commit`、per-lease 控制、Store/Raft 提交、create/open/remove/rename 或写入吞吐已并发化。无缓存 inode 的 `setattr` 仍按原路径与命名空间变更串行；`direct.begin/append` 仍必须在 `Server.mu` 下修改 lease map、plan table 与 write epoch；响应取消也不撤回已经入队的持久 lease。真实跨节点 Store 延迟、`Store` 故障和区间写 fencing 仍未由这些测试覆盖。

- HashiCorp Raft v1.8.0 已通过独立 `utils/raftstore` 与版本化 `utils/hashicorpraft` adapter 接入，但生产仍使用自维护 weighted 引擎。adapter 已关闭 shutdown 提案不确定性分类、bootstrap 完成围栏/半失败恢复、Restore 失败 poison、snapshot-only 恢复和 snapshot 断言等审查项，并通过真实三子进程 loopback 选主/leader SIGKILL/追赶及单节点 snapshot SIGKILL 测试。未完成且不得宣称生产可用的部分仍是：Authority FSM 适配、命令/快照版本迁移与回滚、source-neutral weighted journal 迁移、动态 membership、TLS/ACL、自动 snapshot/log compaction、跨物理机网络分区和完整生产切换演练。见[适配器记录](../../docs/hashicorp-raft-engine-20261124.md)。

- 上游成熟 Raft 当日最新正式版本与当前 Go 1.25 下限并不全兼容：etcd Raft `v3.7.0` 与 HashiCorp raft-boltdb/v2 `v2.4.2` 的 go.mod 均要求 Go 1.26。较旧兼容候选未进行实构建、许可证依赖清单、持久化恢复或公平性能对比；不得静默升级最低版本或宣称任一依赖已集成。[核查](../../docs/raft-engine-maturity-audit-20261123.md)。

- 新 `db20639` 100k 小载荷 evidence 当前仍在运行；它与开发测试共享宿主/磁盘，不是隔离峰值，尚无成功报告。即便最终成功，evidence profile 不覆盖 100k write/random write/append、多物理机或 1M 数据；不得把旧提交的测试拼成该次验收。

- 2026-11-23 `34ff102` 历史 evidence 的 100k 覆盖此前被误写为八类操作均 c=1/32；原始报告实际只有 lookup/stat/list/open 两档，create/delete/rename/random read 仅 c=32。历史资格文档和验收表已更正，原始 report 未修改；任何缺失 cell 仍须实际运行，不得插值。

- 2026-11-24 `file.close*` 等待共享文件锁已改为短锁准入、可取消重试并复核 session epoch/handle/file；`session.close` 已进一步在会话级标记 closing/closeMu、轮换 epoch，并在等 `f.mu` 时释放 `s.mu`，真实 RPC/Local 重开与失败重试通过。取得两把锁后的 core 关闭和 reference Close 仍可能不响应 context；`Quiesce` 已改为短锁 mutation barrier，排空已准入写入后逐文件 Sync，不再持 `s.mu` 等待 `f.mu`（见[Quiesce barrier](../../docs/server-quiesce-barrier-20261124.md)）；该回归不证明真实多节点、旧 Writer 或掉电恢复。见[关闭等待](../../docs/server-close-wait-cancellation-20261124.md)、[会话关闭](../../docs/server-session-close-wait-20261124.md)与[生命周期](../../docs/server-stat-lifecycle-20261123.md)。

- 条件 `rename_entry` 若源和目标为同一 inode 且共享文件零引用，旧实现会重复获取源 `f.mu` 自锁；现已修复并经旧代码真实 RPC 超时负控、新代码目标普通/race 验证，仍执行最终 CAS/PathCAS。该回归不证明跨节点网络分区或物理故障；见[记录](../../docs/server-rename-same-inode-20261123.md)。

- 兼容 HTTP `write.plan` 已绑定单服务进程内代次，direct lease 获取后又释放的旧 body 会被拒绝；但代次不持久，普通 HTTP 写/truncate 不更换它，HTTP 写回的后台元数据提交未继承请求的持久 lease admission，不能据此声称跨 leader 持久 fencing。客户端已把 HTTP 410 映射成 `syscall.ESTALE`；仍不应自动重放结果未知的写。HTTP GET 已获得计划引用后，session close 也不保证撤回已准入快照。详见[写代次](../../docs/server-http-write-epoch-20261123.md)。

- 2026-11-23 隔离全仓测试在 Array 候选 clone 上遇到两个与 Array 改动无关的时序失败：`TestMetadataReplicaServerAuthenticatedStreamCancelAndReopen` 一次失败；`TestPUTCancelDuringPublicationKeepsProtectedIntent` 在 30 次定向重复中至少一次在取消返回后暂存目录仍有条目（`put_inventory_test.go:446`）。后者已确认是客户端先观察到取消而 HTTP handler 的 defer 清理尚未完成的测试同步假设，改为有界等待 staging 为空，50 次定向重复通过；仍须复现前者，不得删除其断言。

- 本轮停止的 `5098761` evidence 已进入缺少 `setup_only` 的特殊 stage；producer 的成功/失败/fallback 报告均会 KeyError，原始目录须保留，不能构造或冒充缺失报告。脚本修复后需全新隔离重跑，并独立核验进程/监听清理。部分阶段日志不是正式 benchmark PASS。

- 2026-11-23 `read.plan/write.plan` 只拆出兼容 HTTP 计划的 core 读和签票；请求在发布前复核 session/handle/lease，pending buffer 受 MaxPlans 约束。后续已增加独立 writer 子进程与单 Meta/三 Local Data 的进程内代次竞争测试，但 direct lease/Store/Raft、文件关闭、全局 sync 和故障恢复没有因此改变，仍缺干净隔离 before/after、跨 leader 竞争和 current-HEAD 最终回归；目标测试与 disk4 formal evidence 重叠。

- 2026-11-23 `file.setattr/truncate/discard/sync/flush/fsync` 已移出长时间 `s.mu`，但只是 handle-data 子集：`read.plan`/`write.plan`、per-lease direct、file close、session close/Quiesce、全局 sync、create/open/rename/unlink 和 Store/Raft/Authority 提交仍会串行或持原状态锁。当前证明缺少干净隔离的 before/after 吞吐、多节点故障、跨机压力与百万级数据路径结果；目标测试与 disk4 formal evidence 有 CPU 时间重叠，不能作为性能证据。

- 2026-11-23 状态只读并发覆盖 `volume`、heartbeat、namespace/inode 读取、xattr 读、readdir 和已绑定 `file.stat`；旧临时引用 pin 的最后关闭误判由上方候选更正。后续还分步移出了若干 handle-data 与 plan 的慢路径，但 open/create/remove/rename/unlink、direct、关闭、sync/Quiesce 及 Store/Raft 提交仍有全局状态锁覆盖；Store allocation/key 和 Authority 提交仍会跨 inode 串行。当时全包/race 测试与 disk4 evidence benchmark 有时间重叠，不能作为吞吐、隔离或大规模扩展证据。

- 2026-11-23 Gate 已移出 `s.mu`，但 `Server.handle` 仍在同一状态锁内覆盖元数据、句柄、direct 控制及 Store/Raft/Sync 路径；跨 inode 的 placement allocation/key lock 和 Authority 全局提交 gate 仍会串行。新增测试只证明 Gate 等待不阻塞状态表，不能外推为整体并发扩展或吞吐改善。

- 2026-11-23 old/current 正式 3×3 不是 PASS：独立 verifier 输出 `INCOMPLETE`。实际跑完的 18 份 raw 和生产者报告支持 SHA/计数/抽样/清理检查，但 r2 n=10000、r3 n=1000、r3 n=100000 的整秒 current 时间与被报告为纳秒的 legacy 时间既不能证明先后也不能证明重叠；`alternating_pair_order=false`、`proof_qualified=false`。producer 未发布 coordinator SHA/argv，因此 provenance 为 `unproven`；current client ELF 随 work 目录删除，状态为 `not_rehashable`。100k 数值只能用于 pprof/优化定位，不能作为正式旧/当前对比或回归结论；后续必须新 clean HEAD 纳秒重跑，不得改写原 artifact。对比/验证脚本已在 2026-11-24 加固为纳秒、coordinator SHA/cwd/argv 绑定和 client ELF 保留，但历史证据仍按原边界保存；详见[非合格资格](../../docs/old-singlewriter-formal-3x3-incomplete-20261123.md)与[工具加固](../../docs/old-singlewriter-provenance-hardening-20261124.md)。

- 2026-11-23 `/data1` 六个 worktree 的清理是跨盘可恢复迁移，不是物理擦除：归档和 restore 副本都位于 disk4，仍占用约589,520,896 B；设备丢失会同时失去这两个副本。活动扫描只覆盖当前 mount namespace 可达 FD/进程/挂载，不能排除其他 namespace、非主线程私有 fd、源外 unlink 硬链接或检查后的新引用。报告中的 `CLEANUP-RESULT.sha256sums_ok=8132` 是最终四个 archive record 加入前的快照；独立复核当前 `SHA256SUMS` 为8,136/8,136 OK。详见[迁移报告](../../docs/data1-six-worktree-relocation-20261123T123733Z.md)。

- 2026-11-23 fixed raw 单叶跳过预探测仅有进程内 1 KiB/4 KiB 同数据集 A/B，且与 disk4 串行任务共享主机；不能作为三 Meta/RF3 端到端收益或 c>1 扩展性结论。当前主要串行点仍是 `Server.handle` 对几乎所有控制 RPC 持 `s.mu`，并跨越 Store/Raft/Sync；正式集群矩阵和该锁的细分尚未完成。

- 2026-11-23 约 19:09–19:12 CST 又对 `/data1` 递归 `du` 两次并读取顶层链接，可能改变目录/链接 atime；原值未知，不能恢复。隔离 benchmark 临时 mesh key 再次出现在工具输出中，不得重复打印或提交；在运行结束后确认自有进程和监听停止。同期六个未限优先级的 Go/Python 定向测试与 benchmark 重叠，可能影响性能，须限定结论。见[审计记录](../../docs/data1-manual-audit-atime-20261123.md)。

- 现行严格组使用仓库既有自维护 `utils/raft` 加权实现，而不是用户优先要求评估的 HashiCorp/etcd 等成熟库；目前不能把多次真实选主测试等同于独立验证过的成熟共识实现。在线 membership change 和自动日志压缩仍未实现，现有持久加权配置也不能直接当作等权 Raft 配置迁移。要满足完整共识验收，须明确支持并验证成熟引擎或等效成熟性、加权语义及升级/回滚迁移；不可静默替换既有卷或把当前测试写成全部通过。见[源码审查](../../docs/multiwriter-audit.md)和[实现边界](../../docs/weighted-raft.md)。

- 未提交的 `/data1` relocation 只读预检即使返回 `INCOMPLETE_READ_ONLY` 也不能证明没有活动使用：它只检查主线程 fd，可能漏掉 `unshare(CLONE_FILES)` 后非主线程私有 fd、源外已 unlink 的硬链接及扫描后的新引用；没有进程冻结、跨 mount namespace 全量证明或崩溃恢复/原子迁移协议。`O_PATH`/`O_NOATIME` 负例目前只在 tempfile 测试，尚未对候选树执行；不授权迁移或退役。

- 2026-11-23 约 18:36–18:38 CST 又有 `/data1` 顶层 symlink 读取与主代理 `du -x -d1` 递归遍历，且 disk4 两个归档工具文件被普通读取，可能改变 atime；未保存原值，不得猜测恢复。仓库两个 ignored relocation `.pyc` 由审查代理显式编译产生或覆盖，因无法确认原有状态而保留。见[记录](../../docs/data1-manual-audit-atime-20261123.md)。

- 2026-11-23 远端 FUSE READDIRPLUS 的未提交防护仅由本地 core+remote wrapper raw 协议测试和 race 验证，未真实挂载；原路径可将长时间保留的旧 inode/属性再次写入内核，TTL0 不阻止 inode 注册。候选对每个新 wire 请求重取未消费页并返回零 EntryOut，避免该页注册，但不提供并发目录快照、EOF 实时更新或任意在途请求的时限；正 TTL 的普通 Lookup/Getattr 仍可能叠加近 2×TTL，eventual 服务和延迟请求可更久。候选减少远端 PLUS 属性预取，性能影响未知，须实际验证。

- 正式 old-singlewriter 最后一组运行期间，与低优先级 CPU95 的本地 Go 协议定向测试/race、少量 Python tempfile 测试有时间重叠；虽然没有并行 FUSE/块层故障矩阵，仍不能宣称该轮主机完全空闲或排除任何干扰。该次运行已由独立 verifier 判为 `INCOMPLETE`，非合格资格记录保留了主机非隔离的边界。

- 2026-11-23 约 18:01–18:05 CST 恢复上下文后多次误执行普通 `/data1` 递归遍历、链接读取和 `du`，并在 disk4 做 `find`，可能更新目录及符号链接 atime；没有事前清单，不可能确定实际数量或恢复原值，不应以未主动写入内容冒充元数据无影响。隔离 benchmark 的临时 mesh key 曾出现在进程检查工具输出中，结束后须确认相关监听进程退出，不得把值写入笔记或提交。详见[访问时间记录](../../docs/data1-manual-audit-atime-20261123.md)。

- 2026-11-23 `/data1` safe-P 是跨盘可恢复迁移而非物理删除：主归档约 2.18 GB（含 restore 演练副本），主归档现为 14 个源根数据所有者。compare 不比较 atime/ctime/dev/ino，且源 relatime 的 atime 早前可能因人工审计已变化，不能声称保留了全部元数据。`/data1` 仍约 2.28 TB used，主体为受保护/活动数据；归档恢复尚无自动工具，必须停写、确认目标不存在并重新 inventory。详见[记录](../../docs/data1-safe-p-relocation-20261123.md)。

- 2026-11-23 17:50 CST 左右人工空间审计的 `du`、14 根 `os.walk` 和 7 个 symlink `readlink` 可能更新 `/data1` 受遍历目录及符号链接的 relatime atime；未有操作前记录，无法确认实际数量或恢复原值。文件内容没有因此被写入/删除，但不能称此轮扫描零元数据影响。后续避免普通递归遍历或 readlink，保守使用 `O_NOATIME` 并拒绝不能无副作用核查的对象；见[记录](../../docs/data1-manual-audit-atime-20261123.md)。

- 2026-11-23 `meta.Scope` 已对 async+durable base 关闭 capability 转发，但任何未来新包装器仍必须证明自己同事务完成 edits+marker+原生 Sync，且不得隐藏 AsyncUpdater 后又宣称 durable；当前生产 `replica.Engine` 满足，未知包装器一律保守同步。
- 2026-11-24 Array 混合 tombstone/divergent live record 的 fail-closed 已由真实 Local 全成员顺序矩阵覆盖，RAID1/RAID5 独立子进程 SIGKILL 后的停写离线选择与显式发布也已验证。RAID/EC 八布局 runner 随后在 clean `9c9b16d` 实际 PASS（8/8、86 objects/117,747,172 bytes 全 SHA、EC FUSE+direct、零残留），因此 `766eae3` 的旧矩阵只保留为演进证据；`9c9b16d..95d8585` 的 Array/backend/chunk/runner diff 为空。该结论不表示已支持未确认写在成员缺失时的不可见性、双成员 rebuild、generation/epoch 在线 takeover、全布局压缩/去重、物理盘/掉电或跨机。
- 2026-11-23 Array divergent live records、tombstone 与不同 live 的歧义、以及变更前任一选中成员 record Get/parse 失败均已 fail closed；tombstone 只在同 representation 的部分 Delete 中间态优先，Put/PutImmutable/Delete/Repair/Stat 不会覆盖无法比较的未读 record。但这只是安全拒绝，不是版本裁决。CPFSAO01 仍无 generation/epoch，若某成员不可达而其上存在唯一新记录，或者恢复流程人工选错权威副本，系统仍无法自动判断最新版本；多份不同 tombstone 也没有自动顺序。未读成员恢复后歧义仍要求停写、保留现场并把选定完整 record 原字节发布到全部成员。真实写入故障持久分叉、旧 Writer 混跑、SIGKILL 三阶段、Afero 跨进程叶、真实 S3 条件删除、跨机与物理掉电仍 UNPROVEN。
- 2026-11-23 缓存一致性已由 clean `ef98deb` 的真实 strict 双 FUSE 矩阵补齐旧 FD、外部写、truncate/扩展、rename/unlink/同名重建、双 writer append、不同窗口和重叠窗口，49/49 required checks PASS；但这仍是单机 loopback、TTL0、关闭 kernel metadata cache。正 TTL 已发出的内核 attr/dentry 租约不能撤回；默认本地 cached FUSE 与 SDK/Afero/NBD/另一挂载之间没有页失效协议；多主机 NBD guest page cache 无协议支持。因此整体缓存一致性仍不能签收，剩余边界不得用本报告回填。详见[矩阵](../../docs/multiwriter-cache-consistency-20261123.md)。
- 2026-11-23 `/data1` B 级三个旧 smoke evidence 根已完成可恢复清理：5,708 entries/5,382 files/248,983,552 B 当前分配块归档到 disk4 `data1-b-evidence-20261123.mtw7Fi`；source/archive data+admin 双向校验、三个 HEAD bundle clone、完整恢复演练与 5500/5500 SHA 均通过，无 `--force` 解除 worktree 后按 manifest 精确删源。三源根与三个 admin 目录均 ABSENT；归档/日志是当前数据所有者，不得删除。`/data1` 仍约 2.216 TB `du` 主体为活动 datanext2/jcache 和受保护用户/AI/FPGA/xfstests 数据，不能宣称已清空。详见[执行记录](../../docs/data1-b-evidence-cleanup-20261123.md)。
- 2026-11-23 旧正式 raw 由整秒 producer 生成，r2 n=10000、r3 n=1000、r3 n=100000 的边界使严格时间量化不能证明先后；独立 verifier 已完成并输出 `INCOMPLETE`，报告声明不能替代该结论，也不能据此断言实际重叠。`f584d45` 只修复后续纳秒输出，当前旧运行无法追溯升级，最终正式资格必须从新 HEAD 重跑并重新绑定固定 source/tree。
- 2026-11-23 replicated Apply 的 Sync 失败会 fail closed：weighted Raft 将 Apply 错误标为 fatal、取消运行并需要重启/重建，不能在 live 节点直接重试恢复。`39d19bb` 保证重启后的幂等重放仍执行 Sync；当前证据只覆盖进程内注入，未覆盖真实介质 EIO、重启重放全程或掉电。`6bb232d` 的 capability 还要求未来引擎不得实现未同步 `AsyncUpdater` 且所有成功 Update 都经 `ApplyReplication`；违反该前提不得声明 capability。

- 2026-11-23 `fs/core` 跳过 external-commit 后续 Sync 的未提交候选已撤回：`meta.Barrier` 不等同于 base `Sync` 的健康/队列/新发 I/O 错误检查，不能仅凭复制 Update 已持久就省略。现有完整 Sync 保留；测试证明发布后 Sync 失败仍可能留下已发布 mapping，不可推断回滚。归档中的候选未获性能验证，不得将其收益归因到正式 benchmark；详见[记录](../../docs/metadata-external-sync-boundary-20261123.md)。

- 2026-11-23 `/data1` A 级清理是跨盘可恢复迁移，不是物理删除：8 根/12 文件已归档到 disk4 `data1-safe-r-20261123T062319Z-3c2135ae`，源 8/8 ABSENT，`/data1` 观测 -117,772,288 B、-16 inode。首次运行删完12文件后在首个空目录因 mtime 改变停止，失败 evidence 保留；随后只对四个验证为空的目录 `rmdir`。归档 27/27 checksums、payload 12/12 与恢复脚本语法通过，但未真实执行 restore。B 级三个 worktree 证据根和约 2.285 TB 主体仍是 C/D 保护数据，不能宣称 `/data1` 已清空。见[记录](../../docs/data1-safe-r-cleanup-20261123.md)。

- 2026-11-23 `e67b933` 只完成 Authority `drop-writes-crash-reset` 的静态证明门禁：Python 67/67 与两个 dry-run 通过，真实 loop/dm/ext4 尚未运行。proof v2 要求 fault 前 sentinel baseline、drop 激活后同长度覆盖及文件/目录 fsync、drop 有效期间普通 umount、owned dm/loop 重建、同 backing dev/inode 与 ext4 UUID、baseline 保留/attempted 未持久/inode 不变；legacy boolean-only 被拒。该证据不证明 fsync 返回错误、目录项删除、物理掉电、kernel crash、torn write、控制器缓存重排、真实重启、多节点 Raft 分区或性能。见[证明门禁](../../docs/authority-block-fsync-proof-20261123.md)。

- 2026-11-23 `d4fd9fd` 已让正式 verifier 从18份 raw 重建逐轮/聚合数值；但 producer 不发布逐轮和聚合 `failures`/`errors`，verifier 只能要求 raw measured stages 零失败/空错误并在 `degraded_fields` 明示。`disk_usage_scope`、storage/resource/comparison scope、ratio suppression reason 等描述性字段也尚未由 raw 严谨复算。current source/tree 固定、coordinator argv 自证、raw topology/stage 顺序和 keep-work 契约仍是独立未闭合项，不得因 raw 数值链通过就宣称正式报告已全部独立认证。

- 2026-11-23 Authority 块层 runner 已拒绝非空 `observation_errors`，但这只是报告门禁修复。真实运行前仍缺：drop-writes sentinel/故障效力控制、由实际 mountinfo/dm/backing 观测派生的 reset proof、对 compare-old-singlewriter/legacy、VM、NBD、arrays、gateway、weighted 等活动负载的完整预检（并避免误判 runner 祖先 shell），以及不导入 runner 的独立 report/sidecar verifier。不能以 Python 44 项静态测试或本次修复宣称真实块层 PASS。

- 2026-11-23 源码级评估确认超级块 v2 不是在线旧 Writer fencing：它能让旧进程下次打开/检查时报 layout mismatch，但已打开旧 Writer 可在最后一次检查与 primary record 发布之间留下迟到 `CPFSAO01` 记录，新 Reader 仍会接受。RAID1/RAID5/EC 和 primary 旋转也不存在部分成员升级顺序能关闭该窗口。因此第 23 项仍未闭合；真正要求是停写并确认旧进程退出，或由存储服务撤销其写权限/凭据，不能把 metadata lock、owner marker 或格式升级单独外推为撤销机制。当前没有修改数组格式。

- 2026-11-23 `/data1` 第 m 轮清理是跨盘可恢复迁移，不是物理擦除：11 父路径已删除，内容在 disk4 归档 `/srv/compactfs-xfs/disk4/data1-safe-ab-20261123m.3nYyzuIv`；该归档现在是数据所有者，不得删除。B 级 4 个 profile 只能从归档或重新采样恢复；A 级 7 文件另有 Git 内容副本，但原文件名/位置也只由归档保留。`/data1` 仅实测减少 192,512 B、15 inode，剩余 2.286 TB 仍是受保护用户/AI/FPGA/xfstests/Multi-Writer 证据与活动数据，不能把“没有新的自动 SAFE 大块”写成 `/data1` 已清空或存在可无条件删除的数据。

- 2026-11-23 `85675b2` 只提交并静态/目标测试验证 Authority 块层 harness，没有真实 dm-flakey/loop/ext4 运行。随后修复 drop-writes 预检：实现开关与运行后 proof 分开检查，避免实现已接通但因 proof 尚不存在而永远拒绝执行；真实每轮仍必须满足“保持 drop-writes 时 unmount、drain/page-cache 释放、normal 后重建 loop/dm、同 backing dev/inode”四项，任何缺失失败。真实执行前必须确认无 benchmark/FUSE/RAID/回环负载、clean source 和自有隔离盘；它仍不证明物理掉电、torn write、控制器缓存重排、真实重启、Raft 网络分区或其它 metadata fsync 点。

- 2026-11-23 `a896b9c` 的 n=1000 旧/当前 smoke 已真实 PASS，但只有一轮，不能作为正式性能资格、单机不回归证明或 regression 结论。Legacy 与 current 仍是不同的客户端、路径形状、RPC 数和确认边界；current 是分布式三 Meta/三 RF3 Data 产品的单 SDK writer，不能称旧单 Writer。`random_write`/append/write 是每64操作抽样回读，只有 random-read 逐文件全量比较。绑定 `8f8c9b6` 的正式 3×3 后来完成，但因三处整秒时间顺序不可判定和 coordinator provenance 缺失被独立 verifier 判为 `INCOMPLETE`；不得引用其吞吐。RAID/EC、跨物理机、物理掉电与网络分区不在本对比范围。

- 2026-11-23 `/data1` 第 l 轮选择性可恢复清理完成：46 个 leaf root、4,023 entries、3,088 regular files，归档到 `/srv/compactfs-xfs/disk4/data1-selective-20261123l.kAwyTv`。3,088/3,088 SHA-256 及 size/mode/mtime/UID/GID 一致，`checksums.sha256` 67/67 OK、`delete-failures.txt` 为空、selected/removed 清单字节相同；`df` 显示 `/data1` used `-550,596,608 B`、inode `-4,023`。没有触碰 datanext2、tiered-vgpu、AI/FPGA、xfstests、9 个注册 worktree 或既有归档；归档是当前数据所有者，不得删除。详见[清理记录](../../docs/data1-selective-cleanup-20261123l.md)与[精简 JSON](../../docs/data1-selective-cleanup-20261123l-summary.json)。

- 2026-11-23 `/data1` 两段瘦身都是跨文件系统可恢复迁移，不是物理擦除：57 个原路径已变为指向 disk2 归档的绝对 symlink，`/data1/xfs-random-stat` 的内容在 disk4 归档。disk2 或 disk4 故障仍会使相应归档不可用；工具若拒绝 symlink 根或依赖 `find` 非 `-L` 语义必须显式适配。当前 `/data1` 仍占 2.287 TB，主要是用户/AI/FPGA、`datanext2`、`tiered-vgpu`、xfstests 与 CompactFS 证据；没有其他自动 SAFE 大块，不能把清理未完成误报成存在可删垃圾。两个归档都不得删除，恢复步骤见[迁移记录](../../docs/data1-relocation-20261123k.md)和[退役记录](../../docs/data1-xfs-random-stat-retirement-20261123.md)。

- 2026-11-23 old-singlewriter append 校验误报已定位为 harness 公式错误，并非 Append/持久化损坏：旧代码把独立生成的 append stream 与同 generation 全文件流的后缀比较。该修复已由 `a896b9c` 的 n=1000 smoke 覆盖；正式 3×3 后来完成，但 r2 n=10000、r3 n=1000、r3 n=100000 三处整秒时间顺序不可判定，且缺少 coordinator provenance，独立 verifier 判为 `INCOMPLETE`，旧/新 Writer 性能仍无合格结果。`sample verification` 抽检按每64个操作抽样，不是逐写全量校验；报告必须保留该边界。详见[非合格资格](../../docs/old-singlewriter-formal-3x3-incomplete-20261123.md)。
- 2026-11-23 `/data1` 第二轮 57 目录迁移已完成全量 SHA/metadata/xattr/链接复核并 PASS：861,807 files、2,952,819,683 logical bytes、df used -2,786,480,128 B、inode -877,536；原路径现为指向 disk2 归档的绝对 symlink。归档 `/srv/compactfs-xfs/disk2/data1-relocate-20261123k.gwbftO` 不得删除。随后审计只发现 `/data1/xfs-random-stat` 3,895,296 B / 100,001 inode 为可重建候选；主体仍是受保护用户/AI/FPGA/datanext2/tiered-vgpu 数据，不能把这些 symlink 或真实目录当垃圾清理。
- 2026-11-23 `/data1` 的 16 个旧 FPGA/QZ 工件已迁移，但原路径根类型已从目录变为绝对 symlink；依赖 lstat 非 symlink、禁止根 symlink 或 `find -L` 语义的旧脚本必须显式适配。迁移根位于 disk1，不是独立主机备份；disk1 故障会让原路径失效。`/data1` 仍使用约 2.29 TB，主体是未获删除授权的活动/用户数据。已证明复制、硬链接、元数据、删除前后 SHA 和 df 增量，但没有 FUSE/Raft/benchmark/掉电硬件测试。详见[迁移记录](../../docs/data1-relocation-20261123j.md)。

- 2026-11-23 `f97823c` cap1m 已真实 PASS 并独立验证 51 checks，但它只证明 1M 零字节 namespace 基数、c=32 lookup/stat 和 c=1 list；seed 是 setup-only，不代表带持久化的 Create 吞吐，不覆盖 1M Open/mutation/data/Sync、RAID/EC、崩溃、跨物理机、旧版单 Writer 或数据吞吐。结果绑定 `f97823c`，之后任何代码变化都必须重新运行受影响门禁。阶段 `rss_peak_sum_bytes` 是全部采样进程的 RSS 峰值之和，不能当单个 Meta/Data server 内存。验证器在首次 postflight 前修正过 seed 语义期望；资格报告使用的是修正后 SHA `05bf5d5c...c57d` 和随后生成的 verification SHA `6d0a4486...9e55`，不能引用先前草稿哈希。
- 2026-11-23 Data PUT inventory `5a604c4` 已用真实 Local/bbolt 测试证明默认/已存在对象各1个写事务 commit，短 TTL 或慢发布仍2个；目标测试、race、placement/backup、vet 与六个真实 smoke 集群均通过。但三轮 before/after 没有可区分的端到端吞吐提升（data 阶段 median -1.94%～+0.88%），不能声称 PUT 延迟或吞吐已改善。条件跳过只保证 receipt 前至少保留 `min(ProtectionTTL, RequestTimeout)`，默认10m/2m路径不再把 `ProtectedUntil` 精确锚定到发布完成后的整10m；若上层 publication lease 放宽或配置改变，需重新核对此边界。该 A/B 未覆盖 SIGKILL、物理掉电、RAID/EC、跨机或长时间负载。详见[A/B 记录](../../docs/multiwriter-data-put-inventory-ab.md)与[精简 JSON](../../docs/multiwriter-data-put-inventory-ab.json)。

- 2026-11-23 `/data1` 顶层 264 个未引用测试工件已可恢复归档并删除源（3,767,923 B 逻辑，df used -6,316,032 B，inode -264）；这只缓和根目录 clutter，不改变约 2.2 TB 主体仍是活动/受保护 `datanext2`、`tiered-vgpu`、AI/模型与 FPGA 数据。剩余 54 个 `compactfs-*`/`cpfs-*` 顶层文件被 Git 引用或不属于保守扩展名白名单，不能自动删除。归档在 disk4 仍占 4,513,792 B 分配空间；回收报告 shell 在删除后误 stat 源导致 exit 123，后置独立检查确认 264/264 archive payload、0 missing、0 source present，必须保留而不改写成一次无错误命令。
- 2026-11-23 pprof v2 的 `--cpu-trigger first-data-write` 只有无集群静态验证：结构化 marker 在 barrier 后发出，测试证明非 Data stage 不释放 CPU、缺 marker 非成功、触发前取消可 join；但没有真实三 Meta/RF3 Data 运行，所以尚不知道 `seed-smoke-data` 的实际耗时、20 秒采样是否覆盖其工作窗口或 Data CPU 最终样本数。CPU 请求在 marker 后才开始，固有调度延迟也不保证覆盖完整短 stage；manifest 的 UTC 和样本数必须逐次核验。不得把“已触发”写成“已完整覆盖”，也不得由此给出 Data 热点、优化收益或性能资格。

- 2026-11-23 旧单 Writer/当前分布式 c=1 对比已有 `a896b9c` n=1000 单轮真实 smoke PASS；正式 3×3 后来完成，但三处整秒边界和 coordinator provenance 缺口令独立 verifier 判为 `INCOMPLETE`，该 smoke 和正式诊断值都不能作为正式性能结论。旧侧是 Native Afero/bbolt/Local 单进程，当前侧是三 Meta Raft voter/三 RF3 Data/Gateway 的单 SDK writer；RPC、路径解析、rename/delete 查找粒度、append 和 sync 确认边界不同，不能称为相同代码路径 A/B。磁盘 usage 一个是完整旧卷，一个是三个 Data object root，报告必须保持 scope 分离并 suppress 单一比率。1M 未跑；RAID/EC、跨物理机和崩溃恢复不在本对比范围。

- 2026-11-23 RAID/EC 八布局并发矩阵只覆盖同一 XFS 上、同一主机的 Local 目录成员；“丢失成员”是测试确认归属后把 member 目录改名，不是物理盘/控制器拔插或掉电。共享 partial stripe/parity 原位更新不是产品原语，只验证同几何同 key 在 per-object marker 处 `busy`，不能写成支持并发原位更新。旧 Writer/Afero、S3 真实条件删除、跨机后端、在线 TTL/自动 owner takeover 与吞吐仍不在证据范围。一次完整 `compactfs new` 的匿名 preflight 在后台 metadata backup 与手工成员失联注入重叠时，final verify 报 `metadata/backups/...: array members unavailable`；随后独立 probe 的单对象 backup verify 正常，未复现为并发 RAID/EC bug。最终矩阵用 `new --config-only` 加 helper `backend.NewArray`，EC FUSE 关闭 metadata backup；仍须单独调查 product 后台 backup 与故障注入/正常成员丢失的生命周期隔离，不能静默忽略。

- 2026-11-23 `/data1` 第八轮清理只归档了 213 个未被引用的测试草稿，并没有扩大 AI/模型、FPGA、xfstests、Racp62 或用户数据边界；归档位于 disk4、仍占 7,060,733,952 B，不能称为物理擦除。`df` 净释放 9,074,425,856 B 包含大量小文件与 metadata 回收，不能与源逻辑 6,082,472,030 B 等量互换。第七轮审计时的 139 个缺失 worktree 注册随后已按保留证据的 `git worktree prune` 移除；当前复跑 `prune --dry-run -v` 为零行，不能继续把它写成待处理项。

- 2026-11-23 `bd163ca` cap1m 只证明 1M 空文件 namespace、c=32 lookup/stat 和 c=1 list；seed 是 setup-only，不代表带持久化的 Create 吞吐，list 为单 worker，不覆盖跨 worker sidecar 归并，也不覆盖 RAID/EC、崩溃、跨物理机或旧版单 Writer 对照。结果绑定 `bd163ca`，当前/最终 HEAD 仍须复跑最终门禁；阶段 `rss_peak_sum_bytes` 是全部采样进程的 RSS 峰值之和，不能当单个 Meta/Data server 的内存。

- 2026-11-23 `/data1` 并没有可自动安全回收的大块空间：df used 2.330 TB 中前十大占 98.6%，`datanext2` 1.2026 TB 和 `tiered-vgpu` 837.8 GB 是活动/用户数据；AI、模型、FPGA、xfstests、media-gateway 与 cpfs-xfs 也未解除保护。28.703 GB 复核集合需要明确扩大边界后才能逐叶归档，最大前 10 也只有 12.287 GB；删除或移动它们会改变用户数据布局，不能以“清理”名义自动执行。`du` 与 df 还差约 63.99 GB，无法承诺等量回收。

- 2026-11-23 `eed2ad4` 的 pprof 诊断默认关闭且只绑定回环字面地址；它没有认证、TLS、访问审计或速率限制，profile/trace/heap 可能暴露命令行、堆内容与运行栈。不能经反向代理、SSH 转发或 `0.0.0.0` 暴露；只有显式启用并在本机受控维护时可用。`f97823c` 的首个真实 smoke 已产出12/12完整 capture，但只有 Meta CPU 745样本；Data CPU 6样本/0.06 s，窗口在 `seed-smoke-data` 前结束，heap/allocs 是 readiness 快照，mutex/block 为0样本且 runtime rate 未启用。该 run 的单个 bbolt fsync 栈不能作 Data 热点、频率或成本归因，也没有优化前后或性能资格。下一次诊断必须覆盖 Data 数据阶段并决定是否启用 mutex/block rate，才能讨论 Data 路径完成度。

- 2026-11-23 `/data1` 第六轮清理的 51 个叶已归档并删除，实际 df 净释放 40,374,566,912 B、inode -5,188；但 G2 的 inode 去重 allocated 17,537,691,648 B 仅对应 8,793,772,032 B df 释放，8,743,919,616 B 差额未归因于 XFS reflink 共享 extent 还是并发业务写入。删除前未做 shared-extent 归属扫描，不能承诺全部 allocated 可回收。归档在 disk4 仍占约 49.118 GB，不是物理擦除；`.gen` 12.44 GB、`.runs` 13.71 GB、FIO 1.86 GB、`cpfs-multiwriter-Racp62` 1.13 GB 仍为 NEEDS-REVIEW，不能自动删除。

- 2026-11-23 Meta `/healthz` 已要求当前 placement 有三个可放置 Data；这关闭了“曾 ready 后租约短暂过期仍返回200”的已知窗口，但不保证 health 200 与随后写 admission 之间绝对无租约变化。写入仍以 admission 时校验为准，部分已提交写不能透明重试；真实集群中健康端点刷新间隔、Data 注册重连退避和容量上报延迟仍会影响瞬时可用性，尚未做跨机长期抖动与所有配额饱和矩阵。

- 2026-11-23 `/data1` 第五轮清理是可恢复移动，不是物理删除：42,320,044,032 B 的旧 CompactFS payload 仍在 disk4 归档，`/data1` 减少 42,342,727,680 B 并不等于全系统物理回收。逐文件 SHA 清单一致，但逐叶 `mv` 未保留跨叶硬链接身份，Minlz 组可能比原组去重分配多占块。约 2.2 TB 主体仍为活动 `datanext2`/`tiered-vgpu`，其余约 100 GB FPGA/测试目录包含源码、bitstream、报告、凭据或交叉硬链接，仍为 `NEEDS-REVIEW`，不得自动删除。

- 2026-11-23 QEMU VM 硬复位已由干净 `ea1a7c6` 三轮 PASS，但只证明 VM guest 进程硬复位恢复：`success=true`、3/3 轮、`failures=[]`、`cleanup.safe=true`、六个 QEMU 代次停止、`owned_qemu_after=[]`；每轮确认 Native+Local 写后 `SIGKILL` QEMU，并用同一 overlay 冷启动、产品 format 和 helper 校验完整 1 MiB SHA、inode/size/mode/kind、rename、旧名消失及二次重开。宿主、宿主页缓存和 qcow2 文件系统仍存活，不证明物理市电掉电、宿主重启、torn write、设备/控制器缓存重排、qcow2 宿主文件系统掉电恢复、Raft Authority/WAL 崩溃恢复、分布式 RF3 或跨机。原始 report/`commands.jsonl` 的命令级 `started_utc` 因单调时钟转 UTC 记录成 1970-01-19，不能当作实际 UTC；该缺陷不影响 checks、时长、SHA 或成功判定。更早 `vm-hardreset-{f80bb4c,d25219c}.json` 失败报告必须原样保留。

- 2026-11-23 NBD 单主机真实设备已 PASS，但仍是单次 4 writer×16 MiB、Local backend；不证明多主机共享块盘 fencing、物理掉电、torn write、长期压力、RAID/EC 或吞吐。前四次 harness 失败报告仍原样保留，不能与最终 PASS 混写成一次成功。

- 2026-11-23 九布局阵列报告只覆盖本机目录成员、单 Writer、固定 8 MiB 数据集、整 namespace 丢失与离线修复；没有证明并发 Writer、同 parity stripe 竞争、重建期间写、物理盘/控制器故障、跨机后端或自动成员替换。现有 per-object 锁、旧 Writer 负控和 Afero fail-closed 仍是独立边界，不能由本次 `passed=true` 推出生产阵列多 Writer 安全。

- 2026-11-23 gateway raw/gzip/zstd 三 codec 只在单一 4 MiB 可压缩正文、单机 loopback、一次/ codec 运行；未覆盖大文件、多种压缩比、CPU 压缩饱和、三个 FUSE 以上、跨物理机和长期并发。报告证明当前提交的功能与去重引用保持，不证明吞吐或生产网络时延。

- 2026-11-23 `44ae583` 修复了 Meta 失去 leadership 时因本地 service retirement 失败而退出 voter 的问题；节点现在保留进程、继续参与 Raft，并在全部 owner 关闭前拒绝重新激活。持久本地 I/O 故障仍会令该节点长期保持 inactive，且当前只有每秒 stderr 重试记录，没有 Metrics/Health 告警、退避上限或运维清理命令；本轮只证明 authority-not-leader 的可恢复场景，不证明永久磁盘故障下的继续服务。

- 2026-11-23 `34ff102` evidence 虽 `success=true` 且有 326 stages，但性能明显偏低且扩展性有限：create/rename/delete 约 415–487 ops/s，write 48.8→58.2 ops/s（1.19×），append 58.4→62.7 ops/s（1.07×），random write 57.7→72.1 ops/s（1.25×），random read 189.7→276.2 ops/s（1.46×）；write 仅约 3.6 MiB/s、append 0.245 MiB/s。cell 按并发升序各执行一次并复用热数据，不能称因果扩展性；也没有旧版单 Writer 同提交对照。这是下一阶段 pprof 优化的基线，不得把当前数字称为高性能完成。

- 2026-11-23 `/data1` 第四轮是移动到 disk4 归档，不是物理删除；125,207,093,248 bytes 的释放依赖归档仍保留在 disk4。`moved/` 与 `moved-topfiles/` 可按 `candidates.tsv`/`topfiles.tsv` 恢复；归档本身占用 disk4 约 124 GB。若需要真正回收这些字节，只能由用户确认后删除归档，不能把移动说成删除。`datanext2-s3-2t-20261118` 与 `tiered-vgpu` 等仍是未识别用户数据，未清理。

- 2026-11-23 weighted open-handle 已由干净 `98a6f1c` 的真实三 voter/RF3 三轮报告证明：独立 SDK 进程持句柄跨 rename/unlink 后核对同 inode、Nlink 1→0、正文和 close；同轮还覆盖活跃 writer 下 truncate 拒绝、全断网恢复和 SIGKILL active Meta。仍缺的是 open handle 与活跃 writer 在同一路径/同一窗口的重叠组合、跨机 open-handle 和任意故障组合，不能把三轮 local loopback 外推为完整并发矩阵。

- 2026-11-23 `/data1` 第三轮清理归档能复算461个候选、10,336,534,528 bytes及前后容量/inode，但归档未保存清理工具/命令 SHA、完整 mount/report 排除清单或当时的进程扫描快照；因此“未删除报告目录、未触碰挂载”只能依据操作记录，不能仅凭 `candidates.json` 独立重现筛选逻辑。不得把该归档外推为空闲设备或其他主机的清理证明。

- 2026-11-23 历史 NBD harness 的真实设备缺口已由干净 `46781d8` 的真实 `/dev/nbd0` PASS 取代：四个独立进程写 64 MiB，fsync/syncfs/FLUSH/fstrim、只读冷重挂、`e2fsck -fn` 和完整 SHA 均通过，设备终态空闲，并保留 source/runner/binary 与原始 report SHA。该证据仍只证明单主机 Local、多进程块导出；不证明多主机共享块盘 fencing、物理掉电/torn write/控制器缓存、长期压力或吞吐。

- 2026-11-23 历史 gzip/zstd FUSE gate 的无设备测试已由干净 `d23299d` 的 raw/gzip/zstd 三次真实 gateway PASS 补充：4 MiB payload、两个 FUSE 客户端去重与删除首引用后完整读回均有报告；但这不是 current-HEAD 回归或吞吐结论。当前 codec 边界断言也只比较 `data_payload_usage` 文件字节，不包含 inventory/元数据/块分配，不能解释为 codec ratio 或端到端存储放大。

- 2026-11-23 两物理主机 Multi-Writer 已在 `34ff102` 单次功能 PASS：不同 boot ID、同 inode 两窗口、两 host append、远端精确 revoke、Meta SIGKILL 后 FenceAll、恢复四路读回和19进程清理均有外部 report。但该运行未注入受控任意跨机网络分区，未覆盖跨机 `direct`、物理掉电/torn write/真实 crash，也未覆盖所有 leader 恢复路径、Meta/Data 故障组合或 Auth crash/HA 恢复；单成员 Auth 本轮未重启。报告不提供吞吐、扩展性或 clean peak，不能外推。

- 2026-11-23 两机 append 的机器可读 receipts 与人类可读 check 文案不一致：2 workers×4 records×4096 bytes 为8个不重叠范围、总32768 bytes，`receipts` 也实际为8项；runner 的 check 字符串却写 “16 non-overlapping offsets”，且16×4 KiB会是64 KiB。本轮文档只采纳 receipts 的8-range 事实，未修改脚本；若需修文案，应作为独立代码提交并重新执行两机回归。

- 2026-11-23 Multi-Writer benchmark 的接口网络计数不是应用层吞吐：/sys/class/net 统计覆盖整台主机（包括无关进程），loopback 又把每个包计入 rx 和 tx；它只能作为 per-stage 主机负载观察，不能归因给某 writer、某个 Raft RPC 或 RF3 payload。Raft commit latency、fencing latency 和 server Go GC 仍没有采集机制。当前 cap1m 和任何旧 report 不含该字段。

- 2026-11-23 Writer Lease ratchet 的保证仅在 Manager 进程生命周期内：重启会以当时墙钟重新比较持久化的绝对 `Expires`，当前没有持久 ratchet、单调时钟锚点或墙钟偏移，也没有修改 WAL/snapshot 格式。真实系统墙钟跳变、NTP step、suspend/resume、跨机器时钟偏差及 Manager 重开后的 TTL 接管仍未实测；fencing/epoch 串行化不依赖该锚点，但外围 client ticket、direct plan 和 placement reservation 仍各自使用墙钟，向前跳可造成保守拒绝。确定性时间源测试不等同于 OS 改钟或物理/虚拟环境验收。

- 2026-11-23 Native checkpoint 块层故障注入已在干净 `6c64cc1` 完成六次真实 PASS：`fsync-error` 3/3、`drop-writes-crash-reset` 3/3；六份报告均 `success=true`、`cleanup_safe=true`、`errors=[]`、`cleanup_errors=[]`，相同测试 ELF/boot ID/kernel/Go，清理终态 loop/mount/dm/mapper 均为 0。`fsync-error` 证明 checkpoint rename 后的目录 fsync 收到真实 EIO 并 fail closed；`drop-writes-crash-reset` 证明 file+目录 fsync 成功返回后，经 `SIGKILL` 与同 backing 换 loop/dm/ext4 重建，sentinel 路径仍在但 payload 全零。修复前 `f1c8fa7...177a` 失败报告原样保留，不计入 PASS。该证据仍不是掉电验收：运行内核、宿主页缓存和同一 backing file 全程存在，不覆盖 torn write、设备/控制器缓存重排、真实重启、Raft Authority/WAL、`publishSnapshot` 或其他 metadata fsync 点，也不能声称目录项消失；本次没有运行全仓 test/vet/build。Native 写路径、同步边界、runner 或环境变化时须重跑。

- 2026-11-22 `bd7d4b6` 正式 evidence 运行失败：1M flat seed 前命名空间残留 416 个 benchmark 目录，runner 以 `files=0 dirs=416` 终止。原始 report/summary 不得作为完整矩阵或 1M 结论；仅可按 `actual_matrix` 引用已完成的 100k 及以下 cell。SHA-256、失败原因和未证明项见 `docs/multiwriter-evidence-bd7d4b6-qualification.md`。目录残留已由 `91cbf24` 修复，完整 evidence 仍待从干净版本重跑；cap1m 也不替代 evidence 矩阵。


- 2026-11-22 `array lock remove` 没有活性判断：真实产品二进制可在测试进程仍持有 owner marker 时按 fingerprint 删除；错误 fingerprint 保留 marker 只证明条件删除正确，不证明不会误清理活跃 writer。该命令只在全部本地与分布式 writer 已停止时可用，不能替代在线 fencing、TTL 或跨机 takeover。


- 2026-11-22 旧/新混跑没有互操作协议：固定 `94f72f7` 旧 Writer 在真实 RAID1 上可覆盖 HEAD Writer 已确认的同 key 内容，两成员提交记录都被改回旧 payload；旧版本不创建/不检查 owner marker，没有格式版本或 capability 让新版本提前拒绝。只能证明“旧 Writer 会覆盖”，不能宣称不会被覆盖。`bin/` 中旧 artifact 元数据版本为 7 或 `vcs.modified`，不得作为基线；必须使用 `scripts/verify-array-legacy-writer.sh` 的隔离 worktree。


- 2026-11-22 Afero 不能作为跨进程 immutable 叶：两个真实进程各自 `NewAfero(afero.NewOsFs(), sameRoot)` 可都从 `PutImmutable` 得到 nil，最终只保留一份 payload；全 Afero 主成员的 Array 变更已 fail closed，但那只保护新版 Array 路径。旧二进制 Writer、非合作直接写、数组成员选择只检查主成员、以及无 TTL/活性证明的离线 marker 清理仍不安全；禁止把 Afero 加回 Array 变更允许列表，禁止把实例内 mutex 外推为跨进程互斥。


- 2026-11-22 WAL compaction 提交边界强杀已覆盖：`utils/raft` Linux 真实子进程在 bbolt 删除前缀+写 marker 事务 callback 内被 `SIGKILL` 时前缀/marker 一起回滚且可重试；事务提交后、内存 marker 发布前被 `SIGKILL` 时 durable marker 与已删前缀保留，重开后精确 tail、数据、幂等重试和第二次重开 commit/applied 正确。该项从“仅进程内事务/文件注入”升级为真实进程强杀；仍缺真实掉电、torn write、目录 fsync 返回失败、freelist 页复用物理验证与自动压缩策略，不得外推为掉电验收。


- 2026-11-22 S3 owner lock `If-Match` 已知风险已有显式 mitigation，但真实 provider 仍未验收：`array lock probe --yes` 会在目标 backend 写入唯一临时 marker，验证 `If-None-Match:*` 排他、错误 ETag 的 `DeleteObject.IfMatch` 返回412且保真、正确 ETag 条件清理后消失；本地签名服务正确/忽略 PUT/忽略 DELETE 三种路径与 Prefix 单次改写测试通过。该命令是显式 preflight，不进入普通启动、inspect、mount 或写路径，也不自动修复一个忽略条件的服务。真实云 bucket、IAM 最小权限、对象锁/版本策略、厂商兼容层和探测故障后的临时对象人工处理仍需在实际部署执行并保存证据。

- 2026-11-22 Array crash 遗留 owner lock 已有离线诊断和条件清理，但没有在线 takeover 能力：`array lock inspect/remove` 只读取 opaque 32-byte marker 指纹并按条件删除；marker 无 TTL、无 owner 身份、无活性证明，`--yes` 不是 fencing，metadata writer lock 只排除同一路径本地 core/mount。执行前仍必须停止全部本地与分布式 writer；旧二进制、Afero、非合作直接覆盖/删除者不在 flock 或条件发布保护范围内。S3 路径只在本地签名服务验证，部署兼容 S3 前仍必须真实探测 `DeleteObject.IfMatch`，服务端静默忽略条件时客户端无法事后识别。真实云 bucket、旧二进制/Afero 混跑负控和跨进程清理失败后的自动恢复仍未验收。

- 2026-11-22 `meta.OpenReadOnly` 的“不修改文件”只约束自身 open/read 路径，不提供跨进程快照隔离：Pebble 包装抑制了目录 `LOCK`，因此调用方若未先持 metadata writer lock，可能与活动 writer 并发并得到不一致视图。当前生产调用方仅 `cpfs array lock inspect/remove`，其先取得同一路径 writer lock；其他机器 writer 仍需显式停写。不要把该 helper 当作只读多进程安全打开或在线诊断能力。

- 2026-11-22 条件命名发布（`EntryVersion`/`RenameEntryCAS`/`UnlinkEntryCAS`）已实现，但不是完整“文件 revision CAS”：token 是实际 dentry accepted image+Nlink 的 SHA-256，不是单调持久 revision，精确状态回环会复用 token；还不覆盖原地整文件 CAS、跨卷 token、FS/FUSE ioctl 应用 helper、NBD 条件语义、物理掉电/torn-write 下的 metadata fsync 故障或 exactly-once 丢回复重试。成功返回不等于 backend/data sync 或 metadata fsync；调用方必须自行同步正文并显式建立所需持久边界。`49330dc` 的 smoke 已通过公开 API 采集 CAS 并执行两进程同目标一 winner/一 loser 校验，但正式 evidence 矩阵尚未运行，不能引用为最终性能结果。详见[条件命名发布](../../docs/entry-version-cas.md)。

- 2026-11-22 已修正 `distributed-operations.md` 对运行中安装/三 Meta 子进程的陈旧“待验收”表述、把备用 Data RF3 修复误写为自动成员重建，以及 `setup.md` 的 schema6 陈旧值；当前仍未完成的是物理掉电、torn write、Authority/WAL 及其他 metadata 点的目录 fsync 故障、任意非 relay 分区、在线成员变更和自动成员重建。

- 2026-11-23 多 Writer benchmark 状态：`bd7d4b6` evidence 已失败并单独资格审查；`dca050b` 旧 list cap1m 和 `2f211af` 新 sidecar cap1m 均完成严格 1M 普通文件/0 目录及 c=32 lookup/stat、c=1 list 零错误，见两份 `docs/multiwriter-cap1m-*-qualification.md`。新 run 的全局 inode 集由 sidecar 证明，但该 cell 是 c=1，跨 worker 归并只由 `49330dc` 的 c=2 smoke 覆盖。`49330dc` harness 还完成 CAS、全局吞吐窗口和 Sync setup barrier 的真实 smoke；formal evidence 从 current HEAD 尚未产出，因此仍没有最终 current-HEAD 性能验收。矩阵仍明确缺 timed 1M mutation/open、100k mutable data 和同提交单 Writer 对照；RAID/EC、SIGKILL/掉电和跨物理机未覆盖。严格上限为每数据集合/每 cell 1,000,000；最终也只能称共享主机 loopback 多进程，不得外推跨机吞吐或纯并发加速。

- 2026-11-22 当前更正：跨 NodeID pending startup 已解除旧 guard，但仅限 durable Raft anchor/hard state 和 `InspectSnapshotForConfig` 完整验证后的 `InstallSnapshotBase` 路径；placement source identity 已从 payload 取得、local identity 从目标/初始化路径独立取得，journal v2 分开保存 source/candidate 摘要，`VerifySnapshotRebase` 在发布前重跑逻辑 fingerprint。运行中 InstallSnapshot 已完成真实三 Meta + 三 Data 的 SIGKILL follower 重启追赶，以及保持 follower 进程存活的 TCP relay 隔离、同 PID 重开和精确 snapshot SHA 验证；另用 `SIGSTOP` 旧 leader 覆盖 replacement commit、SIGCONT 追赶和最终选主读回。仍缺跨物理机、非 relay 任意网络分区、真实掉电/torn write、Authority/WAL 目录 fsync 故障和长期压力；Native checkpoint 目录已由 `6c64cc1` 单独覆盖，不能外推到 Authority/WAL。不能把 loopback relay 或进程暂停外推为生产网络分区保证。旧 v1 installation journal 只会 fail closed，需要停机人工检查，不会自动迁移。

- 2026-11-22：`utils/raft.CompactWAL` 与 `Authority.CompactRaftWAL` 已由默认关闭的 admin-only RPC/CLI 暴露，但没有自动触发策略；Authority 门禁用真实单节点加权 Raft 和 bbolt 测试覆盖 leader/watermark/proof/重启 tail。后续 Linux 真实子进程已 `SIGKILL` 覆盖删前缀+写 marker 事务 callback 内、以及事务提交后但内存 marker 未发布两个核心提交窗口：前者整体回滚且可重试，后者 durable marker/已删前缀保留、精确 tail 与两次重开正确。仍未覆盖 Authority namespace/snapshot 块层四格与生产 admin compaction crash、物理掉电、torn write、目录/文件系统持久化返回失败、freelist 页复用物理验证和自动压缩；不能据此声称生产自动日志压缩或物理文件缩小。

- 2026-11-22：placement `InstallActiveSnapshot` 仍是本地 primitive，尚未接入 `cmd/server` 的活动 Store hot swap。生产远端恢复走关闭 Store 后的 fresh native 安装；identity pin 仅进程内，重启后由 startup participant `Restore`（source!=local）重建。可信 source identity/最终 candidate 校验分离和真实远端安装已接通；crash 遗留 candidate/backup 自动清理和真实掉电仍未覆盖。

- 2026-11-22：整仓并行 `go test ./...` 曾使 `TestMetaRaftNamespaceBackupRestoreGenesisPreservesOtherTenant` 在 leader 切换后立即读到 `0 required replicas unavailable`。测试已改为仅对既有正文读取等待 Data 路由重新就绪（2 秒单次、8 秒总限），写入仍单次；修复后目标 `-count=3`、race 与连续两次全仓测试通过。产品在选主窗口仍允许短暂 unavailable，本项继续由压力/百万级测试观察，不把测试重试当作一致性修复。

- 2026-11-22：`InstallSnapshotBase` 只重建 Authority bbolt 基线，不安装 Raft hard state/WAL、namespace DB 或 placement DB，也不执行 trusted leader activation；生产启动已按 pending cut、base install、重开 cut 校验、fresh native、participant/writerlease 和 tail 顺序接线。跨 NodeID 启动安装已接通。真实产品子进程回归已覆盖 1 Meta 的 SIGKILL/base install，以及 3 Meta 的 follower 重启或 relay 隔离触发运行中安装；它们仍是 loopback，不含真实掉电、torn write、Authority 目录 fsync 返回失败、跨物理机或任意非 relay 分区；Native checkpoint 目录的 EIO 证据不能替代该故障点。stale `.authority.db.install-*` 不是权威状态，当前不自动清理。

- 2026-11-22：Array per-object 可变锁以 fail-closed 处理 crash：若持锁进程崩溃或 owner marker 条件删除失败，后续同 key 的 Put/PutImmutable/Delete/Repair 会返回 `ErrArrayBusy`，当前没有 TTL、自动 owner 探测或经过停写确认的公共清理命令。释放绑定 acquisition `OwnerLease`：旧 owner 迟到释放返回 `ErrOwnerLost` 且不删除新 marker；Memory、Linux Local 与 S3 分别使用锁内代次、目录 flock+token 比较、DeleteObject.IfMatch。该机制不 fence 仍在执行的旧 writer，人工接管仍必须停止全部旧 owner。锁依赖叶 `ImmutableOwnerStore` 的跨进程条件创建与释放语义；Afero、非 Linux Local 和缺少能力的自定义叶使变更 fail closed，旧二进制忽略锁，混跑不安全。锁也不能识别升级前已分叉的成员提交记录，`readRecord` 仍取配置顺序第一个有效记录，Repair 可能选旧副本。真实 S3 条件路径仅由本地签名服务验证，尚未接真实云 bucket；读取、List 和 Stat 的并发语义也不由该锁串行化。见[验证](../../docs/array-multiwriter-lock-validation.md)。

- 2026-11-22：admin `authority.snapshot.create`/`cpfs server snapshot create` 只生成当前 Meta leader 的本机持久 `CPFSAUS1` 检查点；命令自身不安装远端快照或裁剪 WAL。生产 `MetaServer.Run` 已能接收真实远端 InstallSnapshot，完成 typed 重开、Authority/native fresh 安装与 tail 重放；可信 source identity、源 payload 与 local candidate 分离校验也已接通。仍不是活动 Store hot swap，且物理掉电/torn-write 未验收；显式 admin WAL compaction 的 core before/after commit `SIGKILL` 已覆盖，但生产 admin compaction 的块层 crash 仍待补，自动压缩保持关闭。

- 2026-11-22：placement 跨路径原语已由 `57fdf48`/`b623496` 提供，生产 `cmd/server` 已从 snapshot placement payload 取得 source identity，并在 journal v2 分别绑定源 payload 与 rebase 后 local candidate 的 Bytes/SHA、用逻辑 fingerprint 校验 target。真实三 Meta 远端安装已证明 fresh native 替换和 tail 追赶。跨身份证明仍是逻辑 fingerprint 而非 physical bytes 相等，`CPFSAUS1` 不独立认证 Byzantine source；活动 Store hot swap 与真实掉电仍未覆盖。

- 2026-11-22：namespace/placement 安装 journal 的 rollback 完成态和旧 phase-less 残留已可重放，exact-cut pending 重试不再制造新 backup。candidate 在 journal 首次发布前验证/发布失败时仍会留在最终 target 的 unique sibling：该路径可能已与并发替换者换名，没有 inode/所有权证明时自动清理会删除他人数据，因此本步保留现场并记录为 ISSUE；后续若清理，需要 candidate 创建身份、父目录锁和 NOREPLACE/identity 复核。当前崩溃窗口测试仍以真实文件操作注入重启状态，不覆盖真实掉电、torn write 或跨物理机。

- 2026-11-22 更新：Meta 本机 pending-cut 安装已在 `a8ee1e0` 接入 `MetaServer.Run`，`1951598` 保证 authority 生命周期只 Close 一次。Raft bounded InstallSnapshot primitive 已在 `b927ef3` 提交，并在随后独立复核提交补齐 durable commit 不回退、文件已发布/bbolt/restore 失败重启和精确有界读取测试；生产已经通过真实三 Meta + 三 Data 的 follower SIGKILL 重启与自有 relay 隔离触发运行中安装和同 PID 重开。placement 双身份 rebase/participant restore 已由 `57fdf48`/`b623496` 提供，生产校验最终 local candidate 并完成启动 fresh native 替换；这仍不是活动 Store hot swap。WAL 前缀回收现只有默认关闭的显式 admin 入口，自动压缩仍关闭；手动 compaction core 的 before/after commit 子进程 `SIGKILL` 已覆盖，但 Authority namespace/snapshot 块层四格与生产 admin compaction crash、物理掉电、torn write、目录 fsync 故障与运维演练仍未验收。当前崩溃/分区证据是同机 loopback，不含真实掉电、torn write、跨物理机或非 relay 任意网络分区。

- Native/Afero/FUSE 已用 Meta EOF 修复追加覆盖。FUSE 原子边界是单个内核 WRITE，不能在回复返回全局 offset。没有分布式 POSIX advisory lock。
- 已存在范围内同 inode 不同窗口可并行，重叠同窗口或改变 EOF 仍互斥。共享 Meta RPC 锁仍覆盖多个控制调用，尚未做负载下细分；并行验证没有得出吞吐结论。
- 已接通严格共识恢复：writerlease 完整 `SnapshotState`、namespace/placement participants、`CPFSAUS1` pending cut、Authority base 安装、namespace/placement fresh DB 安装和 Start 前顺序均已进入生产 `MetaServer.Run`；namespace owner 使用保留 backup 的持久 rollback journal。跨 NodeID 启动、独立进程 follower 运行中 InstallSnapshot、同 PID typed 重开、tail 追赶和后续选主已由真实产品子进程覆盖；当前重启会关闭并重新打开 Activity Store，尚非活动 hot swap。placement ahead Store 必须由 exact-cut candidate 重装，不能信任 marker/receipt 自证；CPFSAUS1 不是 Byzantine 认证。自动 WAL compaction 和在线成员变更仍关闭；显式 admin compaction 默认关闭，其手动 core 的两个 `SIGKILL` 窗口已覆盖，但生产 admin compaction 的块层 crash 仍需验证。不能把 eventual follower 的 namespace snapshot 当作 Raft 快照。DataVolume 新旧格式之间没有自动迁移。
- 没有严格组跨 leader 物理 GC；阵列 put/repair/delete 已有真实 Local per-object 条件锁与子进程负控，但 crash 残留锁、旧版混跑、Afero 跨进程和真实云 S3 仍未验收，成员失败与跨进程重建需继续覆盖。
- 已验证 SIGSTOP 旧 writer 在首个 Data PUT 前持 lease/STS 暂停；admin 精确撤销后迟到 commit 返回 ESTALE，跨多数分区和新 leader FenceAll 后旧 writer 不发布、新窗口持久。暂停点不是已发送 commit frame；缺少真正网络延迟中的 commit frame、上传中途 heartbeat、完整故障矩阵、跨物理机新测与百万级多 Writer 对照。
- 持久 writer lease 已覆盖 direct 写计划的 Acquire/Renew/Release 和提交 admission，并新增 admin-only 精确/选择 Revoke、条件 Fence、List RPC 与 `cpfs server writerlease` CLI。exact revoke 强制非零 `{id, epoch, fence}` 并已在真实三进程 admin revoke 后证明 ESTALE 与旧窗口不变。domain 全局 `Epoch` 可被其他 writer 推进；客户端已要求续租 epoch 严格前进而非 `+1`，以同 lease ID、精确 fence 和有效期限约束，并有协议回归。`direct.renew_object` 已能为已 prepare、未 publish 的对象重签 STS，期限被 lease 与 placement reservation 共同封顶；签发失败会保留已提交的新 epoch 并清空旧读票，客户端必须 abort。真实三进程 proxy 回归已证明 epoch 6→7 后仅新 STS 完成三副本 PUT/publish，commit 前 mapping 仍旧、commit 后读回新正文；本次未执行 direct 路由。该能力不能撤销已经准入并正在传输的 bearer PUT；`writeLeaf` 现对 403+`unauthenticated` 或本地完整票据过期每副本自动重试一次，三路共享一次 `direct.renew_object`，并有 direct/proxy httptest 回归，但尚未在三进程/跨 leader 注入过期，也无上传期间 heartbeat；跨 leader 物理 orphan GC 仍待完成。Lease 是 WAL-only domain；完整状态由 Authority participant snapshot 捕获，普通重启可重放保留 tail，前缀回收只走默认关闭的显式 admin 操作，没有 lease 独立的 snapshot/压缩流程。v2 revoke 事件兼容新 reader 重放 v1/v2，旧 binary 对 v2 fail closed，回滚依赖升级前 journal/备份。
2026-11-25 `cpfs server migration-rollout` 只验证参数并调用 operator coordinator；它不会替调用方 stop/fence
旧 Meta/Auth、停 native domain 或发布服务配置。TOML/CLI 的 direct argv 仍必须由部署者保证幂等、真实
fence/quiesce 和 target proof；CLI 输出的 `done`/phase 不是跨主机或掉电证明，正式切换需保存命令、proof、
状态文件并在真实三节点环境复核。
2026-11-25 weighted 写路径本步只移除一次重复 `Status`，尚无实测收益；逐操作 Authority quorum/Raft
apply/bbolt/fsync/RF3 确认仍是主热点。HashiCorp 额外 journal/hash 读取和 group commit 未改，避免把静态
优化误报为正式吞吐改善；需要 fresh disk4 A/B 且不得写 `/data1`。
2026-11-25 已修复 migration manifest 把实际 32 位 `Entry.Hash` 要求为 64 位的问题；非空 cut 现在可绑定运行时 hash，非法长度仍 fail closed。HashiCorp 迁移目标随后仍需补首次静态组 bootstrap，当前目标尚未启动验证。
2026-11-25 HashiCorp 迁移目标启动阻塞已修复：`ExecuteAuthorityMigration` 不复制目标 Raft WAL，合法 migration stamp 现在授权一次 fresh static bootstrap；半成品与无 manifest 历史保持 fail closed。未完成项仍是 durable quiesce/read-only token、目标成员 proof 和跨物理机 rollout。
2026-11-25 Auth `Server.Quiesce` 只排空当前进程 catalog mutation admission；Authority quorum/native watermark 仍是分布式 fence，其他 Auth/Meta 成员、旧 writer 外部隔离、跨物理机和掉电未闭合。clear/status 走独立 lifecycle 路径。
2026-11-25 weighted post-proposal 快路径只去掉成功后的重复 `Status()` map clone；短矩阵的主要慢点仍是逐操作 RF3/Meta mapping/Authority quorum/native Sync，10k 长跑未完成且失败报告保留，不能把本步写成吞吐 PASS。
2026-11-25 detached 5cccb9d old/current 短矩阵尝试在 10k 前中止，保留失败 report 和 SHA；current 1k c=1 约 123.6s，未形成 formal qualification。逐操作 `File.Sync(true)`、RF3 receipt、Meta mapping、Authority quorum/native confirmation 仍是慢点，不能通过删 Sync/副本伪造优化。
2026-11-25 `transactStatus` 只减少 proposal 前的本机 map clone；逐操作 RF3/Meta/Authority/native Sync 仍是主要慢点，未取得独立端到端性能收益数字。
2026-11-25 view admission 只减少 barrier 前 `DomainApplied` map clone；read barrier、回调完整状态和逐操作 RF3/Meta/Authority/native Sync 仍是主要成本，未取得端到端性能收益数字。
2026-11-25 `HashiCorpTargetManifest` 只描述目标成员身份和 TLS fingerprint；executor 仍不生成逐节点 Raft WAL/identity/bootstrap，非空多成员启动继续拒绝。真实三节点 target-before-write、跨机切换和 rollback 未闭合。
2026-11-25 target manifest 仅在 fresh-bootstrap 例外存在时参与同一 migration manifest 绑定校验；它仍不生成 WAL/identity/bootstrap，2+ 成员目标、跨机切换和 rollback 未闭合。
2026-11-25 current `7830a00` 的两套 netns gate 均 PASS（Authority 1.457s，Meta/Data 10.049s），但仍只属同机 Linux namespace；target-member durable materialization、跨物理机网络、掉电和正式生产切换没有因此闭合。
2026-11-25 HashiCorp state inventory 只核对现有目录身份/marker/store/snapshot 摘要；没有 offline WAL/snapshot import、跨成员原子 cut 或 2+ fresh bootstrap 放行，真实三节点切换/rollback 仍未闭合。
2026-11-25 已 materialized HashiCorp per-node state 现在可由 `MaterializeHashiCorpTargetState` 做离线 staging/copy，
并由 `QuarantineHashiCorpTargetState` 回滚隔离；它只复制和重校验现有文件，不产生 weighted→HashiCorp WAL/snapshot 转换，
每个目录独立 rename，部分发布和跨主机/掉电仍未闭合。2+ 成员生产切换仍要求真实目标节点状态、启动/选主和 operator fence。
2026-11-26 Stable-FD binding reduces local final-path replacement races for
HashiCorp target/inventory evidence (`O_NOFOLLOW` on Linux). It does not solve
TOCTOU in external operator semantics, non-Linux descriptor flags, cross-host
transfer, physical power loss, or production rollout qualification.
2026-11-26 HashiCorp identity marker 的 Linux stable-FD 读取已闭合 final-path replacement
窗口；非 Linux 仍是 portable `Lstat` fallback。跨主机传输、掉电、operator drain/fence 与
生产 rollout 语义仍需外部证据。
2026-11-26 Pre-transfer HashiCorp rollback now handles an entirely empty destination safely and rejects a member-without-inventory partial state. Post-start Raft election metadata can still differ from the pre-start inventory, so rollback after opening a real target needs a separate post-run inventory/proof design.
2026-11-26 MigrationRollout now handles post-start Raft metadata changes through a proof-bound separate rollback inventory; pre-start inventory remains immutable and v2 proofs reject changed member records. External service drain/fence semantics, cross-directory atomicity, cross-host networking, and power-loss evidence remain open.
2026-11-26 `8bddbdf` netns/veth 普通/race gate 只证明同宿主 Linux 多进程网络：真实跨物理机网络、整机掉电、native/WAL target-state、operator stop/fence/start/confirm/rollback 和生产默认引擎切换仍未证明。
2026-11-26 rollout evidence replay gap 已修复于当前未提交 diff：Meta/Auth 使用带 kind/phase/三类 ID/destination 的 `MigrationFenceEvidence` v1，native 使用 `MigrationDrainEvidence` v1；语义校验后才比较 SHA，任意字节、旧 migration、Meta/Auth 互换不能进入 serving/quarantine。仍未闭合：evidence source cut 对 canonical bundle 的复核、真实 native drain producer、HashiCorp paused writer/FenceAll/ESTALE、跨物理机网络、物理掉电和生产默认 HashiCorp 切换。
2026-11-27 Raft 尾项重复读已按连续 suffix 优化，hard-state/非连续尾项校验移入同一 Update 且坏数据回滚 fail-closed；当前没有端到端吞吐 A/B，正式 old/current、默认 HashiCorp production switch、native/WAL migration、跨机/掉电与在线 RAID/EC 故障写入继续 OPEN。

2026-11-27 `ca6a5ea` smoke/pprof 仅完成当前 HEAD 绑定和运行健康检查；采样扰动与 loopback 范围保留，正式性能、跨机、掉电和生产切换仍 OPEN。

2026-11-27 `1b296bf` smoke/pprof 及 HashiCorp netns normal/race 已重绑；这只关闭本次源码变更的回归范围，正式性能、跨机、掉电、native/WAL migration 和生产切换仍 OPEN。
2026-11-27 Raft append response 只在 commit 不变时复用同调用入口的 CommitTerm lookup；commit 推进和完整性边界保留。未形成正式性能 A/B，生产 HashiCorp 默认切换、native/WAL migration、跨机/掉电、在线 RAID 仍 OPEN。
2026-11-27 `PrevLogIndex == Commit` 的 previous-term lookup 复用已加 fail-closed 负控；仅减少同请求重复读，正式性能、HashiCorp 默认切换、native/WAL migration、跨机/掉电和在线 RAID 仍 OPEN。
2026-11-27 HashiCorp option validation 已关闭 malformed address/upstream timer 在 marker 前泄漏；生产默认 HashiCorp switch、native/WAL migration、operator fence、跨机/掉电与在线 RAID 仍 OPEN。
2026-11-27 leader replication durable range 的读事务合并已加回归；正式性能 A/B、HashiCorp 默认切换、native/WAL migration、operator fence、跨机/掉电和在线 RAID 仍 OPEN。
2026-11-27 weighted Meta netns 多数派/丢失/替代/追赶 gate 已加入并通过同宿主 normal；跨物理机、物理掉电、HashiCorp 默认切换、native/WAL migration、operator fence 与在线 RAID 仍 OPEN。
2026-11-27 `16ca70f` HashiCorp Meta/Auth netns normal 已绑定当前 binary；race product、跨物理机网络、掉电、默认 engine switch、native/WAL migration 和在线 RAID 仍 OPEN。
2026-11-27 weighted netns 已有 normal 与 race product（CGO=1）同宿主证据；HashiCorp race product、跨物理机/掉电、默认 engine switch/native WAL migration 仍 OPEN。
2026-11-27 当前 target rehearsal normal/race 已通过；未闭合仍是 weighted→HashiCorp WAL/native conversion、跨目录原子 cut、真实 operator drain/fence、跨物理机、掉电和默认 HashiCorp engine switch。
2026-11-27 OPEN：HashiCorp target state rehearsal 已有同宿主三成员 restart/failover/rollback；仍无 weighted→HashiCorp WAL/native 转换、跨目录原子发布、真实 operator drain/fence、跨物理机网络或物理掉电证据。startup Restore poison 只防止同一 Authority 进程重试部分恢复状态。

2026-11-27 current `e41a6bb` rehearsal normal/race 已重新绑定；上述 production rollout 缺口仍 OPEN，不能因当前 target-state 生命周期 PASS 而切换默认 engine。

2026-11-27 rollout state/evidence alias 已在配置层拒绝；跨目录原子发布、真实 operator drain/fence、weighted→HashiCorp WAL/native 转换、跨物理机网络和物理掉电仍 OPEN。

2026-11-27 inventory parent-symlink path escape 已关闭；跨目录原子发布、真实 operator drain/fence、weighted→HashiCorp WAL/native 转换、跨物理机网络和物理掉电仍 OPEN.

2026-11-27 current `9161252` rehearsal normal/race 已重新绑定；production rollout、WAL/native conversion、跨机和掉电边界仍 OPEN。
2026-11-27 create durable generation 候选已实现待验证：仅 strict replica 明确 `DurableReplicatedCommitter` 时把创建 Update 已完成的 native Sync 记为 Handle durable；unknown/eventual/local 保留 dirty，后续 mutation/失败 sync 仍失效。尚无当前 HEAD 端到端 A/B，不能宣称解决主要性能差距；真正 group commit、HashiCorp 默认切换、完整 rollout、跨机/掉电与在线 RAID/EC 继续 OPEN。
2026-11-28 weighted committed replay 现在只在一次有界 bbolt View 中复制 raw range，仍逐条 Apply；局部读事务成本下降尚未有当前 HEAD 的端到端 A/B，正式旧/新、百万级、group commit、HashiCorp 默认切换、migration/rollback、跨机/掉电和在线 RAID/EC 继续 OPEN。
2026-11-28 离线 Authority Execute 已在已存在 destination 校验前取得 destination engine flock，关闭本机 ownership-check 竞态；该锁不覆盖运行时写入，仍需外部停服/排空/fence，跨机/掉电、默认 HashiCorp 切换与在线 RAID/EC 继续 OPEN。
2026-11-28 `b9e5a74` weighted/HashiCorp 四次真实 netns/veth 门禁通过并清理，但只关闭当前 HEAD 的同宿主多数派/追赶证据；跨物理机网络、物理掉电、shared-block fencing、默认 HashiCorp engine、native/WAL migration、operator rollback 和在线 RAID/EC 仍 OPEN。
2026-11-28 `b9e5a74` target-state rehearsal normal/race 通过，但只证明同宿主 materialize/restart/failover/quarantine lifecycle；weighted→HashiCorp WAL/native conversion、跨目录原子切换、operator drain/fence、跨机、掉电、默认 engine 与在线 RAID/EC 仍 OPEN。
2026-11-28 HashiCorp inventory final/ancestor symlink risk is closed for local read/publish/transfer inputs; member state dirs still require external stop/fence, and WAL/native conversion, cross-host, power-loss, default engine and online RAID/EC remain OPEN.
2026-11-28 rollout state/evidence parent symlink gap 已修复并待本步门禁：构造和每次 coordinator/state/evidence 访问逐级检查，仍有 parent replacement 的稳定 openat/跨目录原子性限制；operator drain/fence、native/WAL conversion、跨机/掉电和默认 HashiCorp rollout 继续 OPEN。
2026-11-28 entry-hash 64 MiB benchmark 之前因 fixture 使用默认 8 MiB 限制而错误失败，已修复并保留失败原因；当前仍无正式 Authority 多节点吞吐资格，bbolt/fsync、RPC JSON 和串行 durable command 是主要成本。
2026-11-28 server `loadHashiCorpTargetStateDirectories` 的 parent symlink redirect 已修复并待本步提交；仍有 parent replacement 的稳定 openat 限制，以及 operator drain/fence、WAL/native conversion、跨机/掉电和默认 HashiCorp rollout OPEN。
2026-11-28 当前 HEAD `b461404` 的真实 netns 多数派证据已补齐，但跨物理机网络、掉电、shared-block fencing、默认 HashiCorp switch、native/WAL migration 与在线 RAID/EC 仍 OPEN。
2026-11-28 external fence/provision command 的 symlink shell alias 已修复；执行时 path replacement/exec-FD pin、真实 service drain/fence、跨机/掉电和默认 HashiCorp rollout 仍 OPEN。
2026-11-28 rollout 恢复时省略 source transfer 配置会静默跳过 target materialization 的缺口已修复；operator drain/fence、native/WAL conversion、跨机/掉电和默认 HashiCorp switch 仍 OPEN。
2026-11-28 `48a04af` target-state lifecycle normal/race 通过但未关闭 operator drain/fence、native/WAL conversion、跨物理机、掉电、默认 HashiCorp switch 或在线 RAID/EC。
2026-11-28 HashiCorp target manifest 现在会在 runtime 启动前校验当前 cluster/group/generation/epoch、静态成员地址和本地身份，shared `PeerNodeID=raft:<GroupID>` 与 unique target PeerNodeID 的冲突会更早失败。该步未解决版本化身份契约、WAL/native conversion、默认 engine、跨物理机或掉电资格。
2026-11-28 HashiCorp ViewBarrier 局部状态读重复已移除并通过 authority 普通/race；该步只降低本机状态锁/快照开销，Authority 串行 durable command、group commit、跨机/掉电和正式 old/current 性能差距仍 OPEN。
2026-11-28 HashiCorp Authority netns 现在明确验证隔离旧 leader 的 Active=false 与写拒绝；这只补同宿主证据，跨物理机网络、掉电、shared-block fencing 和默认 engine 切换仍 OPEN。
2026-11-28 Authority-only netns gate 已在 `c7abb36` normal/race 重跑并清理；证据范围仍同宿主 veth/namespace，跨物理机、掉电、shared-block fencing、默认 HashiCorp 与 WAL/native migration 继续 OPEN。
2026-11-28 Authority netns no-majority gate 现在有明确 Active loss 后拒写断言；这只是测试证据增强，跨物理机网络、掉电、shared-block fencing 和默认 engine 仍 OPEN。
2026-11-28 `5552c18` netns 证据确认 no-majority/old-leader 拒写门禁；跨物理机、掉电、shared-block fencing、默认 HashiCorp 与 WAL/native migration 仍 OPEN。
2026-11-28 RaftStatus 诊断重复 poison 锁读已改为一次快照，待门禁提交；正式 Authority/Raft durable 串行、group commit、跨机/掉电和 old/current 性能差距仍 OPEN。
2026-11-28 `05914a4` HashiCorp Meta product netns normal/race 真实多进程门禁通过并清理；仍不覆盖跨物理机、掉电、shared-block fencing、默认切换、WAL/native migration 或正式吞吐。
2026-11-28 `43d8d3b` weighted Meta product netns normal/race 真实多进程门禁通过并清理；同宿主范围不覆盖跨物理机、掉电、shared-block fencing、正式吞吐或生产 engine 切换。
2026-11-28 Full-suite scheduling could make the eventual snapshot ACK-loss regression time out before durable install (`commit=0`); the test now observes install completion and joins the bounded sender call before asserting lost-ACK reconciliation. This does not add cross-host, power-loss, or performance qualification.
2026-11-28 PostCommit proof mint/consume previously read weighted Raft status twice; the local duplicate is removed without weakening cut/term/fallback checks. The durable Authority command/group-commit hotspot, formal old/current performance, HashiCorp default switch, cross-host/power and online RAID/EC remain OPEN.
2026-11-28 Version-1 target manifest NodeID→PeerNodeID is now consumed by explicit HashiCorp command assembly, while no-manifest legacy shared identity remains compatible. Production migration is still blocked by missing multi-member WAL/native conversion, operator drain/fence, cross-host networking and power-loss evidence.
2026-11-28 `journalStatusApply` removes one redundant `DomainApplied` map copy in serialized weighted/HashiCorp apply; affected normal/race tests pass and the multi-domain benchmark is diagnostic only. Durable bbolt/fsync, RPC/JSON, quorum, native Apply, HashiCorp multi-member WAL/native conversion, operator fence, cross-host and power-loss remain OPEN.
2026-11-28 `PrepareFreshStaticSnapshot` now has one- and three-member same-host restore/election/propose regressions, but remains an adapter primitive. The actual production blocker remains Authority-bound image SHA, weighted→target quorum semantics, multi-member durable publish/rollback, operator drain/fence, cross-host networking and power-loss evidence.
2026-11-28 Current HEAD `800a2e1` Auth weighted/HashiCorp normal/race netns gates pass and clean up; remaining blockers are cross-host networking, power loss, operator drain/fence, source image/quorum binding, and weighted→HashiCorp WAL/native conversion.

2026-11-28 OPEN: neutral image cut validation now exists, but v1 manifests do
not persist a neutral image SHA or weighted source membership/weights. The
executor therefore cannot safely materialize a non-empty multi-member
weighted-to-HashiCorp group; conversion, operator fencing, cross-host transfer
and power-loss evidence remain incomplete.

2026-11-28 old/current comparison remains OPEN for later HEADs and scales beyond the declared 3×(1k/10k) run. The detached `6a04b6c` report/verifier PASS is retained as exact same-host c=1 evidence only.

2026-11-28 direct append duplicate pre-drain optimization is locally tested but E2E impact is OPEN pending fresh A/B. Immutable tail read-modify-write, RF3 upload and Meta durable Raft/bbolt remain real costs and must not be removed for speed.

2026-11-28 OPEN: direct snapshot proof E2E improvement is unqualified; only one pure-Go 1k pair exists. Meta durable Raft/bbolt and immutable RF3 tail read-modify-write remain the dominant observed costs.
2026-11-29 OPEN：独立 `WeightedSourceMembershipEvidence` 只绑定 source fence/manifest 与 weighted durable ConfigHash，解决配置集合离线校验缺口；尚未由真实运行时原子采集成员证据，也未闭合逐成员 native/Authority 切换、operator drain/fence、跨机或掉电。
2026-11-29 OPEN：fresh HashiCorp seed 的三成员真实启动/选主/读回与 leader SIGKILL failover 仅证明同宿主 loopback；source membership 原子采集、operator drain/fence、WAL/native conversion、跨机与物理掉电仍未闭合。
2026-11-29 OPEN：membership capture 已有 fresh barrier API，但 capture 与 durable InstallMigrationFence 之间仍无单事务原子性；完整 rollout/quiesce 编排、逐成员 native/Authority bundle、跨机与物理掉电继续未闭合。
2026-11-29 OPEN：`0bc996bf` 的 netns/veth 只证明同宿主多数派/旧 leader/fresh barrier 行为；跨物理机、交换机/整机故障、operator drain/fence、WAL/native rollout 与物理掉电仍无证据。
2026-11-29 OPEN：seed 已 fail-closed 消费 weighted membership sidecar，但 CLI/MigrationRollout 尚未自动生成/传递该路径；operator drain/fence、逐成员 native bundle、跨机与掉电仍未闭合。
2026-11-29 OPEN：MigrationRollout source membership gate 已 fail closed，但尚未做真实 weighted CLI rollout（含 external Stop/Fence 负控）和完整三成员 seed→Node.Start readback；WAL/native conversion、operator drain/fence、跨物理机/掉电及 20.5397× 写差距仍未闭合。

2026-11-29 OPEN：`migration-authority-seed prepare` 已能调用离线 fresh-seed executor，但仍需真实 operator CLI 执行回归、启动后多成员 readback，以及 MigrationRollout source membership gate；weighted WAL/native conversion、operator drain/fence、跨物理机和掉电仍未闭合。性能 20.5397× 写差距也未因本步改变。
2026-11-29 OPEN：MigrationRollout weighted source 首次 Step 的真实正负回归已通过（normal/race）；仍未闭合 source fence 后逐成员 bundle/Node.Start readback、weighted WAL/native conversion、operator drain/fence、跨物理机与掉电。性能 20.5397× 写差距继续 OPEN。
2026-11-30 OPEN first-start conversion restore: fresh seed now verifies receipt before writing, but its initializing marker/inventory is intentionally not accepted by the completed startup gate. Node.Start restore, native participant transaction, operator drain/fence and rollback rehearsal remain open.
2026-11-30 OPEN rollout evidence wiring: helper now promotes bound receipt/target/completed inventory, but MigrationRollout has not yet exposed or invoked it. First-start restore, native transaction, cross-host and power-loss remain open.
2026-11-30 OPEN first-start receipt rollout qualification: MigrationRollout now exposes receipt and durable digest binding, but no real weighted receipt has been driven through the controller and Node.Start still requires completed inventory. WAL/native conversion, operator drain/fence, cross-host and power-loss remain open.
2026-11-30 OPEN multi-runtime promotion qualification: the new offline command validates and promotes one Authority destination at a time; a real three-member weighted receipt run and per-runtime publication/readback are still required.
2026-11-30 OPEN multi-runtime promotion qualification remains; single-runtime promote retry now preserves the existing canonical inventory instead of regenerating a timestamp.
2026-11-30 OPEN operator qualification: the three-member receipt process regression is test-only; production MigrationRollout still needs a real weighted receipt/native manifest/rollback rehearsal and explicit operator drain/fence evidence.
2026-11-30 OPEN per-runtime rollback qualification: receipt promotion now publishes to every explicitly mapped Authority runtime, but rollback/quarantine still owns the legacy single Authority destination. Add explicit multi-runtime rollback/drain/fence evidence before production qualification; cross-host and power-loss remain OPEN.
2026-11-30 OPEN: runtime map now fails before Stop/Fence on manifest drift, but multi-runtime rollback/quarantine and operator drain/fence are still not implemented; cross-host/power remain OPEN.
2026-11-30 OPEN production rollback qualification: per-member receipt destination/quarantine maps now retry safely, but no real operator drain/fence/native manifest rehearsal or cross-host/power evidence exists; cross-directory operation is intentionally non-atomic.
2026-11-30 OPEN native production qualification: receipt now binds the configured native manifest and domains, but no real participant transaction, operator drain/fence, cross-host or power-loss rehearsal has been completed.
2026-11-30 OPEN despite target rehearsal: no weighted WAL/native conversion, native participant transaction, operator drain/fence, cross-host network or physical power-loss evidence.
2026-11-30 OPEN performance qualification: TransactBatch lock scope only removes per-entry registry RLock pairs; no end-to-end gain was measured, and the historical durable write gap/formal qualification remains OPEN.
2026-11-30 OPEN performance qualification: FastCDC page marshal work is reduced locally, but no new throughput workload was run and the historical durable write gap/formal current-head qualification remain OPEN.
2026-11-30 OPEN performance qualification: the FastCDC residual O(n²) candidate scan is fixed locally, but no new end-to-end throughput workload or formal current-head qualification exists.
2026-11-30 OPEN network/rollout qualification: current-head netns/veth majority and read gates pass, but cross-host networking, physical power-loss, operator drain/fence and weighted WAL/native conversion remain unverified.
2026-11-30 OPEN first-start qualification: seed quarantine is implemented, but no sidecar-bound restore/finalize executor holds serving activation across all members; receipt/WAL/native/operator fence/cross-host/power remain open.
2026-11-30 OPEN production first-start flow: seed prepare/rollback and completed evidence promotion are separate CLI steps; no single durable executor yet binds initializing seed, Node.Start completion, all-member finalize and activation.
2026-11-30 OPEN first-start production restore: canonical per-member sidecar evidence is present, but no executor opens/restores target state, no all-member finalize/activation hold, operator drain/fence, rollback rehearsal, weighted WAL/native conversion, cross-host network, or power-loss qualification exists.
The sidecar CLI can leave a partial set after interruption; no code treats that set as serving authorization, and no all-member coordinator exists yet.
The bundle does not close the missing coordinator: Node.Start completion, completed inventory promotion, activation hold, operator drain/fence, rollback rehearsal, weighted WAL/native conversion, cross-host and power-loss evidence remain OPEN.
The disk-bound loader is not yet called by MigrationRollout; adding it requires a versioned durable phase and post-Start all-member completion protocol.
2026-12-01 OPEN performance boundary: frame-MAC handshake allocation is already reduced by the assembled path and steady-state per-connection scratch. No safe new global pool/cache candidate was adopted; durable bbolt/Raft, JSON/syscalls and formal old/current qualification remain unresolved. See docs/rpc-frame-mac-screen-20261201.md.
2026-12-01 CLOSED local stale-proof window: first-start completion now triggers a full target inventory/static-field recheck before `serving`; a changed `raft.db`/snapshot or malformed member fails closed. Operator drain/fence/rollback, weighted WAL/native conversion, cross-host and power-loss remain OPEN. See docs/migration-rollout-first-start-readback-recheck-20261201.md.
2026-12-01 CLOSED local first-start rollback dispatch gap: pre-completion fresh seed rollback now consumes the canonical initializing seed inventory and quarantines all member directories with exact retry/tamper checks. OPEN operator drain/fence/rollback qualification, receipt-aware native restore, weighted WAL conversion, cross-host and power loss. See docs/migration-rollout-first-start-seed-rollback-20261201.md.
2026-12-01 CLOSED local first-start state-readback gap: initializing sidecar startup now rejects local member digest drift before Node.Start, while completed members keep static receipt/inventory validation and allow legal post-cut advancement. OPEN receipt-aware native restore, operator drain/fence/rollback qualification, weighted WAL conversion, cross-host and power loss. See docs/hashicorp-first-start-seed-state-readback-20261201.md.
2026-12-01 CLOSED current-HEAD first-start live regression: `849b8c44` real three-process seed/readback normal 0.690s and CGO1 race 1.914s pass after the initializing state recheck and seed rollback routing fixes. OPEN operator drain/fence/rollback qualification, receipt-aware native restore, weighted WAL conversion, cross-host and power loss. See docs/hashicorp-first-start-seed-readback-e2e-20261201.md.
2026-12-01 CLOSED local identity ambiguity: non-nil HashiCorp snapshot producer maps now reject duplicate PeerNodeID values before marker publication. OPEN: external operator drain/fence, weighted WAL/native conversion, cross-host networking, power-loss and default engine switch.
2026-12-01 CLOSED early evidence publication gap: complete rollout fencing now refuses incomplete authenticated quiesce responses before replacing evidence. OPEN: real external operator drain/fence lifecycle, weighted WAL/native conversion, cross-host networking, power-loss and default engine switch.
2026-12-01 CLOSED evidence rebinding: current HEAD `fa8f3065` real same-host Authority netns/veth majority-loss and read-admission normal/race gates pass. OPEN: product-binary operator drain/fence lifecycle, weighted WAL/native conversion, cross-host networking, physical power loss and formal 20× write gap.
2026-12-01 RESOLVED for current weighted/HashiCorp runtimes: migration fence is now a replicated control command and same-fence retries no longer append duplicate control records. OPEN: old voters have no automatic capability negotiation, current snapshot formats cannot carry active fence state (capture is blocked while fenced), product-binary leader-kill rehearsal is pending, and cross-host/power-loss qualification remains external.
2026-12-01 The dedicated three-process fence→leader SIGKILL→replacement reject→quorum clear test is implemented but its evidence is not yet rebound to a committed HEAD. Snapshot-v2 fence state, mixed-version capability gating, cross-host and power-loss qualification remain OPEN.
2026-12-01 CLOSED HashiCorp capability-negotiation gap: the authenticated transport now supports bounded canonical `CPFS-CAP1` probes without changing the existing hello or ordinary Raft bytes; Authority checks every static voter before a migration fence and fails closed on old/missing/partitioned responses. OPEN: product ELF rollout and offline migration executor/rollback, weighted WAL/native conversion, operator drain/fence, cross-host networking and physical power-loss qualification. See `docs/hashicorp-capability-barrier-20261201.md`.
2026-12-01 CLOSED local rollout target-identity gap: durable HashiCorp state now must match the configured target manifest's migration ID and canonical digest before status, rollback or quarantine inspection. Replacement/missing/drifted manifests fail closed before filesystem movement. OPEN: receipt-aware production restore/executor and rollback, operator drain/fence, weighted WAL/native conversion, cross-host networking and physical power-loss qualification. See `docs/migration-rollout-target-identity-state-20261201.md`.
2026-12-02 OPEN: K=16 whole-file batches now pass focused normal/race tests and a same-host dirty diagnostic, but no clean multi-round qualification exists. The batch proof lane only removes duplicate metadata Sync and cannot close the old/current gap. Preparation remains dominated by 48 independent RF3 PUTs per K=16 batch; a data-plane batch PUT needs versioned capability, individual receipts and fail-closed partial-error handling.
2026-12-02 SCOPE LIMIT: the adopted migration-authority CLI only exposes
`ExecuteAuthorityMigration`/`RollbackAuthorityMigration` directory semantics.
It cannot produce a serving multi-member HashiCorp state from weighted WAL;
target-state transfer or CPFSAIM1 seed plus first-start rollout remains
required. No cross-host, power-loss, operator-fence or production cutover
qualification is claimed.
2026-12-04 OPEN：HashiCorp mTLS `verifyPeer` 尚未比较 hello.Incarnation 与本地 generation；同 CA/cluster/group/epoch 的错误 Authority generation 可能先连通再由 FSM ErrDiverged。下一步补 transport 负控与真实多进程异构 incarnation，保持跨机/掉电边界未验。

2026-12-04 CLOSED local hint identity gap: initialization transition leader status now requires `Consensus=hashicorp-raft` before proof capture. OPEN: product-binary executor/rollback, operator fencing, cross-host networking, power loss and default engine switch.

2026-12-04 CLOSED local transfer path mixing: both inventory paths are checked against source and destination member trees before materialization. OPEN: product-binary executor/rollback, cross-directory atomicity, operator fencing, WAL/native conversion, cross-host networking, power loss and default engine switch.

2026-12-04 CLOSED local state8 partial-activation rollback gap: per-member release/Complete artifacts in destination or quarantine now block legacy rollback before any side effect. OPEN: started fenced rollback, operator drain/fence, product-binary executor, cross-host networking, power loss and default engine switch.

2026-12-04 CLOSED scoped evidence rebinding: HEAD `1b728f7a` real Authority netns/veth majority/fence/read-admission normal/race passed. OPEN: product-binary operator drain/fence, started rollback, cross-host networking, power loss, formal performance and default engine switch.

2026-12-04 CLOSED scoped product evidence rebinding: HEAD `1b728f7a` Meta HashiCorp product netns/veth gate passed with real ELF and three Meta/three Data. OPEN: source operator drain/fence, state8 started rollback, cross-host networking, power loss, formal performance and default engine switch.
2026-12-04 CLOSED state8 rollback orphan activation-attempt gap: destination/quarantine per-member attempt markers are now fail-closed before rollback effects. Started fenced rollback, operator drain/fence, cross-host and power-loss remain OPEN.
2026-12-04 CLOSED rollout stale durable-fence gap: weighted/HashiCorp PhaseFence/PhaseStart now reread exact source fence before target side effects; cleared source fence fails closed. Operator drain/fence, cross-host and physical qualifications remain OPEN.
2026-12-04 CLOSED legacy weighted→HashiCorp no-receipt fence-ID integration gap: initial rollout state now reuses membership SourceFenceID, so durable fence reread can reach valid Start. Operator drain/fence and physical qualifications remain OPEN.
2026-12-04 CLOSED same-leader whole-transition window drift: initial/final captures now require equal SeedHistory and SeedTree; follower-local retained-log digests remain intentionally independent. Serving, operator drain, cross-host and power-loss remain OPEN.

2026-12-04 OPEN：v10 receipt 交叉绑定仍是 coordinator 输入校验，不是 WAL/native conversion 或 operator drain；receipt/capture 组合不覆盖 first-start/state8/scoped lane。

2026-12-04 CLOSED scoped：Authority HashiCorp 三 namespace/veth 多数派、fence leader-kill 与 read-admission-before-lease-expiry normal/race 已绑定 HEAD `5788e80a`。OPEN：这是同宿主 kernel 网络证据，仍不覆盖跨物理机、掉电、完整 operator rollout、WAL/native conversion 或正式性能。
2026-12-04 OPEN：source capture 单调用重复读取已修复，但 `validateCurrentSourceFence` 到 transfer/materialize/Start 之间仍无共识持有的原子 fenced operation；started fenced rollback 不能用本地 mutex、TTL 或再次读取冒充闭合。离线 executor 仍不执行 WAL/native 转换、Node.Start 或跨目录事务。见[记录](../../docs/migration-rollout-source-capture-reuse-20261204.md)。
2026-12-04 CLOSED scoped：离线 seed 可选 source-capture 与 exact fence/native/image 绑定，漂移在目标写入前拒绝；OPEN：capture 仍非 operator drain/WAL/native conversion，seed 未启动 Node，source fence→target start 仍需 Authority 原子 fenced operation，跨机/掉电/正式性能未闭合。见[记录](../../docs/hashicorp-seed-source-capture-20261204.md)。
2026-12-04 CLOSED scoped：真实 `migration-authority-seed prepare` CLI 已覆盖 source-capture 正例、image 漂移和缺失 membership 负例 normal/race；OPEN：它仍只生成离线 initializing seed，不执行 Node.Start 或完整 operator/target/state8/started rollback。
2026-12-04 CLOSED scoped：离线 executor source/destination reverse-call ABBA 已用确定性路径锁序和双向并发回归修复；OPEN：跨目录事务、WAL/native conversion、Node.Start、source fence→target start TOCTOU、operator drain、跨机与掉电仍未闭合。见[记录](../../docs/migration-executor-lock-order-20261204.md)。
2026-12-05 CLOSED scoped：sidecar CLI 已在任何发布前预检所有 member 目录、已有 sidecar 和 bundle，已知 malformed/drifted 输入不再产生前半套文件；OPEN：发布中途崩溃仍可能留下逐文件 partial set，且 production switch、WAL/native、operator drain/fence、Authority 原子 fence→start、跨机/掉电和正式性能未闭合。见[记录](../../docs/migration-authority-seed-sidecar-preflight-20261205.md)。
2026-12-05 CLOSED scoped：seed CLI 对 prepare/rollback/sidecar 的无关非空参数 fail closed，避免未消费证据路径造成误判；OPEN：完整 production engine switch、source drain/fence、WAL/native、started rollback、跨机、掉电和正式性能。见[记录](../../docs/migration-authority-seed-action-flags-20261205.md)。
2026-12-05 CLOSED scoped：HEAD `3f94c946` 的真实 Meta HashiCorp iptables/netns 多数派丢失/恢复门禁 normal/race 重跑通过并保留 disk4 工件；OPEN：这是同宿主网络证据，完整 migration executor、operator drain、WAL/native、started rollback、跨机、掉电和正式性能未闭合。见[记录](../../docs/meta-iptables-network-isolation-3f94c946-20261205.md)。
2026-12-05 RPC 大帧认证分配优化仅减少 metadata 临时分配；256KiB micro benchmark 仍由 payload HMAC 主导，不能解释端到端写路径慢或关闭现有性能差距。远端 Auth FSM 忙窗口没有不改变生产语义的确定性暂停接口，当前 singleton/native lock-order 测试不能外推远端 FSM/跨机证据。
2026-12-05 CLOSED regression：`9cee1dd1` RPC 大帧认证变更后的 Auth HashiCorp 三进程 netns normal/race 均通过；OPEN 仍为同宿主边界之外的跨机、掉电、WAL/native executor、operator drain/fence、started rollback 和正式性能。
2026-12-05 大帧认证 follow-up 只消除普通小帧的额外 metadata 扫描；大帧墙时仍由 HMAC payload、Raft/RPC/JSON 和 durable I/O 主导，正式性能差距保持 OPEN。
2026-12-05 CLOSED regression：`28d3016e` 后 Auth HashiCorp netns normal/race 通过；OPEN 仍为跨机、掉电、WAL/native executor、operator drain/fence、started rollback 与正式性能。
2026-12-05 CLOSED scoped partial offline quarantine move：HashiCorp target rollback 现在在首个 rename 前预检完整 member set；OPEN 仍为跨目录原子事务、WAL/native executor、operator drain/fence、started rollback、跨机、掉电与正式性能。
2026-12-05 CLOSED regression：`c1047598` Meta HashiCorp iptables/netns normal/race 通过；OPEN 仍为同宿主之外的跨机、掉电、完整 WAL/native executor/operator rollout、started rollback 和正式性能。
2026-12-05 RPC 超大 metadata 优化只消除认证临时复制，HMAC payload、Raft/RPC/JSON 和 durable I/O 主导的正式性能差距未关闭；远端 FSM busy 与完整 production rollout 仍 OPEN。

2026-12-05 大帧 metadata chunking 只消除超限字符串的临时副本；HMAC payload、Raft/RPC/JSON 与 durable I/O 仍是产品写路径主成本，正式性能差距保持 OPEN。
2026-12-05 CLOSED scoped: MigrationRollout explicit HashiCorp destination/quarantine maps now reject parent/child and destination↔quarantine overlaps before external lifecycle or per-member publication. OPEN: WAL/native materialization, operator drain/fence, started rollback atomicity, cross-host, power-loss and formal performance. See `docs/migration-rollout-runtime-map-overlap-20261205.md`.
2026-12-05 Closed local HashiCorp seed idempotent image drift: all-present retries now revalidate the exact fresh snapshot payload SHA before returning the existing inventory. The unresolved production boundary remains weighted WAL/native conversion and cross-directory fence→start atomicity; this fix does not claim either.
2026-12-05 CLOSED scoped RPC duplicate size-admission work: queued frame proofs use conservative max sequence/signature bounds and preserve writer-side safety. OPEN: end-to-end write gap, WAL/native executor, operator drain/fence, started rollback, cross-host, power-loss and formal performance.
2026-12-05 CLOSED scoped RPC regression: `aadd0e6f` size-admission reuse passes real Auth/Meta same-host product veth/netns normal/race. OPEN end-to-end confirmation-chain performance, WAL/native executor, operator drain/fence, started rollback, cross-host and power-loss.
2026-12-05 CLOSED scoped Authority RPC regression: `aadd0e6f` passes MajorityIsolation, MigrationFenceLeaderKill and ReadAdmissionBeforeLeaseExpiry normal/race. OPEN cross-host, power-loss and formal performance.
2026-12-05 CLOSED scoped Auth netns evidence gap: rejected minority mutation now has exact unchanged cut proof in HashiCorp and weighted product tests. OPEN operator fencing, WAL/native conversion, started rollback, cross-host, power-loss and formal performance.
2026-12-05 CLOSED scoped pre-start TOCTOU: state8 now persists exact plan/checkpoint paths and plan SHA and re-inspects the immutable package after stop/fence before external start. This does not claim that members opened, that Raft/WAL/native conversion occurred, or that serving was authorized. The next production gap is authenticated three-member open/status/readback and its resume/kill boundaries; cross-directory atomicity, operator drain/fence, started rollback, cross-host and power-loss remain OPEN. See `docs/migration-rollout-prestart-plan-gate-20261205.md`.
2026-12-05 OPEN: target-status runner and validator are read-only same-host evidence. Missing are real process start/open/restart orchestration, WAL/native conversion, operator fence and serving authorization, cross-host network and power-loss tests.
2026-12-05 OPEN: target status readback now rejects split leader term/ID or multiple leaders, but the runner remains observation-only. Real process start/open/restart, WAL/native conversion, owner fence/serving, cross-host and power-loss evidence remain unqualified.
2026-12-05 CLOSED scoped: target-status output now checks short writes and fails with `io.ErrShortWrite`; truncated canonical evidence cannot be mistaken for a complete readback. OPEN: real Start/open/restart orchestration, WAL/native conversion, operator fence/serving, cross-host and power-loss remain.
2026-12-05 CLOSED scoped：MigrationRollout state8 在 whole collector 前补齐了固定 target 全成员认证状态读回，split term/leader、身份错配、未稳定 frontier 和缺成员会 fail closed；明确 CodeUnavailable 才做有界重连。OPEN：这不是 WAL/native 转换、owner drain/fence、started rollback 或 serving 许可；同宿主真实多进程、跨机、掉电与正式性能仍未闭合。见[记录](../../docs/migration-rollout-status-readback-20261205.md)。
2026-12-05 CLOSED scoped：state8 coordinator 配置现在允许 serving release plan 与固定 `.complete` sibling artifact 的合法父子关系；其他输出别名/父子 overlap 仍在外部命令前拒绝。OPEN：WAL/native、owner drain/fence、started rollback、跨目录事务、跨机、掉电和正式性能。见[记录](../../docs/migration-rollout-transition-path-preflight-20261205.md)。
2026-12-05 CLOSED scoped：state8 transition 未选 v11 时允许空 source-capture path，v11 显式 capture 仍受完整路径/digest gate；真实 coordinator 已实际到 release_pending，现有 recovery/activation 失败仍 OPEN。WAL/native、owner drain/fence、started rollback、跨机、掉电和正式性能未闭合。见[记录](../../docs/migration-rollout-transition-optional-capture-20261205.md)。
2026-12-05 CLOSED scoped: Authority operation hold/token now has a durable consensus boundary. The token is persisted with the fence, all voters must advertise `migration-operation-hold/v1`, Clear is blocked at API and FSM order, and real HashiCorp restart/snapshot coverage passes. OPEN: coordinator started/admitted rollback, external owner drain/fence, cross-directory atomicity, cross-host, physical power-loss and formal performance.
2026-12-05 OPEN: `MigrationStartedRollbackProof` is only a canonical, source-fence-bound input validator. It has no producer for durable owner drain or authenticated target stop/readback, does not recompute inventory/maps, and does not persist executor checkpoints or final closure. Existing callback-scoped quiesce and status readers cannot satisfy this contract; cross-directory atomicity, cross-host and power-loss remain unqualified. See [record](../../docs/migration-rollout-started-rollback-proof-20261205.md).
2026-12-05 OPEN detail: the local proof validator reads the source fence offline and therefore cannot run while the Authority bbolt writer is live. A future executor must use an authenticated operation/status response or an explicit source close boundary; local read failure is never End proof.
2026-12-05 OPEN detail: the new checkpoint sidecar records monotonic coordinator stages only. It does not produce owner drain/target stop evidence, recompute inventories/maps, quarantine directories, or make final closure atomic; cross-directory, cross-host and power-loss qualification remain absent.
2026-12-05 OPEN detail: member-set SHA is now internally recomputed, but there is still no authenticated target-manifest/member identity or on-disk inventory/map recomputation in the started executor.
2026-12-05 CLOSED scoped: Authority Begin/End RPC responses now have live-safe exact token/base-fence validators. OPEN: no product executor consumes them yet; owner drain, target stop/readback, quarantine, finalizer, cross-directory/cross-host/power-loss remain absent. See [record](../../docs/authority-operation-response-validation-20261205.md).
2026-12-05 CLOSED scoped: started rollback can consume authenticated live Begin/End response objects without reopening a live source writer. OPEN: no owner drain/target stop-readback/quarantine executor, and no live End-to-closed production path; cross-directory, cross-host and power-loss qualification remain absent. See [record](../../docs/migration-rollout-live-operation-response-20261205.md).
2026-12-05 CLOSED scoped: owner/target proof validation can consume a live authenticated Begin response without reopening source bbolt. OPEN: no authenticated owner drain/target stop/readback producer or started rollback executor; no End-to-closed production path, cross-directory, cross-host or power-loss qualification. See [record](../../docs/migration-rollout-live-proof-response-20261205.md).
2026-12-06 CLOSED scoped: active started-rollback checkpoint stages can consume authenticated live Begin results without offline fence reads. OPEN: no owner/target lifecycle executor, real End-to-closed production path, cross-directory atomicity, cross-host or power-loss qualification. See [record](../../docs/migration-rollout-live-checkpoint-response-20261206.md).
2026-12-06 CLOSED scoped: hold_ended/closed checkpoint stages can consume authenticated live End responses without offline fence reads. OPEN: no owner drain/target stop/readback/quarantine executor or production End-to-closed lifecycle; cross-directory, cross-host and power-loss qualification remain absent. See [record](../../docs/migration-rollout-live-end-checkpoint-20261206.md).
2026-12-06 CLOSED scoped: checkpoint active stages can no longer be advanced from an unbound intent; HoldStarted is required after prepared. OPEN lifecycle executor, cross-directory, cross-host and power-loss qualification remain absent.
2026-12-06 CLOSED scoped：e0bd6eff 当前源码的 Authority HashiCorp owned netns/veth normal/race 多数派回归通过。OPEN：跨物理机、掉电、operator drain/fence、完整 production rollout 和正式性能资格。见[记录](../../docs/authority-hashicorp-netns-e0bd6eff-20261206.md)。
2026-12-06 CLOSED scoped：55be213f 的 Meta/Auth HashiCorp product netns/veth normal/race 在 disk4 通过。OPEN：跨物理机、掉电、operator drain/fence、完整 production rollout 和正式性能资格。见[记录](../../docs/meta-auth-hashicorp-netns-55be213f-20261206.md)。

2026-12-06 CLOSED scoped: `StartedRollbackExecutor` now requires a caller-owned authenticated `OwnerDrain` scope and provides retryable orchestration/fsynced partial-member recovery around Authority responses. OPEN: Meta/Auth still must supply that durable scope plus target Stop/readback and quarantine producers; the coordinator does not add cross-directory atomicity, cross-host or power-loss qualification. See [record](../../docs/migration-rollout-started-rollback-executor-20261206.md).
2026-12-06 CLOSED scoped: first-start CLI prepare/inspect can bind and revalidate the versioned materialization marker; rollback rejects the marker option. OPEN: real Node.Start/readback consumer, weighted WAL/native conversion, owner drain/fence, serving promotion, cross-directory, cross-host, power-loss and formal performance.
2026-12-06 CLOSED scoped: MigrationRollout now path/digest-binds the offline HashiCorp materialization checkpoint with transition digest v5 and fail-closed initial/Start inspection; legacy v2-v4 remain compatible. OPEN: real target open/readback and owner fence lifecycle, weighted WAL/native conversion, Node.Start, serving, cross-directory atomicity, cross-host, power-loss and formal performance. See [record](../../docs/migration-rollout-materialization-binding-20261206.md).
2026-12-06 CLOSED scoped: the materialization marker is rechecked after StartCommand before target proof/transition readback, closing its coordinator TOCTOU window. OPEN: real target lifecycle/owner fence, WAL/native conversion, Node.Start/serving, cross-directory atomicity, cross-host, power-loss and formal performance. See [record](../../docs/migration-rollout-materialization-readback-20261206.md).
2026-12-06 CLOSED scoped: authenticated Authority operation RPC Begin/Status/End now has a reusable client adapter with exact token/fence binding and per-call connection ownership. OPEN: production assembly, persistent owner drain barrier, target stop/readback, quarantine, cross-directory atomicity, cross-host, power-loss and formal performance. See [record](../../docs/migration-authority-operation-rpc-adapter-20261206.md).
2026-12-06 CLOSED scoped: `MigrationOwnerDrainAdapter` binds exact operation identity before entering a caller-owned local barrier and encloses the full executor callback. OPEN: no production Meta/Auth coordinator wiring, target Stop/readback, quarantine, distributed lease, cross-directory, cross-host or power-loss qualification. See [record](../../docs/migration-owner-drain-adapter-20261206.md).
2026-12-06 CLOSED scoped: create-with-lease batch reply expiry checks use one response-time clock observation, reducing local parser overhead without changing semantics. OPEN: no end-to-end throughput qualification; Lease/Fencing, Sync, formats and distributed boundaries remain unchanged. See [record](../../docs/files-create-batch-expiry-clock-20261206.md).
2026-12-06 CLOSED scoped: current HEAD netns/veth and namespace-local iptables Authority/Meta/Auth majority-loss, replacement, stale-writer and fence gates pass normal/race on disk4. OPEN: cross-physical-host, power-loss, weighted WAL/native conversion, production owner drain and target lifecycle qualification.
2026-12-06 CLOSED scoped: current HEAD weighted Meta/Auth netns/veth comparison gates pass normal/race on disk4. OPEN: same as HashiCorp gate—cross-host, power-loss, weighted WAL/native conversion, production owner drain and target lifecycle qualification.
2026-12-06 OPEN: `HashiCorpTargetStopIntent` persists the exact rollout/fence/target/member binding, but no runtime consumes it to drain Meta/Auth, stop a target, wait for `Run`, or produce a post-stop inventory. Cross-directory atomicity, cross-host and power-loss qualification remain open. See [record](../../../docs/hashicorp-target-stop-intent-20261206.md).
2026-12-06 OPEN: target stop acceptance is implemented as a strict authenticated marker-binding protocol and client, but Meta/Auth product handlers do not yet consume it because in-handler cancel/Wait would deadlock. Supervisor lifecycle, post-stop inventory, serving/rollback integration, cross-directory, cross-host and power-loss qualification remain open. See [record](../../../docs/hashicorp-target-stop-protocol-20261206.md).
2026-12-06 CLOSED scoped: concurrent HashiCorp pre-start exact retries no longer return before syncing the parent directory, and link losers use bounded regular-file reads. OPEN: supervisor-owned target stop/Wait/readback, cross-directory atomicity, cross-host, power-loss and formal performance.
2026-12-06 OPEN: target stop completion format is durable and strictly bound, but no production supervisor yet performs cancel/Wait, inventory, quarantine or Authority End around it. Cross-directory atomicity, cross-host, power-loss and formal performance remain open. See [record](../../../docs/hashicorp-target-stop-completion-20261206.md).
2026-12-06 OPEN: target stop supervisor now owns accepted→cancel→wait→inventory→completion sequencing, but production Meta/Auth owner drain, directory quarantine, Authority End/fenced rollback and distributed readback remain unconnected. Cross-directory atomicity, cross-host, power-loss and formal performance remain open.
2026-12-06 OPEN: target-stop callback is only a protocol composition hook. Meta/Auth mux, target path/member configuration, async Run cancellation, post-stop inventory and Authority End remain unconnected; no product Stop/Wait/readback or physical qualification.
2026-12-06 OPEN: Meta/Auth target-stop route is recognized but has no default supervisor handler, so absent explicit assembly it returns unavailable. Run cancellation, target Wait, inventory/readback, Authority End/quarantine and serving integration remain open.
2026-12-06 OPEN: Meta/Auth now accept an optional target-stop handler, but no default deployment supplies the marker-bound callback or external lifecycle supervisor. Stop/Wait/readback, Authority End/quarantine, cross-directory, cross-host and power-loss qualification remain open.
2026-12-06 OPEN: `BuildHashiCorpTargetStopHandler` removes path/member assembly ambiguity, but Meta/Auth still have no default lifecycle owner. A caller must supply `TargetStopAccepted`; external Stop/Wait/readback/completion, Authority End/quarantine, cross-host and power-loss qualification remain outstanding.
2026-12-06 OPEN: target-stop digest verification is locally cheaper after reusing canonical bytes, but this does not provide end-to-end RPC throughput qualification, default lifecycle ownership, Stop/Wait/readback, Authority End/quarantine, cross-host or power-loss evidence.
2026-12-06 OPEN: `release_pending` now rejects changed opened target state before ResumeServing, but the check remains a same-host coordinator/readback boundary; WAL/native conversion, cross-directory atomicity, Authority hold/quarantine, cross-host and power-loss qualification remain open.
2026-12-06 OPEN: `RunWithHashiCorpTargetStop` closes local callback→cancel→Run-return ordering only. The target-stop request is not yet tied to Authority End, operation-hold retention, per-member quarantine, post-stop inventory or distributed serving authorization; cross-host and power-loss remain unqualified.
2026-12-06 OPEN: current-head Meta/Auth netns/veth normal+race reruns pass, but they are same-host network evidence and do not close target-stop completion, operation hold/quarantine, cross-host, physical power-loss or formal performance.
2026-12-06 OPEN: the Auth netns helper now covers lifecycle-wrapper cleanup but does not exercise authenticated target-stop acceptance; a real RPC-triggered stop and completion/readback proof remain outstanding.
2026-12-06 OPEN: wrapper-backed Auth process evidence is now bound to `3bb94f5c`, but no authenticated target-stop RPC, post-stop inventory, completion marker or Authority hold/quarantine was exercised.
2026-12-06 OPEN: Auth product netns now proves authenticated target-stop acceptance and target Run return, but no completion marker, post-stop inventory/readback, Authority End/operation hold/quarantine or serving authorization is connected; cross-host and physical power-loss remain unqualified.
2026-12-06 OPEN: `fb8a9d1b` proves authenticated Auth target-stop RPC→Accepted→Run return in same-host netns/veth (5.594s/8.014s), but not completion marker, post-stop inventory/readback, Authority End/hold/quarantine, serving authorization, cross-host or physical power-loss.
2026-12-06 OPEN: Meta target-stop RPC acceptance and process return are now exercised in same-host netns/veth, but no completion marker, post-stop inventory/readback, Authority End/operation hold/quarantine or serving authorization is wired; cross-host and physical power-loss remain unqualified.
2026-12-06 OPEN: `671469b2` proves authenticated Meta target-stop RPC→Accepted→process return in same-host netns/veth (19.868s/17.264s), but not completion marker, post-stop inventory/readback, Authority End/hold/quarantine, serving authorization, cross-host or physical power-loss.
2026-12-06 CLOSED scoped: supervisor now handles the explicit already-stopping race after product Accepted without swallowing arbitrary cancellation failures. OPEN: no production coordinator connects Wait/inventory/completion to target proof, Authority hold/quarantine or End; cross-host and power-loss remain unqualified.
2026-12-06 CLOSED scoped: `RunStartedRollback` releases `LockState` before invoking the checkpointing executor and the executor rechecks `rollback_in_progress`, removing the coordinator self-deadlock seam. OPEN: no production owner/target callback assembly, Authority End/quarantine integration, cross-host or physical power-loss evidence.
2026-12-06 OPEN scope correction: Auth HashiCorp netns uses `TestAuthHashiCorpNetworkProcessHelper` (real AuthServer.Run, test ELF), not `compactfs auth` CLI/product ELF. A product-ELF Auth gate and cross-host/power-loss qualification remain outstanding.
2026-12-06 CLOSED scoped: opt-in Auth product-ELF netns gate now launches an explicit `compactfs auth` binary and passes normal/race quorum/recovery/target-stop assertions. OPEN: no cross-host or physical-power-loss qualification, and no production Authority End/quarantine integration.
2026-12-06 CLOSED scoped: current HEAD Auth `compactfs auth` product-ELF netns normal/race passed and is hash-bound. OPEN: production Authority End/quarantine lifecycle assembly, cross-host and physical-power-loss evidence.
2026-12-06 CLOSED scoped: product Auth netns now exercises supervisor Accepted→classified duplicate-cancel→Wait→completion publication. OPEN: completion-to-inventory/started-proof adapter, Authority End/quarantine assembly, cross-host and physical-power-loss evidence.
2026-12-06 CLOSED scoped: authenticated target-stop Accepted response is queued before product Run cancellation, eliminating the observed race-induced EOF. OPEN: target inventory/proof adapter, Authority End/quarantine production assembly, cross-host and physical-power-loss evidence.
2026-12-06 CLOSED scoped: final Auth product response-aware netns normal/race passed with no Accepted→EOF race and canonical supervisor completion. OPEN: target inventory/proof adapter, Authority End/quarantine production assembly, cross-host and physical-power-loss evidence.
2026-12-06 CLOSED scoped: Auth weighted/HashiCorp netns isolation checks now require the cut process to remain alive before treating HTTP loss or no-majority rejection as evidence. OPEN: real owner/target lifecycle, cross-host, power-loss and formal performance.
2026-12-06 CLOSED scoped: retained started-rollback completion markers cannot be reused with a different canonical stop intent path, member ID, incarnation or digest; the loader rejects mismatches before proof adaptation. OPEN: producer authentication, live inventory freshness, owner/target lifecycle, Authority End/quarantine assembly, cross-host and power-loss.
2026-12-06 CLOSED scoped: Meta veth/iptables minority tests no longer pass when isolated followers have already crashed; all cut followers must be alive before quorum-loss assertions. OPEN: production owner/target lifecycle, cross-host, power-loss and formal performance.
2026-12-06 CLOSED scoped: `RequireInventory` rejects missing/invalid post-stop inventory digests and legacy empty-inventory markers without weakening default stop-only compatibility. OPEN: real inventory producer/readback freshness, production owner/target lifecycle, Authority End/quarantine, cross-host and power-loss.
2026-12-06 CLOSED scoped: completion/intent directory maps cannot omit or add target members, and each intent is checked against manifest static identity and target digest before completion proof adaptation. OPEN: authenticated live producer, inventory freshness, owner/target lifecycle, Authority End/quarantine, cross-host and power-loss.
2026-12-06 CLOSED scoped: executor factory target assembly is now exactly one untyped callback or manifest/path-bound typed supervisor set; the typed path copies the set and supplies canonical records directly. OPEN: production callback/CLI assembly, target lifecycle and quarantine/End integration, cross-directory atomicity, cross-host, power-loss and formal performance.
2026-12-06 CLOSED scoped: Authority fence-kill/read-admission netns tests now prove non-killed processes remain alive before interpreting replicated fence, quorum rejection, reactivation, replacement or rejoin. OPEN: cross-host, physical power loss, production rollout lifecycle and formal performance.
2026-12-06 CLOSED scoped: HashiCorp target-stop handlers now persist a canonical target-owned accepted marker before callback/ACK, and exact retries reuse its immutable identity. OPEN: supervisor queue/Stop/Wait, target inventory/completion, Authority End/quarantine, cross-directory atomicity, cross-host and power-loss qualification; acceptance alone cannot authorize recovery or serving.
2026-12-06 The target-only manifest startup blocker is closed for the opt-in Auth netns fixture by using the existing empty-cut migration/root-set assembly. The production inventory path is still OPEN: no authenticated three-member Stop→batch completion PASS or full owner hold/quarantine/End wiring exists.
2026-12-06 Auth product ELF Stop→batch inventory is now a real same-host PASS with one aggregate inspection and shared completion digest. Remaining blocker is full production started-rollback assembly: Authority hold, owner drain, quarantine and End are not connected in this gate; Meta equivalent, weighted conversion, cross-host and power-loss remain OPEN.
2026-12-06 Meta target-only HashiCorp startup assembly and three-member Stop→batch inventory are closed for the opt-in product fixture with canonical staged roots and one shared digest. Full production started-rollback lifecycle remains OPEN; no cross-host/power-loss claim.
2026-12-06 Meta product Stop→batch inventory is now a same-host normal/race PASS with one aggregate state inspection. Full started-rollback production assembly remains OPEN: no owner-drain/Authority hold/End/quarantine executor is connected; weighted WAL/native conversion, cross-host and power loss remain OPEN.
2026-12-06 Local HashiCorp target materialization now overlaps only independent staging/copy/inspection work behind a four-worker cap. This does not change the open production owner-drain/Authority hold/quarantine/End lifecycle, and no performance or physical qualification may be inferred from the package tests.
2026-12-06 `ParallelStop` is intentionally opt-in, capped at four workers, and not wired into production CLI: caller-owned Cancel/Wait callbacks must be independent and race-safe. All callbacks are joined and inventory remains fail-closed after any error; full owner-drain/Authority hold/quarantine/End lifecycle and cross-host/power-loss remain OPEN.
2026-12-06 `InspectHashiCorpTargetState` now overlaps only independent local member reads behind a four-worker cap and waits before canonical error selection. This does not alter the open production lifecycle, formal performance matrix, cross-host qualification or physical power-loss evidence.
2026-12-07 Current-head netns evidence is now bound in the acceptance matrix, but the unresolved rows remain cross-host network, physical power loss, weighted→HashiCorp production conversion/engine open, long-lived owner-drain plus Authority hold/quarantine/End, and formal old/current performance.
2026-12-07 OPEN production wiring: `MigrationOwnerDrainSession` now provides a tested local barrier across Authority Begin/End, but no Meta/Auth `Run` owns the session lifetime yet. Target Stop/inventory, quarantine and long-lived End remain caller-owned; cross-host, power-loss and formal performance remain unqualified. See `docs/migration-owner-drain-session-20261207.md`.
2026-12-07 Auth owner-drain operation sessions are now consumed by AuthServer.Run, but this is not a complete rollout coordinator: Meta generation retirement, target Stop/Wait/all-member inventory, quarantine, cross-host and power-loss remain OPEN. Parent cancellation does not claim distributed Authority End.
2026-12-07 The real AuthServer.Run owner-drain regression confirms token visibility and session cleanup across Fence→Begin→Status→End, but does not prove local barrier behavior across Meta or target lifecycle. Meta retirement, inventory/quarantine, cross-host and power loss remain OPEN.
2026-12-07 `Detach` now prevents local barrier leaks during a future generation retirement, but no registry currently retains old Meta sessions or routes their End. Target lifecycle/inventory/quarantine, cross-host and power-loss remain OPEN.
2026-12-07 The generation registry now retains old exact operations across local retirement, but it is still an unintegrated seam. Meta `Run` activation/retirement, target Stop/inventory, quarantine, cross-host and power-loss remain OPEN.
2026-12-07 Meta `Run` now uses the registry for generation activation/retirement and operation RPC routing. This closes only the local same-host owner/session wiring; full target lifecycle, quarantine, distributed rollback, cross-host and power-loss remain OPEN.
2026-12-07 The Begin-backed owner-drain adapter now binds Session/Registry Begin to exact rollback operations and preserves failed attempts for retry; End remains executor-owned. Meta target Stop/inventory, quarantine, cross-host and power-loss remain OPEN.
2026-12-07 CLOSED scoped started-rollback endpoint bug: origin-only runtime descriptors could dial `/` while Meta/Auth require explicit control paths. Full known control endpoints (`/v1/control` or `/v1/auth/control`) are now required before credentials/dial; unknown paths fail closed. Remaining full CLI lifecycle still needs an independent Meta owner and durable operation/proof/checkpoint artifacts; cross-host/power-loss remain open.

2026-12-07 已修复并待提交：Auth 产品三进程 target-stop
2026-12-07 OPEN: `authority.migration.operation.proof` now transports exact callback-scoped owner evidence, but no production CLI currently builds the final `MigrationStartedRollbackProof` from that response. Existing full started-rollback rehearsal still lacks real target helpers/quarantine roots and must not be promoted to PASS.
2026-12-07 CLOSED scoped: `PrepareStartedRollbackOwnerProof` now builds the owner envelope from exact authenticated evidence and retains its bytes durably. OPEN: real process producer wiring, target stop/inventory, quarantine, End, cross-host and power-loss qualification.
2026-12-07 CLOSED scoped: started-rollback CLI now consumes authenticated `operation.proof` and materializes an owner envelope only when explicit service/evidence/identity/incarnation are supplied and fence source identity matches. OPEN: durable real product owner/target artifacts, complete End/quarantine lifecycle, cross-host, power-loss and formal performance.
2026-12-07 CLOSED scoped: current-head disk4 Meta/Auth network gates all passed after census correction. OPEN: HashiCorp engine production cutover, complete owner/target rollback lifecycle, cross-host networking, physical power loss and formal performance.
2026-12-07 CLOSED scoped: started-rollback missing-input diagnostics no longer depend on Go map iteration. OPEN: real product owner/target artifacts, Authority End/quarantine, cross-host, power-loss and formal performance.
2026-12-07 CLOSED scoped: target inventory no longer repeats static member configuration hashing per worker; normal/race authority package passes. OPEN: formal end-to-end performance, WAL/native conversion, cross-host and power-loss qualification.
