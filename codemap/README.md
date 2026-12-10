2026-12-11 Direct/session soak binary identity: `cmd/server/failover_process_test.go` now records the product binary path/SHA-256 before the first supervised child and rejects a mismatched `CPFS_SUPERVISOR_BINARY_SHA256` before any process or test root exists. This is audit binding for future 3000-round/24h runs, not a product or consensus change; the prior 7436s soak remains unbound. See [record](../docs/direct-session-soak-elf-sha-binding-20261211.md).

2026-12-11 Five-track review at `466d05fd`: [docs/multiwriter-five-track-review-466d05fd-20261211.md](../docs/multiwriter-five-track-review-466d05fd-20261211.md) maps the current HashiCorp production-switch, started-rollback, write-path, RAID/EC and direct/session evidence and gaps. No new qualification; production default remains weighted and cross-host, physical power loss, 24h, K8s/HSM/remote audit and formal performance remain OPEN.

2026-12-11 Map adaptive publish-close K=8 crash prefix: `fs/cluster/files/whole_file_native_crash_linux_test.go` now runs auto mode through the same eight-file SIGKILL matrix. `ServerConfig.publishCloseAdmitted` and `publishCloseWorkerStart` are test-only seams: the first runs after queue ownership transfer, the second delays only the local worker so all eight admitted callers can form the real K=8 range. They are nil in production and decide no lease/fence/CAS, receipt, Sync or close outcome. Normal PASS 10.323s, focused race PASS 15.742s; default stays false and cross-Client/FUSE, cross-host, physical power loss, 24h and formal performance remain OPEN. See [record](../docs/writepath-publish-close-auto-k8-crash-prefix-20261211.md).

2026-12-11 Map adaptive publish-close auto A/B: `fs/cluster/files/publish_close_coalescer.go` remains default-off, skips the timer for an isolated admitted caller, and enables its fixed internal 5 ms window only after a second final overlaps. `ServerConfig.PublishCloseCoalesceAuto` and `server meta --publish-close-coalesce-auto` wire the option; the scheduler still uses the existing ordered K<=8 publication range and does not decide lease/fence/CAS, receipts, Sync or close. One clean `b2e5b1f6` ELF passed all c=1/8/32 cells with paired wall medians -4.21%/-20.78%/-25.63%. See [record](../docs/writepath-publish-close-auto-ab-20261211.md).
2026-12-11 Map publish-close adaptive auto: `fs/cluster/files/publish_close_coalescer.go` supports a default-off adaptive mode that starts without a peer wait, counts admitted unresolved callers, and enables its internal 5ms scheduling window only after a second final overlaps. `ServerConfig.PublishCloseCoalesceAuto` and `server meta --publish-close-coalesce-auto` wire the option; explicit window and auto are mutually exclusive. The coalescer still only schedules the existing ordered K≤8 publication range and does not participate in lease/fence/CAS, receipts, Sync or close decisions. The clean-HEAD `b2e5b1f6` four-window A/B passed all c=1/8/32 cells and measured paired wall medians -4.21%/-20.78%/-25.63%; default remains off, and auto crash-prefix, cross-Client/FUSE, cross-host, power loss, 24 h and formal performance remain OPEN.

1:2026-12-11 RAID/EC dm EIO with active rebuild writers: `fs/backend/array_rebuild_dm_ioerror_linux_test.go` now installs a real loop/dm/ext4 `error` table and starts four writer goroutines from the rebuild step hook before releasing the next rebuild step. RAID10 verified 6 selected failures plus 6 independent success/readback; EC(k4,m2) verified 6 all-selected failures. Recovery restores linear, fsck/remounts, resumes `complete/Failed=0`, and retains no records for rejected keys. One `backend.test` SHA `35f3eb2f...` passed 3x, focused race 2x and full backend 16.837s. Same-host kernel fault only; physical hot swap, torn writes, cache/power loss, cross-host, 24h and formal performance remain OPEN. See [record](../docs/array-rebuild-dm-eio-concurrent-writes-20261211.md).
1:2026-12-11 Current-HEAD four-window write-path A/B: at clean `9b90eb14`, one runner-built ELF `bde0d62a...` produced fresh off/5 ms/5 ms/off clusters (10,000 x 4 KiB, c8). Every window was successful with 0 failures, 10,000/10,000 `combined` plus `durable_closed`, full readback, 20,000-object RF3 content correlation and clean shutdown. Paired medians moved wall `77.780 -> 64.532 s` and stage throughput `128.568 -> 154.968 ops/s`; the default stays `0`. Same-host loopback diagnostic only; formal performance, cross-host, power loss, torn write, 24h and cross-Client/FUSE remain OPEN. See [record](../docs/writepath-current-head-9b90eb14-ab-20261211.md).
2026-12-11 Direct/session 3000-round real-process soak: `cmd/server/failover_process_test.go` completed 3000 consecutive supervisor/fence/provision iterations under the race toolchain in 7436.357s on disk4. Each iteration kills the supervisor and primary, proves owned-child exit, waits for durable replacement promotion with serving still gated, reauthenticates an existing client, reads the confirmed bytes, writes again and checks `AuthEpoch=2`/leader. The fixture is bounded 2-hour same-host churn; 24h, cross-host, physical power loss and formal performance remain OPEN. Exact soak-start ELF SHA is not claimed because the fixture did not record it and the original inode was later rebuilt. See [record](../docs/direct-session-3000-soak-20261211.md).
2026-12-11 Current-HEAD started-rollback→reverse→weighted evidence: the opt-in `cmd/server` product lane at `9b90eb14` passes one continuous same-host lifecycle in 15.92s with ELF `4e81eb2d...`: started-rollback fence/Begin cut 35, two coordinator SIGKILL recoveries, three target stops/proofs/control copies, control-only term 5, quarantine, End `closed`, post-closed full-Meta cut 39 read/write/fence-clear, a stopped HashiCorp cut 45 reverse-replayed into weighted epoch 10 serving, and a leader SIGKILL/readback at cut 59. The original weighted source stays fenced and byte-identical. Test-only; cross-host, physical power loss, torn-write, 24h, K8s/operator, HSM/KMS, remote audit, production default and formal performance remain OPEN. See [record](../docs/started-rollback-reverse-current-head-9b90eb14-20261211.md).
2026-12-11 Maximum K=8 publish-close crash matrix: the real-child SIGKILL test now drives eight authenticated scalar finals into one server-coalesced K=8 range, with both fused and non-fused native tails and four crash boundaries. An unexported, production-nil `publishCloseArrival` test seam holds admitted callers until the maximum group is present before handing them to the unchanged queue/window scheduler. Normal full matrix 10.85s and focused race 14.67s pass; every witness records `group=8 batches=1`. Same-host child SIGKILL; physical power loss, cross-host, torn write, 24h and formal performance remain OPEN. See [record](../docs/writepath-publish-close-k8-crash-prefix-20261211.md).
2026-12-11 Batch reservation release boundary: `Store.publishBatchMode` releases prepared-upload capacity only when the planned command range is handed to the Authority committer, or on the exact already-canonical no-op; definite planning/admission/dependency refusals keep reservations for an independent retry. This makes the server publish-close coalescer's all-rejected scalar fallback valid while lease teardown/Abort still reclaims capacity. End-to-end regression passes normal 5x, focused race 2x and full placement package; no wire/volume/Sync/RF3/lease/CAS change. See [record](../docs/writepath-coalescer-reservation-ownership-20261211.md).

2026-12-11 Map started-rollback control retirement fallback: `cmd/server/meta_raft.go` adds `controlBootstrap` so `/v1/control` is served by the stable bootstrap RPC handler as soon as `closeServices` begins retiring the active Files generation; all other paths keep their Files route, and publishing a new generation clears the flag. This closes the retained `owner_drained` frame-header EOF without changing authentication, serving admission, fencing, leases, CAS, Sync or volumes. The fixed ELF `a351d20a...` completes six-member started-rollback `-count=3` and one fresh 17.02s run; same-host loopback, not cross-host/power-loss/formal performance. See [record](../docs/started-rollback-control-retirement-fallback-20261211.md).
2026-12-11 Map coalesced publish-close crash prefix: `fs/cluster/files/whole_file_native_crash_linux_test.go` owns the real-child SIGKILL test that drives independent authenticated clients into one K=3 server-coalesced final range. It kills before native, after native Sync, after proof and after `durable_closed`, then cold-reopens and audits Authority/Raft/native cuts, RF3 payloads, mappings, watermarks, lease cleanup and a post-recovery write/readback. No production ownership, wire, volume or confirmation boundary changed. See [record](../docs/writepath-publish-close-coalesced-crash-prefix-20261211.md).
2026-12-11 Adaptive publish-close peer wait + clean A/B: `fs/cluster/files/publish_close_coalescer.go` keeps a local atomic scheduling hint so a quiet lone caller skips the collection timer, while queued peers re-enable K<=8 grouping. At clean `83724ac0`, the same ELF alternating pair moved c8 wall 77.353/79.464→63.041/62.081s (paired median -20.2%) and c1 128.608/130.567→128.413/127.407s, with all cells successful/full-readback and a 40k-object RF3 content spot check. No ownership, identity, receipt, Sync, close, recovery, wire or volume semantics changed. See [record](../docs/writepath-publish-close-adaptive-peer-wait-20261211.md).
2026-12-11 Publish-close coalescing A/B at clean `16bfd2c3`: the runner-built ELF `d99827b3...` on disk4 measured 10k×4KiB c8 off wall 77.424/76.888s versus 3ms 61.921/62.035s, 1ms 67.142s and 5ms 59.966s; p50 fell 47.698→34.745–36.872ms and p99 88.125–89.888→53.715–54.790ms. All cells succeeded with full readback and a 20,000-object RF3 content spot check. c1 5ms regressed 130.224→179.989s, so the default stays 0; this remains same-host loopback diagnostic, not crash-prefix/cross-host/power-loss/formal performance. See [record](../docs/writepath-publish-close-coalesce-ab-20261211.md).
2026-12-10 Opt-in server-side scalar final coalescing: `fs/cluster/files/publish_close_coalescer.go` groups concurrent independent-session `direct.publish_commit_close` requests into the existing ordered K<=8 publication range only when `ServerConfig.PublishCloseCoalesceWindow` is explicitly 1..5000us. Queue admission is the sole ownership transfer; pre-claim cancellation is definite, post-claim cancellation is unknown and never replayed, malformed replies enter sticky recovery, and all-rejected groups fall back exactly once per item. Per-item principal/session/handle/lease/fence/CAS/receipts/Sync/close outcomes remain intact; default 0 preserves the legacy path. Focused normal/race and Python parser tests pass; same-host product A/B, cross-host, power loss and formal performance remain OPEN. See [record](../docs/writepath-server-publish-close-coalesce-20261210.md).
2026-12-10 Migration rollout now exposes a versioned state-read-only preflight (`MigrationRollout.Preflight`, `server migration-rollout preflight`): it shares the rollout lock, revalidates source/bundle/phase evidence, reports `step|rollback|none`, invokes no lifecycle command and writes no rollout/evidence state. The real product state8 lane invokes it before every step (`-count=2` PASS 8.77s/9.33s, ELF `92f7d50b...`); legacy rollback reporting turns false once start is durable. Same-host loopback only; production default, cross-host, power loss, supervisor drain and formal performance remain OPEN. See [record](../docs/migration-rollout-preflight-20261210.md).
2026-12-10 The multi-member Authority migration-set executor now has a real stopped weighted-product-source lifecycle, not just independent helper databases. `cmd/server/migration_weighted_offline_process_linux_test.go` drains a three-Meta weighted-Raft/three-RF3-Data ELF, retains the per-member path, then runs `server migration-authority-set prepare` twice (prepared→adopted) and `rollback` twice (rolled-back→already-quarantined) over the same product Authority roots. Destination and quarantine bytes remain stable, all source native/Authority/Raft files other than the pre-published migration manifest serialize byte-identically, and the original weighted cluster restarts to read the pre-cut file. Test-only; the set remains independent per-directory publication rather than a cross-directory transaction. See [record](../docs/weighted-migration-set-lifecycle-20261210.md).
2026-12-10 Multi-member Migration Authority sets: `fs/cluster/authority/migration_set.go` owns the strict bounded `compactfs-authority-migration-set` v1 schema, path/engine/cut validation and prepare/adopt/rollback orchestration over the existing single-directory executor. `cmd/server/migration_authority_set.go` owns the `server migration-authority-set prepare|rollback --set` product boundary and canonical JSON result. Per-member destinations remain independent no-replace receipts; the set is not a cross-directory transaction. Real same-host product-process SIGKILL/resume evidence and focused normal/race tests pass; serving conversion, cross-host, power loss, 24h and formal performance remain OPEN. See [record](../docs/authority-migration-set-orchestration-20261210.md).
2026-12-10 Interrupted Migration Authority staging recovery: `fs/cluster/authority` exposes `QuarantineIncompleteAuthorityMigrationStaging`; it locks and revalidates the stopped source cut, requires destination and explicit archive absence, accepts only incomplete or exact-validation-failing deterministic staging, and performs one rename plus sync of both changed parents. `cmd/server` exposes `server migration-authority recover-staging --staging-quarantine ...`; existing command composition keeps prepare/rollback ownership. The real product SIGKILL lane preserves residue, refuses blind retry/repeat, then publishes and validates with the same prepare before rollback. PASS 1.61s, `-count=3` 4.627s, ELF `c0d032b4...`. No wire/volume/Sync/RF3/Lease/Fencing/CAS change. Multi-member orchestration, production default, cross-host, power loss, 24h and formal performance remain OPEN. See [record](../docs/migration-authority-prepare-interrupt-20261210.md).
2026-12-10 HashiCorp serving-drain mixed-version lifecycle: `cmd/server` owns an opt-in real-product-old/current ELF fixture that proves fail-closed v2 capability refusal, same-root upgrade/downgrade, complete leader drain/failover/exact End, and both legal election outcomes. The fixture must wait for the explicit unpublished-Files health state before End and restart every voter before all-voter End. Final `-count=3` PASS 22.181s on current `92f777f2...` and old `43ff0f90...`; same-host loopback, not cross-host, power loss, external operator, 24h or formal performance. See [record](../docs/authority-hashicorp-mixed-version-lifecycle-20261210.md).
2026-12-10 Serving-drain exact End replay history: `fs/cluster/authority` adds a separate content-addressed `history-end/` key for every applied exact End, written atomically with active-record clearing, `last/` and the replay watermark. Older retained Ends replay only with byte-identical canonical command bytes; a changed End remains fail closed, begin history remains separate, and pre-history databases keep the last-End fallback. Public records, Raft command bytes, snapshots, wire, Sync/RF3/Lease/Fencing/CAS and volume format do not change. See [record](../docs/authority-serving-drain-end-replay-history-20261210.md).
2026-12-10 Started-rollback race-fixture stabilization: after six-member cold restart and client writes, the fixture requires all members to converge on the same quiescent applied/head/domain cut before stopping processes or opening native databases. After exact End, the restarted full-Meta set must cover the control-only End applied cut, report no operation hold and retain the immutable fence before product fence clear. Focused `-race -count=3` passes 51.63/50.42/50.85s (package 153.956s); normal passes 17.04s on ELF `2af61300...`. External product children are not race-instrumented; cross-host, power loss, external operator, 24h and formal performance remain OPEN. See [record](../docs/started-rollback-quiescent-cuts-20261210.md).
2026-12-10 Started-rollback operator snapshot ordering: the real migrated/first-start/source-capture started-rollback fixtures now take the product `server snapshot create` while Files is still serving, before prepare/fence/begin. The old order passed 8/10 six-member runs and lost two snapshots to expected serving-generation retirement after `owner_drained`; the new order passed 10/10 in 165.720s on product ELF `2af61300...`, completing six target stops/proofs/control copies, control-only election, quarantine, End `closed`, post-closed fence clear/readback/new write and byte-identical fenced source. Three focused race attempts retained one PASS and two separate fixture-stability failures (cold native watermark; fence clear before the restarted full-Meta End applied), so no race PASS is claimed. Test-only; cross-host, power loss, external operator, 24h and formal performance remain OPEN. See [record](../docs/started-rollback-operator-snapshot-order-20261210.md).
2026-12-10 `utils/raftstore.Store.DeleteRange` now honors HashiCorp Raft's inclusive `[min,max]` contract. The old half-open implementation could retain the maximum entry during conflicting-suffix truncation and create an uncovered durable-log gap; single-entry deletions and all test fixtures now use `DeleteRange(i,i)`. Buckets, log encoding, snapshots, FSM, wire, Sync, RF3, Lease/Fencing and volume formats are unchanged. See [record](../docs/raftstore-inclusive-delete-range-20261210.md).
2026-12-10 Serving-drain v2 mixed-version capability: `fs/cluster/authority` advertises `compactfs.authority.serving-drain-v2` v1 independently on weighted and HashiCorp runtimes, and requires every voter before a new begin or active v2 end. A definite refusal returns `ErrNotReady` without a control command or cut change; v1 active records end with v1 commands. Real filtered-cap three-voter tests and HashiCorp three-process probes pass. No wire or volume format change; two-product-ELF rolling, cross-host, power loss and formal performance remain OPEN. See [record](../docs/authority-serving-drain-v2-mixed-version-20261210.md).
2026-12-10 Map migration-hold follower serving drain: `fs/cluster/authority` owns `BeginServingDrainForMemberUnderMigration`/`EndServingDrainUnderMigration` and the internal `begin_member_under_migration` DTO/RPC; `cmd/server` owns follower-local hold verification, exact status forwarding, leader revalidation, CLI `begin --expect-node` and hold-aware `end --migration-id --token`. The record remains v2 `phase=preserving`; no volume format, Raft command bytes, Sync/RF3/Lease/Fencing/CAS change. Real product three-Meta/three-RF3-Data lifecycle passes; mixed-version upgrade, real `>3`, cross-host, power loss and formal performance remain OPEN. See [record](../docs/authority-serving-drain-under-migration-follower-20261210.md).
2026-12-10 HashiCorp Authority root-set crash resume: `PrepareHashiCorpAuthorityRootSet` locks and rereads the stopped weighted source, rejects destination/staging ambiguity or drift, validates exact existing destinations and deterministic staging roots, then finishes only missing members. Roots created by the current call remain quarantined on a later failure of that call; evidence adopted from an earlier interrupted call is retained for exact retry. Focused/full Authority tests pass, and real product CLI SIGKILL at 5/128 members resumed 128/128 in 1.46s with unchanged source and adopted bytes. Per-directory `renameat2(RENAME_NOREPLACE)` publication is still not a cross-directory transaction; cross-host, power loss and serving conversion remain OPEN. See [record](../docs/hashicorp-authority-root-set-resume-20261210.md).
2026-12-10 Five-member migrated started-rollback: `cmd/server` generalizes the real AddVoter fixture to an ordered plan-added voter set and adds an opt-in five-member product lifecycle. Two authenticated AddVoter calls add meta-4/meta-5; both empty-root voters must complete typed InstallSnapshot restart, and all five processes cold-restart with matching committed plan/native applied state. The existing started-rollback derivation now consumes five effective members through target stop/proof, control copies, control-only election, quarantine, exact End and post-closed read/write. Normal PASS 10.88s, `-count=2` 11.36/12.28s, race 58.86s; four-member regression 10.86s. Test-only same-host loopback; cross-host, physical power loss, 24h, unbounded membership and formal performance remain OPEN. See [record](../docs/migrated-started-rollback-five-member-20261210.md).
2026-12-10 Healthy-follower pre-serving drain: the product path now pins `--expect-node`, validates a healthy applied voter follower, forwards its exact Authority status through authenticated Meta-to-Meta control, and commits a v2 `phase=preserving` per-member exclusion after the leader rechecks exact term, cluster/engine/epoch, applied prefix and current membership. The target remains a voting/replication member but cannot publish Files if it later wins; exact End is required. A SHA-256 history key in the same bbolt begin transaction makes retained-begin replay compatible with exact End and prevents HashiCorp FSM poison; v1 records remain readable. Real weighted and HashiCorp three-Meta/three-RF3-Data same-host lifecycles pass. Migration-hold follower drain, mixed-version rolling upgrade, real `>3`/`>4`, cross-host, power loss and formal performance remain OPEN. See [record](../docs/authority-follower-serving-drain-preserving-20261210.md).

2026-12-10 Bounded RAID/EC rebuild-write harness: `BenchmarkArrayRebuildSustainedWrite` now accepts `WRITE_MODE=create|overwrite`, `WRITE_DURATION=1s..4h` and `WRITE_INTERVAL=0..1s`, with duration implying fixed-key overwrite. Seed records plus every Put attempt are capped at 1,000,000 per matrix; hitting the cap or ending the requested duration before rebuild completion fails rather than claiming full coverage. Real disk4 20-object raid10/ec smoke covered their rebuild windows (35/41 matrix ops, complete/Failed=0, full readback), and old create mode stayed at 40/40. Test/harness only; no production write path, volume format, Sync/RF3/Lease/CAS or confirmation change. A real 2–4h matrix, physical hot-swap/torn write/cache power loss, cross-host, 24h and formal performance remain OPEN. See [record](../docs/array-rebuild-sustained-duration-20261210.md).

2026-12-10 Stable two-caller coalescer fallback: after two successful pair windows, `wholeFileCoalescer` lets the second exact in-flight caller use the existing scalar fused lane while a third caller clears the pair evidence and keeps K≤8 batching. Exact in-flight reservation with deferred release covers the coalesced/scalar/panic paths; one successful pair batch advances evidence once, and a definite pre-mutation batch refusal does not accumulate it. No wire/volume/Sync/RF3/Lease/CAS/receipt/`durable_closed` change. Final same dirty ELF `529b117b...` 10k × 4 KiB product off/on wall c=1 129.463/133.945s, c=2 92.313/93.111s, c=4 84.952/72.380s, c=8 79.500/58.558s; all 10,000 files per cell durable with full readback and zero failures, `rf3_verification=not_run`. Default stays off; sparse c=2, interleaved repeats, 32+ tails, cross-Client/FUSE, cross-host, power loss and formal performance remain OPEN. See [record](../docs/writepath-coalescer-pair-scalar-20261210.md).

2026-12-10 Membership change during a real netns partition: `cmd/server/hashicorp_membership_iptables_netns_linux_test.go` runs four product Meta processes in four netns plus three RF3 Data processes and drops only the peer Raft ports per namespace. With one bootstrap follower isolated, AddVoter(meta-4) still commits through the remaining quorum; the isolated follower's cut does not advance and its leader-gated `membership.config` is refused, then its applied cut catches up after restore without a restart. Plan revision 2 is installed on the survivors, the removed voter is isolated, and RemoveServer commits to three voters while that process gains no leadership and no applied progress. Re-adding it under revision 2 fails `member is not in the plan`; the operator stops the stale process and the survivors elect an active leader, keep three voters and read back a final write. Two `-count=5` runs PASS 17.802/16.789s, focused race `-count=2` 7.936s, retained evidence 3.29s (ELF `fd28cbc5...`, root `membership-netns-evidence-1796851584`). Test-only; same-host netns/veth/iptables, not cross-host, long/partial partition, power loss, K8s drain or formal performance. See [record](../docs/multiwriter-membership-partition-netns-20261210.md).

2026-12-10 RAID/EC rebuild under real dm-flakey EIO: `fs/backend/array_rebuild_dm_flakey_linux_test.go` parks a real `RunRebuild` between objects, then switches the replacement member's real loop/dm+ext4 table to `dm-flakey` (1s healthy / 1s kernel EIO). `O_DIRECT` block reads must observe genuine EIO before the rebuild continues, because cached ext4 reads hide the fault. raid10 and ec(k4,m2) persist a resumable `failed` cut, keep seeds and independent writes readable, and require overlapping writes to either commit with byte-exact readback or fail `ErrArrayUnavailable` with no record; after umount/linear/e2fsck/remount the same sidecar reaches `complete` with part SHA and cross-member record equality, then a fresh open reads everything. `-count=3` 8.683s, focused race 4.267s, full backend 14.902s; evidence `/srv/compactfs-xfs/disk4/array-flakey-6a6d8cc2`. Test-only same-host kernel fault; physical hot-swap, torn write, cache power loss, cross-host, 24h and formal performance remain OPEN. See [record](../docs/array-rebuild-dm-flakey-20261210.md).

2026-12-10 Started-rollback→reverse→weighted single lifecycle: [record](../docs/started-rollback-reverse-lifecycle-20261210.md) extends the real product started-rollback gate with `COMPACTFS_META_STARTED_ROLLBACK_REVERSE=1`. After post-closed serving it stops the three HashiCorp control roots and requires their own stopped `authority.db` cuts to agree; runs product `migration-authority-reverse prepare` per member and `replay-native` into absent native stores; copies Data and advances each copied gate from epoch 9 to 10/`started-rollback-reverse`; starts real weighted three-Meta/three-Data processes; reads `authorized-first-start.bin`, `source-native-marker` and `post-closed-rollback.bin`, writes/reads a new 16 KiB file, then SIGKILLs/restarts the leader and re-reads everything. Cut 45 (namespace 44 / placement 43 / writerlease 45) replayed exactly and the new write applied at 59; `-count=2` PASS 30.504s, ELF `dfa25559...`, retained `/srv/compactfs-xfs/disk4/meta-sr-reverse2-BdCmQ4`. Only tests changed; same-host loopback, cross-host, power loss, 24h, production default and formal performance remain OPEN.

2026-12-10 RAID/EC rebuild ENOSPC: `fs/backend/array_rebuild_enospc_test.go` replaces member 0 in real raid10 and ec(k4,m2) `backend.Local` arrays and injects `ENOSPC` on every replacement part publish during `RunRebuild`. The sidecar persists `failed/Failed=1` with empty cursor/`Processed=0`, the replacement has no commit record, and the failed key stays `ErrArrayUnavailable`; clearing the fault and resuming the same sidecar reaches `complete/Failed=0` with byte-identical readback and clean reopen. `-count=1` 0.19s, `-count=3` 0.688s, race 1.326s. Test-only same-host Local injection; physical full disk, dm EIO, hot-swap, torn write, cross-host, 24h and formal performance remain OPEN. See [record](../docs/array-rebuild-enospc-20261210.md).

2026-12-10 Migration Authority prepare interruption: `cmd/server/migration_authority_interrupt_process_linux_test.go` runs the real product `server migration-authority prepare` and SIGKILLs it after 6,127,616 of 117,473,280 source bytes (1.54–2.72 MiB across repeats). Source and destination are on different isolated disks so `copy_file_range` cannot hide the copy window. The deterministic staging directory retains only the partial hidden temp copy; the destination is absent and the source SHA-256 is unchanged. A blind retry fails closed, operator archival allows the exact command to publish and validate, and rollback/repeated-rollback preserve quarantine. PASS 20.80s, `-count=3` 38.791s, ELF `27fc58b4...`, disk4 source/disk2 destination. Test-only; automatic cleanup/multi-member orchestration and the full migration→HashiCorp→started-rollback→weighted composition remain OPEN. See [record](../docs/migration-authority-prepare-interrupt-20261210.md).

2026-12-10 Deferred native/WAL A/B (neutral): same clean ELF `26f75c13...` at `0ea82fe3`, two paired 10k×4KiB c8 runs, off wall 78.400/77.605 s vs on 76.839/77.341 s (about 1.17% median), p50 48,652→47,698 us, p99 about 89,007→88,125 us, 0 failures/full readback. Near-noise gain, so the opt-in stays default off. The next bottleneck investigation must use block/off-CPU evidence because Data CPU is low while RF3 File.Sync may dominate wall time. See [record](../docs/writepath-deferred-native-wal-ab-20261210.md).
2026-12-10 Authority deferred native/WAL journal: `fs/cluster/authority/native_wal_deferred.go` adds default-off `EnableDeferredNativeWALJournal`, which merges original journal bytes and the final applied cut into one bbolt transaction for explicit weighted `RegisterNativeWALSuffix`/`RegisterNativeRangeWALSuffix` matches. Native Apply/Sync and WAL stage/publish order remain; RAM marks Pending in the deferred window, and the shared `raftApplyMu` prevents snapshot capture over the moving cut. Product `server meta --authority-deferred-native-wal` is default off and fails closed outside weighted pre-consensus. Real SIGKILL replay covers five edges for scalar and deferred; no performance claim until same-ELF A/B. See [record](../docs/authority-deferred-native-wal-journal-20261210.md).
2026-12-10 Write-path CPU profile at clean `4ebfedb4`: [record](../docs/writepath-profile-4ebfedb4-20261210.md) profiles the real 10k × 4 KiB c8 lane (77.610 s, p50 48,652 us, p99 89,888 us, 0 failures). Leader CPU attribution: Raft apply 24.6%, `authority.applyWeightedBatch` 23.2%, bbolt Update 24.8%, Tx.Commit 21.3% (`fdatasync` 14.4%), native range/WAL suffix 9.6%/8.7%, Raft persist 7.2%, JSON 6.7%, GC 18–19%; Data uses only ~0.2 core, so Data is not the bottleneck. Registered native ranges still perform two Authority bbolt transactions (journal + applied), i.e. four commits per whole-file request. Candidate O1 defers the local journal and merges journal+applied into one transaction for explicit weighted native ranges, retaining Raft quorum, native Apply/Sync, lease/fence/CAS and the confirmation edge; it is not implemented and needs SIGKILL prefix proof plus a same-ELF A/B.
2026-12-10 Five-track review and plans at clean `4ebfedb4`: [review](../docs/multiwriter-five-track-review-4ebfedb4-20261210.md) consolidates the lifecycle, array-EIO and direct/session revalidations and orders P1 profile-driven write-path work, P2 HashiCorp switch/rollback rehearsal with fail-closed config validation, P3 RAID/EC short-write/ENOSPC plus bounded 24 h rebuild-write, P4 direct/session 24 h reconnect churn and P5 long/partial network partitions. It adds no production qualification; cross-host, physical power loss, physical RAID/EC, K8s/operator, HSM/KMS, remote audit and formal performance remain externally OPEN.
2026-12-10 Direct/session remaining gates at clean `4ebfedb4`: [record](../docs/direct-session-revalidation-4ebfedb4-20261210.md) re-passes the real supervisor fence/provision failover and client reauthentication lane (`-count=3` 7.680s) plus the Files/RF3 reconnect ESTALE regression (`-count=3` 0.088s, focused race 1.148s). The supervisor test kills the supervisor, requires owned children to exit, blocks serving until fence/provision release, reads back confirmed bytes, commits a new write and asserts durable `AuthEpoch=2`/leader promotion. The reconnect test closes generation-1 orphan plans, rejects old write/publish with `ESTALE`, leaves the baseline unchanged and the orphan out of placement, and commits/reads back a fresh handle. Same-host loopback only; cross-host, power loss, 24h and formal performance remain OPEN.
2026-12-10 RAID/EC two-device EIO revalidation at clean `4ebfedb4`: [record](../docs/array-rebuild-two-device-eio-revalidation-4ebfedb4-20261210.md) re-passes the real loop+dm+ext4 gate for raid10, raid50(6,group3), raid60(8,group4) and ec(k4,m2) in 3.11s. The first member EIO persists `failed/Failed=1` with the retained processed cut, the second EIO (or a dm-forced read-only mount on raid50) leaves it unchanged and another rebuild fails closed; fully failed groups fail reads closed while raid60 reconstructs from two parity and EC from four survivors, failed-group/EC writes commit no records, and clearing both faults resumes the same sidecar to `complete` with byte-identical readback. Same-host kernel EIO only; physical hot-swap, short/torn writes, cache power loss, cross-host, 24h and formal performance remain OPEN.
2026-12-10 Lifecycle revalidation at clean `4ebfedb4`: [record](../docs/multiwriter-lifecycle-revalidation-4ebfedb4-20261210.md) rebuilds the product ELF (`614395c3...`) and re-passes the real HashiCorp four-Meta/three-RF3-Data approval+audit+membership+certificate lifecycle with leader SIGKILL (11.20s) and the four-member migrated started-rollback through AddVoter, cold restart, two coordinator SIGKILL windows, control-only term 5, quarantine, `closed`, post-closed term 6 cut 51 and fence clear (11.06s). The first started-rollback invocation failed only because its required isolated evidence root did not exist. Same-host loopback only; production default cutover, cross-host, power loss, 24h, K8s/operator, HSM/KMS and remote audit remain OPEN.

2026-12-09 Five-track review at HEAD `2ba91fa7`: [docs/multiwriter-five-track-review-2ba91fa7-20261209.md](../docs/multiwriter-five-track-review-2ba91fa7-20261209.md) aligns the HashiCorp production switch, started-rollback lifecycle, write path, RAID/EC online faults and direct/session gates. No new PASS. Next executable step is a current-HEAD 10k product writepath c=1/c=8 rerun plus a default-off group-commit off/on pair; cross-host, physical power loss, 24h and formal performance remain external OPEN items.
2026-12-10 Group-commit domain hints: [record](../docs/multiwriter-authority-group-commit-hints-20261210.md) adds `Authority.TransactBatchHinted` and exact-proof form. Callers declare a conservative domain superset so shared-domain refusal happens before the at-most-once prepare; unhinted callers get the definite conflict. Product create+lease and placement publish use hints. Correctness fix only; group commit stays default off and no throughput claim is made.

2026-12-09 Group-commit product wiring (default off): `server meta --authority-group-commit-window` / `--authority-group-commit-callers` installs the weighted cross-caller proposal coalescer before serving; per-command Apply/Sync/confirmation is unchanged and HashiCorp/paired nonzero windows fail closed. A pre-proposal shared-domain refusal is retried alone against fresh state, so shared-domain callers may yield two proposals. No throughput claim; product A/B remains OPEN. See [record](../docs/writepath-group-commit-wiring-20261209.md).

2026-12-09 Direct client reconnect session handover: [record](../docs/direct-reconnect-session-handover-20261209.md) fixes `Client.reconnect` to close the fenced previous session through the recertified transport before publishing the new generation (bounded idempotent `session.close`, SessionTTL fallback). Real Files/RF3 direct regression covers orphan upload, reconnect generation 2, `ESTALE` old write/publish, old session/plan absence, unchanged baseline mapping, orphan absent from placement, fresh commit and peer readback. Same-host loopback only; cross-host, power loss, 24h and formal performance remain OPEN.

2026-12-09 10k product write-path matrix at `524a6f18`: [record](../docs/writepath-10k-product-matrix-20261209.md) runs two same-host fresh-cluster matrices over 10,000 × 4 KiB files. `batchcmp` three alternating rounds: scalar 73.50 vs K=8 121.87 files/s (1.658x); scalar p50 9.404 ms vs K=8 request p50 31.470 ms (3.934 ms/file). `writepath` c=1 vs c=8 independent SDK processes: 74.74 vs 126.72 files/s (1.695x), c=8 p50 48.652 ms/file, p99 91.686 ms. All measured stages 0 failures and full readback; product ELF `2a9e0402…`. Scalar create-with-lease still crosses three Authority ranges and per-command durability; shared `writerlease` domains prevent cross-caller group commit. Not 100k/1M, 32-writer tail, formal performance, cross-host or power loss.

2026-12-09 Old/current 2×(1k/10k) qualification at `156a34a0`: [record](../docs/old-singlewriter-156a34a0-2x2-qualification-20261209.md) binds a declared 2-round × 1,000/10,000 PASS to legacy `f761ef6e` (single-process Afero) and current `156a34a0` (three Meta + three RF3 Data + one SDK writer; product ELF `3c30ec53…`, client `d4a861c9…`). Report SHA-256 `61c44232…`, wall 1,958.739 s, 22 stages, `success=true`, `errors=[]`; 10k medians create 462.2/7,790.3, write 113.5/1,232.2, append 65.2/1,085.6, stat 1,145.8/879,223.8. `file_record_floor` 687,398, `not_proven`. Same-host loopback, adapter-normalized; not 3 rounds, 100k/1M, cross-host, power loss or formal performance.

2026-12-09 Four-member started-rollback under real systemd units: [record](../docs/migrated-started-rollback-systemd-20261209.md) runs the full process set as product ELF under `systemd-run --property=Type=exec --collect` when `CPFS_META_SYSTEMD_SUPERVISOR=1`: initial three Meta + `meta-4` + three RF3 Data, four control-only copies and the post-`closed` full restart. `-count=2` PASS 12.92/12.42s (25.361s); each run has 18 unit starts over 11 unique units, all `ppid=1`; non-systemd PASS 11.29s. The operator snapshot rediscovers the post-drain leader. Same-host systemd only; not K8s/operator, cross-host, power loss, 24h or formal performance.

2026-12-09 Membership approval leader-change negative: [record](../docs/meta-membership-approval-leader-change-20261209.md) adds a process-local store test and a real four-Meta/three-RF3-Data product extension under `CPFS_META_MEMBERSHIP_APPROVAL=1`. A two-principal token for plan revision 2 issued by the old leader is rejected by the replacement with `unknown or already used`, `authority.membership.config` stays at revision 1, and the token remains invalid after the killed process restarts and catches up. `-count=3` PASS 32.803s, retained 8.83s, binary `ca48177f...`, root `/srv/compactfs-xfs/disk4/compactfs-hashicorp-membership-2427334315`. Same-host loopback only; distributed dual control, HSM/KMS, remote audit, K8s/operator, cross-host and power loss remain OPEN.

2026-12-09 Five-track review at HEAD `156a34a0`: [review and execution plan](../docs/multiwriter-five-track-review-156a34a0-20261209.md) records no new PASS. It keeps the production composition of HashiCorp approval/audit/certificate/started-rollback and the leader-change token negative OPEN; started-rollback external-systemd/>4 members/cross-host/power loss OPEN; write-path 10k/8/32-writer and 100k/3-round OPEN; RAID/EC physical EIO/hot-swap/torn-write and bounded long-steady OPEN; direct/session client-level ESTALE recovery and 24h retention OPEN. The ordered next steps are the running old/current verifier, approval-token leader-change rejection, started-rollback under real systemd, K=8 10k/8-writer, bounded RAID/EC long-steady and client-level direct/session evidence.

2026-12-09 Product K=8 deferred-grant A/B: real three-Meta/three-RF3-Data product processes, `batchcmp` at 1,000 files and one writer, three paired fresh-cluster rounds on disk4. Control `1c49bf16...` built from `d361b24b` vs candidate `72d88d60...` from HEAD: median 228.03→255.22 files/s (+11.92%), p50 34.745→30.853 ms, p99 38.362→35.440 ms; scalar lane flat. Zero failures, full readback, RF3 correlation passed. Same-host loopback diagnostic; 10k/100k/1M, 32-writer tails, cross-host, power loss and formal performance remain OPEN. See [record](../docs/writepath-deferred-grants-product-ab-20261209.md).

2026-12-09 Meta membership approval process lifecycle: the real four-Meta/three-RF3-Data product test now runs `CPFS_META_MEMBERSHIP_APPROVAL=1`, injects a second admin identity into every Meta config before startup, and approves add/remove/plan r2/r3/r4/certificate through two distinct principals. `-count=3` PASS 28.749s, retained run 8.25s, binary `2701df25...`, root `/srv/compactfs-xfs/disk4/compactfs-hashicorp-membership-3497624031`. Same-host loopback only; cross-host, power loss, K8s/operator and HSM/KMS remain OPEN. See [record](../docs/meta-membership-approval-process-20261209.md).

2026-12-09 Meta membership approval: `cmd/server/meta_authority_approval.go` owns a per-process two-principal approval store bound to `{action, plan digest, target, evidence digest}`. `server meta --membership-approval=required` makes plan/certificate/add/remove mutations consume a one-use token issued by `authority.membership.approve`; the store is bounded and restart discards pending/tokens, forcing re-approval. `server membership-approve` is the operator CLI and `membership-certificate` carries `--approval-token`. This is not distributed dual-control consensus, HSM/KMS policy, remote audit or K8s/operator. See [record](../docs/meta-membership-approval-20261209.md).

2026-12-09 FOUR-MEMBER MIGRATED STARTED-ROLLBACK: `TestMetaMigratedHashiCorpStartedRollbackProcesses` starts from the real migrated three-member target, adds meta-4 through the real admin RPC, cold-restarts four product Meta plus three RF3 Data, then runs prepare/fence/begin → target stop+proof with two coordinator SIGKILL windows → four whole-root control copies → four control-only processes → quarantine → End `closed` → full Meta restart from control roots → exact fence clear → pre-cut read/new write and ended-token absence. The immutable `hashicorp-target.json` stays three members; a canonical version-2 derived target plus byte-exact membership-plan SHA carries four. Product fix: control-only startup accepts a plan-added fence-install source via `hashicorpControlSourceMember`. Normal PASS 10.70s/11.23s, race PASS 52.29s; binaries `d73bb3ff…`/`38393e52…`; roots `mw-addvoter4-startedrb4-20261209/run12-14`. Same-host loopback; cross-host, power loss, 24h, K8s/operator and formal performance remain OPEN. See [record](../docs/migrated-started-rollback-four-member-20261209.md).

2026-12-09 HashiCorp Raft mTLS certificate rotation: `utils/hashicorpraft/membership.go` owns plan v2 `peer_certificate_sets`, canonical digest/successor overlap validation and the v2 builder; `utils/hashicorpraft/transport.go` owns the atomic leaf+hello snapshot, per-member pin sets and `installLocalCertificate`; `utils/hashicorpraft/node.go` exposes `Node.InstallLocalCertificate`; `cmd/cluster/raft.go` maps v2 plan sets into startup `SecureTransport.PeerCertificateSets`. Real three-Node in-process loopback mTLS covers concurrent rotation, old-cert window and rejection after new-only plan; a real three-child-process loopback extension covers leaf rotation in each child, server-leaf inspection, SIGKILL of the leader, replacement commit and old-certificate dial rejection. No wire, volume or Sync format change. Runtime admin RPC/CLI, cross-host, physical power loss, 24h and formal performance remain OPEN. See [record](../docs/hashicorp-certificate-rotation-20261209.md).

2026-12-09 K=8 COLD-SLOT PLACEMENT PRIME: `fs/cluster/placement/prepare_batch.go` adds `Store.PrimePrepareVolumes(ctx, []PrepareVolumeRequest)`: it hashes each upcoming key with the exact `allocateVolume` slot function, seals full active volumes under `VolumeExpected`, creates one volume per needed slot, and commits all seal/create mutations in one placement batch range (one bbolt ApplyBatch Tx + Sync). It reserves capacity only; every file's scalar `Prepare` still owns its upload/attempt ID, reservation, lease/fence/epoch/CAS and every publication still owns its RF3 receipts and `durable_closed`. Pre-proposal validation/capacity/geometry refusal returns `ErrPrimeUnsupported` (no mutation); post-proposal errors stay errors; `<=1` mutation is a no-op. `fs/cluster/files/direct_begin_prepare_batch.go` calls it for K>1 before the per-item loop. The old attribution `placement-tx/file≈1.004` was a fixture missing production `RegisterNativeBatch("placement", ...)`; corrected K=8 steady is about 0.16 placement-tx/file. Matched single-writer cold 64-slot A/B: 201.7→212.7 files/s median (+5.45%), placement-tx 0.371→0.191; warm 256x and 8-writer lanes show structural Tx reduction only, no throughput claim. No wire/volume format change. Same-host fixture only; product multi-process, cross-host, power loss, 24h and formal performance remain OPEN. See [record](../docs/writepath-placement-prepare-prime-20261209.md).

2026-12-09 DIRECT/SESSION PENDING PUBLISH RANGE × LEADER KILL: `TestMetaDirectPublishCommitPendingRangeSurvivesLeaderKill` holds a real direct writer after `direct.begin`→`prepare`→three verified RF3 receipts but before the combined `direct.publish_commit` range commits. Two follower append relays drop the exact append binding the run's chunk raw hash; the old leader retains placement+namespace+writerlease v3 release only in its local Raft log and is SIGKILLed. The replacement discards the uncommitted range, keeps the baseline byte-identical, rejects old begin/commit/publish_commit with EBADF, clears the old lease (0 leases), returns ESTALE for the old published plan, and grants Fence=2 to a fresh writer that commits and reads back before the old lease expiry. Product ELF SHA-256 `83382408…`; focused PASS 3.49s, `-count=3` 3.29/3.47/3.37s, race 3.70s, cmd/server 52.163s; roots `mw-direct-pending15/16/17-20261209`. Test-only; same-host loopback, not cross-host, power loss, 24h or formal performance. See [record](../docs/direct-publish-commit-pending-leader-change-20261209.md).

2026-12-09 Data bounded admission queue: `fs/cluster/data/server.go` and `forward.go` now share `acquireAdmission`, with `AdmissionWait` (default 2s) and `AdmissionQueue` (default 4096). A full slot set enters a bounded FIFO waiter queue instead of an immediate 503; expiry/queue-full still returns the definite pre-admission `ErrBusy` before reading the body, taking the object lock or touching staging, so `IsCapacityBusy` retry remains valid. At the production 16-slot Data default the whole-file K=8 benchmark went from failing 4 lanes at 8 writers / 25 at 32 writers to passing all cells; 32-writer off repeats measured 260.1/271.6/284.7 files/s. v4 showed no throughput win and a worse 32-writer p99 in this matrix. Test-only benchmark knob `CPFS_WHOLEFILE_BENCH_DATA_CONCURRENCY` selects the slot count. Same-host fixture only; cross-host, power loss, 24h and formal performance remain OPEN. See [record](../docs/data-admission-queue-20261209.md).

2026-12-09 HashiCorp systemd supervisor: `cmd/server/meta_external_supervisor_process_test.go` gains `CPFS_META_SYSTEMD_SUPERVISOR=1`, launching every product Meta/Data member as a real systemd transient unit (`systemd-run --property=Type=exec --collect`, `systemctl kill/stop`). The helper asserts each MainPID is reparented to PID 1 and records unit/MainPID/ppid/InvocationID lines. The real three-Meta/three-RF3-Data serving-drain lifecycle passes `-count=3` 6.87/7.68/5.86s (20.420s), covering follower-forwarded begin, drain EBUSY, leader SIGKILL, term+1 replacement, same-root catch-up, second SIGKILL, both legal election outcomes, exact End and reactivation. Test-only; no wire/format/Sync/RF3/Lease change. Same-host systemd is not Kubernetes/operator, dual-control approval/audit, certificate rotation, cross-host, power loss or formal performance. See [record](../docs/authority-hashicorp-systemd-supervisor-20261209.md).

2026-12-09 Added [writepath-capacity-busy-budget-20261209.md](writepath-capacity-busy-budget-20261209.md): `putReplica`'s exact pre-admission `503`+`ErrBusy` retry budget rises from 10 (~1.9s) to 30 bounded jittered attempts (~6.5s). The clean 32-writer × K=8 v4 lane that failed at batch 0/writer 26 now passes; a matched off/v4 single 64x run gives 270.0 vs 262.3 files/s and p99 179.3 vs 205.7ms, so this is a saturation-resilience fix, not a throughput claim. Only pre-admission capacity refusals are retried; RF3, receipts, lease/fence/CAS, Sync and formats are unchanged. Same-host fixture only; cross-host, power loss, 24h and formal performance remain OPEN.

2026-12-09 RAID/EC rebuild record-replica fault: `TestArrayRebuildCommitRecordFaultFailsClosedAndResumes` uses real `backend.Local` raid10 and ec(k4,m2) members; after replacing member 0 it injects EIO only into that member's commit-record write while superblock/parts succeed. `RunRebuild` persists `failed/Failed=1` with empty cursor and no processed keys, sibling record exists but `Stat` fails closed; clearing the fault resumes the same sidecar to `complete/Failed=0`, all nine record copies converge (eight live + one tombstone), payloads read back and reopening remains consistent. `-count=3` 0.662s, focused race 1.341s, package 16.000s. Test-only same-host evidence; physical EIO/hot-swap/torn write, cross-host, power loss and formal performance stay OPEN. See [record](../docs/array-rebuild-record-replica-eio-20261209.md).
2026-12-09 Writerlease v4 K=8 A/B: matched disk2 three-voter/three-Local fixture at product `6754e896`. 8 writers off 299.1/305.0 files/s with 0.676/0.668 proposals/file; v4 batch 308.2/320.5 with 0.588/0.610 proposals/file, p99 47.1→45.9 ms; entries/file stayed ~2.7 because the metric counts Raft log entries, not commands in the range. 32 writers off 274.3/283.5; v4 first 273.8 then failed with `data service capacity exhausted` in 9 lanes, so the 32-writer cell remains OPEN and no throughput claim is made. Directional same-host diagnostic only. See [record](../docs/writepath-release-batch-v4-20261209.md).
2026-12-09 RAID/EC 100k parallel rebuild ROW: source `de834d07`, disk4 one-run matrix with 4 writers / 8 setup workers / 8 rebuild workers. raid10 rebuild 210.20s, ec(k4,m2) 357.00s; both 100,000/100,000 repaired, Failed=0, empty pending, 200,000 objects per layout read back byte-identically; total wall 760.548s. The earlier 100k EC `seed/076164` missing-part failure did not reproduce and remains retained as unexplained negative. Same-host directory replacement only; physical faults, cross-host, power loss and formal performance remain OPEN. See [record](../docs/array-rebuild-sustained-bench-20261209.md).
2026-12-09 array rebuild CLI workers: `array rebuild --rebuild-workers 1..32` maps to `ArrayRebuildOptions.Workers`; real RAID5 CLI replacement completes 17/17 with failed=0 and full readback at workers=4, invalid 33 rejected. Diagnostic concurrency only; acknowledgement/Sync/volume format unchanged.
2026-12-09 Parallel RAID/EC rebuild: `ArrayRebuildOptions.Workers` (0..32) repairs a bounded key window concurrently while advancing only the successful prefix, and large scans publish about 100 durable checkpoints. `backend.Local.List` hides private `.compactfs-put-*`/`.compactfs-import-*` staging files, and `Array.initializeMember` serializes replacement initialization; this fixes a real EC workers=8 rebuild failure where concurrent writer staging files were rejected as foreign. Disk4 5,000-object single-run diagnostic: raid10 15.05→10.37s, ec(k4,m2) 27.78→17.58s, both complete/Failed=0 with all objects read back. Same-host directory replacement only; physical faults, cross-host, power loss and formal performance remain OPEN. See [record](../docs/array-rebuild-sustained-bench-20261209.md).
2026-12-09 Post-commit range domain membership: `PostCommitProof.RangeDomainSequence` exposes the last exact sequence of each domain recorded by the ordered batch cut. Replica namespace confirmation now accepts membership in that range instead of requiring the namespace command to own the physical tail, so a fused writerlease v4 suffix no longer forces a redundant full barrier/native Sync. `postCommitRangeMatches` still requires the exact Raft range, head hash and every recorded `DomainApplied` watermark. The real fused SIGKILL matrix covers all four boundaries (12/12 subtests, 14.94s) with cold replay and zero leases; same-host process evidence only. See [record](../docs/writepath-release-batch-v4-20261209.md).
2026-12-09 Writerlease v4 batch release in the fused publish range: `writerlease.RelocatableReleaseBatchPayload` emits journal version 4 with one common fence, `epoch=0` and 2..64 exact targets; apply validates every target before removing any, treats missing tokens as satisfied, never advances the writerlease epoch/fence and sets `applied=sequence`. `ServerConfig.FusedReleaseBatch` lets a K-file final range become `placement×K, namespace×1, writerlease×1` (K=8: 17→10 commands) with one ordered Authority completion; K=1 stays v3 and failures fall back to per-lease v3 then asynchronous cleanup. `Authority.RelocatableReleaseBatchReady` requires an all-voter v3+v4 capability barrier and is wired in the product Meta assembly. Real three-voter/three-RF3 Local tests cover batch removal, zero state on altered targets, K+2 payloads and fallback. The product `MetaServer.Run` K=8 gate now measures create `namespace×1+writerlease×8`, seven existing volume-accounting placements, final `placement×8+namespace×1+writerlease v4×1`, 26 commands/18 Authority Tx and 8/8 readback (`-count=3`); this corrects the earlier 19/21 theoretical count. No wire/Sync/RF3/volume change; native crash-prefix and 8/32 A/B remain OPEN. See [record](../docs/writepath-release-batch-v4-20261209.md).
2026-12-09 HashiCorp effective membership projection: `MembershipMember` now has optional digest-bound `PeerNodeID`/`Incarnation`/`Epoch`; `server membership-plan --member-identities` fills them for added voters. `cmd/cluster.resolveHashiCorpPeerNodeID` and `authority.validateHashiCorpTargetManifestForRuntime` use the live plan as the effective voter set, accepting a plan-only member only with a complete identity while every retained target-manifest member must match address/identity/certificate pin; `hashicorpSnapshotPeersIfPresent` covers all planned voters. `Node.Open`/`InstallMembershipPlan` refresh the FSM snapshot-producer map. This closes the migrated-target assembly/preflight blocker, not a real four-member cold restart. See [record](../docs/hashicorp-effective-membership-projection-20261209.md).
2026-12-09 Direct/session fencing after dynamic membership: the real four-Meta/three-RF3-Data product lifecycle now holds a direct writer lease across an AddVoter and leader SIGKILL. With a published-but-uncommitted 4 KiB RF3 object and Fence=1/Epoch=6, the replacement leader rejects the old session's begin/commit/publish_commit with EBADF, reports zero old leases, returns ESTALE for the old plan, and grants Fence=2 with a verified mapping; the restarted old leader catches up before an online plan r2, RemoveServer meta-3 and a second three-voter leader SIGKILL. PASS 7.48s single, 7.77/9.49/7.40s `-count=3`, binary `534a98d4...`, disk4. Test-only; cross-host, power loss, 24h, production supervisor and formal performance remain OPEN. See [record](../docs/hashicorp-membership-direct-session-fencing-20261209.md).
2026-12-09 HashiCorp online membership plan install: `Node.InstallMembershipPlan` validates cluster/group/bootstrap/local-voter identity, exact revision successor and complete mTLS pins, fsyncs `membership-plan.json`, then atomically replaces the live authenticated transport route/pin tables and configuration-log plan authorization. Admin-only `authority.membership.plan` is a local per-process mutation (not leader-only); every current voter must install the same revision before AddVoter/RemoveServer. Real four-Meta/three-RF3-Data product run: plan r1 bootstrap3 -> AddVoter meta-4 -> online plan r2 on all three survivors without restart -> stop then-current leader meta-3 -> RemoveServer -> 32 KiB write/read -> leader SIGKILL -> replacement write/read -> old leader catches up, PASS 5.72s, binary `534a98d4...`, disk4. Existing-member certificate hot rotation, post-membership snapshot/restore, cross-host, power loss, 24h, production supervisor and formal performance remain OPEN. See [record](../docs/hashicorp-membership-online-plan-install-20261209.md).
2026-12-09 HashiCorp planned membership reaches the product path: canonical plan flags, plan-authoritative mTLS pins, `authority.membership.config|add|remove` admin RPC, and a real four-process product lifecycle (3-voter bootstrap -> join/AddVoter meta-4 -> rolling plan r2 -> RemoveServer meta-3 -> leader SIGKILL -> continued writes), PASS 5.66s on disk4. Plan CLI/online pin rotation, cross-host and power loss remain OPEN. See [record](../docs/hashicorp-membership-plan-20261209.md).
2026-12-09 HashiCorp planned membership v1: `utils/hashicorpraft/membership.go` adds `membership-plan.json` (bootstrap digest, revision/previous digest and members, target voters, optional mTLS pins), `Node.AddVoter`/`RemoveServer`/`Configuration`, and join-without-bootstrap. The configuration log store accepts only plan-history configurations; actual membership changes still require Raft config entries. In-process three-node add/remove/restart and plan-negative tests pass; product CLI/RPC wiring, online pin install, real process/SIGKILL drill, cross-host and power loss remain OPEN. See [record](../docs/hashicorp-membership-plan-20261209.md).
2026-12-09 Five-track review at HEAD `28f98d40`: [docs/multiwriter-five-track-review-28f98d40-20261209.md](../docs/multiwriter-five-track-review-28f98d40-20261209.md) is review/plan only, no new PASS. It keeps HashiCorp dynamic membership/production supervisor, started-rollback operator composition/>3 members, write-path fixed cost/product profile, RAID/EC 100k bounded audit and physical faults, and direct/session dynamic-membership/24h/cross-host gaps OPEN. Next: versioned membership plan + engine-side AddVoter/RemoveServer + real add/remove drill.
2026-12-09 Serving-drain server-side follower forwarding: `cmd/server/meta_serving_drain_forward.go` lets any Meta receive begin/begin_under_migration/end; a follower resolves the applied Authority LeaderID/Term through the static consensus member table and sends one internal `authority.serving_drain.forward` RPC (meta role only, exact leader/term validation, no retry), so the leader executes the real Files quiesce barrier. An explicit `--server` is now a single exact target; without it the existing status probe/leader discovery stays. Real RPC tests cover begin/end, stale term and admin misuse; the real HashiCorp three-Meta/three-RF3-Data lifecycle passes `-count=3` 8.00/7.05/6.37s with all three begins forwarded from a follower through SIGKILL, replacement, exact End and reactivation. No Authority/FSM/wire/volume/Sync/RF3/Lease change. Dynamic membership, production supervisor, cross-host, power loss, 24h and formal performance remain OPEN. See [record](../docs/authority-serving-drain-follower-forwarding-20261209.md).
2026-12-09 HashiCorp operator snapshot × control-only recovery fix: `fs/cluster/authority/raft_fsm.go` now accepts a startup snapshot whose Raft index is above the durable FSM watermark only when its application cut, journal prefix, migration fence/control, deletion fence and serving drains exactly match the durable local state. This covers HashiCorp no-op/configuration indexes without advancing the Authority cut, rewriting the stopped root or relaxing control records. The real three-process product started-rollback lifecycle now creates an operator snapshot before stopping targets (generation=2, index=314, term=4, SHA-256 `69dd031e…`) and still reaches `closed` (PASS 11.82s, control leader meta-3 term 5). Same-host loopback; cross-host, power loss, 24h and formal performance remain OPEN. See [record](../docs/authority-hashicorp-snapshot-control-only-20261209.md).
2026-12-09 Started-rollback owner-proof product retry: `TestMetaInitializationTransitionProductRolloutProcesses` now re-runs the real `server migration-rollout started-rollback-owner-proof` after the checkpoint reaches `target_stopped`; with all target Authority writers stopped the command recovers offline, leaves the retained proof SHA and checkpoint `ProofSHA256` unchanged, then completes control copy/quarantine/End to `closed` (PASS 10.72s, term 5). Test-only; same-host loopback, cross-host/power-loss/24h/formal performance remain OPEN. See [record](../docs/started-rollback-owner-proof-product-retry-20261209.md).
2026-12-09 Scalar whole-file coalescing concurrent dispatch: `fs/cluster/files/whole_file_coalescer.go` now dispatches distinct `(parent, generation)` groups concurrently within one window while a reference-counted gate serializes the same key; per-window dispatch completion preserves K=8 batching. Disk4 three-voter/Local single-run A/B at 25 µs: 8 writer 216.7→217.1 files/s (proposals 0.4219→0.4043), 32 writer 213.3→225.9 (+5.9%, proposals 0.4482→0.3999, meta-commits 0.3252→0.2646), but 32-writer p99 190.9→216.1 ms. The naive unbounded variant is recorded as rejected (8 writer 174.5, 32 writer 206.3). No wire/format/Sync/RF3/Lease change; 32-parent product, 10k/100k, cross-host, power loss and formal performance remain OPEN. See [record](../docs/writepath-coalesce-concurrent-dispatch-20261209.md).
2026-12-09 Remote scalar whole-file coalescing defaults to 25 µs auto: remote mount/blk profiles now install `option.WholeFileCoalesceConfig{Window: 25µs, MaxItems: 8}` unless `--client-whole-file-coalesce=off`; `auto`/`on` treat a zero window as 25 µs, local profiles without a remote endpoint install nothing, and non-mount/blk commands still reject the parameter. Controlled disk4 fixture A/B at 25 µs: 1 writer 70.25→70.41 files/s, 8 writers 104.6→219.4 (proposals 2.283→0.410/file), 32 writers 107.9→206.5; product SDK diagnostic (dirty tree, separate fresh clusters) c=8 152.6→181.0 files/s with p99 95.4→62.9 ms, c=1/2 0.92/0.91 on unpaired clusters. FUSE chunked writes and cross-Client aggregation are unaffected; 10k/100k at 25 µs, cross-host, power loss and formal performance remain OPEN. See [record](../docs/writepath-coalesce-default-20261209.md).
2026-12-09 RAID/EC rebuild-window sustained-write benchmark: `BenchmarkArrayRebuildSustainedWrite` exercises real `backend.Local` raid10 and ec(k=4,m=2) with 1,000 seeded plus 1,000 concurrent objects and a background rebuild. On disk4 the 4-writer run measured 836.3 concurrent files/s for raid10 (rebuild 3.156s) and 580.9 for EC (rebuild 5.945s), both `complete/Failed=0`, with 2,000/2,000 byte-identical readbacks per layout. Test-only diagnostic on one host; physical EIO, hot-swap, torn write, cross-host, power loss, 24h and formal performance remain OPEN. See [record](../docs/array-rebuild-sustained-bench-20261209.md).
2026-12-09 Five-track re-run at c79a24b0: the current product ELF (`dde914d9…`) re-passed HashiCorp external-supervisor serving drain (6.39s), full started-rollback (8.07s), RAID/EC online-fault `-count=3` (1.657s) and direct/session HashiCorp iptables isolation (8.44s, old session EBADF/fence 2→3/ESTALE/native admission rejection). These are same-host scoped re-runs, not new cross-host or power-loss evidence. See [record](../docs/multiwriter-five-track-head-c79a24b0-20261209.md).
2026-12-09 Serving-drain CLI leader discovery: `cmd/server/serving_drain.go` now derives begin/end candidates from `Config.MetaServers` when `--server` is omitted, probes the read-only `authority.serving_drain.status` on each seed, and sends the single mutation to the unique highest-term leader. Equal-term leaders with different NodeIDs fail closed; an explicit `--server` stays exact and `status` stays a local applied view. `TestServingDrainCLIFollowsReportedLeaderOnce` uses two real RPC servers (status-only follower + real weighted Authority leader) for begin and end. cmd/server 50.271s, focused race 1.287s. Operator-side discovery only; server-side forwarding, production supervisor, dynamic membership, >3 members, cross-host, power loss, 24h and formal performance remain OPEN. See [record](../docs/authority-serving-drain-leader-discovery-20261209.md).
2026-12-09 Fused-release A/B diagnostics: `BenchmarkDirectWholeFileConcurrentWriteLanes` gained test-only `CPFS_WHOLEFILE_BENCH_PRODUCT_RANGE` and `CPFS_WHOLEFILE_BENCH_FUSED_RELEASE` switches. Same commit/disk4 fixture, three voters + three RF3 Local, 64x×2: 8 writer off 105.9/109.3 files/s with 2.271/2.279 proposals and 4.271/4.279 entries, on 107.3/111.4 with 2.006/2.006 and 5.006/5.006; 32 writer off 107.9/112.0 with 2.273/2.272 and 4.273/4.272, on 112.8/115.0 with 2.007/2.007 and 5.007/5.007; meta commits 2.000/syncs 3.000 unchanged. The release proposal is gone but exact per-file v3 entries replace the coalesced release entries, so total commands and throughput are not improved beyond noise. No net performance claim; product multi-process A/B and crash-prefix tests remain OPEN. See [record](../docs/writepath-fused-release-publish-20261209.md).
2026-12-09 Fused relocatable release in the publish range: `fs/cluster/files.ServerConfig.FusedRelease` lets the single-file and K-file combined publish paths append exact writerlease v3 release payloads after the namespace command, so `placement×K, namespace×1, writerlease×K` is committed by one `RegisterNativeRangeWALSuffix` Authority completion. A success uses `dropLeaseCommitted` to delete the local lease, release prepared objects and return the cleanup permit without a second release proposal; a missing capability, encoding error or any non-fused path keeps the original `dropLease` worker. Real three-voter + three RF3 Local fixture: single final range has 3 payloads, three-file batch 7, `DomainApplied[writerlease]` equals the final tail, active/local leases and cleanup permits are zero, and every payload reads back; `FusedRelease=false` keeps 2 payloads and the old path. Product `cmd/server` registers both native patterns and injects the all-voter capability gate; the journal-shape test uses the real `MetaServer.Run`. No 8/32-writer A/B at this commit, so no throughput claim; cross-host, power loss, 24h retention and formal performance remain OPEN. See [record](../docs/writepath-fused-release-publish-20261209.md).
2026-12-09 Shared native prefix and multi-command native runs for mixed ranges: `RegisterNativeRange` and `RegisterNativeRangeWALSuffix` may register the same exact native sequence in either order, while a mismatched first-domain prefix still fails. The mixed apply now derives `split` from the trailing contiguous WAL run instead of the number of native domains, fixing K>1 batch-close ranges where several placement commands belong to the native prefix (previously the extra placement command was staged as writerlease and failed with `unsupported writerlease event`). Real matcher tests cover both registration orders and a 3×primary+suffix+2×WAL range; no wire, volume, Sync or Raft change. See [record](../docs/authority-native-range-wal-suffix-20261209.md).
2026-12-09 Relocatable-release all-voter capability gate: `fs/cluster/authority/writerlease_capability.go` advertises `compactfs.writerlease.relocatable-release` v1 independently of the migration-fence capability set and exposes `Authority.RelocatableReleaseReady`, which requires a stable weighted leader and a fresh `AllVoterRequiredCapabilitiesBarrier` from every positive-weight voter. A positive probe is cached by term+activation; failures retry. Real three-voter fixture hides one follower → false with no Raft append, restores → true, kills the leader with a voter still down → replacement false despite quorum, restarts/rejoins it → true; followers always false. No product emitter yet, so proposals/file and throughput are unchanged. See [record](../docs/authority-relocatable-release-capability-20261209.md).
2026-12-09 writerlease relocatable release primitive: `fs/cluster/writerlease/relocatable_release.go` adds journal event v3, encoded by `RelocatableReleasePayload(record)`. Apply removes exactly the named record with the current fence and exact owner/record epoch, sets `applied=sequence`, and deliberately does not advance the domain epoch or fence; replay is idempotent, malformed/stale events change no state. No product path emits it yet: fusing the create-lease release into the `placement + namespace` publish range needs a whole-cluster version gate, a three-domain native range and committed/Pending crash-prefix proofs. Proposal count is unchanged. See [record](../docs/writerlease-relocatable-release-primitive-20261209.md).
2026-12-09 Create-with-lease cleanup coalescing: `fs/cluster/files/lease_cleanup.go` holds the first queued create-with-lease release for at most 25ms and only while another create still owns a cleanup permit (`releaseDurableLeaseMode`), so sibling abandoned/adopted tokens share one exact-token `ReleaseBatch`; ordinary `direct.begin`/append releases and lone creates still dispatch immediately, and the write acknowledgement never waits. Deadline, expiry, fence, CAS, RF3, Sync, wire and volume format are unchanged. Isolated disk4 three-voter/Local 8×64 A/B: 94.60/98.37→101.1/106.7 files/s with proposals 3.006→2.285/2.279 and entries 5.006→4.285/4.279 per file (2.000 commits / 3.000 syncs unchanged); 32 writers 104.5/107.8 files/s. The release still is its own proposal; fusing it into publish needs a relocatable writerlease event and a crash-prefix proof. Same-host fixture only. See [record](../docs/writepath-create-lease-cleanup-coalescing-20261209.md).
2026-12-09 Scalar coalescing 10k product evidence: `benchmark-multiwriter.py --profile coalesce --coalesce-files 10000` ran four 10,000-file cells at clean `40e724ab` on disk4 (off/on separate clusters). Off 107.78/142.48/156.21/159.72 files/s; on (200 µs, max 8) 97.01/127.25/145.78/207.30 (0.90/0.89/0.93/1.30x), c=8 p99 116.3→89.9 ms; every cell 10,000 `durable_closed` and full readback. Only high-concurrency same-parent shapes gain, so the lane stays default-off. See [record](../docs/writepath-coalescing-product-ab-20261209.md).
2026-12-09 Authority mixed range kernel: `fs/cluster/authority/native_range_wal_suffix.go` adds `RegisterNativeRangeWALSuffix(nativeDomains, walDomain)` for a complete native domain range followed by a contiguous WAL-only batch run. Registration is weighted-only, pre-consensus and immutable; the native pattern keeps its original Apply/Sync, the WAL tail is staged only after every native callback, and one Authority completion advances both Applied prefixes before publishing staged RAM. Real bbolt fixture K1/K8/K62: opted-in range uses 2 Authority transactions versus 5 on the scalar path, native DBs each one transaction, original journal bytes unchanged; native failure publishes no prefix, WAL stage/completion failure publishes the native prefix and replays the tail scalar. No product caller yet; proposals/file and throughput are unchanged. See [record](../docs/authority-native-range-wal-suffix-20261209.md).
2026-12-09 Writerlease v3 satisfied semantics: an absent exact token is now a satisfied no-op that only advances `applied` and touches neither the lease map nor the domain fence/epoch; a token whose ID still exists under a different owner/epoch/fence (including random-ID reuse after a fence advance) stays `ErrStale`, and an event fence ahead of the local fence is rejected. This makes an exact release safe inside a later ordered publish range after leader change/fence advance. New `TestRelocatableReleaseTreatsAbsentOrFencedRecordAsSatisfied`; package 13.588s, focused race 1.035s. No emitter yet, so proposals/throughput are unchanged. See [record](../docs/writerlease-relocatable-release-primitive-20261209.md).

2026-12-09 Kernel-FUSE mount baseline: `scripts/benchmark-multiwriter.py --profile fuse` uses `scripts/fuse-writer.go` to drive one product mount process over the real three-voter/three-RF3 cluster with c=1/2/4/8 independent POSIX processes (`O_EXCL`+`Write`+`Sync`+`Close`, 1,000×4 KiB per cell, full readback). Clean `34fbc450` on disk4: 64.73 / 107.73 / 113.35 / 113.13 files/s, p50 15.4 / 18.4 / 35.2 / 70.4 ms, p99 18.0 / 22.6 / 39.6 / 76.3 ms, throughput flat from c=4. It is not a coalescing A/B: `export/fuse`/`fs/core` writes are chunked `WriteAt`, not `Client.CreateDataWriteClose`, so the profile rejects coalescing flags and FUSE-side whole-file aggregation remains a deferred-create protocol design. See [record](../docs/writepath-fuse-mount-baseline-20261209.md).

2026-12-09 Scalar whole-file coalescing: `fs/cluster/files/whole_file_coalescer.go` adds an opt-in per-`Client` immediate batching lane (`EnableWholeFileCoalescing`) that groups concurrent `CreateDataWriteClose` calls onto the existing `CreateDataWriteCloseBatch` K<=8 create/prepare/publish protocol. It adds no server method, wire field, volume format or capability; each request keeps its own session/handle, lease/fence/epoch/CAS, descriptor, receipts and `durable_closed`, and the lane is off by default. Diagnostics: disk4 real three-voter/Local A/B 8 writer 90.37→187.3 files/s with proposals 3.006→0.387/file; 32 writer 95.42→162.9. Tests: `whole_file_coalescer_test.go` plus the bench env `CPFS_WHOLEFILE_BENCH_COALESCE`. See [record](../docs/writepath-scalar-coalescing-20261209.md).
2026-12-09 Five-track review at HEAD acfed92a: [docs/multiwriter-five-track-review-acfed92a-20261209.md](../docs/multiwriter-five-track-review-acfed92a-20261209.md) records the current source/proof map and OPEN boundaries for the HashiCorp production switch, started-rollback lifecycle, write-path P0 scalar coalescer, RAID/EC online faults and direct/session gates. Plan touches fs/cluster/files (whole-file/batch client), fs/meta (prepared_create_batch), fs/cluster/authority (transact_batch, group_commit) and fs/cluster/placement (apply_batch, transaction); no code or wire/volume change yet.
2026-12-09 Files retirement ACK hold: `fs/cluster/files.Server` adds `HoldRetirement`; `beginMetaServingDrain` registers before applying a serving-drain record and releases after `cluster.RPCResponseWritten(ctx)` or connection end, while `Files.Close` waits for outstanding holds before cancelling RPC. This closes the external-supervisor `record applied / CLI EOF` window without changing generic `RPCServer.Close`. External-supervisor normal/race lifecycles pass; no wire/volume/Sync/RF3/Lease change. See [record](../docs/files-retirement-ack-hold-20261209.md).
2026-12-09 External supervisor for HashiCorp serving drain: `cmd/server/meta_external_supervisor_process_test.go` adds a test-owned supervisor process that owns the real product Meta children. The parent talks JSON `start/kill/restart/shutdown`; the helper performs SIGKILL/SIGTERM and reap, and the parent keeps only a PID+start-time shadow. The three `hashicorp-raft` Meta + three RF3 Data product lifecycle passes normal `-count=3` 20.049s. A race run exposed an applied-drain / lost-ACK EOF, closed by the ACK-hold entry above. Test-only, same-host; production supervisor, cross-host, power loss, 24h retention and formal performance remain OPEN. See [record](../docs/authority-hashicorp-external-supervisor-drain-20261209.md).
2026-12-09 Rebuild × online member fault × sustained writes: `TestArrayRealLocalOnlineFaultWritesDuringRebuild` combines a background rebuild into an empty member 0 with member 2 detached and declared unavailable on real `backend.Local` directories. RAID10 proves fail-closed writes selecting m2 and successful concurrent writes independent of it; EC proves fail-closed plus `pending_repairs`, and both recover through the same state directory after m2 returns. `repairWithSkip` now uses skip-aware owner-marker, commit-record and decode paths; ordinary `Put`/`Get`/`Delete`/`Repair`, formats, Sync, RF3 and Lease boundaries are unchanged. See [record](../docs/array-rebuild-online-fault-writes-20261209.md). Same-host injected detach only; physical EIO/hot-swap/torn-write, cross-host, power loss and formal performance remain OPEN.

2026-12-09 Drain×migration-hold three-process rollback lifecycle: `cmd/server/meta_serving_drain_hold_process_test.go` runs the real product ELF as three weighted Meta + three RF3 Data over disk4 relays. It covers owner-barrier fence+hold, hold-aware drain on the retired leader, drained-leader SIGKILL, term-2 replacement, same-root restart with a `Last/Committed/Applied` catch-up before the replacement is removed (priority-0 voters may hold the newest tail but never campaign), term-3 drained-leader election with health 503, exact drain End that preserves the fence/token and `Active=false`, a fail-closed all-voter hold `End` while a member is down, rejoin, token-free hold End, exact `migration-fence clear`, reactivation (health 200) and post-clear plus pre-fence readback (`-count=3` 5.11/4.91/4.78s, package 14.811s, race 6.060s). Same-host only; external supervisor, follower forwarding, >3-member rollback, cross-host, power loss, 24h and formal performance remain OPEN. See [record](../docs/authority-serving-drain-under-migration-20261209.md).
2026-12-09 Serving drain under migration hold: `fs/cluster/authority/serving_drain.go` adds `BeginServingDrainUnderMigration`, which records a drain only for the exact applied hold (id+token+fence digest) on a stable retired leader (`Active=false`, `Activation!=0`); the ordinary active-leader lane is unchanged and still refuses the same member. The drain binds the retired cut, consumes no application sequence, and exact self End works while fenced. Real single-node HashiCorp and weighted tests pass. The product surface is now wired: `fs/cluster/authority/admin_serving_drain.go` exposes `authority.serving_drain.begin_under_migration` (strict `migration_id`+`token`, evidence resolved from the contacted leader's applied fence/operation) and `cmd/server/serving_drain.go` maps `server drain begin --migration-id --token` (both flags or neither); real weighted Authority + product RPC/CLI E2E `-count=3` PASS 4.690s/0.658s, race 2.788s/1.383s. See [record](../docs/authority-serving-drain-under-migration-20261209.md). Three-process supervisor drill, started-rollback composition, >3 members, cross-host and power loss remain OPEN.
2026-12-09 Concurrent prepared-create admission: `fs/meta` reserves name+inode under the short directory lock and takes only the shared `mutationMu` gate, so unrelated creates overlap (8-writer 97.28/102.3 files/s vs 83.99/87.16; 32-writer 95.09/97.24 vs 84.89) while structural mutations still wait, and `fs/cluster/files` releases the plan before installing the recovery barrier to break the real `Server.mu`↔namespace ABBA deadlock. `transactBatchMany` refuses shared-domain callers before proposal and marks domains only after a caller's encoding succeeds. `proposals/file` 3.006 and `meta-syncs/file` 3.000 are unchanged, so per-file ranges and per-command persistence remain the limit. See [record](../docs/writepath-concurrent-prepared-create-20261209.md). Same-host only; cross-host, power loss and formal performance remain OPEN.
2026-12-09 Asymmetric partitions in the HashiCorp iptables gate: `cmd/server/meta_iptables_network_netns_linux_test.go` adds opt-in outbound-only and conntrack-ESTABLISHED reply-only phases (`CPFS_IPTABLES_ASYMMETRIC=1`). Both run the real three-Meta + three-RF3-Data product cluster, refuse a write with an unchanged `Committed/Applied/HeadHash`, and verify recovery through the currently published leader. The dport inbound variant was replaced because leader-dialed replies arrive on ephemeral ports, so the old rule never matched. See [record](../docs/network-isolation-head-570b006f-20261209.md). Same-host only; long partitions, cross-host and power loss remain OPEN.
2026-12-09 Real network isolation re-verified at HEAD `570b006f`: weighted netns (12.03/11.73/10.63s), HashiCorp netns (15.63/19.60/19.46s) and HashiCorp Raft-port iptables DROP (8.19/7.80/8.95s) all pass `-count=3` with the real product ELF, covering follower isolation/heal, no-majority `Active=false` + refused writes, replacement leader and stale-leader rejection. Same-host only; cross-host, power loss, dynamic membership, 24h retention and formal performance remain OPEN. See [record](../docs/network-isolation-head-570b006f-20261209.md).
2026-12-09 Group-commit A/B (negative): on the three-voter fixture, 8 concurrent scalar writers stay at 3.006 proposals/file with 0/250µs/3ms coalescer windows (83.99/87.16 → 79.22/80.86 → 56.29 files/s). The serialization point is below Authority: `Namespace.mutationMu` (fs/meta/prepared_create.go) holds the whole prepare→publish window, and per-command journal/Apply/Sync remain 3.000 syncs/file. Capability stays default-off; next step is per-name/inode prepared reservations with Authority CAS conflict retry. See [record](../docs/writepath-group-commit-20261209.md).
2026-12-09 Write-path group commit (opt-in): `Authority.EnableGroupCommit` + `transactBatchMany` merge independent callers' ordered plans into one weighted Raft range; per-command journal/Apply/Sync and per-caller confirmation stay unchanged, a failing or cancelled queued caller is dropped alone, and only the range tail may carry the exact proof. Focused `-count=3` PASS 4.656s, race 2.818s, authority 139.435s. Product wiring, 8/32-writer A/B, cross-host, power loss and formal performance remain OPEN. See [record](../docs/writepath-group-commit-20261209.md).
2026-12-09 Started-rollback × serving-drain boundary: the product `server drain begin` refuses after `owner_drained` because the migration fence retires the target serving generation (`Status.Active=false`), while migration admin/target-stop stay reachable. The migration hold is a stronger replicated serving barrier; composing an operator drain needs a fence/hold-carried drain record, not an `Active` bypass. The experiment was reverted and the PREPARE+FULL lifecycle still passes at HEAD (`meta-3` term 5, `closed`, 11.20s). See [record](../docs/started-rollback-serving-drain-boundary-20261209.md).
2026-12-09 Array rebuild member EIO: `TestArrayRebuildUndeclaredMemberEIOFailsClosedAndResumes` injects a persistent EIO into the empty replacement member after its first repaired superblock, across raid1/5/6/10/50/60/ec on real Local directories. `RunRebuild` must stop with an EIO-carrying error and persist `failed/Failed=1` without recording the undeclared member as skipped; committed objects stay readable, overlapping writes either fail closed with `ErrArrayUnavailable`+EIO or succeed and read back, and the same state directory converges after the fault clears. `-count=3` PASS 3.268s, package 13.395s. Injected same-host evidence only; physical EIO/hot-swap/torn-write, cross-host and power loss remain OPEN. See [record](../docs/array-rebuild-member-eio-20261209.md).
2026-12-09 HashiCorp serving-drain three-process lifecycle: `TestMetaHashiCorpServingDrainExternalProcessLifecycle` runs the real product ELF as three `hashicorp-raft` Meta members (mTLS, per-member peer certificate pins) plus three RF3 Data processes on disk4 and replays begin → serving-leader SIGKILL → term+1 replacement → same-root restart that applies a new replacement journal entry → second leader SIGKILL → exact End → write/read. `-count=3` PASS 6.74/7.56/5.61s and one run covered both legal elections: a drained self-elected leader stayed 503, self-released and served after activation, while a standby winner cleared the drained follower's applied record and served new plus previous data itself. The test retries only the fail-closed `initializing`/`not published` window between Authority activation and local Files publication, and records that standby followers do not publish Files generations. Follower drain forwarding, external supervisor, cross-host, power loss and formal performance remain OPEN. See [record](../docs/authority-hashicorp-serving-drain-three-process-20261209.md).
2026-12-09 Serving-drain three-process lifecycle: `TestMetaServingDrainExternalProcessLifecycle` drives the real product ELF as three weighted Meta + three RF3 Data over owned loopback relays and proves begin → serving-leader SIGKILL → term-2 replacement → same-root restart with a provable rejoin → replacement SIGKILL → drained member leading at term 3 with health 503 → exact End → activation → write/read (`-count=3` PASS 5.09/4.65/4.27s). `authority.EndServingDrain` now lets the contacted leader release exactly its own active drain without `Active` (a drained leader can never activate Files); other members still require activation. The follower wait also binds `LeaderID` and cuts a new journal entry through the replacement before the leader is removed, because applied watermarks can be satisfied by local old state. See [record](../docs/authority-serving-drain-three-process-20261209.md). Follower forwarding, external supervisor, HashiCorp-engine replay, cross-host, power loss and formal performance remain OPEN.

2026-12-09 Serving-drain product control: `cmd/server/serving_drain.go` adds authenticated `server drain begin|status|end`; `cmd/server/meta_serving_drain.go` samples the real `Files.Quiesce` proof and records the exact leader cut through `authority.serving_drain.begin`; `metaServiceGeneration` reads the applied per-node record in `Gate`/`Admit` and returns `EBUSY`; drained Meta generations retire and stay unpublished after restart until exact End. `authority.serving_drain.status` is an applied local diagnostic, not a quorum read. See [record](../docs/authority-serving-drain-product-20261209.md). External-supervisor three-process, follower forwarding, cross-host, power loss and formal performance remain OPEN.

2026-12-09 Explicit retention windows: product Meta accepts `--maintenance-gc-grace` (`meta.maintenance.gc_grace`) and `--placement-prepare-ttl` (`meta.placement.prepare_ttl`); Data accepts `--protection-ttl` (`data.protection_ttl`) and `--min-gc-age` (`data.min_gc_age`). Zero preserves 24h/10m defaults; nonzero is 1ms..24h and test/recovery-only. Client GC grace cannot be shortened. See [record](../docs/retention-config-windows-20261209.md).

2026-12-09 RAID/EC current-HEAD requalification: clean detached `ec2981a3` passes the real eight-layout matrix with 86 objects/117,747,172 bytes SHA-256 readback, EC FUSE+direct overlap, zero failures and terminal cleanup; this replaces the stale `9c9b16d` binding. See [acceptance](../docs/raid-ec-current-head-ec2981a3-acceptance.md). Physical hot-swap/EIO/torn-write, sustained rebuild writes, cross-host, power loss and formal performance remain OPEN.

2026-12-09 Five-track review at HEAD `e8cfcf52`: [review and plan](../docs/multiwriter-five-track-review-e8cfcf52-20261209.md) closes sidecar v2 + tolerant rebuild and reorders the gaps. HashiCorp engine/FSM/mTLS and real same-host serving/kill/restart are wired; production supervisor drain, dynamic membership, cross-host and power loss remain OPEN. started-rollback same-host full lifecycle and restarted fenced End are closed; >3 members/operator drain remain OPEN. Next code-adjacent work: (1) real three-Meta Raft leader change × publish-crash × test-only TTL × real `Store.GC`; (2) batch lease/placement prepare protocol without weakening per-file fence/epoch/CAS or RF3/Sync; (3) physical RAID/EC EIO/hot-swap/long-steady. Formal performance and 24h retention remain OPEN.

2026-12-09 RAID/EC tolerant rebuild: `fs/backend` skips only operator-declared `UnavailableMembers` for superblock/part/record writes, records `pending_repairs`, revisits retryable pending keys behind the cursor, and converges tombstones; undeclared failures remain fail closed. `cmd/array` adds repeatable `--unavailable-member`. Tests: backend 12.522s, cmd/array 2.293s, race 1.331s; real RAID5 CLI complete/pending=9 then converge to zero. See [record](../docs/array-tolerant-rebuild-20261209.md).

2026-12-09 RAID/EC rebuild sidecar v2: `fs/backend/array_rebuild.go` moves `compactfs-array-rebuild-state` to v2 with `unavailable_members` and `pending_repairs`; v1 stays readable, resume migrates to v2 with its cursor, v1 carrying v2 fields is rejected and publication requires the current version. See [record](../docs/array-rebuild-sidecar-v2-format-20261209.md).

2026-12-09 Started HashiCorp member restart/rejoin: the real three-process seeded target restarts all members from the same durable roots after a post-cut commit, re-elects and catches up sequence 4; a reduced two-member runtime set with matching pins fails before `ready` at the target-manifest member count. Test-only; member removal remains an explicit migration/manifest operation. See [record](../docs/authority-hashicorp-started-member-restart-20261209.md).

2026-12-09 Five-track review at HEAD `4fb98462`: [review and plan](../docs/multiwriter-five-track-review-4fb98462-20261209.md) records the remaining gaps and order. The separate authority-engine2 worktree is clean at `7dd4e39d`; its HashiCorp runtime commit is superseded by main's later conversion/first-start/serving work and must not be cherry-picked. Next: real started-group restart/rejoin and membership-removal refusal, product-CLI three-member rollback negative, direct/session leader-change×crash×GC, versioned EC tolerant rebuild, then placement/raft attribution. Cross-host, power loss, production drain, 24h retention and formal performance remain OPEN.
2026-12-08 Write-path production-plan admission: `fs/cluster/files/direct_begin_prepare_batch.go` now reserves the whole K-item batch in `pendingBatchSlots` (shared with `leases`/`pendingBegins` under `MaxPlans`) before item 1, and each item subtracts only its own unconsumed `batchReservedSlots`; wait is ctx-bounded and ends in definite `EAGAIN`. `direct_begin_operation.go` checks for an exact, permit-bearing create-with-lease reservation in the same `s.mu` window before taking a second cleanup permit, so a full `MaxPlans=64` no longer needs `MaxPlans+1` permits. 8 concurrent K=8 batches are fully admitted with no scalar fallback; same-host disk4 lane median ~219.9 files/s. See [record](../docs/writepath-batch-admission-20261208.md).

2026-12-08 Legacy offline rollback vs started multi-member target: `TestRollbackAuthorityMigrationRejectsStartedThreeMemberSeededTarget` builds three seeded roots through the production image/fence/membership/seed path, elects a real three-process mTLS HashiCorp leader, commits at source cut+1 with all members applied, stops them cleanly and runs `RollbackAuthorityMigration` per member. All three refuse with `ErrMigrationMismatch` ("not at the source cut"), no quarantine is created and each root keeps its `authority.db`, migration manifest and `hashicorp/raft.db`; a prepared-never-started destination still rolls back. PASS 0.48s, `-count=3` 1.109s, focused race 9.588s. See [record](../docs/authority-rollback-started-three-member-20261208.md).

2026-12-08 Started-rollback partial stopped-marker crash: the real product-ELF `started-rollback-target-proof` lane now SIGKILLs the coordinator with exactly one target-owned stopped marker while the other two real targets stay serving (their `runtime.members[].endpoint` values point at a test-owned listener that accepts the dial and never forwards it). The resumed coordinator recovers the stopped member from its own marker without redialing it (its endpoint is dead and the marker bytes do not change), stops the two held targets, and a second SIGKILL lands after all three markers but before inventory/proof; the third invocation rebuilds completions/inventory/proof offline and continues to control copies, three control-only processes, quarantine and `closed`. PASS 13.22s, `-count=2` 22.881s on disk4, binary `390c48be…`. Same-host injected transport hold, not cross-host/power-loss/operator-drain evidence. See [record](../docs/started-rollback-partial-marker-crash-20261208.md).

2026-12-08 Rebuild-window concurrent degraded reads on real Local: raid5 and ec(k=4,m=2) each serve 1,152 byte-identical full reads while a replacement member is partially rebuilt (raid5 p50 ~4.3ms/p99 11.8–21.6ms; ec ~6.6ms/~15.7–18.4ms), then complete and recover `Stat`/readback/reopen. A second missing EC member still fails the rebuild closed at the unreadable path with a resumable cursor. Test-only; degraded writes remain rejected. See [record](../docs/array-rebuild-degraded-reads-20261208.md).

2026-12-08 Concurrent whole-file matrix: `BenchmarkDirectWholeFileConcurrentWriteLanes` covers 1/8/32 writers × scalar/K=8. Three-run medians: 8-writer K=8 203.7 files/s, 4.909 ms/file, 0.633 commits + 0.758 syncs per file (2.378x its scalar lane); 32-writer scalar 84.89 files/s. Production `MaxPlans=64` makes 8×K=8 a boundary: partial busy fails closed; 32×K=8 has no throughput claim. Same-host fixture only. See [record](../docs/writepath-whole-file-concurrency-matrix-20261208.md).

2026-12-08 Placement uploads (`putReplica`) retry only the Data server's definite capacity refusal (503 with exact `ErrBusy`, emitted before body/lock/staging) with bounded jittered backoff; other 503s and unknown outcomes remain single-shot. Confirmation, RF3, Sync, lease/fence and format are unchanged. See [record](../docs/writepath-capacity-busy-retry-20261208.md).

2026-12-08 Concurrent degraded reads on real Local: `TestArrayConcurrentDegradedReadsOnRealLocal` injects read EIO into tolerated members of raid5 (1 of 4) and ec(k=4,m=2) (2 of 6), then performs 16×25 full reads byte-identically. `Get` remains available within redundancy; `Stat` deliberately fails closed because it reports full replication. One extra loss fails `Get`; restoring members recovers reads and then `Stat`. Test-only; no degraded write/rebuild/format/Sync change. See [record](../docs/array-degraded-reads-20261208.md).

2026-12-08 Whole-file batch commit attribution: `BoltEngine.CommitCount()` exposes successful bbolt transactions for diagnostics. With it, the scalar lane measures 2.000 native/meta commits + 3.000 syncs per file, while K=8 batch measures 0.250 + 0.375 per file — exactly 2 commits + 3 syncs per 8-file batch. Median 14.127→5.179 ms/file (2.728x). Per-file begin/prepare, RF3 PUT, Sync/Close, lease and CAS are unchanged; counts exclude placement.db, raft.db and Data fsync. See [record](../docs/writepath-whole-file-batch-lane-20261208.md).

2026-12-08 RAID/EC partial commit-record convergence on real Local: `TestArrayPartialRecordReplicationConvergesOnRealLocal` covers raid1/5/6/10/50/60/ec with all parts durable and one member's record publish failing `EIO`. `PutImmutable` fails `ErrArrayUnavailable`, `Stat` stays fail closed while the record replica is missing, and the next `Stat` after the fault clears replicates the identical record to every member; readback/reopen pass. An identical immutable retry is `ErrExists`, so ambiguous failures must be reconciled by Stat/readback. Test-only; formats/Sync/confirmation unchanged. See [record](../docs/array-partial-record-replication-20261208.md). OPEN: unreadable members with partial records, retention rehearsal, physical EIO/torn write/hot-swap, cross-host and power loss.

2026-12-08 Whole-file scalar/batch matched A/B: `BenchmarkDirectWholeFileWriteLanes` runs `CreateDataWriteClose` and K=8 `CreateDataWriteCloseBatch` on the same three-voter fixture (real bbolt + three `backend.Local` Data trees), requires `combined`/`durable_closed`, and measures 14.278 → 5.050 ms/file (70.04 → 198.0 files/s, 2.827x) over three alternating pairs; allocations fall from ~2.55 MB/15.3k to ~1.78 MB/11.6k per file. The benchmark requires `CPFS_WHOLEFILE_BENCH_ROOT` (disk4 used) and deletes each fixture root, so it cannot write to an unapproved disk. Test-only; no product/Sync/RF3/Lease/format change. See [record](../docs/writepath-whole-file-batch-lane-20261208.md). OPEN: bbolt commits/object, 8/32-writer batch matrix, cross-host and formal performance.

2026-12-08 Write-path bbolt grouping attribution: 32 goroutines × 20 synchronous real `Update` calls share commits down to 61–69 per 640 updates (0.095–0.108 commits/write), so the sync barrier already merges overlapping callers. The 1/8/32-writer matrix's ~1.09 `meta.db` commits/write is arrival-order bound (mapping commit follows its own placement commit and RPC round trips), not a batching-window gap; adding sync delay or widening `batchWindow` would only raise latency. No production/Sync/RF3/format change. Batch-lane matched A/B, cross-host and formal performance remain OPEN. See [record](../docs/writepath-sync-grouping-attribution-20261208.md).

2026-12-08 RAID5 rebuild member loss: a real four-member `backend.Local` RAID5 array rebuilds into an empty replacement; after its superblock is initialized, members 1/2 are detached by moving their trees aside and leaving a regular file at each configured path so `Local` cannot recreate them. The resumed rebuild stops with `ErrArrayUnavailable` at the first undecodable object, persists `failed` with the previous cursor (`processed` excludes the failure), then restoring both trees resumes the same state directory to `complete` with `repaired = total - processed_at_failure`; a reopened array reads all 12 payloads byte-identically. `-count=3` PASS 0.42s, focused race PASS 1.26s. Physical hot-swap/EIO/torn write, degraded reads, commit-record convergence, cross-host and power loss remain OPEN. See [record](../docs/array-rebuild-member-loss-20261208.md).

2026-12-08 started-rollback coordinator crash after target stop: the real product-ELF target-proof coordinator is SIGKILLed at `owner_drained` after all three target-stop RPCs stopped their Meta processes and published target-owned markers. Offline recovery reads the identical fence from every stopped HashiCorp target root, requires the checkpoint operation token and every marker, rebuilds completions/post-stop inventory/target proof without Stop/Wait, and advances to `target_stopped` without reopening the weighted source bbolt; the run then completes control copies, three control-only processes (`meta-2` term 5), proof-bound quarantine and `closed`. PASS 11.18s at `/srv/compactfs-xfs/disk4/mw-startrb-crash5-mOBd5tmP`; new fence-bound unit tests remove the weighted source directory before recovery. Coordinator crash before markers, operator drain, cross-host, power loss and formal performance remain OPEN. See [record](../docs/started-rollback-target-proof-crash-recovery-20261208.md).

2026-12-08 direct/session crash × replacement-instance GC: a child process publishes an RF3 object without a namespace mapping, fsyncs the lease/session/handle witness and SIGKILLs itself. The parent reopens the same placement/meta/real-Local Data trees, reads the committed baseline, rejects the old lease with `ESTALE`, and after short TTLs a real `Store.GC` removes the orphan placement, 3 objects and descriptor while the baseline survives; `-count=2` 0.50–0.51s, focused race 1.61s. Same-host replacement authority instance, not a Raft leader election; production 24h retention, cross-host and power loss remain OPEN. See [record](../docs/direct-crash-publish-gc-20261208.md).

2026-12-08 RAID/EC real-Local rebuild-window writes: after replacing one `backend.Local` member tree, a real background rebuild pauses once the replacement superblock exists while four writers write 12 new keys (six selecting the replacement, six independent). All succeed and read back, including after reopen; raid1/5/6/10/50/60/ec pass `-count=5` in 4.41s, backend 9.05s, focused race 4.83s. This fixed a real false-busy defect: the 256-slot in-process mutation stripe could collide for unrelated keys and make `Put` return `ErrArrayBusy`; `beginMutation` now returns that error only when the exact persistent owner marker exists and otherwise waits for the unrelated stripe holder. Cross-process same-object contention is unchanged. Commit-record replication after primary publish, degraded writes, physical hot-swap, torn write, cross-host and power loss remain OPEN. See [record](../docs/array-rebuild-window-sustained-writes-20261208.md).

2026-12-08 RAID/EC partial-part-upload EIO: after `width-1` sibling parts are durable on real `backend.Local` members, one member's immutable part upload returns injected `syscall.EIO`. Structurally the write fails `ErrArrayUnavailable`, no selected member exposes a commit record, logical reads stay not-found, and exactly `width-1` parts remain. Clearing the fault and retrying the identical `PutImmutable` validates/reuses those parts, publishes every record, and reads back byte-identically through the same and a reopened array; raid1/5/6/10/50/60/ec pass `-count=3` in 0.33s. Deterministic injection on real Local dirs, not physical device EIO; commit-record rollback policy, rebuild-window writes, degraded writes, torn write, cross-host and power loss remain OPEN. See [record](../docs/array-partial-part-upload-eio-20261208.md).

2026-12-08 Write-path meta fsync dedup: `BoltEngine.Sync` tracks the sequence of successful bbolt commits and skips the file sync only when nothing committed since the previous successful sync. The first boundary is forced and a failed sync stays unsynced for retry; a racing commit advances the sequence so the next boundary covers it. Paired 25x direct A/B: `meta.db` fdatasync 63–64 → 36–37 per round, wall time unchanged within noise. Sync/RF3/Lease boundaries unchanged. See [record](../docs/writepath-redundant-meta-fsync-20261208.md).

2026-12-08 Real serving-leader SIGKILL: the same served target keeps a paused writer (durable lease/handle, published-but-uncommitted RF3 object), SIGKILLs the real serving leader, observes a replacement at a higher term, and proves the replacement fences the old token before expiry. Old `direct.begin`/`commit`/`publish_commit` return `EBADF` with no remaining leases; a fresh handle commits, and the killed member restarts and catches up. PASS 11.18s and `-count=2`; served `target-meta-1` term 2 to `target-meta-2` term 3; pre-cut, post-cut and failover files read back. Same-host only. See [record](../docs/hashicorp-serving-leader-kill-20261208.md).

2026-12-08 Real-source serving release: the activated captured target now runs the real whole-transition collector (leader sandwich plus three member captures, seed/hold/restore/Complete binding, six negative cases), persists the verified serving release plan and publishes per-member authorization. The served leader returns `/healthz` 200; a direct RF3 client reads the migrated pre-cut entry `before-source-capture` (inode 2, 8192 bytes) and writes/reads back `after-cut-target.bin`. PASS 8.41s/8.65s at `-count=2`, leader `target-meta-2` term 2. The capture reuses the fixture's owned-Data quiescence and waits for in-flight heartbeats to drain before fixing the cut; it is not a product drain. Leader SIGKILL, old-writer rejection, operator drain, cross-host and power loss remain OPEN. See [record](../docs/hashicorp-serving-from-real-source-20261208.md).

2026-12-08 Real-source HashiCorp activation: the captured-source held target now starts three target Data members, collects the activation transition intent from the real receipt/seed/restore/state at `hold.CreatedAt`, publishes per-member activation release through Resume, and completes activation on the real three-process cluster. Leader writes attempt+complete; all members reach `Active=true, Ready=true`; business remains held by the missing serving authorization. PASS 7.56s. Serving release, pre-cut readback, post-cut write, leader SIGKILL, operator drain, cross-host and power loss remain OPEN. See [record](../docs/hashicorp-activation-from-real-source-20261208.md).

2026-12-08 Held HashiCorp target from real capture: `TestMetaMigrationSourceCaptureProcesses` now materializes three target Authority roots from the real captured source, seeds them, publishes first-start restore sidecars/bundle plus activation and serving holds, materializes the native roots, and starts three real `compactfs meta` processes with `hashicorp-raft`, mTLS and peer pins. Leader elected at term 2; business RPC and health stayed non-serving while held; activation hold digest matched. PASS 7.68s. Serving, pre-cut readback, post-cut write, leader SIGKILL, old-writer rejection, operator drain, cross-host and power loss remain OPEN. See [record](../docs/hashicorp-target-from-real-source-20261208.md).

2026-12-08 Real-source conversion receipt: the same real three-weighted-Meta + three-RF3-Data product run now publishes the captured membership sidecar, builds a real three-member TLS target manifest, runs `PlanHashiCorpAuthorityConversion`, and re-runs `VerifyHashiCorpAuthorityConversion`. The receipt binds the durable fence/native/Authority IDs and target digest; PASS 6.36s. No target HashiCorp process started yet, so seed/first-start/serving, operator drain, cross-host and power loss remain OPEN. See [record](../docs/real-source-conversion-receipt-20261208.md).

2026-12-08 Live native-preview fence: `clusterruntime.PreviewNativeMigration` hashes already-materialized native files without state locks only inside a caller-owned stronger barrier; Meta runs it inside `Files.Quiesce`, and `installMigrationFenceBarrier` installs the fence with the resulting native ID in that same barrier. `MaterializeMigrationSnapshotDomain` extracts snapshot-only domains (writerlease) from an authenticated capture with 0600 no-replace hard-link publication. After processes stop, the ordinary offline Authority plan and the exclusively-locked native plan must reproduce the fence ID byte-for-byte. New CLI: `migration-fence fence --native-preview-file` and `migration-native materialize`. Real three weighted Meta + three RF3 Data product-ELF PASS 5.84s; the conversion→seed→HashiCorp-serving chain, operator drain, cross-host and power loss remain OPEN. See [record](../docs/native-preview-fence-20261208.md).

2026-12-08 Conversion inspect: `server migration-authority-conversion inspect` and `clusterruntime.VerifyHashiCorpAuthorityConversion` re-read the published CPFSAIM1 artifact and receipt plus every source input, compare payload bytes with the capture, and rerun the constructor-grade binding and target checks without writing. A single changed payload or receipt byte fails closed. Conversion focused `-count=3` 5.224s, race 3.023s; the real three-process chain, cross-host and power loss remain OPEN. See [record](../docs/authority-conversion-receipt-cli-20261208.md).

2026-12-08 Native plan CLI: `server migration-native plan` plus `clusterruntime.LoadNativeMigrationDomainSpecs` now produce the canonical `prepared` native migration manifest from a bounded operator document. Each source file is exclusively state-locked, so a DB still owned by a running Meta/Auth process fails closed (`owned by another process`) and leaves no manifest; duplicate names, unknown fields, escaping targets and wrong versions are rejected before locking. Focused `-count=3` (2.666s) and race (2.112s) pass. The production ordering (native plan requires stopped DBs, the fence requires the native ID) and the real three-process chain remain OPEN. See [record](../docs/native-migration-plan-cli-20261208.md).

2026-12-08 Authority conversion CLI: `cmd/cluster.PlanHashiCorpAuthorityConversion` and `server migration-authority-conversion plan` now turn a stopped weighted source capture into the CPFSAIM1 artifact plus canonical conversion receipt that the seed/first-start gates already consume. The command validates the offline Authority manifest, capture-at-source, an independent membership sidecar, the prepared native manifest (stable cut, `prepared` phase, watermarks equal to the image), the durable fence's native ID and the target manifest, then publishes artifact/receipt no-replace. Focused single-node weighted fixture positive/negative tests, `-count=3` (3.916s) and race (2.522s) pass; the real three-process source→consumer chain, operator drain ordering, cross-host and power loss remain OPEN. See [record](../docs/authority-conversion-receipt-cli-20261208.md).

2026-12-08 Rollback-after-start safety: a migrated destination that has bootstrapped HashiCorp Raft and committed a post-cut entry now has a real regression (`TestRollbackAuthorityMigrationRejectsStartedHashiCorpDestination`). `RollbackAuthorityMigration` fails with `ErrMigrationMismatch` before creating quarantine and leaves the started destination intact; focused 1.43s, `-count=3` 4.600s and focused race 2.786s pass. No production code changed. Full multi-member CLI rollback, cross-host and power loss remain OPEN. See [record](../docs/authority-rollback-after-started-target-20261208.md).

2026-12-08 Write-path bbolt attribution: 40×4 KiB direct writes on disk4 show `meta.db` 95 `fdatasync` (~1.19 commits/write) and `index.db` 78 (~0.98 commits/write), two `fdatasync` per bbolt commit; memory RF3 means no data-file sync. `fs/meta/bolt.go Update` already groups independent callers into one bbolt transaction per short window, so there is no redundant per-write commit to delete and the two databases remain separate durability units. Next is a matched 1/8/32-writer A/B on batching ratio and the extra ~0.19 meta commit, without disabling Sync. Same-host evidence only. See [record](../docs/writepath-bbolt-commit-attribution-20261208.md).

2026-12-08 Real product weighted offline migration drill: `cmd/server/migration_weighted_offline_process_linux_test.go` starts three weighted Meta + three RF3 Data product processes, drains all of them via SIGTERM, plans each stopped Authority root to hashicorp/v1 through the exported planner, runs the real `server migration-authority prepare|rollback` per member, and restarts the weighted cluster from the original roots. The prepared destinations contain only `authority.db` plus `authority-migration.json` (no `raft/`/`raft.db`), rollback quarantines atomically, a repeated rollback fails closed, source `authority.db` is unchanged, and the pre-cut file reads back with no cut regression. PASS 2.73s, `-count=3` 7.919s, focused race 3.944s on disk4 loopback. A real three-process HashiCorp consumer, live `migration-rollout step` fence chain, production supervisor drain, cross-host, power loss and formal performance remain OPEN. See [record](../docs/weighted-offline-migration-rollback-20261208.md).

2026-12-08 Started-rollback full lifecycle is productized end to end on the same host: `started-rollback-prepare`→`owner_drained`, real target-stop RPC→target proof, `started-rollback-control` whole-root copies, three `server meta --authority-control-only` processes electing one ready leader from the copies, proof-bound control-bound quarantine, then control-bound End→`closed`. `MigrationRollout.Status` now stops re-reading target initialization artifacts once a durable started rollback has `HoldStarted`; the non-rollback path remains strict. Real product-ELF run PASS 11.67s on isolated disk4 loopback; cross-host, power loss, production operator drain and formal performance remain OPEN. See [record](../docs/started-rollback-full-lifecycle-20261208.md).

2026-12-08 Started-rollback control copies now retain the complete stopped Authority root (manifest v2): the copy unit is `<root>` (journal, target manifest and `hashicorp/`) rather than only `hashicorp/`, because a control-only process reopens the durable fence/hold from the same root before Raft serves. `MigrationStartedRollbackControlMember` gained `control_root`, validated as `destination == control_root/hashicorp`; `StartedRollbackControlCopyConfig` replaced `ControlDirectories` with `SourceRoots`+`ControlRoots`, requiring exact member sets, absolute symlink-free disjoint directories. Copies are still proved by the aggregate HashiCorp state digest. v1 is intentionally incompatible. focused normal/race pass; the real product chain, cross-host and power loss remain OPEN. See [record](../docs/started-rollback-control-copies-20261208.md).
2026-12-08 Started-rollback quarantine control binding: `started-rollback-quarantine` now shares `resolveControlBoundAuthority` with End, so after target-proof stops every target, quarantine runs on the single ready leader of the copied control-only cluster (same offline manifest/proof/operation binding and exact-copy runtime check). Missing/extra control members fail before any RPC; the manifest-free legacy path is unchanged. The full target-stop→proof→control→quarantine→control-only→End→`closed` chain, cross-host and power loss remain OPEN. See [record](../docs/started-rollback-control-end-binding-20261208.md).

2026-12-08 Started-rollback control-bound End: `started-rollback-end` accepts `--started-rollback-control-manifest` plus an optional `control_members` runtime block (per-member `/v1/control` endpoint, admin config, retained copy directory). `ValidateStartedRollbackControlManifestForEnd` binds the manifest to the retained target proof (recomputed canonical digest), held operation, target manifest identity/target digest/member-set and post-stop inventory offline; the runtime then requires one entry per manifest member opening exactly the recorded copy, resolves the single ready HashiCorp leader with the exact hold and matching term/leader/cluster across all reachable members, and runs the exact End there. Real three-process control-only test asserts product resolution (meta-2, term=3, PASS 3.87s). Real target-stop RPC→proof→control→quarantine→End→`closed` chain, cross-host and power loss remain OPEN. See [record](../docs/started-rollback-control-end-binding-20261208.md).
2026-12-08 Started-rollback control copies: `cmd/cluster/migration_started_rollback_control.go` adds `migration-rollout started-rollback-control` (server CLI). It runs after `target_stopped` and before quarantine: validates the durable intent, target proof, operation and every stop completion; re-inspects the stopped sources against the proved aggregate post-stop digest; copies each Authority root byte-for-byte through a synced sibling temp directory and atomic rename; re-inspects the copies for the same digest; and publishes a canonical no-replace manifest. Existing destinations are accepted only when byte-identical; source/control overlap and symlinks are rejected. Fixture normal/race and drift/overlap/overwrite negatives pass. Real target-stop product chain, control-cluster End, cross-host and power loss remain OPEN. See [record](../docs/started-rollback-control-copies-20261208.md).
2026-12-08 Meta Authority control-only recovery: `cmd/server/meta_authority_control.go` adds default-off `server meta --authority-control-only`. It requires an existing durable migration fence plus exact held operation, opens only the Authority directory and HashiCorp Raft, serves authenticated `/v1/control`, `/replicaz` and `/healthz`, refuses every serving method before Authority admission, and allows only the exact inactive durable End fallback. Owner-drain Begin returns the exact durable hold without inventing a Files generation. Real single-node HashiCorp/mTLS PASS 2.94s (focused race 4.31s) and real three-process stopped-root copy rehearsal PASS 3.24s: three copies elect one ready leader, confirm every member applied the hold before target stop, reject foreign Begin/duplicate End, and leave originals byte-identical. Product root-copy manifest, target-stop RPC→proof→quarantine→End→`closed` CLI chain, cross-host and power loss remain OPEN. See [record](../docs/meta-authority-control-three-process-20261208.md).

2026-12-08 Array real device IO errors are injected with device-mapper in `fs/backend/array_dm_ioerror_linux_test.go`: one member's mounted ext4 `linear` table is swapped to `error`, so only that member sees kernel EIO/EROFS. raid1/5/6/10/50/60/ec pass fail-closed write with no record, degraded read, independent stripes, and unmount→restore→`e2fsck`→remount→Repair→write→reopen. Same-host only; physical hot-swap, torn write, partially-uploaded-stripe rollback, background rebuild, cross-host and power loss remain OPEN. See [record](../docs/array-member-device-ioerror-20261208.md).

2026-12-08 Authority owner evidence now lives in the same v3 fence+hold command and is retained by control marker v2, CPFSAIM1 v3 and CPFSAUS1 v4; `MigrationOperationEvidence`/`MigrationFencedOperation` read it by exact immutable identity, and Meta's fence-begin route resumes a retired serving generation from that record. See [`docs/migration-fence-owner-evidence-durability-20261208.md`](../docs/migration-fence-owner-evidence-durability-20261208.md).

2026-12-08 Meta first-start conversion can now be driven end-to-end by the real product CLI: a new opt-in test serializes `MigrationRolloutConfig` into `server migration-rollout step` flags/JSON inputs, writes an admin-only identity file, and runs nine separate `bin/compactfs` processes through prepared→serving while the existing real three-Meta/RF3-Data and external stop/fence/start/confirm lifecycle stay in place. Records distinguish `driver=product-elf`; same-host/loopback and source fixtures only, with Auth, started-rollback, cross-host and power loss still OPEN. See [record](../docs/migration-rollout-product-elf-20261208.md).

2026-12-08 RAID/EC Local member replacement is now exercised with real member directories in `fs/backend/array_test.go`: a populated member tree is renamed aside and an empty directory replaces it, then the gate checks missing superblock, fail-closed write with no visible record, unaffected stripe progress, degraded read, foreground `Repair` rebuild, post-repair write with per-member shard verification, retained old tree, and reopen. Seven layouts times online/quiesced (14 subtests) pass. Same-host, same-process, foreground Repair only; physical hot-swap, real IO errors, torn writes, background rebuild, degraded writes and power loss remain OPEN. See [record](../docs/array-local-member-directory-replacement-20261208.md).

2026-12-08 Direct-commit version proof reuses the owned snapshot image in `fs/core/external.go`: `Namespace.Get` returns a deep copy, so structural equality against the entry that produced a version string proves `ExternalVersion` equality without re-encoding, and any difference falls back to the canonical hash. It covers `commitExternal` and both prepared lanes; the image is carried by the in-flight plan and cleared from the `File`. Window CAS keeps its chunk-size predicate via an explicit flag. Matched fallback-lane A/B: median −8.49%, B/op −18%; batch-lane A/B, cross-host and power loss remain OPEN. See [record](../docs/writepath-external-version-image-20261208.md).

2026-12-07 Started-rollback End crash recovery: a durable token-absent Authority result with the exact immutable fence digest advances a `quarantine_partial` or `hold_ended` checkpoint to `closed` without replaying End; completed members must exactly equal the target proof set at `quarantine_partial`, `hold_ended` and `closed`, and the durable helper rejects an empty-member final state. A validated `closed` checkpoint is rechecked against the retained target proof and durable rollout state before any credential/manifest/Authority access, preserving idempotent post-retirement retries. See [record](../docs/migration-rollout-end-crash-recovery-20261207.md).
2026-12-08 State-8 activation readback: versioned `activation-readback.json` binds the historical activation proof and exact pre-grant target state; after an exact planned grant, a coherent monotonic continuation replaces neither the proof nor immutable identity/bootstrap. Real Auth business-after-partial-grant and Meta three-process rollouts pass on disk4. See [record](../docs/migration-rollout-activation-readback-continuation-20261208.md).


2026-12-07 Source `372a263f` same-host product network evidence refreshed: Meta HashiCorp veth/iptables and Auth product netns normal/race passed on disk4 with binary SHA `3e6cec5e...`. Cross-host, power-loss and complete target-process rollback remain open. See [record](../docs/current-head-netns-372a263f-20261207.md).

2026-12-07 Current source `d06f8e03` completed the 2×(1,000/10,000) disk4 old/current matrix under the 1M-record ceiling; producer and independent 18-check/26-artifact verification pass, with 10k write 117.340 vs 1,195.404 ops/s. Same-host shared load only; no cross-host or formal performance-target claim. See [record](../docs/old-singlewriter-d06f8e03-2x2-qualification-20261207.md).

2026-12-07 Started-rollback operation artifacts now reject non-hex or wrong-shape migration IDs, hold tokens and fence digests before any Authority/target RPC. See [record](../docs/migration-rollout-operation-identity-preflight-20261207.md).

2026-12-07 Started-rollback owner-proof preflight now requires the durable checkpoint path before any Authority RPC, turning a late failure into local fail-closed input validation. See [record](../docs/migration-rollout-owner-checkpoint-preflight-20261207.md).

2026-12-07 Started-rollback retained target-proof resume: existing proof → reload manifest-bound completions → check per-member inventory and rebuilt canonical digest → advance `target_stopped` without target Stop/Wait. See [record](../docs/migration-rollout-target-proof-retained-resume-20261207.md).

2026-12-07 Started-rollback End validates durable state/checkpoint binding before Authority observation; a validated `closed` checkpoint is terminal and idempotent without a live End result.

2026-12-07 Started-rollback End crash resume: a durable `hold_ended` checkpoint now advances to `closed` after exact token-absent Authority validation, without repeating End or target/quarantine actions. See [record](../docs/migration-rollout-end-hold-retry-20261207.md).

2026-12-07 Started-rollback target checkpoint retries now bind the target proof to durable intent and treat `target_stopped` or later as local terminal recovery without a live Authority result; a changed canonical digest fails closed, and `owner_drained` still requires live validation. See [`docs/migration-rollout-target-terminal-retry-20261207.md`](../docs/migration-rollout-target-terminal-retry-20261207.md).

2026-12-07 `PersistStartedRollbackOwnerProofCheckpoint` now binds the owner proof to durable intent first, treats `target_stopped` and later checkpoints as terminal without a live Authority result, rejects foreign services, and retains live-result validation at `owner_drained`. See [`docs/migration-rollout-owner-terminal-retry-20261207.md`](../docs/migration-rollout-owner-terminal-retry-20261207.md).

2026-12-07 `server migration-rollout started-rollback-end` requires complete quarantine coverage, calls authenticated End inside the exact owner barrier, recovers only token-absent response loss, and advances `hold_ended`→`closed` without reopening a token. See [`docs/migration-rollout-started-rollback-end-20261207.md`](../docs/migration-rollout-started-rollback-end-20261207.md).

2026-12-07 `server migration-rollout started-rollback-quarantine` consumes target proof under the active exact-token hold, reloads manifest/inventory/root maps, retries pending whole-root quarantine, and persists sorted `quarantine_partial` without End. See [`docs/migration-rollout-started-rollback-quarantine-20261207.md`](../docs/migration-rollout-started-rollback-quarantine-20261207.md).

2026-12-07 `server migration-rollout started-rollback-target-proof` re-enters the active owner barrier, runs explicit HashiCorp target Stop/Wait/stopped-marker/inventory callbacks, binds each completion digest to the durable intent, and retains target proof plus `target_stopped` without quarantine or End. See [`docs/migration-rollout-started-rollback-target-proof-20261207.md`](../docs/migration-rollout-started-rollback-target-proof-20261207.md).

2026-12-07 `server migration-rollout started-rollback-owner-proof` restores an active Authority owner barrier with the durable operation token, requests authenticated Proof, retains callback evidence plus the canonical owner envelope with no-replace semantics, and persists the owner_drained checkpoint. It is a staged seam before target stop/quarantine/End. See [`docs/migration-rollout-started-rollback-owner-proof-20261207.md`](../docs/migration-rollout-started-rollback-owner-proof-20261207.md).

2026-12-07 `started-rollback-prepare` binds live Authority fence and manifest-bound rollback inventory into a no-replace operation artifact and durable HoldStarted intent; it precedes the executor and does not infer target or owner proof. See [`docs/migration-rollout-started-rollback-prepare-20261207.md`](../docs/migration-rollout-started-rollback-prepare-20261207.md).

2026-12-07 `MigrationAuthorityOperationRPC.OwnerDrainCallback` re-reads authenticated status and replays exact-token Begin for an active durable operation, restoring the Meta/Auth owner barrier after coordinator restart; absent/ended status is left to executor lifecycle. See [`docs/migration-authority-owner-reentry-20261207.md`](../docs/migration-authority-owner-reentry-20261207.md).

2026-12-07 Test-only network evidence: `cmd/server` Meta leader waiters and `cmd/auth` Auth netns waiters now census every reachable `/replicaz` member, retain excluded/unreachable reasons, reject multiple active-ready leaders, and require matching non-zero Term/LeaderID. Focused normal/race census tests pass with real netns gates disabled; no production route/protocol change. See [`docs/netns-leader-census-20261207.md`](../docs/netns-leader-census-20261207.md).

2026-12-07 `server migration-rollout started-rollback` calls authenticated Authority `operation.proof` per owner-proof attempt, requires the explicit service to match `/v1/control` or `/v1/auth/control`, passes the result through `PrepareStartedRollbackOwnerProof`, then retains evidence and the canonical owner envelope at separate explicit no-replace paths. Fence source NodeID/incarnation must match the explicit owner identity. See [`docs/migration-rollout-cli-owner-proof-live-20261207.md`](../docs/migration-rollout-cli-owner-proof-live-20261207.md).

2026-12-07 `cmd/server` started-rollback runtime descriptors canonicalize and SHA-256-bind Cancel/Wait helper executables; each retry rechecks the file before `exec`. This is local replacement hardening and does not create owner/target artifacts or cross-host/power-loss semantics. See [`docs/migration-rollout-helper-executable-binding-20261207.md`](../docs/migration-rollout-helper-executable-binding-20261207.md).

2026-12-07 `PrepareStartedRollbackArtifacts` is the explicit product-owned operation/intent hand-off: canonical operation artifact → authenticated Begin → durable intent/hold binding, with same-token response-loss retry. Owner proof, target helpers and End remain caller-owned. See [`docs/migration-rollout-artifact-generator-20261207.md`](../docs/migration-rollout-artifact-generator-20261207.md).

2026-12-07 `MigrationRollout.PrepareStartedRollbackIntentResult` consumes an authenticated live Begin result and publishes the exact durable started-rollback intent while the Authority writer remains live; source fence identity is checked from the response. This is a binding seam, not owner/target artifact production. See [`docs/migration-rollout-live-intent-prepare-20261207.md`](../docs/migration-rollout-live-intent-prepare-20261207.md).

2026-12-07 Started-rollback HashiCorp quarantine accepts a pending member batch and performs one manifest/Authority/inventory reload and whole-root preflight per executor attempt; the server CLI binds this callback. Retry rechecks durable inputs and per-member fallback remains available. See [`docs/migration-rollout-quarantine-batch-20261207.md`](../docs/migration-rollout-quarantine-batch-20261207.md).

2026-12-07 Current product network evidence is bound to `bcd210be`: Meta HashiCorp netns/veth 15.769s/17.340s and Auth product netns 4.798s/7.015s normal/race. Scope remains same-host Linux; see [record](../docs/current-head-network-isolation-bcd210be-20261207.md).

2026-12-07 Started-rollback live CLI qualification is blocked by missing real durable owner/Authority/target artifact assembly; the existing target-stop fixture is evidence only for the typed same-host boundary. See [blocker](../docs/started-rollback-cli-live-blocker-20261207.md).

2026-12-07 Started-rollback runtime assembly: the server CLI enables bounded parallel target Stop and completion publication through the typed HashiCorp set; one shared inventory remains after all stopped markers. Library callers remain serial unless opted in. See [flow](flows.md) and [record](../docs/migration-rollout-target-parallel-runtime-20261207.md).

2026-12-07 Backup restore E2E readiness fixture uses a 5s Data lease margin around its 30ms heartbeat; this is test scheduling protection, not a product lease policy change.

2026-12-07 `cmd/server` 备份恢复 E2E 在首次 mutation 前验证三 Data `/healthz`、Meta `/replicaz` 的 leader/readiness/voting 状态和 50ms 稳定窗口，再复核 Meta health；不重试未知写结果。该屏障只修复测试启动竞态。见 [`docs/raft-backup-readiness-20261207.md`](../docs/raft-backup-readiness-20261207.md)。



2026-12-07 `cmd/server.registerNode` keeps its immediate failover/retry behavior but rate-limits continuous failure diagnostics to one window per second and reports suppressed attempts. This is a logging-only hot-path optimization; lease and RPC confirmation semantics are unchanged. See [`docs/node-registration-retry-log-throttle-20261207.md`](../docs/node-registration-retry-log-throttle-20261207.md).

2026-12-07 RPC target-stop lifecycle now waits for `RPCResponseWritten` (the local WebSocket writer's returned write attempt) before cancelling the Auth/Meta serving process. The queued channel remains a fallback for non-RPC callers; response bytes, authentication, limits and confirmation boundaries are unchanged. See [`docs/rpc-response-written-20261207.md`](../docs/rpc-response-written-20261207.md).

2026-12-07 Current HEAD network evidence includes fresh real Meta HashiCorp veth and iptables product reruns under normal/race; these remain same-host Linux gates.

2026-12-07 Started-rollback nested admin credential paths are checked for symlink escape before loading.

2026-12-07 The started-rollback CLI checks Authority and per-member admin credential `ClusterID` against the loaded target manifest before building any RPC client.

2026-12-07 `cmd/server` exposes a separate `migration-rollout started-rollback` action. It reads canonical operation and owner-proof files, exact completion/intent maps, and an explicit runtime descriptor for Authority/target endpoints, admin configs, stop requests and executable Cancel/Wait hooks; it then composes the existing `cmd/cluster` runtime builder and quarantine adapter. `step`/`rollback` remain unchanged, and no endpoint/credential/hook is inferred from state paths. See [`docs/migration-rollout-started-rollback-cli-20261207.md`](../docs/migration-rollout-started-rollback-cli-20261207.md).

2026-12-07 `cmd/cluster` now has `NewHashiCorpStartedRollbackQuarantineSet`: it snapshots exact target/Authority identity and rollback-inventory digest, owns copied destination/quarantine/state maps, and exposes a stopped zero-write non-serving member callback that revalidates durable evidence before the Authority whole-root quarantine helper. Executor `End` remains explicit; filesystem rename is idempotent per directory, not an atomic multi-directory transaction. See [`docs/migration-rollout-hashicorp-quarantine-adapter-20261207.md`](../docs/migration-rollout-hashicorp-quarantine-adapter-20261207.md).

2026-12-07 The StartedRollback runtime builder has a three-member authenticated HTTP test proving explicit stop request, target-owned markers, cancel/wait and shared inventory completion ordering. Product CLI and physical qualification remain open. See [record](../docs/migration-rollout-hashicorp-runtime-live-boundary-20261207.md).

2026-12-07 `cmd/cluster` adds `NewHashiCorpStartedRollbackRuntimeExecutor`, a strict explicit-input builder for Authority and per-member target Stop/Wait/inventory assembly. It never derives endpoints or hooks from paths; production CLI wiring, quarantine, cross-host and power-loss remain open. See [record](../docs/migration-rollout-hashicorp-runtime-builder-20261207.md).

2026-12-07 `HashiCorpStartedRollbackExecutorConfig.OwnerDrainSource` derives OwnerDrain and End from one Begin/End source through the exact operation adapter; explicit OwnerDrain/End mixing is refused, and Begin remains an explicit callback to avoid mutable-state operation inference. See [`docs/migration-rollout-owner-source-factory-20261207.md`](../docs/migration-rollout-owner-source-factory-20261207.md).

2026-12-07 `MigrationAuthorityOperationRPC.OwnerDrainCallback` validates the exact durable migration operation and scopes a started-rollback attempt whose Begin/End RPCs hold the remote Meta/Auth owner barrier. It owns no local lock or synthetic lease; normal/race ordering tests pass. Production CLI target lifecycle/quarantine, cross-directory, cross-host, power-loss and formal performance remain OPEN. See [record](../docs/migration-authority-operation-rpc-owner-drain-20261207.md).

2026-12-07 Current HEAD `cee6700d` has fresh normal and race same-host netns/iptables passes for Authority majority/fence/read-admission, Auth product and Meta product isolation. This evidence does not qualify cross-host, power-loss or formal performance. See [`docs/current-head-netns-multiwriter-20261207.md`](../docs/current-head-netns-multiwriter-20261207.md).

2026-12-07 `HashiCorpTargetStopInventorySet.ParallelComplete` is an explicit opt-in for bounded completion publication after shared inventory; indexed results and manifest-order errors remain deterministic, while exact/ancestor completion path overlap is rejected. Production defaults stay serial. See [`docs/hashicorp-target-completion-parallel-20261207.md`](../docs/hashicorp-target-completion-parallel-20261207.md).

2026-12-07 `cmd/cluster`'s initialization-transition refusal matrix reuses one real weighted fixture and clones only mutable configuration maps per case; it keeps no-state/no-command checks while avoiding repeated Authority startup. This reduces test setup time only and does not change rollout behavior. See [`docs/migration-transition-boundary-test-reuse-20261207.md`](../docs/migration-transition-boundary-test-reuse-20261207.md).

2026-12-06 `InspectHashiCorpTargetState` uses at most four workers for independent member reads, then validates indexed records in canonical manifest order. It preserves read-only descriptors, bounds, hashes and inventory ordering; no formal throughput or physical claim follows. See [record](../docs/authority-hashicorp-state-inventory-parallel-20261206.md).

2026-12-06 `HashiCorpTargetStopInventorySet.ParallelStop` optionally overlaps independent caller-owned Stop callbacks behind a four-worker cap, joins all of them, chooses errors in manifest order, and leaves inventory/completion after the all-stopped boundary. It defaults false and does not alter the production CLI. See [record](../docs/hashicorp-target-stop-parallel-20261206.md).

2026-12-06 `MaterializeHashiCorpTargetState` keeps manifest-order path preflight and serial publication but uses at most four workers for disjoint missing-member copy/inspect jobs. Each result remains indexed for deterministic errors and cleanup; source/destination rechecks and `SyncDir` boundaries are unchanged. See [record](../docs/authority-hashicorp-materialization-parallel-20261206.md).

2026-12-06 Auth product inventory assembly remains blocked by an observed identity mismatch: ordinary shared `raft:<GroupID>` runtime state cannot satisfy the unique target-manifest `PeerNodeID` plus strict identity readback simultaneously. Keep this as an explicit open compatibility item; no weakening or PASS claim. See [record](../docs/hashicorp-target-inventory-auth-peer-identity-20261206.md).

2026-12-06 `NewHashiCorpTargetStopInventorySetWithStateDirectories` is the explicit future product assembly seam: caller-supplied manifest, supervisors and state maps bind to the deferred batch reader; no path inference or lifecycle ownership is introduced. See [record](../docs/hashicorp-target-stop-batch-inventory-20261206.md).

2026-12-06 `HashiCorpTargetStopInventorySet` can run one caller-owned batch inventory after all stopped markers and reuse the digest for each completion; `HashiCorpTargetStateInventoryReader` binds the exact manifest/state map and defers strict inspection until then. This removes an O(members) repeated full-tree scan without changing lifecycle ownership. See [record](../docs/hashicorp-target-stop-batch-inventory-20261206.md).

2026-12-06 The typed `NewHashiCorpStartedRollbackExecutor` path now calls `HashiCorpTargetStopInventorySet.RunAllStoppedThenInventory`; a persisted completion cannot skip the target-owned stopped-marker check before inventory. The legacy callback remains caller-owned and unchanged. See [record](../docs/migration-rollout-hashicorp-executor-two-phase-20261206.md).

2026-12-06 Target-stop assembly has additive `Stop`/`Complete` phases and a manifest-ordered `RunAllStoppedThenInventory`; target-owned stopped markers prevent redial after clean owner return, while accepted-only recovery fails closed. End/quarantine, serving and physical-failure qualification remain external. See [two-phase record](../docs/hashicorp-target-stop-two-phase-20261206.md).

2026-12-06 Supervisor recovery reads a valid target-owned stopped marker before requiring live target callbacks, allowing post-crash inventory without redial; initial stop still requires Cancel/Wait. See [recovery record](../docs/hashicorp-target-stop-stopped-recovery-20261206.md).

2026-12-06 Target-stop lifecycle now has a target-owned clean-Run-return marker and a supervisor recovery path that refuses accepted-only redial; inventory/completion and Authority End remain external. See [stopped marker](../docs/hashicorp-target-stop-stopped-marker-20261206.md).

2026-12-06 Accepted-marker publication now rejects a marker whose canonical intent path belongs to a different target directory; this is a path-binding guard only. See [binding record](../docs/hashicorp-target-stop-accepted-marker-binding-20261206.md).

2026-12-06 `cmd/cluster.HashiCorpTargetStopInventorySet` binds caller-owned `HashiCorpTargetStopSupervisor` values to every validated HashiCorp manifest member, invokes them in manifest order, and returns strict completion records only after intent/member/caller/inventory checks. It is an assembly adapter; it does not own target processes or change CLI behavior. See [record](../docs/hashicorp-target-stop-inventory-set-20261206.md).

2026-12-06 `HashiCorpTargetStopInventorySet` validates and copies a complete HashiCorp target manifest/supervisor set, runs supervisors in manifest order, reloads canonical stop intents and requires strict post-stop completion/inventory bindings before returning proof-adapter records. It is caller-owned lifecycle assembly, not CLI or cross-host evidence. See [record](../docs/hashicorp-target-stop-inventory-set-20261206.md).

2026-12-06 Authority HashiCorp Linux veth/netns isolation tests assert child process liveness before interpreting stale/rejected operations; this guards same-host partition evidence only. See [record](../docs/authority-hashicorp-netns-liveness-20261206.md).

2026-12-06 `cmd/cluster.NewHashiCorpStartedRollbackExecutor` assembles a
fail-closed HashiCorp started-rollback executor from caller-owned owner,
Authority, target stop/inventory, quarantine and End callbacks plus exact
manifest-bound completion/intent maps. It copies the maps and loads canonical
markers only during target proof; it does not own lifecycle or alter the
server CLI. See [assembly record](../docs/migration-rollout-hashicorp-executor-factory-20261206.md).

2026-12-06 `StartedRollbackExecutor` can consume manifest-bound completion and intent directory maps as its single target evidence source. It loads the configured HashiCorp target manifest, enforces an exact member-key set, then reuses `BuildMigrationStartedRollbackTargetProofFromCompletions`; the map source is rejected for weighted targets and partial/ambiguous source selection. See [record](../docs/migration-rollout-started-rollback-manifest-completion-executor-20261206.md).

2026-12-06 `cmd/cluster.LoadMigrationStartedRollbackTargetCompletionsForManifest` derives completion descriptors from a validated HashiCorp target manifest and exact per-member completion/intent maps, checking static member and target identity before canonical marker loading. This is offline evidence assembly only; live inventory freshness and rollback lifecycle remain external. See [record](../docs/migration-rollout-target-completion-manifest-adapter-20261206.md).

2026-12-06 Started rollback target execution now binds the proof member set to the durable HashiCorp target manifest ID/digest before checkpointing. The codec's self-consistent set hash is no longer sufficient to omit a configured member; lifecycle/readback and quarantine remain external. See [record](../docs/migration-rollout-started-rollback-manifest-binding-20261206.md).

2026-12-06 `cmd/cluster` loads fixed per-member HashiCorp completion markers with symlink/path and canonical Authority checks before adapting them into started-rollback target proof. Each descriptor also binds the separately persisted stop-intent path, exact intent digest, target member ID and incarnation; path-only, digest-only or foreign-incarnation completion cannot be reused. It remains caller-owned evidence and does not establish target stop, inventory freshness, Authority End or cross-host semantics. See [record](../docs/migration-rollout-target-completion-file-loader-20261206.md).

2026-12-06 `StartedRollbackExecutor` can consume either a strict target proof callback or exactly one completion-marker callback; the latter invokes the canonical target-proof adapter before live-operation validation and durable checkpoints. Neither callback owns production target lifecycle or inventory collection. See [record](../docs/migration-rollout-started-rollback-completion-consumer-20261206.md).

2026-12-06 `cmd/cluster.BuildMigrationStartedRollbackTargetProofFromCompletions` is the strict completion-marker→started-rollback target-proof adapter. It canonicalizes per-member evidence and computes an order-independent aggregate inventory digest, while requiring the caller to supply real post-stop inventory digests. It does not perform lifecycle actions or claim production rollback completion. See [record](../docs/migration-rollout-target-proof-completion-adapter-20261206.md).

2026-12-06 Authority exposes `PrepareHashiCorpMaterialization`/`InspectHashiCorpMaterialization`, which bind the existing pre-start plan/checkpoint, seed inventory and restore bundle in a no-replace versioned marker. This is an offline boundary only; it does not start or authorize HashiCorp members. See [record](../docs/hashicorp-materialization-checkpoint-20261206.md).

2026-12-06 Files `CreateDataWithLeaseBatch` response and request validation use bounded prefix scans for duplicate identity checks, avoiding per-call maps while preserving strict K<=8 validation and error ordering. This is a local allocation optimization only. See [record](../docs/files-create-batch-decode-20261206.md).
2026-12-06 `StartedRollbackExecutor` consumes an already durable `hold_ended` intent through authenticated `EndStatus`, advances the quarantine checkpoint to `closed`, and treats a closed retry as a no-op. The EndStatus regression is same-host recovery evidence only; owner/target lifecycle and cross-directory/physical guarantees remain open. See [executor record](../docs/migration-rollout-started-rollback-executor-20261206.md).

2026-12-05 Auth HashiCorp/weighted netns/veth majority-loss gates were rerun on d54fde02: normal 5.820s/3.266s, stale writes rejected and watermarks unchanged. Same-host network evidence only. See [record](../docs/auth-netns-minority-cut-d54fde02-20261205.md).

2026-12-05 State8 release grants now have an optional per-member source-fence recheck; the coordinator uses it for weighted/HashiCorp sources. It is a fail-closed observation hook, not an operation token or atomic distributed transaction. See [record](../docs/hashicorp-serving-release-fence-recheck-20261205.md).

2026-12-05 Whole-transition collector recovery is now fixed-leader, bounded on explicit `CodeUnavailable`, and strict about leader-window history: only a synchronized barrier-only suffix may advance. See [record](../docs/hashicorp-whole-transition-read-window-retry-20261205.md).

2026-12-05 Files direct写窗口复用Dial阶段规范化的immutable chunking policy；固定/CDC格式与重连等价校验保持，局部micro不等于端到端性能资格。见[记录](../docs/files-chunking-policy-cache-20261205.md)。

2026-12-05 当前 HEAD `e84d0a79` 完成 disk4-only 2×(1k,10k) old/current 实跑和独立 verifier PASS；floor 687,398，write 180.169/2320.931、append 102.681/1839.832 ops/s。只绑定同宿主单 writer，正式性能、跨机、掉电与HashiCorp生产切换仍OPEN。见[资格](../docs/old-singlewriter-e84d0a79-2x2-qualification-20261205.md)。

2026-12-05 HEAD `f5abbf72` (source `aadd0e6f`): MigrationRollout explicit HashiCorp runtime maps reject parent/child overlap, seed all-present retries bind each initializing snapshot to the current CPFSAIM1 artifact SHA, and RPC outbound frames reuse conservative size admission at the connection writer. Auth, Meta and Authority same-host veth/netns regressions passed after the RPC source commit; see [runtime map overlap](../docs/migration-rollout-runtime-map-overlap-20261205.md), [seed image binding](../docs/hashicorp-seed-idempotent-image-binding-20261205.md) and [RPC size admission](../docs/rpc-frame-size-admission-reuse-20261205.md).

2026-12-05 当前 HEAD `f4a764f2`：RPC HMAC 超大 metadata 分块 streaming、HashiCorp quarantine 全成员预检和连接私有 JSON frame encoder/buffer reuse 已落地；只提供局部 allocation/rollback fail-closed 证据，不改变 wire、确认边界或完整生产切换状态。
2026-12-05 当前 HEAD `115a7b5d`；其测量绑定源码 `6668b50d`（后续仅 docs）完成 disk4-only 3×1,000 old/current c=1 基线并经独立 verifier PASS；write 178.977/2347.421 ops/s，append 97.571/1895.382，不能归因 encoder 或外推跨机/掉电。见[资格](../docs/old-singlewriter-f4a764f2-3x1-qualification-20261205.md)。

2026-12-05 当前 HEAD 的 Meta HashiCorp iptables/netns 真实产品门禁已重绑：三 Meta/三 RF3 Data、Raft 端口隔离、fencing、恢复收敛在 disk4 通过；仅同宿主证据。见[记录](../docs/meta-iptables-network-isolation-3f94c946-20261205.md)。

2026-12-05 `migration-authority-seed` validates action-specific flags before execution, preventing ignored source/fence/image/bundle values from being mistaken for evidence. See [record](../docs/migration-authority-seed-action-flags-20261205.md).

2026-12-05 The server seed sidecar action now preflights every member artifact and coordinator bundle before the no-replace publication loop, preventing known partial sets from a bad member or drifted bundle. Publication remains per-file offline evidence. See [record](../docs/migration-authority-seed-sidecar-preflight-20261205.md).

2026-12-04 Source captures have a public bounded loader with descriptor/symlink/canonical JSON checks; MigrationRollout consumption is still a separate versioned step. See[record](../docs/migration-source-capture-loader-20261204.md).

2026-12-04 MigrationRollout reuses a capture already fully validated within one Step/Status/Rollback call before receipt binding; calls never share cached artifacts and continue to re-read the source path. See [record](../docs/migration-rollout-source-capture-reuse-20261204.md).

2026-12-04 Authority source capture now has an exact source-side validator for manifest/cut, durable weighted fence/membership and separate native migration ID; the later coordinator config/state bridge remains planned. See [record](../docs/migration-source-capture-source-binding-20261204.md).

2026-12-04 Target proof/release_pending reread the durable weighted or HashiCorp source fence before Confirm, activation, or serving resume; the local negative regression is recorded in [migration-rollout-target-source-fence](../docs/migration-rollout-target-source-fence-20261204.md).

2026-12-04 Auth source capture → checkpoint → stopped-source preflight现在有公共只读校验入口，绑定Auth watermark和逻辑digest；operator fence/Stop/Wait仍是调用者责任。见[记录](../docs/auth-checkpoint-stopped-source-preflight-20261204.md)。

2026-12-04 Meta node registration在同代heartbeat直接复用已校验请求字节；仅gate变化时重新编码，避免无意义marshal。见[记录](../docs/meta-registration-heartbeat-reuse-20261204.md)。

2026-12-04 weighted Auth veth live-stale replacement-cut 窗口已记录，旧 leader 水位和重启追赶与原多数派路径分层。见[记录](../docs/auth-weighted-live-stale-netns-20261204.md)。

2026-12-04 Meta 真实 namespace/iptables 多数派丢失与恢复结果已记录，旧 writer fencing 和 applied cut 收敛保持独立证据。见[记录](../docs/meta-iptables-network-isolation-20261204.md)。

2026-12-04 old/current coordinator work-root 预检已与 multiwriter child 的 disk2/disk4 规则一致，避免部分 legacy 运行工件污染对比；性能矩阵仍需独立完整预算。见[记录](../docs/old-singlewriter-root-guard-20261204.md)。

2026-12-04 新增Auth Authority源检查点API/离线CLI，并用真实native计划ID串接认证源capture、fence、停止三源、native executor和bundle preflight；完整operator/目标启动仍OPEN。 见[实现与实测](../docs/auth-authority-source-checkpoint-20261204.md)。

2026-12-04 Authority migration callback已持native锁时try现有gate/Apply；争用返回原NotReady/Unavailable并退出native窗口。原quorum/native/Sync及普通/FSM/Clear保持，本步是局部活性修复。 见[修复与实测](../docs/authority-migration-quiesce-lock-order-20261204.md)。

2026-12-04 新增显式认证weighted source capture和membership v2；实际生产源捕获与后续完整迁移operator分层验收。 见[实现与实测](../docs/weighted-source-capture-20261204.md)。

2026-12-04 Files.QuiesceProof queued-writer deadlock is repaired by a fixed callback namespace scope; original mutation/flush and v1 semantics retained. See [record](../docs/files-quiesce-proof-writer-lock-20261204.md).

2026-12-04 actual state8 Meta/Auth public Step now has owned coordinator OS-process recovery qualification; parent owns products/lifecycle, coordinator phases and exact SIGKILL Wait are separately recorded. 见[record](../docs/hashicorp-coordinator-process-recovery-20261204.md)。

2026-12-04 显式state8/proof5消费者连接固定activation、认证whole proof、固定serving plan与release_pending；下一次Step授权，旧lane不升级。 见[record](../docs/hashicorp-rollout-initialization-transition-20261204.md)。

2026-12-04 新增Authority activation intent：固定原清单与激活时间，Prepare仅intent，Resume先全员evidence后release并补Sync；已有intent不重扫live Raft。当前仅独立API/真实产品测试接线，生产coordinator/state8仍OPEN。 见[实现与实测记录](../docs/hashicorp-activation-transition-intent-20261204.md)。

2026-12-04 新增whole-target初始化collector与ProofSet/外部source validator，直接认证首leader→三member→末leader，保持固定锚与原seed；仅同member有界追赶重试。当前不生成grant或接coordinator，完整切换/性能/物理仍OPEN。 见[实现与实测记录](../docs/hashicorp-whole-initialization-transition-20261204.md)。

2026-12-04 新增同窗口初始化联合采集入口：真实原 seed raw tree、完整 retained 控制历史、native effects 和未授权尝试观察。局部 producer 已接 Meta/Auth；whole-target consumer/coordinator/release_pending/回滚仍 OPEN。 见[实现与真实验证](../docs/hashicorp-initialization-transition-capture-20261204.md)。

2026-12-04 Authority增加显式本地完整seed后控制历史入口，复用同次native/durable window；代码/原失败/最终资格见报告，whole-target consumer和coordinator仍OPEN。 见[实现与真实回归](../docs/hashicorp-seed-history-verification-20261204.md)。

2026-12-04 新增 HashiCorp Meta 注册 cohort：预排请求共享真实新 barrier，迟到另轮；固定bootstrap RPC诊断C3 wall减少34.4–35.6%、C16减少83.5–84.6%，C1一轮慢12.16%。这是局部控制入口结果，完整迁移/文件性能仍OPEN。 见[实现与固定A/B记录](../docs/meta-registration-cohort-20261204.md)。

2026-12-04 显式 HashiCorp serving history：原始 origin、grant 前持久 intent、新 capture/member response2、rollout state7。局部机制与完整切换、性能/物理资格分开记录。 见[实现与实测记录](../docs/hashicorp-serving-authorization-history-20261204.md)。

2026-12-04 [HashiCorp成员本地采集](../docs/hashicorp-member-state-capture-20261204.md)：新增Leader/Follower完整native/durable观察与exact admin/CLI，固定原leader锚；静止heartbeat窗口真实产品资格与busy拒绝分开记录，全员迁移/性能/物理仍OPEN。

2026-12-04 新增首启 serving release plan/resume 本地执行器：完整固定 intent 先 Sync，逐成员发布精确 grant，业务/重选主/冷恢复后按原计划重试。整体生产转换与性能资格仍分开验收。 见[执行与验收记录](../docs/hashicorp-serving-release-plan-20261204.md)。

2026-12-04 当前入口增加原窗口内的初始化应用效应捕获；34 Go 功能、最终 1,663 输入及真实产品 normal/race/完整门禁详见记录。 见[实测记录](../docs/hashicorp-initialization-application-effects-20261204.md)。

2026-12-04 Auth native snapshot fixture releases final parent listener copies after all runtime 3→5→6/revocation/digest assertions and before original 8s serial stop/join. Original integrated race join FAIL is retained; logs/source support a backlog path without a failure-time stack. Isolated parent plus 8 test lines normal/race/full/vet/purebuild pass on 1650 frozen inputs; production unchanged, pending effects feature excluded and needs requalification. See [record](../docs/auth-native-final-listener-release-20261204.md).

2026-12-04 Actual Meta/Auth initialization capture v1 now binds immutable product owner milestones to one complete Authority durable/native/barrier window and exposes exact authenticated admin RPC/CLI. Same-host actual product normal/race and all five main gates pass on 1,650 frozen inputs after independent Gateway fixture repair a0c828d7. Historical local observation only; transition proof for every member, initialization effect classification, durable release plan and fenced rollback and performance/physical qualifications remain OPEN. See [record](../docs/hashicorp-product-initialization-capture-20261204.md).

2026-12-04 Gateway follower test now retains its replica endpoint before Gateway/Run startup using the existing listener owner; original bind-conflict race FAIL is retained, production unchanged. Isolated parent+one-test affected normal/race/full/vet/pure build pass on1639 frozen inputs. Pending initialization capture was archived and excluded, then must be restored/requalified. See [record](../docs/metadata-replica-gateway-listener-20261204.md).

2026-12-03 Weighted Authority now preserves definite no-index preappend refusal without retiring activation; nonzero proposals and either existing unknown cause retain original ErrIndeterminate/retirement. Real old4FAIL+1positive, fixed Authority/Lease normal/race and all main gates pass on1639 frozen inputs. No API/format/Sync/quorum or throughput claim. See [record](../docs/authority-weighted-preappend-refusal-20261203.md).

2026-12-03 Weighted replication now treats a validated higher snapshot floor as a probe hint only, bounded by durable Commit/last and an owner-local search floor. Real lost-ACK old16-response loop and fixed2-response exact anchor/new two-voter quorum/full FSM/cold reopen pass normal/race; bad-hint controls retain quorum state. Main affected/race/full/vet/pure build pass, all1638 inputs frozen. ACK/Sync/format/default/API unchanged; no throughput or physical qualification. See [record](../docs/raft-snapshot-forward-floor-20261203.md).

2026-12-03 Weighted follower term-conflict scanning now stops at the first log index S+1 above committed snapshot S. Real old16HTTP fixed-loop FAIL and fixed normal/race6-response convergence/cold-reopen PASS retained, plus original fixture failures. Full affected/race/repository/vet/pure build pass; no ACK/quorum/Sync/format/API or throughput claim. Other below-snapshot forward-hint recovery and full production/physical/performance acceptance remain OPEN. See [record](../docs/raft-snapshot-conflict-floor-20261203.md).

2026-12-03 Current clean3989 SDK264 runtime diagnostic retained full reads/RF3,2complete parsed Meta/Data traces,11joined processes/14rebound ports and102artifact audit. External root preflight FAILED then shell continued: no quiet-window or overall/performance PASS, no rerun. Aggregate syscall/sched waits are diagnostic only, not ACK fractions; original Sync/quorum/RF3/fencing/Close and formats unchanged. See [record](../docs/multiwriter-runtime-trace-20261203.md).

2026-12-03 Linked File Close now retires local references under the existing topology read lock after original successful sync/opMu ownership; orphan observation stays inside that lock, and orphan fallback preserves the original write-lock recheck/reap/retry path. Actual old Create-gate timeout and predicate-outside-lock orphan negative retained; fresh affected normal/race and full test/vet/pure build all pass. No new API/format/durability or throughput qualification. See [record](../docs/core-linked-close-topology-20261203.md).

2026-12-03 Fused create/prepare Gate fold NOT_ADOPTED: fixed1584full-read/RF3 files passed correctness, median+2.985007% failed5%. Original production Gate remains; formal gap stays OPEN. See [record](../docs/files-create-prepare-gate-screen-20261203.md).

2026-12-03 The weighted read-peer retirement record covers a real lost-notification regression and fresh-round scheduling repair. Its same-host SDK216 diagnostic is not formal throughput or production cutover qualification. See [record](../docs/raft-read-peer-retirement-20261203.md).

2026-12-03 [Durable HashiCorp verification](../docs/hashicorp-durable-state-verification-20261203.md) adds actual owned snapshot/log recovery evidence to complete native verification, within one real barrier/application window. It remains local and cannot authorize product serving or resolve the original coordinator transition alone.

2026-12-03 Online HashiCorp native verification now has one real owner barrier/current-cut window and four independently reconstructing native callbacks. It accepts exact existing legacy/abort encodings and compares full contents even at zero delta. This is a local integrity function; whole-target initialization/authorization/coordinator and performance/physical acceptance remain separate. See [record](../docs/hashicorp-online-native-verification-20261203.md).

2026-12-03 [Actual Meta first-start process qualification](../docs/meta-hashicorp-first-start-serving-process-20261203.md) binds three real Meta/three RF3 Data and full native state to committed core28adcad7. Held initialization, post-Complete FenceAll/Bind/service readiness, explicit fixture-proof grants, fresh-quorum rejection and cold recovery pass normal/race; all five main integration gates pass with the actual opt-in process fixture enabled in affected normal/race. Full external transition/coordinator/physical/performance qualification stays OPEN.

2026-12-03 [Native cold replay](../docs/hashicorp-native-cold-replay-20261203.md) maps the original Meta seed/native-ahead failure to complete retained-history/native reconstruction, preserved durable Authority cut, strict historical controls and completed-FSM capture frontier. Final1616-input main normal/race/repository/vet/build verification passes; coordinator/physical/performance gates remain separate.

2026-12-03 Actual Auth v2 first-start serving, failover and minority/refusal/recovery now have same-host product normal/race evidence on parent0fc1fd57 plus two test files; all1597 input hashes equal main. External transition proof remains a fixture; actual Meta v2 startup and coordinator repair remain OPEN. See [record](../docs/auth-hashicorp-first-start-serving-process-20261203.md).

2026-12-03 HashiCorp first-start live re-election now validates and reuses its historical Complete after the original fresh activation path, rejects future-term evidence and missing Complete after this process has successfully activated, and preserves original canonical bytes/no-replace publisher semantics. Real old-source three-process same-PID term3→4 fails; final normal/race and main gates are recorded separately. All volume/marker formats and public APIs stay unchanged. Coordinator activation/readback, verified whole-target transition and actual product qualification remain OPEN. See [record](../docs/hashicorp-first-start-live-reelection-20261203.md).

2026-12-03 [First-start serving quarantine](../docs/hashicorp-first-start-serving-hold-20261203.md): implemented Authority evidence/gate, Meta/Auth/Files coverage and opt-in rollout v6 staging. Trusted operator grants remain distinct from quorum/leases; proof-set consumer, actual activation/readback repair and full product startup qualification remain OPEN.

2026-12-03 Authority.ObserveHashiCorp now joins a real quorum/FSM barrier, validates same-term leader and owned immutable identity, reads one persisted application/FSM/head cut, requires every registered native watermark, and consumes Node.ObserveStore under existing lifetime/apply guards. Mandatory shared bounds, owned result/digest and zero-on-error semantics are covered by real runtime tests and full normal/race/repository/vet/pure-build gates. This is a local observation only: snapshot/native-content/authorized-transition/service-ready proof remain excluded; actual coordinator activation/readback conflict stays OPEN. See [record](../docs/authority-hashicorp-runtime-observation-20261203.md).

2026-12-03 [Consistent local Raft observations](../docs/raftstore-consistent-observation-20261203.md): bounded owned single-Tx Store image, Node identity/config binding and actual MVCC/cancel/lifecycle tests. Authority/coordinator integration and authorized activation proof remain OPEN.

2026-12-03 [Real activation readback conflict](../docs/migration-rollout-real-activation-readback-20261203.md): OPEN actual three-process/public-Step counterexample; authorized barriers change the full inventory, coordinator rejects after real completion. Full production migration remains unqualified.

2026-12-03 [Prepared-turnover screen](../docs/files-prepared-turnover-screen-20261203.md): NOT_ADOPTED after fixed three-pair scalar median+2.688042% below+5%; main has no candidate PrepareAcquireAfterRelease API or turnover path.

2026-12-03 [Native migration HeadHash compatibility](../docs/native-migration-headhash-20261203.md): real weighted nonempty source heads are 32 hex; native planning now accepts this existing Authority format and legacy64, retaining strict SHA256/exact cut binding.

2026-12-03 [Rollout source-fence binding](../docs/migration-rollout-source-fence-id-20261203.md): receipt-backed state reuses the durable source fence ID and rejects source identity drift before external lifecycle actions; complete conversion remains open.

2026-12-03 [Rollout fence ID fix](../docs/migration-rollout-fence-id-20261203.md): new public-Step IDs use the existing 32-lowercase-hex migration syntax; historical state IDs retain their original identity.

2026-12-03 [MigrationRollout first-start CLI](../docs/migration-rollout-first-start-cli-20261203.md): bundle/seed evidence is now wired to the durable coordinator; explicit per-member fresh roots may omit legacy primary Authority paths, while weighted-WAL/native conversion and cross-host/power-loss qualification remain open.

2026-12-03 [HashiCorp fresh Authority root set](../docs/hashicorp-authority-root-set-20261203.md): per-member first-start roots publish only migration/target manifests with no-replace publication and rollback quarantine; no authority.db/WAL conversion or rollout qualification.
2026-12-03 [Files aggregate batchcmp](../docs/files-direct-begin-prepare-batch-20261203.md): 修复后三轮 current-HEAD whole-file scalar/K8 诊断均完整读回、RF3 SHA 对齐，timed median 1.727895x；未单独计数 begin/prepare RPC，仍非正式 old/current 或跨机资格。
2026-12-03 [Files direct begin/prepare busy repair](../docs/files-direct-begin-prepare-batch-20261203.md): cleanup-permit saturation is explicit retryable pre-Acquire backpressure only when every item is busy with no plan; the retained failed batchcmp is not a performance result.
2026-12-03 [Files direct begin/prepare batch](../docs/files-direct-begin-prepare-batch-20261203.md): fixed/raw whole-file K=1..8 can fuse first-window control admission under immutable `VolumeInfo.BeginPrepareBatch`; strict wire/reconnect checks, scalar fallback and unknown/partial cleanup preserve each item's lease, RF3 and final Close boundaries. No throughput qualification.

2026-12-03 [HashiCorp replay read batching](../docs/authority-hashicorp-replay-batch-20261203.md): startup reconciliation reads bounded contiguous windows, then closes bbolt before existing native Apply/write transactions. Per-entry cancellation and sequence checks remain; no format or confirmation-boundary change.

2026-12-03 [Current HashiCorp process gate](../docs/meta-hashicorp-process-current-20261203.md): the product command runs three Meta and three RF3 Data processes with mTLS relay isolation, replacement and restart catch-up. Same-host only.

2026-12-02 [Offline Authority migration CLI](../docs/authority-migration-cli-20261202.md): `server migration-authority prepare|rollback` is a strict wrapper around existing directory staging/quarantine, with post-operation manifest reread and canonical digest. It does not perform WAL/native conversion or start Raft.

2026-12-02 [Weighted live stale-leader netns gate](../docs/meta-weighted-netns-stale-leader-20261202.md): product test keeps the old leader alive through replacement, restores its veth, rejects stale authenticated mutation without cut advancement, then verifies catch-up and SIGKILL/reopen readback. Same-host evidence only.

2026-12-02 [NativeRange A/B stopped evidence](../docs/native-range-ab-incomplete-20261202.md): frozen candidate/base, one baseline K8 fallback, no speed conclusion or qualification.

2026-12-02 [Weighted Meta native-range wiring](../docs/meta-native-range-wiring-20261202.md): production assembly, old/new scalar/K3/K8 proof and SIGKILL gates; end-to-end speed remains unmeasured for this change.

2026-12-02 [Weighted pending recovery fix](../docs/raft-pending-noncampaigner-recovery-20261202.md): remote-only uncommitted tail and Priority0 voters, actual ACK/SIGKILL failure, local-first scalar/batch and retained original Tx assertions.

2026-12-02 [Explicit native-domain range](../docs/authority-native-range-20261202.md) adds a weighted kernel path for two Authority journal transactions around the original native Apply/Sync obligations. It is opt-in and not yet production-wired or measured.

2026-12-02 [Native batch/proof SIGKILL regression](../docs/files-native-batch-proof-sigkill-20261202.md) adds four real outer process-kill boundaries to the normal three-voter integration. All voters die in one child; exact-root replay, RF3 full bytes and volume accounting are checked, without new performance or physical claims.

2026-12-02 [Authority source/target engine fix](../docs/authority-fence-source-target-engine-20261202.md) connects fresh fence admission, all-voter capability compatibility, pre-native snapshot validation and unchanged legacy seed normalization. Whole-product rollout, physical evidence and scalar/export performance remain OPEN.

2026-12-02 [Native batch + exact-proof regression](../docs/files-native-batch-proof-integration-20261202.md) connects the production placement native callback and whole-file batch proof in one three-voter test. Scalar fixture semantics are retained; crash windows and scalar/export performance remain OPEN.

2026-12-02 [K8 diagnostic at 8b1de811](../docs/wholefile-k8-three-round-8b1de811-20261202.md): three same-ELF scalar/batch rounds yield median 2.552213x with complete readback and independent validation. Explicit SDK batch only; no scalar/export, historical old/current or physical qualification.

2026-12-02 Files grant issuance uses one request-local membership list instead of one clone/sort per replica. Exact incarnation/health/scopes and all distributed admission/durability checks remain. See [record](../docs/files-grant-members-snapshot-20261202.md); no isolated throughput gain claimed.

2026-12-02 Whole-file diagnostic now binds actual batch capability/K/counts/order and symmetric full readback, with disk2/disk4 admission. It preserves defaults and explicitly separates logical counters from cumulative physical/native records. See [harness](../docs/wholefile-batch-evidence-harness-20261202.md).

2026-12-02 Batch exact-proof ownership/fallback validation is tracked in [the proof record](../docs/files-wholefile-postcommit-proof-batch-20261202.md). Production stays K=8; [K=16 and cleanup expansion](../docs/files-wholefile-batch-k16-20261202.md) are withdrawn experiments, not current capabilities.

2026-12-02 Multiwriter benchmark setup now resolves and reuses the parent `GOMODCACHE` while keeping HOME/GOCACHE and all workload state isolated. This closes a pre-cluster harness failure caused by network module downloads; it does not change the workload or grant performance qualification. See [record](../docs/benchmark-module-cache-20261202.md).

2026-12-02 Whole-file fixed/raw control fusion adds `CreatePrepare` and mutation-classified `direct.create_data_with_lease_begin_prepare`, reducing three serial Client→Gateway→Meta requests to two by composing the existing create-with-lease and begin/prepare handlers. Both Authority ranges, four application commands, three native Apply/Sync edges, three RF3 PUTs, Lease/Fencing/CAS and final Close remain. Only a clean pre-mutation fallback uses the old path; post-create responses retain the exact handle, malformed object/plan responses fail closed, committed lost ACKs never replay, and session Close drains acquired ownership. No throughput claim yet. See [record](../docs/files-create-prepare-fusion-20261202.md).
2026-12-02 The first Files direct snapshot after a replicated fixed/raw create may reuse the exact empty-file create barrier. A fresh-only core Handle stores generation+1 and consumes the proof only under `opMu` after durability checks; a repeat generation check rejects concurrent open/write, while local/eventual engines, mutation, stale/consumed proof and errors use the ordinary pre-drain. This removes one duplicate begin/prepare metadata Sync, not Authority ranges/native Apply+Sync, RF3, Lease/Fencing/CAS or final Close. See [record](../docs/files-created-direct-snapshot-20261202.md).


2026-12-02 Files combined `direct.begin_prepare` omits its middle Gate only with `IssueBatchAtGeneration`, which checks the captured service generation and signs in the same fresh Authority view. The dispatcher entry Gate remains; canonical hits take a post-prepare Gate; plain/nil issuers retain the old Gate. Final publication is independently gated, and RF3/Lease/Sync/quorum boundaries are unchanged. See [record](../docs/direct-begin-prepare-gate-reuse-20261202.md).

2026-12-02 The measured Multi-Writer write benchmark now times one whole `CreateDataWriteClose` per file and records actual `combined`/`ordinary_fallback`/`create_lease_fallback` and durable-close outcomes. Producer and verifier reject missing, unknown or inconsistent path evidence; capability is not treated as a hit. See `docs/whole-file-benchmark-path-20261202.md`.

2026-12-02 Optional Files `Client.CreateDataWriteClose` implements a new fixed/raw first-window `create-with-lease -> begin-prepare -> three RF3 PUTs -> direct.publish_commit_close` path. The final request keeps the original placement+namespace ordered range, receipt, Lease/Fence/CAS/expiry checks and uses the original core fresh Sync/Close before returning `durable_closed`; pre-handler refusals are explicit rejected outcomes, unknown ACKs do not replay and exact completed-handle close retries are bounded. Results expose the actual combined/ordinary/create-lease-fallback path instead of inferring it from negotiation. See [record](../docs/files-whole-file-close-20261202.md).

2026-12-02 The create+writerlease c1 A/B is complete but below gate at +3.34% median. It cuts durable Raft ranges about 3->2 while preserving five domain payloads, stays optional, and does not close the 20.54x old/current gap. See `docs/create-lease-c1-ab-20261202.md`.

2026-12-02 Multiwriter evidence distinguishes actual create-with-lease responses through `File.HasFirstWriteLease` and raw per-worker counters, so scalar fallback is not mistaken for the optimized path. See `docs/create-lease-path-counters-20261202.md`.

2026-12-02 Create-with-lease falls back before proposal when asynchronous cleanup has exhausted its bounded permits; the scalar create path remains the availability backstop. The real c=2 capacity regression and no-residual-lease test are recorded in `docs/create-lease-cleanup-fallback-20261202.md`.

2026-12-02 Benchmark SDK diagnostics expose `Client.HasCreateWithLease`; the multiwriter worker invokes `CreateDataWithLease` only for measured `write`, falling back before proposals on old servers and recording the selected path in per-worker checks. Seed/chunk/sync setup remain scalar after a real 32-way seed run exposed bounded-plan EAGAIN. See `docs/create-lease-benchmark-path-20261202.md`.

2026-12-02 Product migration-fence CLI netns gate uses the same real `gw`, three weighted Meta, and three RF3 Data ELF, with fence/status/clear and writerlease operations as separate product subprocesses. It validates authenticated mode-0600 evidence, zero-mutation Files proofs, a live majority with unchanged Authority cut and explicit rejected writes/controls, stale-cut/wrong-ID refusal, and exact-ID clear followed by a successful write. Normal/race harness runs pass on disk4; same-host only, without cross-host, power-loss, external operator fence, Auth control, or WAL/native conversion qualification. See [evidence](../docs/migration-fence-cli-product-netns-20261202.md).
2026-12-02 Optional `create_data_with_lease`/`Client.CreateDataWithLease` commits fixed/raw no-history namespace create and first writerlease Acquire in one weighted ordered range; the matching full first window adopts the durable create lease, while mismatch/old-peer/ineligible paths preserve scalar create+begin. Three-voter mechanism tests pass; no benchmark, cross-host or power-loss claim, and the 20.54x gap remains OPEN. See [record](../docs/files-create-writerlease-range-20261202.md).

2026-12-02 full-window raw `direct.begin_prepare` optionally merges begin snapshot/Gates, writerlease Acquire, placement reservation and Data grants into one control RPC; old peers and non-eligible windows stay scalar. Three-pair c=1 smoke median +6.11%, a control-RTT gain that does not reduce Authority commands or native Sync, so the 20.54x gap stays OPEN. See [record](../docs/direct-begin-prepare-rebase-20261201.md).


2026-12-01 Fixed/raw full-window writes may combine `direct.begin` and `direct.prepare` into an optional immutable `BeginPrepare` capability; the two original Gates, durable Acquire, placement reservation and later merged publish+namespace range remain. Old peers, partial/growing windows, CDC, append, history and non-fixed/raw encoders keep the two-request path. A new A/B is still required; the historical +4.993%% screen is not throughput qualification. See [record](../docs/direct-begin-prepare-rebase-20261201.md).
2026-12-01 `direct.publish_commit` gains an optional ordered-range form: one weighted Raft range carries the original placement command and its dependent namespace mapping, both native domains still Apply and Sync separately, and the mapping RAM publication waits for the whole range. History/CDC/append/old peers and non-weighted engines keep the scalar two-transaction path. Focused three-voter mechanism tests pass; three-pair c=1 smoke measured +2.65% median, below the 5% gate, so the 20x gap remains OPEN. See [record](../docs/multiwriter-placement-namespace-range-20261201.md).

2026-12-01 Weighted and HashiCorp Authority now perform explicit all-voter capability probes before proposing a migration fence. Missing/old/partitioned voters fail closed even when a quorum is healthy; HashiCorp uses authenticated `CPFS-CAP1` frames after the unchanged `CPFS-RFT1` hello. Product-ELF rollout, cross-host and power-loss qualification remain open. See [`docs/weighted-capability-barrier-20261201.md`](../docs/weighted-capability-barrier-20261201.md) and [`docs/hashicorp-capability-barrier-20261201.md`](../docs/hashicorp-capability-barrier-20261201.md).

2026-12-01 Map the public Authority snapshot fence gate: a durable replicated migration fence is reported as `ErrMigrationFenced` before the inactive runtime path; after the v2/v3 image change, fenced capture carries the exact fence/control metadata and restore remains suspended until consensus clear. See [record](../docs/authority-migration-fence-snapshot-gate-20261201.md).

2026-12-01 Current HEAD `2f324582` binds a real three-process HashiCorp netns/veth fence leader-kill gate: replicated fence survives SIGKILL, replacement rejects reads/writes, quorum clear reactivates and commits. Normal/race pass on disk4; same-host only. See [`docs/authority-migration-fence-leader-kill-20261201.md`](../docs/authority-migration-fence-leader-kill-20261201.md).

2026-12-01 HashiCorp snapshot producer bindings now reject duplicate static `PeerNodeID` values during side-effect-free `ValidateOptions`; this closes an identity ambiguity before marker publication. See [snapshot producer peer uniqueness](../docs/hashicorp-snapshot-producer-duplicate-peer-20261201.md).

2026-12-01 Public MigrationRollout rollback now exercises the first-start initializing seed path through durable proof/evidence validation and all-member quarantine; local synthetic fixture only, with weighted WAL/native, external fence, cross-host and power-loss limits explicit. See [record](../docs/migration-rollout-public-first-start-rollback-20261201.md).

2026-12-01 Authority netns recovery convergence now checks exact `DomainApplied` maps alongside `Last/Committed/Applied/HeadHash`; real same-host normal/race majority and read-admission reruns pass. This does not expand cross-host, power-loss, operator-fence or weighted WAL/native evidence. See [applied-cut evidence](../docs/authority-hashicorp-netns-applied-cut-20261201.md).

2026-12-01 Files FastCDC page preflight caches the exact fixed request envelope length for one upload window and refreshes it when Lease/Session/Handle identity changes; final canonical JSON, RF3, Lease/Fencing, CAS, mapping `direct.commit` and Sync/quorum boundaries remain unchanged. See [envelope cache](../docs/files-publication-batch-envelope-cache-20261201.md).

2026-12-01 Authority HashiCorp network flow is verified at source behavior commit `520495a0`: isolate follower → reject no-majority write/read → elect replacement → reject stale leader → catch up. The real netns/veth run is same-host Linux only. See [evidence](../docs/authority-hashicorp-netns-current-520495a0.md).

2026-12-01 MigrationRollout's HashiCorp first-start path now separates all-member offline target inventory proof from the runtime activation gate: after release, one valid leader-only completion marker plus strict validation of all existing markers is required before `serving`; follower absence remains pending. See [completion gate](../docs/migration-rollout-first-start-completion-gate-20261201.md).

2026-12-01 First-start activation is now a durable attempt→callback/barrier→completion sequence. Release/bootstrap alone stays pending; sidecars bind local NodeID and seed evidence, and a complete applied post-cut prefix is required before a follower skips historical-cut readback. See [record](../docs/hashicorp-first-start-activation-complete-20261201.md).

2026-12-01 Cold-restart correction: target preflight reads the receipt cut only for a sidecar-marked initializing bootstrap; once the member is completed, static receipt/inventory checks allow legal later journal entries and member rejoin. See [record](../docs/hashicorp-conversion-cut-restart-20261201.md).

2026-11-30 HashiCorp first-start conversion activation now performs one live source-cut readback against receipt journal/head/native watermarks, then latches after the first successful activation; static evidence remains checked on later terms. See [cut readback](../docs/hashicorp-conversion-cut-readback-20261130.md).

2026-11-30 MigrationRollout v4 first-start preflight is indexed in [architecture](architecture.md) and [rollout record](../docs/migration-rollout-first-start-preflight-20261130.md). It binds sidecar/seed evidence before lifecycle commands and releases per-runtime activation only after all members are complete; weighted/native conversion and physical qualification remain open.

2026-11-30 HashiCorp first-start sidecar is canonical offline evidence binding one initializing target member to migration/target/conversion-receipt/seed digests. No Raft open, state restore, completed marker, serving authorization, or WAL conversion is performed; the explicit executor/finalize/activation hold remains a next step. See [record](../docs/authority-hashicorp-first-start-sidecar-20261130.md).
The operator command `server migration-authority-seed sidecar --bundle` publishes these records per existing member directory plus the all-member bundle and fails closed on missing/symlinked destinations; partial output remains non-serving.
`HashiCorpFirstStartRestoreBundle` records the complete sidecar set for future all-member finalization, without opening Raft or authorizing service.
`LoadAndValidateHashiCorpFirstStartRestoreBundle` checks the bundle against sidecars in all existing state directories before Start and fails closed on missing/tampered files.

2026-11-30 HashiCorp target-manifest startup preflight now has an explicit conversion receipt/inventory gate; ordinary no-receipt materialized runtimes remain compatible, while receipt drift/missing inventory fails before Raft start. See [start gate](../docs/hashicorp-conversion-start-gate-20261130.md).
2026-11-30 Authority 增加独立 weighted→HashiCorp 非空转换 receipt validator：绑定 fence/cut、membership/config、CPFSAIM1/native domain 和完整 target members，canonical/no-replace；尚未接启动恢复或 WAL 转换。见 [receipt](../docs/hashicorp-conversion-receipt-20261130.md)。
2026-11-30 Meta HashiCorp product netns 新增独立 iptables 端口隔离门禁：每成员 mTLS Raft 端口与 HTTP 分离，自有 namespace chain、DROP counter、恢复精确收敛及 stale writer fail-closed 均由真实进程验证；仍是同宿主证据。见 [iptables gate](../docs/meta-hashicorp-iptables-netns-20261130.md)。

2026-11-30 Files FastCDC multi-leaf writes can consume the explicit placement publication batch. The client capability is immutable per connection and the namespace mapping remains a later direct.commit. See [CDC publication batch](../docs/files-cdc-publication-batch-20261130.md).

2026-11-30 Placement PublishBatch now consumes explicit weighted durable range commit for already-uploaded independent publication plans. True3voter evidence shows leaderRaftTx1 for3 commands with nativeSync3 retained; default Files consumer and performance qualification remain pending. See [publication batch](../docs/placement-publication-batch-20261130.md).

2026-11-30 Bounded official Meta/Data CPU diagnostic completed with36/36 integrity checks on frozen6a020de3; overlapping sampled stacks and7 Data events per stage are diagnostic leads only. No production consumer or measured throughput gain from mixed TransactBatch; cumulative820180. See [CPU evidence](../docs/multiwriter-cpu-diagnostic-20261130.md).

2026-11-30 Authority adds weighted-only explicit TransactBatch: one caller/prepare, independent original domain entries, term-bound durable Raft range and ordered native Apply/Sync. No automatic Files consumer, per-file command reduction or throughput qualification. New syscall evidence carries conservative786144 including trace/identity observations. See [implementation/evidence](../docs/authority-mixed-transact-batch-20261130.md).

2026-11-30 RPC exact-JSON writer candidate NOT_ADOPTED: fixed three-pair c1 median +3.6764% <5%, c8 +2.9146%, 712/712 integrity checks; original production codec retained. Carry cumulative747284 (including prior599310) into the next diagnostic budget. See [record](../docs/rpc-frame-encoder-screen-20261130.md).

2026-11-30 No-history external single-check candidate NOT_ADOPTED: fixed three-pair c1 median +1.1052% <5%; c8 +0.6485%, 705/705 integrity checks and 12000 measured writes plus12000 fullreads pass. Candidate source/tests stay only in disk4; active code retains original Get/CAS/quota/Modify boundaries. See [screen](../docs/core-external-single-check-screen-20261130.md).

2026-11-30 [Auth native Authority snapshots](../docs/auth-native-authority-snapshot-20261130.md): shared weighted/HashiCorp registration captures original typed records and payload hash in bounded versioned image; transactional restore publishes RAM after commit, keeps retirement/feed monotone and retains verified native-ahead startup state until tail admission. Real source/three-target/runtime tests pass locally.

2026-11-30 [HashiCorp producer-bound snapshots](../docs/hashicorp-snapshot-producer-binding-20261130.md): complete validated target-member mapping permits cross-member peer provenance while preserving every group/config identity check; same-host three-process install/cold reopen/append normal/race pass.

2026-11-30 [HashiCorp sparse-WAL restart](../docs/hashicorp-snapshot-covered-wal-gap-20261130.md): verified snapshots authorize only covered holes; bounded actual-record traversal retains every historical configuration check. Store.VisitLogs returns owned records from one read Tx; wire/disk/Sync unchanged.

2026-11-30 [Meta long-generation activation](../docs/meta-long-incarnation-activation-20261130.md): fence audit reason contains bounded term/Activation; complete opaque Incarnation remains in Authority identity/journal. Real local SDK readiness/backend Sync/full readback and old-code failure covered.

2026-11-30 [Auth first-namespace policy](../docs/auth-first-namespace-policy-20261130.md): transaction-visible cursor sets MultiUser immediately; legacy open repairs derived header while preserving every non-header raw record, including exact native applied marker. Original quorum/Sync/schema stay unchanged.

2026-11-30 [old/current cumulative budget](../docs/old-singlewriter-cumulative-budget-20261130.md): 3×(1k,10k) needs at least 1,031,097 file/operation records. The coordinator now refuses known over-limit execution before building; defaults/verifier remain unchanged. Current formal requalification and write gap remain OPEN.

2026-11-29 weighted Files now uses bounded exact completed-token handoff into one new AcquireAfterRelease. Fixed three-pair screen: c1 +10.7448%, c8 +14.0008%, actual per-file/per-replica commands 5.08091→4.08236 and final leases empty. See [implementation, tests and limits](../docs/files-release-acquire-screen-20261129.md).

2026-11-29 writerlease AcquireAfterRelease can retire up to 64 exact completed tokens and install one lease in a single original v1 acquire command; failures do not separately publish cleanup. The bounded weighted Files ownership wiring and fixed end-to-end A/B now pass. See [kernel](../docs/writerlease-acquire-after-release-kernel-20261129.md).

2026-11-29 HashiCorp Authority/adapter startup rejects malformed local certificate DER and missing/mismatched signer keys before persistent identity publication; peer TLS trust and wire formats remain unchanged. See [record](../docs/hashicorp-local-key-preflight-20261129.md).

2026-11-29 Current corrective product gates: Auth HashiCorp netns/veth normal/race 4.28/4.92s and Meta 15.79/17.14s pass at `11daf32c` plus the fallback fix. Ordinary multi-member runtimes keep shared `raft:<GroupID>` PeerNodeID fallback; static member NodeID supplies Raft uniqueness. Same-host evidence only; see [current Meta/Auth evidence](../docs/meta-auth-hashicorp-netns-current-11daf32c.md).

2026-11-29 Authority HashiCorp netns/veth majority-loss and read-admission gates were rerun at HEAD `917ee031` (normal/race 1.30/1.46s and 12.52/19.86s). The live stale rejoin remains below the replacement cut until catch-up; this is same-host evidence only. See [current Authority gate](../docs/authority-hashicorp-netns-current-917ee031.md).

2026-11-29 HashiCorp runtime assembly keeps the shared `raft:<GroupID>` PeerNodeID fallback for ordinary multi-member runtimes because static member NodeID is the Raft identity; a published target manifest still binds per-member PeerNodeID when present. See [fallback compatibility fix](../docs/hashicorp-peer-node-id-fallback-regression-20261129.md).

2026-11-29 Auth HashiCorp product netns/veth now keeps the old leader alive through replacement, rejects its first direct stale namespace mutation after veth restoration, and checks watermarks before catch-up. This is same-host Linux evidence only. See [Auth live stale gate](../docs/auth-hashicorp-live-stale-netns-20261129.md).
2026-11-29 `MigrationRollout` state v3 persists `start_attempted` before target Start; resume skips duplicate Start and enters target confirmation. The state validator rejects pre-start phases with the marker and target/serving phases without it; legacy v1/v2 target/serving states infer the historical marker before validation and upgrade on write. This is durable local crash handling only; operator drain/fence, WAL/native conversion, cross-host and power-loss remain open. See [start attempt marker](../docs/migration-rollout-start-attempt-marker-20261129.md).
2026-11-29 `MigrationRollout` validates kind-specific Files/Auth quiesce proofs (namespace drained state, service identity, Auth epoch/incarnation, exact `DomainApplied["auth"]` sequence and canonical JSON) before accepting Meta/Auth fence evidence. Wire, volume, journal, Sync/quorum and migration formats remain unchanged; this is local rollout fail-closed evidence only. See [quiesce proof binding](../docs/migration-rollout-quiesce-proof-binding-20261129.md).

2026-11-29 Meta product HashiCorp netns/veth now keeps an isolated old leader alive through replacement, restores its veth, and rejects the first direct stale write before catch-up; normal/race opt-in runs pass. This is same-host Linux evidence only. See [live stale gate](../docs/meta-hashicorp-live-stale-netns-20261129.md).

2026-11-29 Multi-Writer 写路径热点审查绑定 `c4084307` 与 disk4 微基准/profile；没有安全生产旁路，`direct.publish_commit` 锁外化须先证明 prepared owner、Lease/CAS、取消和 Close 回收。正式 20× old/current gap 仍 OPEN。见 [热点审查](../docs/multiwriter-writepath-hotpath-audit-20261129.md)。

2026-11-29 `MigrationRollout` HashiCorp `target_confirming` now verifies a v3 proof against a fresh post-start inventory digest, allowing only `raft.db` changes from `Node.Start`; identity/bootstrap/snapshot drift and missing members fail closed. v2 remains for non-HashiCorp targets. See [target readback](../docs/migration-rollout-target-readback-20261129.md); no WAL/native, cross-host or power-loss qualification.

2026-11-29 HashiCorp runtime target preflight now checks all static-member TLS fingerprints against configured pins before `Node.Open`; this is a local fail-closed identity check and does not change the migration, WAL/native or cross-host boundaries.

2026-11-29 The Meta product netns/veth fixture also uses per-run names; current product normal/race runs cover RF3 and lease/fence readback on the owned same-host topology.

2026-11-29 Authority/Auth netns fixtures use per-run bridge/namespace/veth tokens to avoid stale PID-name collisions; current normal/race evidence is rebound after the fix and remains same-host only. See [record](../docs/netns-harness-unique-names-20261129.md).

2026-11-29 direct immutable snapshot 现在把同一次 snapshot 的 `ExternalVersion` 传给 Files direct plan，避免重复 JSON/hash；该优化不改变 wire/volume format、Sync、RF3 或 fencing 语义，正式 old/current 20× 写差距仍 OPEN。见 [记录](../docs/direct-snapshot-version-reuse-20261129.md)。

2026-11-29 `MigrationRollout` 从 durable `starting` intent 恢复时，在任何 transfer、target materialize 或 `Start` 前重验 source-cut Meta/Auth fence evidence；证据被篡改或漂移则保持 phase 并 fail closed。该项只修复本机 crash-resume 窗口，不是 operator drain/fence、WAL/native conversion、跨机或掉电证明。见 [`migration-rollout-start-resume-fence-revalidation`](../docs/migration-rollout-start-resume-fence-revalidation-20261129.md)。

2026-11-29 [current Authority netns gate](../docs/authority-hashicorp-netns-current-20261129.md) is rebound to `21c41a95`: MajorityIsolation 1.15/1.56s and ReadAdmissionBeforeLeaseExpiry 16.39/14.09s normal/race, with owned disk4 resources cleaned; cross-host, power-loss and operator rollout remain OPEN.

2026-11-29 The direct durable Sync/Fsync elision was withdrawn after the cross-session shared-Handle audit; the active client keeps server barriers. See [`withdrawn proof`](../docs/direct-durable-sync-elision-withdrawn-20261129.md).

2026-11-29 Authority migration 新增 `PrepareHashiCorpAuthoritySeed`：先读取与 manifest 精确匹配的 source durable `MigrationFence`，再使用已验证 CPFSAIM1 为每个静态成员生成 fresh identity/configuration/raft.db/snapshot，初始化 marker 在 Node.Start 前保持 initializing，失败目录进入 quarantine；Linux 发布为 `RENAME_NOREPLACE`，seed inventory 不复用 serving inventory。该路径仍不做 weighted WAL 转换、source 成员集合/operator drain-fence 或跨机/掉电证明。见 [`docs/authority-hashicorp-fresh-seed-20261129.md`](../docs/authority-hashicorp-fresh-seed-20261129.md)。

2026-11-29 私有 Meta phase recorder 的结果与边界见 [固定两组阶段诊断](../docs/multiwriter-meta-phase-diagnostic-20261129.md)；它不进入生产依赖图，下一优化点是 direct.publish_commit / files.gate_wait。

2026-11-29 weighted scalar piggyback 固定筛选拒绝：c1 +4.778374048790468%未达原5%。主树仍原notify/read LeaderCommit/bool wanted；两代17QA、真实负控及独立证据审计各保范围，候选未进入主树。 见[拒绝记录](../docs/raft-commit-piggyback-screen-20261129.md)。

2026-11-29 [写路径阶段诊断](../docs/multiwriter-writepath-phase-diagnostic-20261129.md)完成clean dc22056产品+私有SDK固定两例；实际等待集中RPC，c1 publish_commit/c8各worker begin最大。插桩未进主树；38k全ok不授提速，历史差距和原OPEN保持。

2026-11-29 [离线journal验证工具](../docs/multiwriter-offline-journal-verifier-20261129.md)是build-ignore脚本，只读已停止的三Meta weighted完整journal及native marker；Tx.ID不再作为精确成败模型，不授原screen或性能资格。

2026-11-29 native checkpoint筛选未采纳：c1三对中位仅+2.6747598814%，生产及专用新测试全部归档撤回，当前仍普通native Register/原两笔Authority事务。原全量失败/core夹具修复及恢复验证独立绑定；性能差距继续OPEN。 见[拒绝记录](../docs/authority-native-checkpoint-screen-20261129.md)。

2026-11-29 [CreateFile 发布夹具](../docs/core-create-publication-fixture-20261129.md)等待既有 Namespace RAM 发布边界，保留拓扑/句柄断言，生产不变；原失败、真实负控及六QA分别留存。

2026-11-29 [scalar Acquire借用规划筛选](../docs/writerlease-acquire-borrow-screen-20261129.md)NOT_ADOPTED：c1未过原门槛、原最终verifier FAIL。当前生产scalar clone，330行测试保留；首轮恢复FAIL与f9后六QA独立绑定，历史差距OPEN。

2026-11-29 [RPC 终端响应退休顺序](../docs/rpc-response-retirement-20261129.md)：有界队列成功入队后移交 writer，响应可见前退休旧 active；真正执行中限流、取消与 Close 保持。定向验证完成，完整17QA与独立审核已完成。

2026-11-29 [Files 读/删除夹具顺序修复](../docs/read-unlink-fixture-order-20261129.md)只增加测试事件门，生产路径不变；旧失败、新normal/race各400 PASS及六QA分别绑定，Acquire性能screen仍待新干净基线。

2026-11-28 HashiCorp Bootstrap 改等真实 ReadBarrier/FSM future并在等待后复核ctx/poison，普通写仍VerifyLeader，原term/quorum/native Sync/格式保持。旧四失败叶由离线WAL两条不同seq1证实；五case×20 normal/race各100叶PASS、三overlay负控真实FAIL，完整17QA/四实际ELF/八normal-race网络门禁通过。1415输入110d4d38…冻结，无文件吞吐A/B，不修已有poison WAL，20.5397倍写差距与迁移/在线重建/跨机掉电继续OPEN。 见[实现与证据](../docs/authority-hashicorp-bootstrap-prefix-20261128.md)。

2026-11-28 [weighted Bootstrap fresh-zero cut](../docs/authority-bootstrap-cut-20261128.md)新增准备前journal重验及engine完整前缀拒绝，不改已有历史no-op或真实quorum/Sync。旧源码三反例、四case×20 normal/race各80PASS、三机制负控通过；完整17QA及八项实际normal/race网络门禁通过，无新格式/API/吞吐资格，20.5397倍写差距仍OPEN。

2026-11-28 [weighted Entry decoder筛选](../docs/weighted-entry-decode-screen-20261128.md)NOT_ADOPTED：micro raw速度+71.691988%/+87.955108%，真实c1三对−0.2922779556%/1正，未达原≥5%且2正。生产回b188严格decoder，五兼容测试+Fuzz保留，无新API/格式；同步事务成本与20.5397倍写差距仍OPEN。

2026-11-28 HashiCorp读准入保留每次新LogBarrier/多数派/FSM，只去掉紧邻它前的重复VerifyLeader；View末尾同任期/Active与migration fence原规则不变。1412输入、全QA、真实普通/race Meta/Auth和两机制负控已绑定；默认weighted20.5397倍写差距继续OPEN。 见[实现与真实验证](../docs/hashicorp-read-admission-20261128.md)。

2026-11-28 clean detached8cd3639的正式old/current声明矩阵3×(1k/10k)完成，原独立verifier18检查PASS、12rawround+6current summary，wall2192.968275s。10k write107.676 vs2211.629289 ops/s（current/legacy0.04868628，仍慢20.5397倍），random_read391.996 vs71188.052931；PASS仅指证据/正确性矩阵，不是性能目标达成。 本批不覆盖1M、跨机、掉电或Hashi生产迁移，Go分层/确认边界保持。 见[正式对比记录](../docs/old-singlewriter-qualification-8cd3639.md)。

2026-11-28 weighted Meta Files采用sealed-cohort fresh Gate：实际新quorum前封闭成员，晚到者下一轮，root拥有可重试Close；同宿主3对c8中位+10.3548865741%、c1−0.2645906961%，12k写/全读零失败，实际race产品netns通过。历史写差距/正式/物理项保持OPEN。 见[实现与实测](../docs/meta-files-gate-cohort-screen-20261128.md)。

2026-11-28 Files Acquire range collector候选NOT_ADOPTED并撤回：真实合批少2,994 Authority Tx，c8三对中位4.9902600961%严格未达原5%；生产Files仍scalar，8986159显式range内核保留，写差距OPEN。 见[筛选记录](../docs/files-acquire-range-screen-20261128.md)。

2026-11-28 [WAL-only range Apply](../docs/authority-wal-range-apply-20261128.md)接通显式 weighted 命令组的 Authority 同步事务和 Writerlease 私有状态发布；Files 自动收集、实际吞吐及当前完整资格仍 OPEN。

2026-11-28 [Meta具体FD诊断](../docs/multiwriter-meta-fd-20261128.md)：clean523c6f7、1k真实写+全读无失败，Authority/WAL合计99,318成功fdatasync、80.712%选中pwrite字节；确认主写流位置，尚无新吞吐优化。

2026-11-28 [分进程I/O证据](../docs/multiwriter-process-io-20261128.md)已落地：有界身份采样与独立sidecar验算；真实2k写/2k全读零失败，本轮Meta占sampled write_bytes约94%，下一步追具体DB，写入差距仍OPEN。

2026-11-28 [Raft freelist实验](../docs/raft-freelist-screen-20261128.md)NOT_ADOPTED并撤回：少写WAL页15.99%未转化为真实三对c1提速（中位−0.0615%）；生产仍原opts，写入差距OPEN。

2026-11-28 [begin+prepare候选](../docs/direct-begin-prepare-screen-20261128.md)已撤回：三对c1中位+4.9929637955%未达5%，c8−0.2525363755%。生产仍direct.begin→direct.prepare；读票批签改动保留，写差距仍OPEN。

2026-11-28 format-2 RF3 read-page issuance now shares one fresh Meta view for up to three exact read-page grants through the existing batch interface; independent Auth admission and per-token scopes remain. See [read-page grant batch](../docs/read-page-grant-batch-20261128.md).

2026-11-28 HashiCorp fresh staging now has a read-only validator bound to the v2 identity, initializing marker, exact bootstrap configuration and identity-bound, checksummed snapshot bytes; `raftstore.OpenReadOnly` prevents validation from creating buckets or mutating `raft.db`. This is offline evidence only and leaves weighted WAL/native conversion, quorum equivalence, fencing, cross-host and power-loss open. See [`../docs/hashicorp-fresh-snapshot-validation-20261128.md`](../docs/hashicorp-fresh-snapshot-validation-20261128.md).
2026-11-28 MigrationRollout fencing resume now performs the same source/member preflight as stopping resume before repeating an external Fence command; the phase remains durable and fail-closed on drift. See [`../docs/migration-rollout-fence-resume-preflight-20261128.md`](../docs/migration-rollout-fence-resume-preflight-20261128.md). This does not implement operator fencing or cross-host/power-loss semantics.

2026-11-28 [`4e75209` old/current qualification](../docs/old-singlewriter-qualification-4e75209.md) binds the current detached source to a verified 3×(1k/10k) comparison. The roughly 0.0485 current/legacy 10k-write ratio is recorded as a real durability-path gap; it does not authorize weakening Sync/quorum or extend to cross-host/power-loss evidence.

2026-11-28 [`090bc4a` pprof diagnostic](../docs/multiwriter-pprof-diagnostic-20261128.md) records the current clean smoke profile and binds the observed Meta bbolt/Raft/RPC/JSON costs. It is diagnostic-only; no confirmation-boundary shortcut or formal throughput claim follows.

2026-11-28 Authority fence evidence now has an idempotent same-fence retry path after durable publication, preserving the original source cut and rejecting conflicting identities; first-install quorum and watermark checks remain unchanged. See [`../docs/authority-fence-evidence-retry-20261128.md`](../docs/authority-fence-evidence-retry-20261128.md)。

2026-11-28 MigrationRollout `stopping` 恢复重试现在在再次 Stop 前验证 HashiCorp source 全成员目录，关闭 inventory 不变但成员状态漂移的重复停机窗口；不改变 operator fence、WAL/native 或跨机边界。见 [`../docs/migration-rollout-stop-resume-preflight-20261128.md`](../docs/migration-rollout-stop-resume-preflight-20261128.md)。

2026-11-28 RAID5/EC 现在有确定性的 foreground Repair/different-key write 并发证据；后台全量重建、reshape、进度/代际协议仍未实现。见 [`../docs/array-repair-different-key-concurrency-20261128.md`](../docs/array-repair-different-key-concurrency-20261128.md)。

2026-11-28 weighted Raft `advanceCommitLocked` 将下降候选检查合并到单一 bbolt read transaction，逐项 raw/WAL 校验和 fail-closed 保持；这是本地事务开销优化，不是端到端吞吐资格。见 [`../docs/raft-commit-range-read-20261128.md`](../docs/raft-commit-range-read-20261128.md)。

2026-11-28 `cmd/auth/weighted_network_netns_linux_test.go` 增加默认 weighted AuthServer 的真实三进程 netns/veth 门禁，normal/race 实测通过；这是同宿主网络故障证据，不是跨机/掉电/生产转换资格。见 [`../docs/auth-weighted-netns-20261128.md`](../docs/auth-weighted-netns-20261128.md)。

2026-11-28 HashiCorp target-manifest publication now walks final/ancestor components before creating or linking the canonical file; this local path guard leaves identity, format and fsync semantics unchanged and is not WAL/native or cross-host qualification. See [`../docs/hashicorp-target-manifest-path-guard-20261128.md`](../docs/hashicorp-target-manifest-path-guard-20261128.md).

2026-11-28 HashiCorp target-state quarantine now rejects final/ancestor symlink roots before creation/rename; this is local path hardening and does not change migration format, cross-directory atomicity, WAL/native conversion or physical-failure qualification. See [`../docs/hashicorp-target-quarantine-path-guard-20261128.md`](../docs/hashicorp-target-quarantine-path-guard-20261128.md).

2026-11-28 `MigrationRollout` 对配置 source transfer 的 HashiCorp 成员状态增加 stop 前全量只读 preflight，并保留 fence 后 copy 前复核；这是 rollout fail-closed/停机窗口收敛，不是 WAL/native conversion 或跨机/掉电资格。见 [`../docs/migration-rollout-source-state-preflight-20261128.md`](../docs/migration-rollout-source-state-preflight-20261128.md)。

2026-11-28 Product Meta HashiCorp and weighted netns/veth gates are rebound to
source `1c7050e` with normal/race results and pure-Go ELF provenance; they remain
same-host evidence only. See
[`docs/meta-auth-hashicorp-product-netns-current-1c7050e.md`](../docs/meta-auth-hashicorp-product-netns-current-1c7050e.md).

2026-11-28 Current `fdfa36b` HashiCorp Authority netns/veth normal/race gate
passes with real majority loss, inactive old leader, replacement and catch-up;
it remains same-host Linux evidence only. See
[`docs/meta-hashicorp-authority-netns-current-fdfa36b.md`](../docs/meta-hashicorp-authority-netns-current-fdfa36b.md).

2026-11-28 The current `9a78c5c` target-state rehearsal passed in normal and
race modes with three mTLS HashiCorp members, leader replacement and rollback
quarantine. It remains same-host lifecycle evidence; no WAL/native conversion
or cross-host/power-loss qualification follows from it. See
[`docs/authority-hashicorp-target-rehearsal-current-9a78c5c.md`](../docs/authority-hashicorp-target-rehearsal-current-9a78c5c.md).

2026-11-28 Rollback accepts a HashiCorp Authority quarantine only after
validating any existing reserved target manifest against the Authority
migration and durable rollout target identity; a missing file remains
compatible with pre-publication rollback. This is local evidence binding, not
WAL/native conversion or cross-host/power-loss proof. See
[`docs/hashicorp-target-manifest-materialization-20261128.md`](../docs/hashicorp-target-manifest-materialization-20261128.md).

2026-11-28 HashiCorp migration rollout now publishes the validated target
manifest into the prepared Authority destination before start, binding the
versioned per-member `PeerNodeID` used by command assembly to the directory
the target actually opens. Publication is canonical/no-replace and moves with
Authority quarantine; it does not create HashiCorp WAL state or close the
multi-member offline conversion blocker. See
[`docs/hashicorp-target-manifest-materialization-20261128.md`](../docs/hashicorp-target-manifest-materialization-20261128.md).

2026-11-28 `cmd/server.writeMigrationFenceEvidence` rejects final/ancestor
symlinks before temporary evidence creation and rename, closing standalone
fence-output redirection. See
[`docs/migration-fence-evidence-path-guard-20261128.md`](../docs/migration-fence-evidence-path-guard-20261128.md).

2026-11-28 HashiCorp assembly now consumes the exact version-1 target-manifest
NodeID→PeerNodeID mapping when present, while preserving the shared
`raft:<GroupID>` spelling for no-manifest legacy directories. The remaining
production blocker is offline multi-member WAL/native conversion and rollback.
See [`docs/hashicorp-peer-node-id-assembly-20261128.md`](../docs/hashicorp-peer-node-id-assembly-20261128.md).

2026-11-28 HashiCorp target startup performs a read-only runtime preflight
against `hashicorp-target.json`: cluster/group/generation/epoch, the complete
static member address set, and the local Advertise/PeerNodeID/incarnation (plus
the local TLS pin when configured) must match. Command assembly now selects the
same exact member identity before Authority open; the path does not convert
WAL/native state. See
[`docs/hashicorp-target-runtime-preflight-20261128.md`](../docs/hashicorp-target-runtime-preflight-20261128.md).

2026-11-28 HashiCorp ViewBarrier now takes its final upstream status inside the
existing `raftApplyMu` section and projects the full Authority snapshot from it,
removing a duplicate status lock read while preserving the callback's fresh
term/leader check and dispatch-backlog semantics. See
[`docs/hashicorp-view-status-lock-20261128.md`](../docs/hashicorp-view-status-lock-20261128.md).

2026-11-28 The real Authority veth/netns gate now explicitly observes the
isolated old leader becoming inactive and rejects a mutation through its local
control path before replacement election and catch-up. This is stronger
same-host evidence only; it does not qualify cross-host or power-loss behavior.
See [`docs/hashicorp-authority-netns-old-leader-assertion-20261128.md`](../docs/hashicorp-authority-netns-old-leader-assertion-20261128.md).

2026-11-28 Authority-only netns evidence is rebound to `c7abb36` with pure-Go
and race PASS (1.546s/2.610s) and clean namespace/helper cleanup. This remains
same-host Linux evidence; see
[`docs/hashicorp-authority-netns-current-c7abb36.md`](../docs/hashicorp-authority-netns-current-c7abb36.md).

2026-11-28 Authority-only netns evidence is rebound again to `5552c18` after
making the no-majority negative control wait for `Active=false`; pure-Go/race
PASS was 1.457s/2.599s, with clean namespace/helper cleanup. See
[`docs/hashicorp-authority-netns-current-5552c18.md`](../docs/hashicorp-authority-netns-current-5552c18.md).

2026-11-28 HashiCorp `RaftStatus` reuses one poison snapshot for its `Ready` and
`Error` projection, removing a duplicate diagnostic lock read without touching
admission or durability. See
[`docs/hashicorp-raft-status-poison-snapshot-20261128.md`](../docs/hashicorp-raft-status-poison-snapshot-20261128.md).

2026-11-28 HashiCorp Meta product netns/veth gate is rebound to `05914a4`:
pure-Go/race product runs PASS (15.878s/27.421s) with RF3 Data, paused-writer
fencing and restart catch-up; it remains same-host evidence. See
[`docs/meta-hashicorp-netns-current-05914a4.md`](../docs/meta-hashicorp-netns-current-05914a4.md).

2026-11-28 The default weighted Meta product netns/veth gate is rebound to
`43d8d3b`: pure-Go/race product runs PASS (23.269s/30.509s) with majority-loss,
old-leader SIGKILL and restart catch-up. It remains same-host evidence; see
[`docs/meta-weighted-netns-current-43d8d3b.md`](../docs/meta-weighted-netns-current-43d8d3b.md).

2026-11-28 The Authority netns no-majority negative control now waits for the
isolated leader's `Active=false` before checking mutation rejection, avoiding a
single transient transport error as evidence. See the old-leader assertion
record for the same-host scope.

2026-11-28 `utils/raft` skips duplicate-ACK `advanceCommitLocked` calls when a
peer's quorum input is unchanged; changed `match`/`VotingReady` follows the
existing commit validation path. See
[`docs/raft-duplicate-ack-advance-gate-20261128.md`](../docs/raft-duplicate-ack-advance-gate-20261128.md).

2026-11-28 `cmd/cluster/migration_rollout.go` now records HashiCorp target
transfer-start and rollback-origin phase before quarantining. Empty-target
rollback is accepted only for a proven pre-transfer source configuration;
deleted materialized targets fail closed. Rollout state is version 2 with
version-1 read/next-write migration. See
[`docs/migration-rollout-empty-target-intent-20261128.md`](../docs/migration-rollout-empty-target-intent-20261128.md).

2026-11-28 files direct client: `commitDirect` uses a direct `chunk.Ref` comparison for a single published fixed-window object and keeps the map for append/multi-object plans. This only reduces local allocation; lease admission, Authority quorum, Data RF3, Sync, and confirmation semantics remain unchanged. See [`docs/direct-commit-single-object-fastpath-20261128.md`](../docs/direct-commit-single-object-fastpath-20261128.md).

2026-11-28 files direct client: `beginDirect` reuses one retry timer across confirmed `EAGAIN` waits. This only reduces retry-loop allocation; lease admission, Authority quorum, Data RF3, Sync, and confirmation semantics remain unchanged. See [`docs/direct-begin-retry-timer-20261128.md`](../docs/direct-begin-retry-timer-20261128.md).

2026-11-28 当前 `b9e5a74` weighted/HashiCorp normal/race netns 门禁重新绑定：weighted 22.874/36.336s、HashiCorp Authority 1.306/2.300s，disk4 纯 Go/race ELF SHA 已记录；证据仅同宿主 Linux，不覆盖跨机、掉电或默认 engine switch。见 [current gate](../docs/meta-auth-hashicorp-netns-current-b9e5a74.md)。

2026-11-27 HashiCorp adapter snapshot path guard 已提交：`utils/hashicorpraft.Node.Start` 在 `raft.db`/snapshot store 之前逐级 `Lstat` `snapshots` 路径并拒绝 final/ancestor symlink；不改变 identity、bootstrap、FSM、quorum 或快照格式。见 [`docs/hashicorp-raft-snapshot-path-guard-20261127.md`](../docs/hashicorp-raft-snapshot-path-guard-20261127.md)。

2026-11-27 Authority lifecycle guard 已提交：`Authority.Close` 先持有既有 gate 并发布 closed，再停止 consensus runtime/关闭 bbolt，消除 Start 的 Node.Open→runtime publish 窗口；没有新增公开接口或锁语义。见 [`docs/authority-close-start-gate-20261127.md`](../docs/authority-close-start-gate-20261127.md)。

2026-11-27 HashiCorp fresh-state path guard 已提交：`StartHashiCorpRaft` 在空 Authority 创建 `<authority>/hashicorp` 前逐级 `Lstat` 拒绝 final/ancestor symlink，避免 identity/raft/snapshot 外泄；不改变引擎 marker、FSM、migration、TLS 或确认边界。见 [`docs/authority-hashicorp-fresh-state-path-guard-20261127.md`](../docs/authority-hashicorp-fresh-state-path-guard-20261127.md)。

2026-11-27 native migration path guards 已提交：`cmd/cluster/native_migration.go` 在 source lock/open、destination staging/rename、offline bundle validation 与 quarantine rollback 前检查 source/destination lexical overlap 和逐级 ancestor symlink；source/destination/quarantine/manifest 的外部 parent redirect fail closed。该能力只绑定本机路径，不改变卷/manifest 格式或 operator fence/native-WAL/跨机/掉电边界。见 [`docs/native-migration-path-guards-20261127.md`](../docs/native-migration-path-guards-20261127.md)。

2026-11-27 当前 `8d619a6` HashiCorp Meta/Auth product netns/veth normal/race 已重绑（19.377/25.318s、5.371/7.160s）；三 Meta/三 Data 与三 Auth 的多数派/少数派/替代选主/追赶证据仍限同宿主 Linux。见 [current gate](../docs/meta-auth-hashicorp-netns-current-8d619a6.md)。

2026-11-27 当前 `8d619a6` weighted Meta product netns/veth normal/race 已重绑：三 Meta/三 Data owned namespace 覆盖 follower/majority loss、minority reject、SIGKILL replacement 和 restart catch-up；范围仅同宿主 Linux。见 [current gate](../docs/meta-weighted-netns-current-8d619a6.md)。

2026-11-27 Authority offline migration executor 在 source/destination/quarantine lock 前拒绝 lexical overlap 与 ancestor symlink，防止 nested destination/staging 或 parent redirect 触碰 source；engine marker ownership 与外部切换边界保持。见 [Authority migration path guards](../docs/authority-migration-path-guards-20261127.md)。

2026-11-27 `ProposeBatchInTerm` 的本机 durable 复核使用一个受现有 count/bytes 限制的 `entriesRangeLocked` read transaction，仍逐项校验 index/Entry/checksum；不改变写事务、Sync/quorum/Apply 或确认边界。见 [batch durable range read](../docs/raft-batch-durable-range-read-20261127.md)。

2026-11-27 `utils/raft.persistStateLocked` 的 hard-state-only 路径现在在同一 bbolt Update 内校验尾项 key/index 与完整 Entry 语义/checksum；合法 JSON 损坏不再被发布，事务回滚并 fail-closed。见 [Raft tail integrity](../docs/raft-persist-tail-integrity-20261127.md)。

2026-11-27 `utils/raft.ReadBarrier` 在 exact `last==Commit` 的稳态 fresh quorum round 复用已成功校验的 committed term，避免重复 WAL read；target、term、quorum、Sync、Apply 与 fail-closed 边界不变。见 [ReadBarrier term reuse](../docs/raft-read-term-reuse-20261127.md)。

2026-11-27 新增[direct.prepare 读证明筛选](../docs/direct-prepare-read-proof-screen-20261127.md)拒绝报告：候选 ReadProof/PrepareScope 仍为 disk4 私有源码，生产 weighted/default/Hashi/History 接线未改变；真实三对 screen 未满足门槛。

2026-11-27 验收措辞澄清：709218d历史百万级与dcdfbae历史旧/新PASS保持各自原范围；OPEN仅指尚未绑定当前HEAD的复验及原未闭合项，不撤销历史证据，不为本次短screen重授资格。 见[范围澄清](../docs/writerlease-acquire-cohort-screen-20261127.md)。

2026-11-27 Acquire cohort候选未采纳：三对c1/c8中位观察−0.579312%/+0.518242%，未达预声明5%；36DB无可观察整轮事务减少/多请求合批证明，完整QA/产品/首审PASS不能称提速。候选6prod+5newtests仅留disk4，当前Authority/Acquire生产仍single。 见[未采纳筛选](../docs/writerlease-acquire-cohort-screen-20261127.md)。

2026-11-27 weighted显式batch primitive已实现，existing Entry/whole group Append→默认同步Tx→有序Apply；Authority/三种export生产链仍single，无新CLI/格式或吞吐资格。 见[实现](../docs/weighted-durable-batch-20261127.md)。

2026-11-27 cleanup gate cohort从未合入，当前原queue→ReleaseBatch→Authority链不变；真正多命令durable batch与Authority planner待实现。 见[筛选](../docs/cleanup-gate-cohort-screen-20261127.md)。

2026-11-27 [真实sync窗口](../docs/multiwriter-sync-wait-diagnostic-20261127.md)：三Meta+Data1完整20s syscall与8000写读验证，不能将目标区间相加解释wall；下一cleanup gate内cohort仍待实现与筛选。

2026-11-27 [same-cut ACK 筛选](../docs/raft-samecut-ack-screen-20261127.md)未观察到吞吐收益、候选已撤回；当前 H 复制交接/原 Sync/quorum/RF3 保持，无新分布式接口。

2026-11-27 [TLS拒绝fixture修复](../docs/hashicorp-tls-rejection-fixtures-20261127.md)闭合随机指纹修改可能无效、故障后误探已dead地址和timeout接纳观测缺陷；生产TLS/Raft/Sync不变，无性能声明。

2026-11-27 [Raft复制交接修复](../docs/raft-replication-handoff-20261127.md)：busy peer的即时kick有界保留，退出同peer接班；没有新的公开分布式接口、卷/WAL/wire格式或确认边界。整体性能与物理资格仍按未完成项处理。

2026-11-27 [namespace单Tx筛选](../docs/namespace-native-atomic-screen-20261127.md)未达门槛，五份生产候选与六份新增测试均只留disk4。当前namespace仍走原native两Authority事务；无新增生产接口、wire或卷格式。

2026-11-27 eventual replica-only 的私有listener factory保持nil原路；重启fixture持父socket，逐次FileListener交服务，RPC join后释放native。V全门禁通过，U namespace candidate仍等新基线筛选。 见[端口所有权修复](../docs/metadata-replica-listener-ownership-20261127.md)。

2026-11-27 普通 weighted 写入新增 prepare 前一致性复核：旧 scalar cut 与新 activation 组合被拒绝；原 Raft quorum/native Sync及native两 Authority事务保持。R placement-native候选三对筛选未过并完整撤回，无新生产接口、wire或卷格式。 见[准入修复](../docs/authority-admission-cut-20261127.md)与[拒绝筛选](../docs/placement-native-atomic-screen-20261127.md)。

2026-11-27 [publish_commit长锁筛选](../docs/direct-publish-commit-lock-screen-20261127.md)三对无提速，候选已撤回；当前namespace convoy与长publish/append仍OPEN。候选进展回归、两轮产品资格与性能采纳分别记录，无新保留接口、wire或卷格式。

2026-11-27 [Files状态锁筛选](../docs/files-state-wakeup-screen-20261127.md)记录未采纳候选及实际等待诊断：当前源码仍原sync.Mutex/可取消1ms轮询，publish_commit长状态锁继续单独open；无新分布式接口、格式或确认边界。

2026-11-27 [direct.begin锁边界](../docs/direct-begin-lock-boundary-20261127.md)拆出Acquire/签票的namespace长锁，保留本机pending预算、最终owner重验与原持久确认；测试及性能范围以报告为准。

2026-11-27 [RPC per-loop HMAC](../docs/rpc-frame-authenticator-20261127.md)减少小帧签名/验签到1/0次分配，wire与所有确认不变；完整root/真实weighted及Hashi产品/race与独立1540检查通过，三对写c1 +2.10%、c8 −1.71%，无整体收益。

2026-11-27 [HashiCorp listener handoff](../docs/hashicorp-listener-handoff-20261127.md)修复真实进程测试端口 close/rebind 空窗；本地可选 listener factory 保留完整认证、默认监听和共识/Sync/RF3边界，无吞吐结论。

2026-11-27 [同 RPC post-commit quorum proof](../docs/postcommit-quorum-proof-20261127.md)已接 core/meta/replica/Authority：合格 exact cut 最多省一次读 quorum，真实 Sync 保留。完整 root/产品/race 与独立1024项审计通过，四 case c1 −1.85%、c8 +3.78%，不称整体吞吐改善。

2026-11-26 [Hashi dispatch lifecycle](../docs/hashicorp-dispatch-readiness-20261126.md)修复同已激活leader的正常派发落后触发Meta退役/EOF；Node进度与业务准入保持，root与真实三Meta三RF3 netns普通/实际race通过。原无事件日志EOF不唯一归因，proof优化尚无新性能结论。

2026-11-26 [709百万文件拓扑勘误](../docs/multiwriter-cap1m-topology-erratum-20261126.md)绑定108输入/62检查：三Meta实际等权且priorities100/80/60，原报告误写，20项历史PASS未覆盖此维度；保留原性能数据与JSON。

2026-11-26 [Writer Lease WAL-only Apply](../docs/writerlease-wal-atomic-apply-20261126.md)在显式纯RAM域将fresh journal+Applied合为一笔同步事务；原native域保持。完整门禁和三节点产品通过，四case诊断无整体吞吐收益，正式性能差距仍open。

2026-11-26 [节点注册短租约退避](../docs/node-registration-backoff-20261126.md)修复整轮失败后固定1秒导致恢复延迟；默认heartbeat行为保持，过期Data仍拒绝。该变更不提供吞吐或跨机资格。

2026-11-26 [Writer Lease 重放幂等](../docs/writerlease-replay-idempotence-20261126.md)修复 committed Pending 经 Hashi reconciliation 后同一事件再次 Apply 导致无法就绪；原 Register/Apply 真实生命周期负控及主树全门禁通过，无性能结论。

2026-11-26 [基准 Meta 权重报告与勘误](../docs/benchmark-topology-reporting-20261126.md)：报告从 generated consensus.members 读取 weight/priority；三报告族 14 current raw/14 summary 的错误原件保留，实际 42 Meta 等权，历史拓扑元数据完整资格撤回。

2026-11-26 [weighted leader原子append+Commit](../docs/weighted-pending-atomic-commit-20261126.md) 记录单条有界pending、真实1笔/旧2笔事务、错误计票负控、SIGKILL与产品恢复门禁；小矩阵c1/c8观察+10.88%/+5.41%，raw权重字段错误按实际配置说明，不升级正式性能资格。

2026-11-26 [Meta Files 服务代际](../docs/meta-files-generation-20261126.md) 记录固定服务身份、health bundle 与 direct native precondition；未 FenceAll 但旧 token 仍有效时拒绝旧 mapping，generic/HTTP/background 和脏 owner 退役仍单独待修。

2026-11-26 fixed/raw direct 写使用协商的 publish_commit 少一次控制往返；placement/namespace 仍独立 durable commit，错误和丢 ACK 无 replay。见 [实现、验证与诊断](../docs/direct-publish-commit-20261126.md)。

2026-11-26 HashiCorp 正常 committed/native Apply 窗口不再额外撤销 Ready/Active，减少正常 mutation 被 Meta runtime 退役打断的条件；准入与确认边界保留。见 [修复与证据](../docs/hashicorp-native-apply-readiness-20261126.md)。

2026-11-26 HashiCorp target inventory 同状态跨秒重试保留首次 observation，executor 返回实际已发布记录，成员变化继续拒绝。见 [修复](../docs/authority-hashicorp-inventory-idempotence-20261126.md)。

2026-11-26 HashiCorp同live plan native admission增量：原RPC/session/handle与已publish plan在admin Fence前后lookup仍存，原commit必须ESTALE且含ErrStale；Version/Size/Index/Ref、Authority namespace apply watermark和完整正文不变。固定5f82ad6产品真实netns普通20.443s、实际race产品+harness25.887s通过；仅跳过Engine admission负控11.713s精确失败（旧commit成功、水位39→45）。见 [报告](../docs/hashicorp-native-admission-netns-20261126.md)。只关闭该同宿主因果回归，完整生产rollout/跨机/掉电仍待验。

2026-11-26 weighted raw command分类后复用同一输入首次严格JSON检查得到的fields，只省重复Token遍历；standalone legacy与versioned内层仍自行inspect，未知/大小写/所有层重复/trailing/limit/hash校验保留，Payload独立拥有。见 [实现与测量](../docs/authority-command-inspection-20261126.md)。无格式/接口/确认边界变化。

2026-11-26 [dcdfbae 正式旧/current 对比](../docs/old-singlewriter-dcdfbae-qualification-20261126.md)完成预先声明的3轮×1k/10k：12份raw、22条配对聚合、896,301条工作负载记录，strict verifier/provenance/runtime均PASS且无残留。10k write中位数legacy 2250.352、current 91.898 ops/s，性能差距仍未闭合；只限共享主机loopback c=1，历史3×3 INCOMPLETE保留，不外推100k/1M对照、多Writer扩展性、跨机或掉电。

2026-11-26 HashiCorp netns产品回归已覆盖RF3 publish后暂停、旧leader隔离+SIGKILL、旧Expires前Fence推进/record消失/同范围新writer提交及旧state追赶。纯Go与真实race产品+harness均通过，取消后续FenceAll的负控失败；旧ESTALE仍只证明本地计划拒绝，完整rollout/native admission/跨机/掉电待验。见 [回归与原始证据](../docs/hashicorp-paused-writer-netns-20261126.md)。

2026-11-26 weighted Raft反复解码由有界read-through cache复用，每次仍读取当前WAL并逐字节比对；同宿主400×c1/c8诊断观察吞吐+14.56%/+17.68%，完整回归/门禁通过，冷miss成本未隐藏。见 [实现与原始证据](../docs/raft-entry-decode-cache-20261126.md)。

2026-11-26 direct.prepare改为短锁预占、锁外Store/签票及最终session/lease重验；有界pending与mutation覆盖私有Prepared清理。常规写入诊断没有吞吐改善，余下Raft与direct publish/commit继续处理。见 [实现与证据](../docs/direct-prepare-lock-boundary-20261126.md)。

2026-11-26 rollout `rollback_in_progress` 重试现在能接受已 rename 进 quarantine 的 Authority/native destination：Authority 用独立 quarantine 校验（manifest、engine marker、stable cut、migration stamp）绑定 durable ID；native 要求同名 migration，`target_installed` 窗口先复核 domains SHA/mode/size 再补写 `rollback_closed`。仍非跨目录原子，也不构成 operator drain、跨机或掉电证据。详见 [`quarantine resume`](../docs/migration-rollout-quarantine-resume-20261126.md)。

2026-11-26 `953e70b` 的 rollout binding 复跑记录了 disk4 同宿主 coordinator 外部 argv 与 Auth fence 回归；地图保留其 helper/本地 HTTP 边界，不把它扩展为真实服务切换或跨物理机证据。详见 [`binding rerun`](../docs/migration-rollout-binding-run-20261126.md)。

2026-11-26 migration-fence now binds rollout fencing phase, evidence path, and three migration IDs before publishing Meta/Auth evidence; this reduces wrapper ambiguity without adding native or cross-host proof. See [`rollout binding`](../docs/migration-fence-rollout-binding-20261126.md).

2026-11-26 current `dac78fe` 的 Auth/Meta HashiCorp netns/veth gate 已普通/race 复跑；地图保留其同宿主网络边界，不将它扩展为跨物理机、掉电或生产 rollout 证据。详见 [`current netns gate`](../docs/meta-auth-hashicorp-netns-dac78fe.md)。

2026-11-26 `migration-fence fence --evidence-file` now durably publishes the authenticated Meta/Auth response for rollout evidence binding; it does not create native-drain or cross-host migration proof. See [`migration-fence evidence file`](../docs/migration-fence-evidence-file-20261126.md).

2026-11-26 `server migration-fence --service meta|auth` 已接入 Auth 控制面：Auth 使用 `/v1/auth/control` 和 NodeID `auth`，Meta 默认仍使用 `/v1/control`；这是 operator RPC 路由，不是服务生命周期或跨机迁移证明。详见 [Auth migration-fence CLI](../docs/auth-migration-fence-cli-20261126.md)。

2026-11-26 Authority weighted/HashiCorp serialized apply reuses the already validated command hash when writing the journal, avoiding one duplicate full-payload JSON marshal. Ordinary storage/apply wrappers keep their hash checks; wire bytes, replay and quorum/native confirmation boundaries are unchanged. See [`authority-entry-hash-hotpath`](../docs/authority-entry-hash-hotpath-20261126.md).

2026-11-26 HashiCorp state materialization now streams each source regular file from the bounded stable-FD helper and verifies copied size before staging sync; destination staging/rename semantics and byte format remain unchanged. This is local source-path hardening only. See [`authority-hashicorp-materializer-fd-binding`](../docs/authority-hashicorp-materializer-fd-binding-20261126.md).
2026-11-26 `utils/hashicorpraft.loadBootstrapMarker` shares the bounded stable-FD reader with identity decoding, preserving missing-marker behavior and bootstrap JSON semantics while rejecting final path replacement on Linux. This is local runtime input hardening only. See [`hashicorp-raft-bootstrap-marker-fd-binding`](../docs/hashicorp-raft-bootstrap-marker-fd-binding-20261126.md).
2026-11-26 Native migration manifest reads now share the bounded stable-FD reader with rollout evidence/state, preserving canonical bytes and missing-path behavior while rejecting final symlink replacement on Linux. This does not prove native/WAL conversion or production cutover. See [`migration-native-manifest-fd-binding`](../docs/migration-native-manifest-fd-binding-20261126.md).
2026-11-26 `MigrationRollout` reads its durable state through the bounded stable-FD evidence reader, preserving missing-state semantics and rejecting final symlink/path replacement inputs on Linux. This does not add cross-host or power-loss rollout qualification. See [`migration-rollout-state-fd-binding`](../docs/migration-rollout-state-fd-binding-20261126.md).
2026-11-26 `MigrationRollout` now hashes the canonical, already validated HashiCorp source inventory object instead of reopening its path; the durable digest remains byte-compatible and cannot pair validation with a different replaced file. This is local rollout input hardening, not production cutover evidence. See [`migration-rollout-source-inventory-digest`](../docs/migration-rollout-source-inventory-digest-20261126.md).
2026-11-26 `scripts/verify-old-singlewriter-formal_test.py` 的动态矩阵 fixture 会在验证前恢复默认全局，防止 2×2 测试因污染 verifier 模块状态而产生假通过；静态回归 61 项通过。

2026-11-25 RPC frame size hot path：`fs/cluster/rpc.go` 的 `fitsFrame` 对常见可打印 ASCII 身份/方法字段做无分配精确 JSON 长度计算，避免入队前重复 `json.Marshal`；转义字段与非法 `RawMessage` 回退标准库，writer 的最终 marshal、HMAC、序号和资源上限保持不变。微基准约 360ns/0 alloc 对比 1.08µs/502B/2 alloc，仅是热路径诊断，不是端到端吞吐资格。详见 [`rpc-frame-size-hotpath`](../docs/rpc-frame-size-hotpath-20261125.md)。

2026-11-25 current `7830a00` reran the Authority-only HashiCorp netns gate
(1.457s) and the real Meta/Data product netns gate (10.049s) with an isolated
disk4 work root. This remains same-host Linux network evidence and did not
exercise target-member materialization or establish cross-host/power-loss
qualification.

2026-11-25 HashiCorp target-state inventory adds read-only per-member checks
for static identity/configuration digest, completed bootstrap marker, non-empty
`raft.db`, snapshots, and bounded SHA-256 records. Reinspection detects state
mutation, but this API does not import/start/repair Raft or authorize fresh
multi-member bootstrap. See [`authority-hashicorp-state-inventory`](../docs/authority-hashicorp-state-inventory-20261125.md).

2026-11-25 HashiCorp state materialization adds operator-owned per-member
staging/copy and quarantine APIs. They copy only already materialized,
inventory-validated state, recheck source and destination digests, and make no
WAL or snapshot conversion; per-directory renames are not a cross-directory
transaction. See [`authority-hashicorp-state-materialization`](../docs/authority-hashicorp-state-materialization-20261125.md).

2026-11-25 Migration fence CLI：`cmd/server/migration_fence.go` 注册 `cpfs server migration-fence fence|clear|status`，以 admin 身份经 `ControlEndpoint` 调用 `authority.migration.*`；fence 文件限制为 64 KiB 内普通非 symlink JSON，并在 CLI 侧递归拒绝重复 key、未知字段和尾随值。省略 `--server` 时使用身份 `meta_server`，`--gw` 只改变控制端点选择。命令不拥有服务生命周期或 native 迁移，不能外推跨机/掉电资格；详见 [`migration-fence-cli`](../docs/migration-fence-cli-20261125.md)。

2026-11-25 clean detached old/current short-matrix attempt：`5cccb9d` 的 current c=1
1k workload 约 123.6s，10k 线性估算约 20 分钟/轮；因资源边界在 10k 前中止，保留报告为
`status=fail`，不能当正式性能资格。主要成本仍是 `File.Sync(true)`、RF3 receipt、Meta mapping
和 Authority confirmation 链，详见 [`detached short attempt`](../docs/old-singlewriter-short-attempt-20261125.md)。

2026-11-25 Authority HashiCorp post-apply hot path：`RaftApplyResult.HeadHash` 绑定 serialized FSM 已持久化的
command hash，proposal 成功路径省掉重复 `Status()`/bbolt read；quorum、native apply、watermark 和确认边界不变。
暂无独立端到端性能资格，详见 [`authority-hashicorp-postapply-hotpath`](../docs/authority-hashicorp-postapply-hotpath-20261125.md)。

2026-11-25 Auth migration admin：`fs/cluster/auth/server.go` 与 `cmd/auth/{raft,ha}.go` 接入 admin-only `authority.migration.*`，以当前 Auth snapshot 授权并保留物理 replication 隔离；Authority fence 绑定 Auth domain watermark，但 Auth 没有 Files.Quiesce，因此仍不是完整 Meta/Auth rollout proof。详见 [`auth-migration-admin`](../docs/auth-migration-admin-20261125.md)。

2026-11-25 Meta migration admin：`cmd/server/meta_migration.go` 把 admin-only `authority.migration.*` 接到 published `Files.Quiesce` 与 `QuiesceProof`，返回 opaque local evidence、Authority pre-fence stable cut 和 native watermarks；clear/status 在 Files 退休后仍直达 Authority。当前只覆盖 Meta 本地 proof，Auth/native quiesce、跨节点和掉电仍未闭合，详见 [`meta-migration-admin`](../docs/meta-migration-admin-20261125.md)。

2026-11-25 Files quiesce proof：`fs/cluster/files/quiesce_proof.go` 只在 `Server.Quiesce` callback 内检查 default/namespace children 已安装 barrier 且 `mutationOps==0`，返回本地 namespace、metadata instance 和版本化观察；它不替代 Authority stable cut、native proof 或跨节点/掉电证据。详见 [`files-quiesce-proof`](../docs/files-quiesce-proof-20261125.md)。

2026-12-02 Weighted whole-file `create_data_with_lease` and `direct.publish_commit_close` can fold their dispatcher entry Gate into the already-required Authority range admission. Create repeats captured-generation admission inside its two-payload batch before encoding/proposal; final close retains strict generation plus durable lease/CAS in its one placement+namespace range. Nil/legacy/non-weighted assemblies keep the old Gate, and Raft ranges, RF3, native Sync, quorum and confirmation boundaries are unchanged. Exact-ELF A/B at `4d3fec93` measured +7.890580%/+6.071698%/+6.238937%, median +6.238937%, ADOPTED, with 12,000 writes durable-closed and RF3/cleanup PASS; admission reads only were removed and the 20.54x gap remains OPEN. See [A/B](../docs/files-entry-gate-fold-ab-20261202.md).

2026-12-02 Weighted Authority `TransactBatchWithPostCommitProof` mints a one-use exact applied-range proof; the whole-file new-object final placement+namespace range now consumes it through placement, replica and core to suppress only the duplicate post-Publish fresh metadata barrier/native Sync. Range Apply/Sync, RF3, Lease/Fencing/CAS and quorum remain, all unsupported or stale cases fall back, and no throughput claim exists yet. See [record](../docs/files-whole-file-postcommit-proof-20261202.md).

2026-12-02 `fs/meta` adds a bounded same-parent prepared-create batch with an API limit of eight files. One reservation validates/admission-checks every member with reverse rollback, allocates contiguous prospective inodes and encodes one deterministic namespace command plus one parent update. The one native command binds one exact Authority sequence; Publish is all-or-nothing, while refusal/mismatch/indeterminate release or conserve admissions and enter the correct gate state. The change journal records one publication for two members and conservatively resets for wider groups. No Files endpoint, native-Sync reduction, throughput result or format change yet. See [record](../docs/files-create-batch-namespace-20261202.md).

2026-12-02 Core's `PrepareCreateFileBatch` joins the bounded Meta create command with one topology/quota reservation, real per-inode quota admissions, reverse definite-failure rollback, conservative mismatch/unknown conservation, and all-or-nothing Handle publication after one exact native sequence. Files is not wired yet; no existing control RPC, RF3 PUT, native Sync, Lease/Fencing, final Close or volume format changed. See [record](../docs/core-create-batch-20261202.md).

# compactfs 项目地图


2026-12-09 Coalescing product A/B: [docs/writepath-coalescing-product-ab-20261209.md](../docs/writepath-coalescing-product-ab-20261209.md) runs the opt-in lane through the product SDK and real three-voter/three-RF3-Data cluster. One Client with 8 goroutines on a shared parent: 160.73→218.47 files/s (1.36x, p99 118.6→59.3 ms); 1–2 threads and 32 spread parents regress because grouping needs `(parent,generation)` plus concurrent peers; independent writer processes never aggregate. Default remains off; real FUSE mount A/B, 10k+, cross-Client, cross-host, power loss and formal performance stay OPEN.

2026-12-09 Product coalescing A/B harness: `scripts/benchmark-multiwriter.py --profile coalesce` runs 1,000 new 4 KiB files through one SDK process per cell with 1/2/4/8 goroutines sharing one Client (the FUSE/Afero shape) against a real three-voter/three-RF3-Data cluster, passing `--whole-file-coalesce-window-us`/`--whole-file-coalesce-max` only to `write` workers; the plan records the window and excludes formal/cross-host/power-loss claims. The client script enables `files.Client.EnableWholeFileCoalescing`, merges per-shard counters/histograms and reports the applied values and thread count in its checks.

2026-12-09 Product wiring of the opt-in whole-file coalescer: `fs/option.RemoteConfig.WholeFileCoalesce` (deep-copied by `WithRemote`), `cmd/storage` flags `--client-whole-file-coalesce-window` (0=off, max 25ms) / `--client-whole-file-coalesce-max` (2..8) with TOML `whole_file_coalesce_{window,max}` in `storage.remote` and `block.storage.remote`, and `fs/cluster/files.Open` applying the policy after `Dial` (ENOTSUP + client close when the peer lacks the batch capability). Default stays off; `open_coalesce_test.go` proves application through the production Open path. No server/wire/volume/Sync change. Real 1k/10k/100k multi-process comparison, cross-Client aggregation and default enablement stay OPEN.

2026-11-25 current `87de481` 在 rollout target-state 接线后复跑 Authority-only/product netns/veth gate（1.45s/10.03s，
纯 Go、disk4 隔离根、owned 清理完成）；这只绑定同机 Linux 网络故障证据，不升级跨物理机、掉电或生产切换资格。

2026-11-25 durable HashiCorp rollout 接线：`cmd/cluster.MigrationRollout` 可接收 source inventory/map，
在持久 `starting` intent、stop/fence 之后执行 target-state transfer，复核 destination inventory 后才 start；
rollback proof 后先 quarantine target members。该路径复用逐成员幂等 API，不做 WAL/native 转换或跨目录事务，
详见 [`migration-rollout-controller`](../docs/migration-rollout-controller-20261125.md)。

2026-11-25 HashiCorp target-state CLI：`cmd/server` 注册
`cpfs server migration-target-state transfer|rollback`，复用 canonical target manifest、inventory 和
NodeID→state-directory map loader，调用 Authority 的离线 transfer/rollback wrapper。命令只做逐成员
materialize/quarantine 和 inventory 输出，不启动服务、WAL/snapshot、native 或 fence；详见
[`authority-hashicorp-state-transfer-cli`](../docs/authority-hashicorp-state-transfer-cli-20261125.md)。

2026-11-25 HashiCorp target-state transfer：Authority 新增显式 offline
`ExecuteHashiCorpTargetStateMigration`/`RollbackHashiCorpTargetStateMigration`，绑定 manifest/inventory，
逐成员 staging/rehash、NOREPLACE inventory 发布和可重试 quarantine；不改 Authority DB executor、不做跨目录
事务或 WAL/native 导入。见 [`authority-hashicorp-state-transfer`](../docs/authority-hashicorp-state-transfer-20261125.md)。

2026-11-25 HashiCorp rollout target preflight：`cmd/cluster` 的 HashiCorp bundle 现在要求 canonical
target manifest、逐成员 state inventory 和 NodeID→state-directory map；每次恢复/启动/target proof 都重检
成员 identity、bootstrap marker、raft.db、snapshots 与摘要，并把 target migration ID/digest 持久绑定到
rollout state。该门禁只读，不转换/启动 WAL，不提供跨目录、跨物理机、掉电或生产切换资格。见
[`authority-rollout-target-preflight`](../docs/authority-rollout-target-preflight-20261125.md)。

2026-11-25 Authority migration fence：`fs/cluster/authority/migration_fence.go` 在 additive
`authority-migration-fence-v1` bucket 中保存 canonical target-side fence，绑定 migration IDs、目标
engine 和稳定 source cut；安装先过当前 term quorum read barrier，再撤销本地 active term，weighted/HashiCorp 新 term 与重启均 fail closed，
只有 exact-ID quorum barrier clear 才恢复 admission。该能力仍未接 authenticated quiesce/native proof 或跨
节点生产 rollout，详见 [`authority-migration-fence`](../docs/authority-migration-fence-20261125.md)。

2026-11-25 HashiCorp migration target 已补首次静态组 bootstrap 门禁：合法 migration
manifest/stamp 的稳定非空 cut 只允许 singleton static group 生成新的
`<authority>/hashicorp` identity/store/bootstrap marker；executor 没有目标多成员 WAL、逐成员
identity 或 bootstrap 材料，配置含 2+ 成员时 fail closed。任意历史或半成品状态仍拒绝，native
domain watermark 先校验，后续 journal sequence 继续递增。
详见 [`authority-hashicorp-migration-bootstrap`](../docs/authority-hashicorp-migration-bootstrap-20261125.md)。

2026-11-25 Authority migration manifest 修复：稳定非空 cut 现在接受实际 `Entry.Hash` 的 32 位
xxh3-128 小写值及既有 64 位形状，并继续用 source digest/migration id 绑定完整值；空 cut/非法长度仍
fail closed。详见 [`authority-migration-head-hash`](../docs/authority-migration-head-hash-20261125.md)。

2026-11-25 weighted Authority proposal 成功后直接复核 engine active-term proof，移除重复完整
`Status()` 的 domain-watermark map clone；quorum、native Apply、RF3/Sync 确认边界不变，暂无端到端
吞吐资格。详见 [`authority-weighted-postproposal-hotpath`](../docs/authority-weighted-postproposal-hotpath-20261125.md)。

2026-11-25 weighted/HashiCorp proposal 前准入使用不复制 `DomainApplied` 的 `transactStatus` 标量快照，
再由 live engine 补齐 role/term/active；完整状态仍用于 apply、view、snapshot 和诊断，确认边界不变。
暂无独立端到端性能资格，详见 [`authority-write-admission-hotpath`](../docs/authority-write-admission-hotpath-20261125.md)。

2026-11-25 weighted/HashiCorp view barrier 的前置 `Active` 检查复用不复制
`DomainApplied` 的 `transactStatus` 与 live engine decorate；最终回调仍接收完整状态，read barrier、fence 和
apply 序列化不变。暂无端到端吞吐资格，详见 [`authority-view-admission-hotpath`](../docs/authority-view-admission-hotpath-20261125.md)。

2026-11-25 HashiCorp target-member manifest：`HashiCorpTargetManifest` 绑定 migration ID 与
cluster/group/generation/epoch，记录排序后的成员地址、逐节点身份和 TLS leaf fingerprint；严格 canonical
JSON 位于 `hashicorp-target.json`。它只是目标配置/身份材料，不包含 WAL、bootstrap 或应用历史，多成员非空
目标仍 fail closed；fresh-bootstrap 例外发现该文件时会再绑定同一 Authority migration manifest，非法或错绑
文件拒绝启动。详见 [`authority-hashicorp-target-manifest`](../docs/authority-hashicorp-target-manifest-20261125.md)。

2026-11-25 [Authority apply snapshot reuse A/B](../docs/authority-apply-status-snapshot-reuse-ab-20261125.md)
绑定 `f16b165`/`121d3d2`、disk4 smoke 三件套 SHA 和 33 阶段零失败；写类差异在单轮噪声内，不能
写成端到端性能资格。

2026-11-25 [Authority apply snapshot reuse](../docs/authority-apply-status-snapshot-reuse-20261125.md)
记录 serialized FSM apply 复用 journal watermark snapshot、duplicate replay 和提交后 map clone；只削
本机 map/锁开销，bbolt/Raft/native/RF3 确认与卷格式不变，fresh A/B 待完成。

2026-11-25 [Authority journal-status A/B](../docs/authority-journal-status-hotpath-ab-20261125.md)
绑定 `e46363c` 与含 `cf4c332` 的 clean source、disk4 smoke 三件套 SHA；33 阶段均成功且无残留进程，
写类差异在单轮噪声内。`journalStatus` 只减少 apply 的动态状态锁读取，不构成正式性能资格。

2026-11-25 [Authority journal-status hot path](../docs/authority-journal-status-hotpath-20261125.md)
记录 FSM apply 从动态 `Status()` 改为锁内持久水位快照；role/term/active 仍只在准入、选主、快照和诊断
读取。该步只减少本机状态锁/装饰开销，不改变 Raft、bbolt、native Apply、RF3 或卷格式。

2026-11-25 [Weighted Authority status hot-path A/B](../docs/authority-weighted-status-hotpath-ab-20261125.md)
绑定 clean `cb592c3`/`e46363c`、disk4 隔离 smoke 三件套 SHA 和 33 阶段零失败结果；删除重复
`Status()` 的端到端写延迟没有可辨识变化，逐操作 Authority/Raft/RF3 确认仍是主要成本，不能把
该诊断写成正式吞吐资格。

`cpfs server migration-rollout step|rollback` 是 `cmd/cluster` durable migration rollout 的 operator 入口：
CLI/TOML 提供 state、Authority/native bundle 目录、quarantine、目标 engine/version 和五个 direct JSON argv，
每次调用输出持久 phase/done；若在 `rollback_in_progress` 的 proof 或 quarantine 窗口崩溃，后续 `step`
会重放同一 rollback intent，逐目录补齐并在两者完成后才写 `rolled_back`。它不启动或停止服务本身；canonical
target/rollback proof、bundle preflight、旧 writer fence 和跨目录原子性边界见 [rollout controller](../docs/migration-rollout-controller-20261125.md)
与 [CLI 说明](../docs/migration-rollout-cli-20261125.md)。

`compare-old-singlewriter.py` 保持 benchmark HOME 隔离，但复用启动前解析的父进程
`GOMODCACHE`，避免每个 old/current round 重复下载 Go module；这只优化工具启动时间，
不改变 workload、同步边界或性能证据口径。当前 HEAD 的短矩阵原始记录见
[old/current short matrix](../docs/old-singlewriter-short-20261125.md)。

[旧/当前对比 verifier](../scripts/verify-old-singlewriter-formal.py) 从 final report 的 `configuration.rounds/scales` 读取声明矩阵，动态重建 raw、聚合与存储证据；默认仍为 3 轮 × 1k/10k/100k，固定源码身份、拓扑与清理门禁不变。静态 fixture 覆盖默认 3×3 和 2×2 声明矩阵。

[Data PUT inventory 提交候选](../docs/multiwriter-data-put-inventory-candidate.md)记录每个普通 PUT 的两条 descriptor-first 同步 inventory 提交为何可条件化：首条租约在 payload 后仍高于 `min(ProtectionTTL, RequestTimeout)` 时跳过第二次，否则保留续保护。默认 10m/2m 新对象与已存在对象各一次 bbolt commit；短 TTL、慢发布、发布失败/取消、descriptor-only 重启与 GC 边界由真实 Local/bbolt 回归覆盖。尚无 cluster/benchmark 测量，不是性能资格。

Writer Lease 的 Acquire/Renew/List/Revoke/Validate 共用一个 leader 进程内不可回退的 ratchet 时钟：每次读取取 `max(previousEffective, wall, anchorWall+monotonicElapsed)`，向前墙钟校正立即抬升新期限并保守结束旧 lease，向后校正不能回退或复活，suspend 仅推进墙钟时也不会延长旧 TTL。WAL/snapshot 中的 `Expires` 仍为绝对时间且格式不变。该保证不跨 Manager 重启或跨机器，外围票据/reservation 的墙钟检查只影响可用性。

[本机 Applied Snapshot 控制面](../fs/cluster/authority/admin_snapshot.go)提供 admin-only `authority.snapshot.create` 与 `cpfs server snapshot create`。请求固定为空 `{}`；真实 leader 的 `CreateLocalSnapshot` 在 quorum 读屏障和 participant 完整性检查后持久发布 `CPFSAUS1`，响应只含 generation/index/term/commit/applied/bytes/SHA-256。它不远程安装、不裁剪 WAL，也不表示 follower/native 恢复已经完成。启动侧能对 durable pending cut 做跨 NodeID Authority base 重建，并从 payload 绑定 placement source identity、从目标路径独立取得 local identity。运行中远端 InstallSnapshot 在本地 journal 不覆盖同一 base 时，只有独立 payload 校验与安全前缀分类成功才返回精确 sentinel；weighted Meta 关闭 listener/Raft/native/DB 后受控重开并重跑全部启动门禁，最多三次无进展；任一 close 失败保持普通 fatal error，不会冒险重开。真实三 Meta + 三 Data 产品子进程已验证追赶和恢复 follower 当选后的读回；该路径不是活动 Store hot swap。另有默认关闭的 admin-only [Raft WAL 前缀回收](../docs/distributed-operations.md#显式-raft-wal-前缀回收)：Meta 显式启用后，`cpfs server raft compact-wal` 以严格空 `{}` 调用既有 Authority safe gate；启动、恢复和 snapshot 创建不自动触发，成功不承诺物理文件缩小。跨物理机、分区和掉电仍未验证。

[Multi-Writer 源码审查](../docs/multiwriter-audit.md)区分严格组、eventual 与阵列语义；[验收总表](../docs/multiwriter-acceptance-matrix.md)固定最终24项证据与未完成边界；[原子追加](../fs/cluster/files/README.md#原子追加)通过远端 Native/Afero/FUSE 共用的单次版本 CAS 发布跨窗口数据；[双 FUSE 对照](../docs/multiwriter-fuse-append-validation.md)保留丢记录的基线。

[同文件定位写验证](../docs/multiwriter-window-validation.md)展示两个 RF3 writer 可以同时上传 EOF 内的不同逻辑窗口，每次 Meta 持久事务只合并自己的引用；扩长、append、截断等仍走 inode 门禁。

[commit admission](../fs/meta/commit_admission.go) 让严格 `replica.Engine` 在共享 Authority gate 的 prepare 阶段执行外部所有权检查；租约撤销与元数据提案因此不能被延迟请求穿插。未声明支持该能力的引擎显式拒绝带检查的 external commit。

[持久 Writer Lease](../fs/cluster/writerlease/manager.go)把 direct 写计划范围、epoch 和 fence generation 写入 Meta 加权 Raft；新激活在开放文件服务前 FenceAll。支持续租的服务通过可选 `writer_renew` 握手让客户端在 PlanTTL 半程刷新精确 epoch，Meta 持久 Renew 后重签读取 STS；旧 epoch/伪造 fence 仍拒绝。`writer_renew_objects` 进一步允许在 prepare 后、PUT 前重签已准备未发布对象的上传票，复用原 upload/attempt，并把 STS 限制在 lease 与 placement reservation 的较早期限。当 Data PUT 明确返回 403+`unauthenticated`（或本地完整票据已过期）时，客户端每个副本自动重试一次；同一对象共享一次不可重放重签，只换新 STS 和严格前进的 epoch，网络错误/503/无码 403/权限拒绝/ESTALE 均不重试。已发出的慢 PUT 仍只能由最终 commit admission 拦截。admin-only `writerlease.revoke|fence|list` RPC 在单一 Authority prepare 内按精确 token 或 namespace/inode/writer/session/handle/range 选择撤销，并与 direct commit 共用线性化门禁；条件 Fence 使用 list 观察到的 generation。离线恢复用 `Authority.ReplayDomain` 重建 WAL-only 状态；`SnapshotState`/Authority participant 已能恢复完整 fence/domain epoch/绝对期限并在 snapshot 后只重放 tail，生产 Meta 已接通 pending native 安装、participant/writerlease 注册和 tail replay。旧 writer 的同门禁 admission 见[验证报告](../docs/multiwriter-lease-validation.md)；真实三进程暂停/精确撤销/选主 Fence 和[已 prepare 上传重签](../docs/multiwriter-renew-object-validation.md)已完成。重签真实报告只执行 proxy 路由且未注入 PUT 过期；自动重试目前由真实 net/http 单元/协议回归覆盖，上传 heartbeat 与已准入慢 PUT 的跨 leader 物理 GC 仍未完成。

[近期性能基准](../docs/performance.md#近期可复核基准更新于2026-11-19)按冻结版本记录五盘Local/XFS、热元数据同轮XFS、命名修改长窗和eventual提交/复制；DataVolume仅有功能证据，未混入旧吞吐。README提供同源摘要，完整条件及原始JSON保留在各报告。

[f97823c Multi-Writer pprof 诊断边界](../docs/multiwriter-pprof-diagnostic-f97823c.md)及[精简 JSON](../docs/multiwriter-pprof-diagnostic-f97823c-summary.json)记录 clean current-HEAD smoke 的一次 complete evidence：Meta CPU 745 样本出现 JSON、Raft 读屏障/entry 锁、Authority 检查和 RPC frame/GC 栈；Data CPU 只有 6 样本，窗口在 `seed-smoke-data` 前结束。heap 是 readiness 快照，mutex/block 为 0 样本，单个 bbolt fsync 栈只作可见性。该证据不提供 Data 热点归因、性能资格或优化前后结论。

[小写路径 profile 归因](../docs/multiwriter-smallwrite-write-profile.md)在真实 3 Meta weighted + 3 RF3 Local Data 上记录 2,000×256 B c=1/c=8：旧 profile 中 Leader CPU 的 `authority.applyWeighted` 由两次 `storeEntry` 加 `applyEntry` 形成多次 bbolt commit，Raft log、JSON RPC/frame 和 syscall 占余下主体；当前 `storeCommittedEntry` 已把已提交 command 的 journal/decision 合为一次本机 transaction，native Applied watermark 仍单独持久。在同一 stage 时间窗内，Leader 每 200 次 c=1 操作出现 15,491 个 `fsync/fdatasync`（含后台/批处理，不是严格每操作因果）。`d3f004a` 把 `CreateFile` 的初始 size 合并到 create 事务，quota 准入与 reconcile 门禁由 `afe280c`/`ea4d14f` 保持；最终同机同参数静默 A/B 为 c=1 50.314→55.231 ops/s、c=8 57.233→63.421 ops/s。该步只移除 Authority 一次本机 writable transaction，不关闭单 weighted 组、串行 apply、RF3 发布等待或 comparator batching 缺口；pprof 运行受采样扰动，不是正式性能资格。详见 [Authority committed apply transaction](../docs/authority-apply-transaction-20261124.md)。

[Data 阶段 CPU 触发设计](../docs/multiwriter-pprof-trigger.md)记录 wrapper 的显式 `--cpu-trigger first-data-write`：benchmark 的 `--pprof` 从 writer stage start barrier 后发出受限 stage-start JSON，wrapper 严格校验并仅对首个 Data 写 `seed_data|write|random_write|append|chunk_write|sync` 释放 CPU；其他五类 profile 仍在 readiness 采集，默认 `ready` 不变。缺少 marker/取消/空 body 均为非成功，no-replace、回环 host 和 benchmark success 不变。该路径只有无集群静态测试，尚未证明真实 20 秒窗口完整覆盖 Data stage，也不是性能资格。

[DataVolume 功能验证](../docs/data-volume-validation-20261118.md)记录全量 Go 检查、相关 race 与真实多进程 FUSE：重复文件不增加 Data payload、共享内容删除后可读、空间隔离及独立服务重启。保留失败尝试和路由就绪观察，尚无本功能跨机吞吐结论。

[DataVolume 与分布式去重](../docs/data-volume.md)记录稳定逻辑定位、namespace+rawhash去重、批量预探测、整卷迁移和协调备份；固定 CPU raw 单叶直接由 `direct.prepare` 的权威查询去重，其余编码/多叶路径保留预探测。O(1)只指RAM卷路由，RF3确认边界不变。描述符GC仍保守保留活对象的旧实体，eventual namespace副本不自动包含placement。

[Eventual 多节点功能回归](../docs/eventual-meta-functional-validation-20261118.md)验证双peer独立ACK与完整集合回收、两物理机Gateway空库恢复及真实双FUSE语义；仍为单Home文件服务，复制专用副本不自动提升。

[Eventual Meta 性能基准](../docs/eventual-meta-performance-20261118.md)分开记录本地 Home 提交、单副本追平、单 Gateway 本机代理与磁盘快照重建；真实 HMAC/Sync 和完整 KV/游标校验，不外推 FUSE/XFS 或跨机吞吐，运行时未作性能改动。

[最终一致元数据模式](../docs/distributed-consistency.md)已接入 Home/outbox、后台 HMAC 投递、按副本 ACK/回收及 Gateway 固定 follower 路由；同代数完整 namespace DB 的在线 snapshot 已接通精确签发/receipt ACK、可恢复原子替换和空盘重建。自动提升仍未接入，不改变 strict/Raft 路径，也未把 `metadata.changes` 当作复制日志。

[Eventual 双 FUSE 实测](../docs/eventual-meta-fuse-validation-20261117.md)记录 Home、RF3 Data 与复制专用副本的真实双挂载离线写入、强杀后同库追平及正常卸载；仅单机功能验证，跨机网关、快照重建与性能分别验收。

[Eventual 双机网关实测](../docs/eventual-meta-crosshost-validation-20261117.md)验证 NIC Gateway 固定 follower 路由、离线写入、同库重启追平和停机完整 namespace KV 一致；保留首轮工具失败，Data 跨机冗余与快照重建仍独立验收。

[RENAME 属性域优化](../docs/metadata-rename-getattr-scope-validation-20261117.md)记录 concrete core 的窄范围 GETATTR 失效、180 个真实对照样本及三引擎内核回归；多目录并发收益与串行开销分别记录，整体 XFS 目标仍未达。

[RENAME 请求诊断](../docs/metadata-rename-request-diagnostic-20261117.md)记录应用检查和内核协议请求的来源；独立 raw helper 的结果不作为文件系统优化收益。

[RENAME 微优化筛选](../docs/metadata-rename-micro-screen-20261117.md)记录 AVL 与最终一次属性发布的真实对照及拒绝决定；Namespace 的 RENAME 发布保持原路径。

[UNLINK 最终 inode 发布优化](../docs/metadata-unlink-publication-validation-20261117.md)记录共享 Namespace 在原锁和事务边界内省去不可观察的中间发布，以及 100k 文件真实 FUSE 长窗对照。

[RENAME/UNLINK 并发准入筛选](../docs/metadata-topology-admission-screen-20261117.md)记录短窗吞吐、长窗确认及尾延迟取舍；该候选未采用，主线拓扑锁与确认边界保持。

[当前独占 FUSE 缓存热路径复测](../docs/metadata-fuse-exclusive-current-validation-20261116.md)记录完整预热后的当前实测：热 `readdir` 超过同轮 XFS，热 `readdir-stat` 仍约低 11%；逐项热查询无用户态元数据请求，但不能将全部差距精确归因于 FUSE VFS；普通共享挂载不放宽一致性缓存条件。

[FUSE 元数据后续候选筛选](../docs/metadata-fuse-followup-screen-20261115.md)记录协议登记、EntryOut 预格式化和父属性 snapshot 的 fresh A/B 负结果；主线仍保留完整 identity、错误回退和一致性门禁。

[bbolt 元数据合批窗口验证](../docs/metadata-batch-window-validation-20261115.md)记录 bbolt 异步 collector 当前使用 1 ms 窗口；同步请求仍作为 barrier，队列、RAM 发布和 `Sync` 确认边界不变。真实 FUSE 回归显示 mutation 吞吐小幅稳定改善，但仍低于 XFS。

[命名空间修改路径对照](../docs/metadata-namespace-mutation-validation-20261115.md)记录当前 FUSE 与 XFS 的 create/unlink/rename/lookup 差距；profile 指向 FUSE bridge 请求与 bbolt 串行提交/page spill，相关候选未形成稳定收益。

[OpenDir bridge inode 复用](../docs/metadata-opendir-bridge-reuse-validation-20261115.md)记录标准 bridge 在 `Node.OpendirHandle` 已完成校验后直接复用 `ParentInode` 的 stable inode，避免 raw wrapper 的重复 `Access.GetAttr`；无解析器的自定义 raw bridge 保留回退，目录句柄和 retain/release 语义不变。

[READDIRPLUS 属性页复用](../docs/metadata-readdirplus-attribute-page-validation-20261115.md)记录 PLUS 直接复用有界完整 `meta.Entry` 页，避免目录索引已提供属性后逐项再次 `Lookup`；普通 READDIR 仍使用紧凑名字页，页级 coherence stamp、bridge lookup/FORGET 和错误回退保持不变，6 对真实 fresh 挂载约改善 `readdir` 3.94%、`readdir-stat` 4.98%，仍未达到 XFS。

[READDIRPLUS 单链接 inode 登记快路径](../docs/metadata-readdirplus-single-link-validation-20261115.md)记录普通文件权威 `Nlink==1` 时 bridge 跳过首次 stable-attribute map 查找/写入；父子检查、lookup 引用、NodeID、FORGET 及硬链接回退保持不变，8 对实测只改善纯目录扫描约6.28%。

[READDIRPLUS child 索引容量提示](../docs/metadata-child-index-reserve-validation-20261115.md)记录首次 PLUS 请求的 bridge child slice/map 预留；提示只改善分配，计数失败保持逐项登记，`readdir-stat` 的端到端收益仍低于采用门槛且不代表 XFS 达标。

[FUSE目录项复用验证](../docs/metadata-direntry-reuse-validation-20261115.md)记录 `directoryHandle` 复用临时 `DirEntry` 的生命周期约束和分配收益；真实 FUSE 吞吐未形成稳定提升，bridge identity/lookup 仍是目录主热点。

[Link 闭文件属性快路径](../docs/metadata-link-fastpath-validation-20261115.md)记录 core Link 只在无 staging/打开句柄时复用 Namespace 返回属性；真实 FUSE 没有稳定端到端收益，pending 状态仍走 Attr。

[ReadDirectory 闭文件属性快路径](../docs/metadata-readdir-closed-fastpath-validation-20261115.md)记录本地无 staging/打开句柄时直接返回 Namespace 的完整目录属性页；有活动句柄仍合并 pending 属性，FUSE/远端确认边界不变。

[当前 FUSE 元数据瓶颈校准](../docs/metadata-fuse-bottleneck-validation-20261115.md)记录 current HEAD 的 native/FUSE 同卷结果：剩余差距集中在逐项 Node 构造、identity 注册和 lookup 引用，meta RAM Lookup 已是零分配；轻量 regular-file inode 候选已因无稳定收益和 `Operations()` 类型风险拒绝，下一步需要协议级批量登记设计。

[Lookup 关闭文件内联快路径](../docs/metadata-lookup-closed-fastpath-validation-20261115.md)记录 `FileSystem.Lookup` 在 `LookupAttr` 已包含完整值、没有 staging 且没有打开句柄时直接返回，待写或打开句柄继续经过 `currentAttr`；不改变属性确认边界或 FUSE 缓存语义。

[已有 child 引用登记快路径](../docs/metadata-existing-child-registration-validation-20261115.md)记录 go-fuse bridge 对仍挂在同一父 inode 下的 stable child 直接增加 lookup 引用；READDIRPLUS 现在显式把已有 child 送入该路径，新 child 才使用 known-unique 首登记；identity 被替换、首次登记和独占创建仍走完整路径，真实结果见[验证报告](../docs/metadata-readdir-existing-child-registration-fastpath-validation-20261115.md)。

[READDIRPLUS 已有 dentry 批处理](../docs/metadata-fuse-existing-batch-validation-20261116.md)记录 raw 以 24 项窗口把稳定 child 登记合并到 bridge 的一次 identity 临界区；批次逐项复核 dentry、stable identity 和 FORGET 所有权，缺失项回退原路径。bridge 的有界 scratch 使用栈指针数组，48 项扩大窗口和页指针候选均已筛除。

批量 bridge 的 lock group 直接复用 `lockNodes` 的排序去重，不再重复执行 O(n²) alias pass；窗口仍由 raw 限制为 24 项，hard-link 引用计数和回退保持不变。

[READDIRPLUS 已解析父节点快路径](../docs/metadata-known-parent-lookup-validation-20261115.md)记录 raw 目录句柄复用 bridge 已解析父 inode、再由 go-fuse 完成 child/lookup/FORGET 登记；非 compactfs bridge 和失败路径仍回退原 Lookup。

[独占挂载负 dentry 缓存](../docs/metadata-negative-cache-validation-20261115.md)记录独占本地 FUSE 挂载为稳定缺失项设置有界 NegativeTimeout；普通/远端挂载不启用，真实创建后失效回归见报告。

[FUSE 传输与 inode 分组优化](../docs/fuse-transport-validation-20261115.md)记录 `third_party/go-fuse` 对公开 `RawConn.Read/Write` 回调及 `fs.sortNodes` 的 v2.12.1 兼容补丁；它保留 API 并降低 FUSE fd 传输和小型 inode 分组排序开销，真实对照和替换边界见报告。

[READDIRPLUS identity registration 优化](../docs/metadata-gofuse-registration-validation-20261115.md)记录 vendored go-fuse 在同一 inode/父子关系重复登记时跳过稳定属性和 child map 的重复写入；lookup 引用与 FORGET 语义保持不变，真实 100k 目录回归见报告。

[OpenDir 属性查询优化](../docs/metadata-opendir-attr-validation-20261115.md)记录 FUSE wrapper 复用 bridge GETATTR 的 inode/type，移除每次目录打开的第三次 Access.GetAttr；调用边界和真实子目录对照见该报告。

[ExternalNodeID 筛选](../docs/metadata-nodeid-external-validation-20261115.md)记录稳定 inode 直连 go-fuse NodeID 的真实回归；语义通过但端到端没有稳定收益，主线保持现有 bridge 身份分配。

[FUSE目录 max_write 粒度诊断](../docs/metadata-readdir-maxwrite-diagnostic-20261115.md)及[JSON](../docs/metadata-readdir-maxwrite-diagnostic-20261115.json)排除将 `max_write` 提高到4MiB扩大首次 READDIRPLUS 请求：挂载仍为 `max_read=1048576`，100k目录仍4168个4096B请求；资格样本0.514789298s→0.539186446s，未采用运行时改动。

[FUSE目录页大小与 pprof 诊断](../docs/metadata-readdir-page-size-diagnostic-20261115.md)及[JSON](../docs/metadata-readdir-page-size-diagnostic-20261115.json)记录默认256与4096页的资格对照：4168个4096B PLUS请求不变，4096页样本约慢3.70%；5秒pprof显示主要栈在逐项bridge Lookup及addNewChild身份/引用登记，未采用页放大。

[FUSE 元数据候选筛选](../docs/metadata-fuse-candidate-screen-20261115.md)记录 exclusive 缓存、属性页、NodeID、批量登记和页大小的负结果，以及 READDIRPLUS_AUTO 在纯目录扫描与逐项 stat 之间的取舍；剩余差距需要协议级批量设计。

[首次目录请求阶段诊断](../docs/metadata-readdir-stages-diagnostic-20261115.md)及[JSON](../docs/metadata-readdir-stages-diagnostic-20261115.json)记录客户端getdents与daemon回调/write覆盖：正式两例总耗时531.363/533.098ms，回调241–248ms，未覆盖区间仍混合内核/调度/拷贝，不能称纯CPU或内核等待。完整100k/fresh/资源守卫和173675项复核通过；无匹配XFS、新候选或部署，历史QA失败与前置拒绝保留。

[目录请求粒度诊断](../docs/metadata-readdir-granularity-diagnostic-20261115.md)及[JSON](../docs/metadata-readdir-granularity-diagnostic-20261115.json)保留四种直接getdents缓冲：4KiB至1MiB均4168次4096B PLUS，扩大用户缓冲不能减少本机首次填充往返。与旧4169的差异是一次空EOF，十万文件和回复体完整；新工具、暖存储/fresh VFS及采后checker边界明确。普通/race、完整字段/8普通代及58569项复核通过，无新XFS、运行时采用或部署。

[Node身份快照筛选](../docs/metadata-node-identity-validation-20261115.md)及[JSON](../docs/metadata-node-identity-validation-20261115.json)保留24个fresh样本/12配对：Node逻辑体368→224B、每100k少约18MB累计分配，但Names/Info耗时中位仅改善2.067%/2.606%，均未过5%门，运行时及公开API变更未采用。普通/race、选定真实挂载、完整字段/48普通代和1627项复算通过；未测新XFS或部署，短窗与分配范围明确。

[首次大目录填充诊断](../docs/metadata-first-directory-fill-diagnostic-20261114.md)及[JSON](../docs/metadata-first-directory-fill-diagnostic-20261114.json)分列六基线、两回复和两CPU样本：100k条目每次4169个PLUS、独立GETATTR为0；保留逐回复直方图、普通重开与采集前失败。分配/注册仅作下一候选线索，无运行时采用、新XFS对照或部署；首次VFS填充与native预加载/暖存储、profile采样边界明确。

[Native批次context复用筛选](../docs/metadata-native-context-validation-20261114.md)及[JSON](../docs/metadata-native-context-validation-20261114.json)保留AB/BA全部32行、6400万正式API及128普通代；native四格约少16B/1alloc，但耗时改善1.2%–2.8%均未过3%组件门，bbolt hotP1控制也失败，候选未采用。共同context语义回归单独提交，普通/race、完整100k/fresh、3657项复算及资源守卫通过；不把小正值或分配下降当FUSE/XFS收益，无新产品或部署。

[当前Native属性准入分片筛选](../docs/metadata-native-attribute-stripe-validation-20261114.md)及[JSON](../docs/metadata-native-attribute-stripe-validation-20261114.json)记录全局写锁改共享锁/已有inode分片的固定八窗负结果：三轴未过门槛，运行时未采用。5120万次修改、完整同步重开与独立终审通过，单pair、原失败及测试修复分别保留；无新XFS或整体达标结论。

[当前 CREATE 分配归因](../docs/metadata-create-allocation-profile-20261113.md)及[配对 JSON](../docs/metadata-create-allocation-profile-20261113.json)以7bf3真实挂载、262144次创建的同进程累计分配差分定位树节点与批次描述符；保留默认采样、边界forced GC、完整重开及离线修正，不将分配比例当作已实现加速。

[父目录请求追踪](../docs/metadata-parent-request-trace-20261113.md)及[配对 JSON](../docs/metadata-parent-request-trace-20261113.json)以实际协议 NodeID 归属当前 CREATE/UNLINK 的 GETATTR，四个 Debug 小窗口全部落在被修改父目录；保留父目录 fence、解析修正与性能证据边界，不据此改变全局 stamp 或宣称 XFS 达标。

[错误转换快路径](../docs/metadata-errno-fast-validation-20261113.md)及[配对 JSON](../docs/metadata-errno-fast-validation-20261113.json)记录共享 core 已采用的 nil/exact Errno 转换与取消映射契约。收益证据侧重 CPU/分配，真实 CREATE 吞吐变化较小且逐对有负值；同轮 CREATE/UNLINK 仍慢于 XFS，完整优化目标继续进行。

[当前 CREATE 诊断](../docs/metadata-current-create-profile-20261113.md)记录628干净运行时两例CPU/cycles、1130496次成功及4普通代完整重开；成功Errno0转换为待验证候选，工具ACK修正、profile分母和完整目标缺口保留，不作吞吐或XFS达标声明。

本目录描述当前源码，帮助维护者从功能找到包、入口和数据确认边界。
开发规则先读[根 AGENTS](../AGENTS.md)，用户操作从[项目 README](../README.md)开始。

| 地图 | 内容 |
| --- | --- |
| [具体目录与代码入口](directories.md) | 全部分层目录、关键文件、开发指南和工具索引 |
| [架构与依赖](architecture.md) | 存储/协议/算法职责、Go 包依赖及扩展边界 |
| [核心流程](flows.md) | 启动、前台写入、后台提交、读取、同步与恢复 |
| [技术选型](technology.md) | 依赖版本、数据格式、性能技术与适用条件 |

## 阅读顺序

1. 从目录页找到负责该行为的包，阅读该目录及其父目录的 `AGENTS.md`。
2. 在架构页确认接口与依赖方向，再在流程页定位要改变的状态转换。
3. 阅读关键实现与已有测试，完成一个自洽变更、验证和文档更新后提交，再继续下一步。

## 与代码一起维护

| 本步变更 | 同步更新 |
| --- | --- |
| 新建、移动、删除目录或主要入口 | `directories.md`、对应 AGENTS、受影响的导入/使用示例 |
| 包职责、依赖或跨层接口变化 | `architecture.md` 与分层指南 |
| 写入确认、读取层次、重试、恢复、FD 所有权变化 | `flows.md` 与相关使用文档 |
| 算法、依赖版本、哈希、存储格式或平台能力变化 | `technology.md`，必要时补流程/架构说明 |
| 实现内部修复，外部结构与流程未变 | 更新有变化的指南/测试说明，无需机械改写所有地图 |

地图与实现应在同一步 commit 保持一致，不用后续“大整理”补账。历史基准的 JSON
保留实际版本与测量数据，当前地图引用其报告，不能把实验结果写成通用性能承诺。

核对目录与生产包可使用：

```bash
git ls-files
GOWORK=off go list ./...
git diff --check
```

生成文件、运行数据和其他独立仓库不纳入本项目目录地图。

[单链接索引V2验证](../docs/metadata-inode-links-v2-validation-20261113.md)绑定独立RAM资格、全量/内核检查和18例36窗真实创建/删除；创建P1/P16配对中位−1.23848%/+4.55667%，逐对门槛失败未采用。共同N、三代重开、CPU和配对统计口径单列，V1证据及当前产品索引保留，不称整体XFS目标达成。

[2026-11-10 结构评审](../docs/structure-review-20261110.md)记录依赖调整与各提交快照；
当前路径以本目录地图为准，公共配置实现位于顶级 `conf`，CLI按顶层命令逐包实现。

最新逐命令布局的检查与实际回归见[命令包验证](../docs/command-layout-validation-20261110.md)。
诊断边界、只读状态与删除配额的后续回归见[core 边界验证](../docs/core-boundaries-validation-20261110.md)。

FUSE 元数据的双引擎 27 项最终集成结果见[兼容性回归](../docs/xfstests-metadata-validation-20261112.md)；客户端是挂载进程，内存副本和订阅的已实现边界见[元数据设计](../docs/metadata-design.md)。

完整 generic 809 项的双引擎旧基线见[完整套件报告](../docs/xfstests-full-generic-20261112.md)：保留真实失败、前置门禁、环境阻断与资源/清理警告。f053efa 重点复验、生产部署和当时仍失败的 MAP_PRIVATE 保留独立历史证据；后继 e872f6c 策略与实际结果见[缓存策略最终验证](../docs/fuse-cache-policy-validation-20261112.md)，不改写旧基线或据此宣称全部 POSIX 兼容。

f053efa 的[修复版重点回归](../docs/xfstests-fixes-validation-20261112.md)已完成50条记录，明确保留344/346的混合mmap/pwrite失败；后续缓存策略测试按新源码另行记录。

FUSE 本地默认 cached/write-through、显式 direct 与远端强制 direct 的数据修改路径和同步边界见[缓存策略](../docs/cache-policy.md)，当前流程见[核心流程](flows.md)。

本地FUSE缓存策略的e872f6c发布验收、29项双引擎上游终态与生产Array功能检查见[缓存策略最终验证](../docs/fuse-cache-policy-validation-20261112.md)，旧完整与f053失败记录分别保留。

持久扩展属性的存储、权限、SDK与远端恢复边界见[扩展属性](../docs/xattrs.md)；ACL与file capability仍为明确未支持的独立能力。

持久属性14项双引擎共28PASS的源码、运行边界与原始证据见[扩展属性回归](../docs/xfstests-xattrs-validation-20261112.md)，不代替完整generic基线或ACL验证。

当前单机元数据与同盘XFS的差距、FUSE请求计数及三轮工作负载见[2026-11-12性能对照](../docs/metadata-xfs-comparison-20261112.md)；API返回与持久确认分开，不用热VFS命中率代替Meta吞吐。

[当前热读对照](../docs/metadata-warm-read-validation-20261113.md)记录runtime194/tool78的六项36窗，Names超过同轮XFS、stat/Info仍有差距；零stat协议请求与完整预热/字段重开边界分开，不把工具口径变化或部分读命中当整体目标达成。

[热缓存内核采样](../docs/metadata-warm-kernel-profile-20261113.md)在8个完全预热窗口记录实际FUSE缓存/权限hooks与event-period分布；零RPC不等于没有内核校验，self/inclusive不相加，不把单样本profile当吞吐、offCPU或产品调参依据。

[单链接内联负结果](../docs/metadata-inode-links-validation-20261113.md)保留同源RAM构造/setup/churn42行：单链接省分配，多链接构造回退约10%，资格失败不改产品、不执行FUSE草案；不将局部内存改善当XFS目标达成。

[Unlink准备预编码验证](../docs/metadata-unlink-preparation-validation-20261113.md)保留微筛与18例同轮XFS，逐轮吞吐门槛失败不改产品；旧/候选/XFS的全部配对、源码/确认及首轮夹具失败各自绑定，不将准备分配下降当整体提速。

[collector/runtime编译对照](../docs/metadata-collector-runtime-diagnostic-20261113.md)保留同源12例真实删除及回归/同步重开，因逐轮门槛失败停止、不改默认；不将GC/span布局/调度合变或CPU下降当作已解决XFS差距。

[当前干净版本 CPU/cycles 诊断](../docs/metadata-current-unlink-profile-20261113.md)绑定 runtime928 的两个真实删除样本；普通 unlink 的 RAM 发布、native 异步处理与显式 Sync 分开，不将 CPU 栈当阻塞时长或宣称完整目标达标。

自研可选元数据引擎的事务、恢复和性能验证边界见[原生引擎](../docs/metadata-native.md)；默认引擎与已有历史基准保持原义。

[同一ELF的内存引擎诊断](../docs/metadata-fuse-memory-engine-diagnostic-20261113.md)记录12例360万成功删除：现有MemoryEngine相对native的六配对吞吐均负，不据此改产品引擎、推导纯WAL成本或宣称XFS目标达到。

[目录 GETATTR 有界重读资格](../docs/metadata-fuse-getattr-reread-diagnostic-20261113.md)记录真实内核四窗与四例自然 P16：13.1 万次删除零错，但请求数未减少，停止外部候选；内部二读、用户态 TTL 与内核实际租约分开，不修改当前运行路径。

native 首版及批量提交版的恢复回归、608 个真实 FUSE/XFS 正式样本与分层微基准见[两轮实测](../docs/metadata-native-validation-20261112.md)。目前多数端到端操作仍未超过 bbolt，不据此改变默认引擎或生产挂载。

挂载进程的远端元数据缓存、无ACK失效、RAM目录及PLUS/AUTO实测见[当前契约](../docs/metadata-client-cache.md)和[集成验证](../docs/metadata-cache-validation-20261112.md)，不将显式有界陈旧模式写成默认强一致缓存。

本地CLI独占挂载的操作失效、长属性缓存和目录页缓存见[内核元数据缓存](../docs/metadata-kernel-cache.md)；只适用于无history/staging/direct的唯一路径，不扩展远端或跨导出的一致性范围。

对应[本地缓存与 XFS 实测](../docs/metadata-kernel-cache-validation-20261113.md)保留干净源码、三轮读写成绩及修改回退，区分热内核命中、首次填充和未达到 XFS 的项目。

具体 core 的 SetAttr 冗余通知精简、同卷长窗口与失败工具证据见[后续验证](../docs/metadata-setattr-validation-20261113.md)，不将局部提升写成修改已达到 XFS。

FUSE 修改区间显式 begin/end 消除捕获闭包的[分配验证](../docs/metadata-interval-validation-20261113.md)仅是 RAM 包装层结果，包含禁用路径的小幅回退，不代替端到端对照。

[稀疏反向索引RAM负结果](../docs/metadata-sparse-links-validation-20261113.md)保存仅硬链接inode分配集合的六进程资格：单名构建省分配、Namespace setup改善，但四别名耗时回退9.31%未过门槛，未采用、未运行挂载矩阵；不将构造期B/op写成RSS或XFS吞吐。

[稀疏索引V2真实对照](../docs/metadata-sparse-links-v2-validation-20261113.md)保留RAM通过后的18例36窗：P16创建配对中位+9.21%，P1为−1.51%且逐对门槛失败，未合入；完整记录12个C/B配对、CPU、XFS仍快2.06–4.68倍及全部同步/重开边界，不以局部内存或多并发收益代替整体目标。

[目录索引迭代遍历优化](../docs/metadata-directory-index-iterative-validation-20261115.md)记录 `directoryAfter` 从递归改为固定栈中序遍历：100k 条目名称页三组中位耗时改善约6.6%–10.4%，分配数/排序/游标和真实 FUSE 目录完整性保持；这是 RAM 元数据页收益，尚不能等同 XFS 端到端吞吐。

[名称页直接收集优化](../docs/metadata-directory-names-direct-validation-20261115.md)在固定栈遍历上移除 `ReadDirNames` 每项闭包回调，同时保留逐项取消检查、页游标和 EOF 零分配；100k 条目名称页较前一步再改善约14%–23%，仍属于 RAM 层收益。

[属性页直接收集优化](../docs/metadata-directory-entries-direct-validation-20261115.md)让 `ReadDirPageSnapshot` 直接生成属性页，保留索引分歧检查、属性切片清空和取消语义；100k 条目页较固定栈回调路径改善约4%–8%，不改变 FUSE 名称页或持久化边界。

[目录属性页 child 查询优化](../docs/metadata-directory-index-child-lookup-validation-20261115.md)利用 AVL 节点已携带的 inode，移除属性页每项对 `children[parent][name]` 的重复查询；两份 RAM 索引仍在同一读锁下成对发布，snapshot 缺失 inode 继续报错。6 对 fresh FUSE/XFS 交错窗口中 `readdir`/`readdir-stat` 配对中位分别提高3.01%/2.49%，整体仍未达到 XFS。

[默认属性视图快路径](../docs/metadata-permissions-fastpath-validation-20261115.md)在无 mask/固定 UID/GID 的 FUSE 挂载中直接保留属性值，配置视图继续经过完整变换；同一 100k 卷的默认 `readdir`/`readdir-stat` 中位分别提高3.39%/3.24%，不改变一致性、TTL或协议边界。

[同 inode rename no-op](../docs/metadata-rename-noop-validation-20261115.md)先确认目标 dentry 已指向源 inode，再跳过时间票据；普通 rename 和其它 renameat2 标志继续走原事务路径。

[关闭句柄命名修改路径](../docs/metadata-mutation-openmap-validation-20261115.md)记录 `mutateDentry` 对零引用/零句柄普通文件跳过 `openMu` 的证据；打开句柄或目录引用保持原排空和生命周期门禁。

[bbolt 分组分配器状态](../docs/metadata-bbolt-allocator-batch-validation-20261115.md)记录批量事务内 `next_inode` 的读己写缓存与尾部单次写回；只影响 bbolt writer，错误回滚、乱序高水位、其它引擎和确认边界保持不变。真实 FUSE 命名修改收益小且有离群，队列/raw/dirty 均清零，整体 XFS 目标仍未达成。

[FUSE 登记候选筛选](../docs/metadata-fuse-registration-candidate-rejection-20261115.md)记录整页 child 锁批处理及单锁 KnownUnique 的负结果；两项均保留逐项身份与 FORGET 语义，未进入产品。

[在线快照恢复验收](../docs/eventual-meta-snapshot-validation-20261117.md)绑定干净 da20597 产品：双 FUSE 安装 S=56 后续传至72，远端Gateway空盘在无新写入时恢复S=118再续传至156；完整业务KV摘要相同，自有进程/连接/挂载清理另验，不外推吞吐或切主。
2026-11-25 Auth quiesce proof：`fs/cluster/auth.Server.Quiesce` 与 `cmd/auth` 三种 Authority 组装把本地 catalog mutation barrier 绑定到 authenticated migration fence；proof 仅包含当前 Auth generation/sequence，不能代替 Authority quorum、其他成员、跨物理机或掉电证据。详见 [`auth-quiesce-proof`](../docs/auth-quiesce-proof-20261125.md)。
2026-11-26 HashiCorp target manifest/inventory readers now use bounded stable
FDs (`O_NOFOLLOW` on Linux) for local evidence binding; snapshot digests remain
byte-compatible and non-Linux retains the portable fallback. This does not
expand into cross-host, power-loss, or production rollout qualification. See
[`authority-hashicorp-state-fd-binding`](../docs/authority-hashicorp-state-fd-binding-20261126.md).
2026-11-26 HashiCorp identity marker 读取与 Authority target-state evidence 共用稳定 FD
绑定（Linux `O_NOFOLLOW|O_NONBLOCK`，非 Linux fallback），保持 JSON/HashiCorp WAL 兼容；
只收紧本地路径竞态，不产生跨主机、掉电或生产切换资格。见
[`authority-hashicorp-state-fd-binding`](../docs/authority-hashicorp-state-fd-binding-20261126.md)。
2026-11-26 Data transfer handlers reuse a bounded process-local 64 KiB scratch buffer for server PUT/GET, Forwarder responses, and maintenance verification. The pool carries no object references or request state (the backing array may retain scratch bytes) and does not change descriptor-first publication, fsync, receipt, quorum, fencing, or cancellation; the measured A/B is only a same-host allocation microbenchmark. See [Data transfer scratch-buffer pool](../docs/data-transfer-buffer-pool-20261126.md).
2026-11-26 `8bddbdf` 的 Auth/Meta HashiCorp netns/veth 门禁已按当前纯 Go产品重跑；地图保留同宿主 Linux 网络边界，不将它扩展为跨物理机、掉电或生产 rollout 证据。详见 [`8bddbdf netns gate`](../docs/meta-auth-hashicorp-netns-8bddbdf.md)。
# 2026-11-26 rollout evidence envelope

`cmd/cluster` now owns strict v1 rollout evidence decoding: Meta/Auth use a service-kind fence envelope around the authenticated response, and native uses a phase-bound drain envelope. `cmd/server migration-fence` writes the wrapper only when invoked with the full rollout fencing environment while preserving bare stdout. SHA-256 remains a byte binding after semantic validation; this does not prove cross-host or power-loss rollout. See [evidence envelope](../docs/migration-rollout-evidence-envelope-20261126.md).
# 2026-11-26 rollout source-cut binding

`MigrationRollout` validates its canonical Authority bundle before target evidence and compares Meta/Auth fence `Source` with `MigrationBundle.Authority.Source`; rollback checks the prepared Authority manifest without re-running mutable HashiCorp target inventory. See [source-cut binding](../docs/migration-rollout-source-cut-binding-20261126.md).
# 2026-11-26 rollout command environment binding

`MigrationRollout` filters inherited coordinator-owned `CPFS_MIGRATION_*` entries before appending the current durable environment, giving child commands one authoritative value per key. See [environment binding](../docs/migration-rollout-environment-binding-20261126.md).
2026-11-27 HashiCorp startup Restore failure is retained as Authority process-local poison; retry is rejected and pre-activation failure closes its lifecycle channel. See [startup restore poison](../docs/hashicorp-startup-poison-20261127.md).

2026-11-27 current `e41a6bb` target-state lifecycle rehearsal normal/race passed (0.982s/2.125s) with three mTLS members, leader SIGKILL, replacement term, post-run inventory and quarantine; see [current rehearsal](../docs/authority-hashicorp-target-rehearsal-current-e41a6bb.md).

2026-11-27 MigrationRollout rejects absolute/normalized aliases between durable state and Meta/Auth/native evidence paths before execution; see [state/evidence alias guard](../docs/migration-rollout-state-evidence-alias-20261127.md).

2026-11-27 HashiCorp target inventory inspection now applies the same no-symlink-ancestor/member-overlap normalization as materialization; see [inventory symlink-ancestor guard](../docs/hashicorp-state-inventory-symlink-ancestor-20261127.md).

2026-11-27 current `9161252` target-state lifecycle rehearsal normal/race passed (1.222s/2.286s) with three mTLS members and rollback quarantine; see [current rehearsal](../docs/authority-hashicorp-target-rehearsal-current-9161252.md).
2026-11-28 当前 `b9e5a74` weighted/HashiCorp normal/race netns 门禁重新绑定：weighted 22.874/36.336s、HashiCorp Authority 1.306/2.300s，disk4 纯 Go/race ELF SHA 已记录；证据仅同宿主 Linux，不覆盖跨机、掉电或默认 engine switch。见 [current gate](../docs/meta-auth-hashicorp-netns-current-b9e5a74.md)。
2026-11-28 当前 map 绑定 `b461404` 的 weighted/HashiCorp netns 门禁；它描述同宿主真实 veth/进程与 disk4 隔离证据，不升级跨机、掉电或默认 engine rollout。详见 `docs/meta-auth-hashicorp-netns-current-b461404.md`。
2026-11-28 当前 map 绑定 `48a04af` HashiCorp target-state lifecycle rehearsal；它记录 disk4 同宿主 materialize/restart/failover/rollback，不升级 native/WAL、跨机、掉电或默认 engine 证据。
2026-11-28 [HashiCorp target PeerNodeID assembly](../docs/hashicorp-peer-node-id-assembly-20261128.md) resolves exact local per-member identity from the validated target manifest before Authority open, retaining legacy fallback without a manifest; it does not implement WAL/native conversion or alter wire/volume format.
2026-11-28 [Eventual snapshot lost-commit regression stability](../docs/eventual-snapshot-commit-test-stability-20261128.md) synchronizes the test on durable install before simulating a lost commit ACK; it changes no sender/receiver protocol or durability boundary.
2026-11-28 [PostCommit proof status snapshot reuse](../docs/postcommit-proof-status-snapshot-20261128.md) captures weighted Raft status once for proof mint/consume while retaining complete cut validation and fallback ViewBarrier; no protocol or durability boundary changes.
2026-11-28 Authority FSM apply now uses a private read-only journal status snapshot before the existing clone-on-publish path, avoiding one redundant `DomainApplied` map copy per serialized command. Public status snapshots and all durable/consensus boundaries remain unchanged; see [`../docs/authority-apply-status-copy-20261128.md`](../docs/authority-apply-status-copy-20261128.md).
2026-11-28 `utils/hashicorpraft` exposes a staging-only fresh static snapshot primitive that creates target-generated 1/1 bootstrap metadata and uses the validating snapshot sink; Authority image binding, weighted quorum equivalence, operator fencing and multi-member rollback remain in the migration layer. See [`../docs/hashicorp-fresh-snapshot-import-20261128.md`](../docs/hashicorp-fresh-snapshot-import-20261128.md).
2026-11-28 Current Auth weighted/HashiCorp three-process veth/netns gates are rebound to `800a2e1`; majority loss, replacement and catch-up pass normal/race, while cross-host, power-loss and production migration remain separate open evidence. See [`../docs/auth-current-netns-800a2e1.md`](../docs/auth-current-netns-800a2e1.md).

2026-11-28 [Authority migration image cut validation](../docs/authority-migration-image-cut-validation-20261128.md)
adds a read-only exact comparison between the v1 migration source cut and a
neutral `CPFSAIM1` snapshot image. It is executor input validation only;
weighted-to-HashiCorp WAL/native conversion, fencing, cross-host transfer and
production cutover remain open.

2026-11-28 [`6a04b6c` old/current qualification](../docs/old-singlewriter-qualification-6a04b6c.md) independently verified the declared 3×(1k/10k) c=1 matrix. Current 10k median write/append were 111.280/95.106 ops/s versus legacy 2,287.875/1,852.775; the result is exact to the detached source commit and does not weaken Sync/quorum or extend to cross-host/power-loss/multi-writer qualification.

2026-11-28 [Direct immutable snapshot proof](../docs/core-direct-snapshot-proof-20261128.md) lets `direct.begin`/`append` consume one explicit generation/version-bound pre-drain proof at the matching immutable commit. Generic external publication retains its independent barrier; RF3, leases, CAS, quorum, native Sync and post-publish durability are unchanged, with no end-to-end qualification yet.

2026-11-28 [Direct snapshot proof A/B](../docs/core-direct-snapshot-proof-ab-20261128.md) records one pure-Go 1k disk4 pair (+2.6% append, +3.0% write observed). The sample is directional only and does not alter qualification scope.
2026-11-28 Authority CPFSAIM1 artifact binding is recorded in `architecture.md` and `docs/authority-snapshot-image-artifact-20261128.md`; it remains staging evidence, not WAL conversion or production cutover.
2026-11-28 MigrationRollout pre-start fence evidence is indexed in `architecture.md` and `docs/migration-rollout-prestart-fence-evidence-20261128.md`; exit-zero external fencing without bound Meta/Auth evidence cannot advance to target start.
2026-11-28 The prepared Authority migration map now indexes the image-aware read-only preflight; it returns only a cut-bound CPFSAIM1 payload and does not authorize WAL/native conversion or target start.
2026-11-28 The live Authority CPFSAIM1 capture API is indexed with the artifact/preflight records; it remains read-only and does not authorize migration or WAL creation.
2026-11-28 The rollout map records construction-time and pre-exec executable identity checks, with the remaining check-to-exec/exec-FD limitation explicit.
2026-11-28 The HashiCorp adapter map records pre-publication payload SHA binding for fresh staging, with WAL conversion and membership/quorum proof still open.
2026-11-29 新增 [weighted source membership evidence](../docs/authority-weighted-source-membership-evidence-20261129.md)：HashiCorp fresh seed 的 source 成员集合采用独立 canonical sidecar 与只读 weighted hard-state inspector 绑定；不改 MigrationFence v1/manifest，不把配置 hash 外推为 quorum/跨机/掉电资格。
2026-11-29 新增 [weighted source membership capture](../docs/authority-weighted-source-membership-capture-20261129.md)：Authority fresh ViewBarrier 后采集 runtime members/ConfigHash，供 caller 在 quiesce 内接续 InstallMigrationFence；两步不构成原子 fence 或跨机/掉电证明。
2026-11-29 [current Authority netns gate](../docs/authority-hashicorp-netns-current-20261129.md) 重新绑定 `0bc996bf`：同宿主 Linux veth 多数派/旧 leader/fresh barrier normal+raced PASS，资源清理为空，跨机/掉电/rollout 仍 OPEN。
2026-11-29 新增 [HashiCorp seed process startup evidence](../docs/authority-hashicorp-seed-process-start-20261129.md)：三成员 fresh seed 在真实 mTLS 子进程中恢复、选主、读回并在 leader SIGKILL 后继续写入；仅同宿主 loopback 证据，跨机/掉电/生产切换仍 OPEN。
2026-11-30 Authority fresh seed 可选消费 conversion receipt，在 target bytes 写入前绑定 fence/membership/CPFSAIM1 image；seed inventory 仍 initializing，不削弱 completed startup gate。见 [seed receipt](../docs/authority-hashicorp-seed-conversion-receipt-20261130.md)。
2026-11-30 Authority 提供 `PublishHashiCorpConversionEvidence`，将 bound target/receipt/completed inventory 晋级到 runtime 保留路径；seed initializing inventory 及任何 drift 均拒绝。见 [promotion](../docs/hashicorp-conversion-evidence-promotion-20261130.md)。
2026-11-30 MigrationRollout 可选消费 `HashiCorpConversionReceiptPath`，持久化 canonical receipt digest，并在 starting 阶段走 receipt-aware evidence promotion；恢复省略或漂移 fail closed。见 [rollout promotion](../docs/migration-rollout-hashicorp-conversion-evidence-20261130.md)。
2026-11-30 `server migration-authority-evidence promote` 将真实成员目录检查与固定 evidence 发布分开，拒绝 initializing/partial state；它是离线 operator 入口，不启动 Raft。
2026-11-30 Authority Linux process regression 已把 bound receipt 接到三成员 seed/Node.Start/cold-reopen：每个 runtime 的 completed inventory 通过后才发布固定 evidence。见 [receipt process](../docs/authority-hashicorp-receipt-process-20261130.md)。

2026-11-30 `server migration-rollout` 新增 `--hashicorp-authority-destination-dirs`，把 bound receipt evidence 发布到每个明确的 Authority runtime 根；多成员 map 缺失/多余/别名 fail closed，跨目录 rollback 与物理故障仍 OPEN。见 [runtime map](../docs/migration-rollout-hashicorp-runtime-map-20261130.md)。

2026-11-30 rollout runtime map 增加 pre-stop 全成员 manifest 预检，错误配置不会先触发外部 Stop/Fence；跨目录 rollback 仍 OPEN。

2026-11-30 `migration-rollout` 多 runtime receipt 增加 per-member quarantine map 与可重试逐目录 rollback；不把跨目录操作写成原子提交。

2026-11-30 MigrationRollout receipt preflight 新增 native manifest digest/domain binding，防止任意 fixture digest 进入 production rollout；native participant transaction 仍 OPEN。见 [native binding](../docs/migration-rollout-hashicorp-native-binding-20261130.md)。

2026-11-30 新增 [Authority target rehearsal](../docs/authority-target-rehearsal-20261130.md)：disk4 normal/race 实测 target state 生命周期与 rollback quarantine，未扩展跨机/掉电资格。

2026-11-30 `TransactBatch` 的 domain registry lock scope 收窄为每批一次；这是局部 CPU/RWMutex 优化，不是端到端性能资格。见 [lock scope](../docs/authority-transact-batch-lock-scope-20261130.md)。

2026-11-30 FastCDC publication batch size preflight 由重复整页 marshal 改为增量计数，实际 flush wire 编码不变；仅局部性能优化。见 [size preflight](../docs/files-publication-batch-size-preflight-20261130.md)。

2026-11-30 Follow-up `23b05561` makes FastCDC candidate page sizing genuinely linear by carrying cumulative encoded publication bytes; standalone exact-size checks remain unchanged.

2026-11-30 Authority HashiCorp netns/veth 多数派与读 admission 门禁已绑定当前 HEAD `dca71fd3` normal/race；这是同宿主网络证据，不是跨机或掉电资格。见 [current evidence](../docs/authority-hashicorp-netns-current-dca71fd3-20261130.md)。

2026-11-30 Authority fresh HashiCorp seed 现在有独立的 initializing-state quarantine/rollback API；它不等价 completed evidence 或生产 first-start executor。见 [seed quarantine](../docs/authority-hashicorp-seed-quarantine-20261130.md)。

2026-11-30 `server migration-authority-seed rollback` 已接入 Authority fresh-seed quarantine；它是失败回收入口，不是 first-start restore 或 serving promotion。见 [rollback CLI](../docs/authority-hashicorp-seed-rollback-cli-20261130.md)。
2026-12-01 RPC framing already keeps steady-state authentication on per-connection reusable scratch; the rejected global pool would target only handshake/oracle code and does not close the formal write gap. See [screen](../docs/rpc-frame-mac-screen-20261201.md).
2026-12-01 HashiCorp first-start flow now re-inspects all target members after activation completion, so a proof captured before release cannot become stale serving evidence. See [readback recheck](../docs/migration-rollout-first-start-readback-recheck-20261201.md).
2026-12-01 HashiCorp first-start rollback now distinguishes an initializing seed inventory from a completed target inventory. Before completion it validates the seed record and moves each member to quarantine through `RollbackHashiCorpAuthoritySeedState`; completed target rollback remains on the target inventory path. See [rollback record](../docs/migration-rollout-first-start-seed-rollback-20261201.md).
2026-12-01 HashiCorp first-start runtime re-inspects the local initializing member before Node.Start accepts the sidecar: the member record, including `raft.db` and bootstrap/snapshot digests, must equal `SeedStateSHA256`. Completed members keep static receipt/inventory validation and allow post-cut journal advancement. See [seed readback](../docs/hashicorp-first-start-seed-state-readback-20261201.md).
2026-12-01 Current HEAD `849b8c44` re-ran the real three-process HashiCorp first-start seed/readback path on disk4: normal 0.690s and CGO1 race 1.914s, including activation promotion, post-cut write, reopen and failover. The evidence is same-host lifecycle only. See [e2e record](../docs/hashicorp-first-start-seed-readback-e2e-20261201.md).
2026-12-01 Migration-fence retry quorum behavior is recorded in [migration-fence-retry-quorum-20261201](../docs/migration-fence-retry-quorum-20261201.md); source and same-host regression tests are the authority for the exact retry gate.
2026-12-01 Migration fence CLI rejects incomplete rollout proof before evidence replacement; standalone bare-fence behavior remains compatible. This is an evidence-publication guard, not external fencing or cross-host qualification. See [CLI proof gate](../docs/migration-fence-cli-proof-gate-20261201.md).
2026-12-01 Authority netns/veth evidence is rebound to `fa8f3065`: real same-host majority-loss/read-admission normal and race gates pass; cross-host, power-loss and operator-fence scope remains open. See [record](../docs/authority-hashicorp-netns-current-fa8f3065.md).
2026-12-01 Authority migration fences now use a strict weighted/HashiCorp consensus control command. Install/clear replicate the fence and control marker atomically without advancing the application journal cut; same-fence retries reuse the marker. Weighted install now has an all-voter capability gate; HashiCorp authenticated capability probing remains open. Snapshot capture uses the versioned fence image path. See [`docs/authority-migration-fence-control-20261201.md`](../docs/authority-migration-fence-control-20261201.md); cross-host and power-loss evidence remain open.
2026-12-01 Authority.Open now uses the strict durable MigrationFence decoder, so duplicate keys and trailing bytes are rejected before loading local fence state. This is a format-preserving hardening covered by a negative test.
2026-12-01 HashiCorp Authority migration fences now have an explicit authenticated all-static-voter capability barrier. `CPFS-CAP1` is negotiated lazily after `CPFS-RFT1`, preserving ordinary Raft first bytes; exact version/capability-set checks fail closed before source-term retirement. This same-host transport gate is separate from the weighted all-positive-voter gate and does not qualify product rollout, cross-host or power-loss. See [`docs/hashicorp-capability-barrier-20261201.md`](../docs/hashicorp-capability-barrier-20261201.md).
2026-12-01 `MigrationRollout.validateStateConfig` now binds HashiCorp durable state to the currently configured target manifest before rollback/status/quarantine inspection. Both target migration ID and canonical digest must match; replacement/missing manifests fail closed before any quarantine mutation. See [target identity binding](../docs/migration-rollout-target-identity-state-20261201.md).
2026-12-02 Weighted native placement commands now have a bounded ordered-range edge: `Authority.RegisterNativeBatch` coalesces only a fresh contiguous domain prefix, while journal entries and `DomainApplied` remain per-command. `Store.ApplyBatch` validates the full range, applies it in one bbolt transaction, performs one explicit Sync and publishes routes afterward. Same-domain predecessor gaps are rejected, exact/partial replay is idempotent, and native failure leaves committed/Pending for scalar replay without double accounting. Wire/snapshot/volume formats are unchanged. See [record](../docs/placement-native-batch-20261202.md).
2026-12-02 Whole-file batch final publication now consumes the optional exact Authority post-commit proof lane. The K placement commands plus dependent namespace command still apply and natively sync before acknowledgement; only the duplicate metadata barrier is omitted when the one-use proof is valid. Missing/stale/foreign/orphan proofs retain the full path. See [record](../docs/files-wholefile-postcommit-proof-batch-20261202.md).
2026-12-03 HashiCorp first-start `MigrationRollout` now accepts an explicit
multi-member manifest-only Authority root set: source cut validation no longer
requires a primary `authority.db`, and every root is checked before external
lifecycle commands. Legacy prepared destinations remain unchanged; fresh-root
rollback wiring and weighted-WAL/native conversion remain open.
2026-12-03 Fresh-root rollback is now wired through explicit per-member
destination/quarantine paths with exactly-one, manifest-only and overlap checks;
partial renames are resumable and sidecars are retained. This is still local
per-directory recovery, not a cross-directory transaction or physical-failure
qualification.
2026-12-03 `server migration-authority-root-set prepare|rollback` exposes that
staging/recovery boundary with bounded canonical map files and digest output;
`wal_converted:false` remains explicit and no service is started.
2026-12-04 state8 初始化转换的配置摘要现在绑定恢复/回滚静态路径和成员 map；旧无版本 state8 在状态读写前拒绝。见 [`hashicorp-transition-path-binding-20261204.md`](../docs/hashicorp-transition-path-binding-20261204.md)。

2026-12-04 HashiCorp authenticated transport now exact-matches `CPFS-RFT1` peer incarnation before Raft handoff, closing same-CA foreign-generation admission; evidence remains same-host only. See [record](../docs/hashicorp-transport-incarnation-binding-20261204.md).

2026-12-04 HashiCorp 首启 transition leader hint 在采集 proof 前精确要求 `Consensus=hashicorp-raft`，错误 engine fail closed；见 [记录](../docs/hashicorp-transition-leader-consensus-gate-20261204.md)。

2026-12-04 HashiCorp offline target-state transfer checks both inventory paths against source and destination member trees before materialization; see [record](../docs/hashicorp-state-transfer-inventory-isolation-20261204.md).

2026-12-04 HashiCorp state8 rollback preflight checks per-member activation release/Complete artifacts across destination and quarantine maps before side effects; see [record](../docs/hashicorp-transition-partial-activation-rollback-20261204.md).

2026-12-04 HEAD `1b728f7a` HashiCorp Authority netns/veth gates passed normal/race for majority/fence/read admission; same-host scope remains explicit. See [record](../docs/authority-hashicorp-netns-current-1b728f7a.md).

2026-12-04 HEAD `1b728f7a` product Meta HashiCorp netns/veth gate passed with real ELF and three Meta/three Data; same-host scope remains explicit. See [record](../docs/meta-hashicorp-netns-product-current-1b728f7a.md).
2026-12-04 MigrationRollout state8 rollback preflight covers per-member activation attempt/release/Complete artifacts across destination and quarantine maps; orphan attempts fail closed before rollback side effects. See [record](../docs/hashicorp-transition-orphan-activation-attempt-20261204.md).
2026-12-04 MigrationRollout re-reads the durable source fence at weighted/HashiCorp PhaseFence and PhaseStart boundaries and rejects stale evidence before target side effects. See [record](../docs/migration-rollout-current-source-fence-20261204.md).
2026-12-04 Legacy weighted→HashiCorp rollout state reuses the authenticated source membership fence ID when no receipt supplies one. See [record](../docs/migration-rollout-source-fence-id-20261204.md).
2026-12-04 Whole-target collector binds same-leader initial/final retained seed history and tree, while follower-local history remains independently validated. See [record](../docs/hashicorp-whole-leader-window-history-20261204.md).
2026-12-04 当前 HEAD `616d655a` 的 Meta HashiCorp iptables/netns 三 Meta+三 Data 产品 normal/race 证据已保留 disk4 原始日志和 ELF SHA；这是同宿主网络隔离与恢复证据，不代替跨机/掉电/正式性能。见[记录](../docs/meta-iptables-network-isolation-616d655a-20261204.md)。

2026-12-04 MigrationRollout source-capture bridge 以 state v9 绑定 bounded capture SHA、Authority/native manifest、weighted membership 与 durable source fence；仅 legacy weighted→HashiCorp lane，见 [记录](../docs/migration-rollout-source-capture-bridge-20261204.md)。

2026-12-04 bridge v10 可将 source capture 与 legacy conversion receipt 交叉绑定 image/fence/cut/IDs；first-start/state8 仍独立。

2026-12-04 Authority HashiCorp 真实 netns/veth 多数派与 fence leader-kill 证据绑定 HEAD `5788e80a`，见 [记录](../docs/authority-hashicorp-netns-current-5788e80a.md)。
2026-12-04 `PrepareHashiCorpAuthoritySeed` optionally binds a bounded source capture to the exact source fence/native plan and image before writing member roots; the CLI exposes `--source-capture` and its real weighted fixture covers positive/drift/missing-membership paths in normal/race. Empty keeps the compatibility path. See [record](../docs/hashicorp-seed-source-capture-20261204.md).
2026-12-04 Offline Authority migration validation acquires source/destination directory locks in deterministic absolute-path order and rechecks the source after reacquisition, preventing reverse-call ABBA waits without changing migration or serving semantics. See [record](../docs/migration-executor-lock-order-20261204.md).
2026-12-05 [RPC large-frame authenticator](../docs/rpc-frame-authenticator-large-payload-20261205.md) 在完整 MAC 输入超过64KiB时复用有界 metadata scratch，payload与超大metadata仍流式HMAC；wire字段、确认边界与安全上限不变。256KiB reuse sign/verify 为64/0 B、1/0 alloc，仅微基准证据。
2026-12-05 `9cee1dd1` 后 Auth HashiCorp 三进程 netns/veth 产品门禁 normal/race 均通过，确认 RPC 大帧认证变更未破坏多数派、换主、旧 writer 拒绝和恢复追赶；证据限定同宿主。见[记录](../docs/auth-hashicorp-netns-current-9cee1dd1.md)。
2026-12-05 RPC 大帧认证 follow-up 将 metadata 预算计算限制在大帧分支，普通小帧不增加扫描；wire 与确认边界不变，证据仍为局部 micro benchmark。见[记录](../docs/rpc-frame-authenticator-large-payload-20261205.md)。
2026-12-05 `28d3016e` 后 Auth HashiCorp 三进程 netns/veth normal/race 回归通过，RPC 小帧扫描 follow-up 未破坏换主和 fencing；证据仍限定同宿主。见[记录](../docs/auth-hashicorp-netns-current-28d3016e.md)。
2026-12-05 HashiCorp offline target rollback now validates the complete member set before the first quarantine rename; later tamper cannot produce a partially moved set. Per-member publication remains non-atomic and is not WAL/native or cross-host evidence. See [record](../docs/hashicorp-quarantine-preflight-20261205.md).
2026-12-05 `c1047598` 后 Meta HashiCorp iptables/netns 产品 normal/race 重新通过，覆盖三 Meta+三 RF3 Data 的多数派、旧 writer fencing、stale write 拒绝和重启收敛；仍是同宿主证据。见[记录](../docs/meta-iptables-network-isolation-c1047598-20261205.md)。
2026-12-05 RPC HMAC 对超限 metadata 使用连接私有1KiB分块缓冲，避免大 string 临时复制；wire、确认和安全上限不变，证据限 micro benchmark。见[记录](../docs/rpc-frame-authenticator-streaming-metadata-20261205.md)。

2026-12-05 RPC frame authenticator 的超限 metadata fallback 改为连接私有1KiB分块，避免多MiB临时副本；payload/metadata仍流式HMAC，wire和确认边界不变。见[记录](../docs/rpc-frame-authenticator-large-payload-20261205.md)。
2026-12-05 HashiCorp seed all-present retries revalidate each initializing member's fresh snapshot against the current CPFSAIM1 artifact digest before accepting idempotence. An image-A seed followed by an image-B retry fails closed without rewriting member state or inventory; this is local offline evidence only and does not add WAL/native conversion or cross-host/power-loss qualification. See [record](../docs/hashicorp-seed-idempotent-image-binding-20261205.md).
2026-12-05 RPC outbound queue entries carry a conservative size-admission proof from the client/handler; the writer skips only the duplicate check and retains final max-size enforcement after signing. No wire or confirmation-boundary change; see [record](../docs/rpc-frame-size-admission-reuse-20261205.md).
2026-12-05 HEAD `fa3491c9`: Auth HashiCorp and weighted product netns minority negative controls now compare exact `Last/Committed/Applied/HeadHash` before and after rejected no-majority mutations. This strengthens same-host evidence only; see [minority cut record](../docs/auth-netns-minority-cut-20261205.md).
2026-12-05 MigrationRollout source capture now has a versioned v11 scoped first-start/state8 bridge with transition digest v3; v9/v10 remain unscoped legacy and capture drift fails closed before coordinator side effects. See [record](../docs/migration-rollout-source-capture-firststart-20261205.md).
2026-12-05 HashiCorp pre-start plan v2 optionally records and revalidates source capture path/SHA through inspect/checkpoint/rollback; empty preserves v1 compatibility. See [record](../docs/hashicorp-prestart-source-capture-20261205.md).
2026-12-05 State8 pre-start plan/checkpoint binding now records exact paths and plan SHA and revalidates the offline package before Start; member open/readback and WAL/native conversion remain separate.
`cmd/server/migration_authority_target_status.go` provides a bounded
authenticated read-only status pass for every exact HashiCorp target member;
`fs/cluster/authority/hashicorp_member_status.go` validates the typed identity
and stable frontier without granting activation or serving.
The target-status readback set rejects mixed leader terms and multiple leaders before emitting a coherent member report; this check is diagnostic and does not grant service.
The target-status runner's canonical evidence writer rejects short writes so
truncated output cannot be reported as a successful member readback.
2026-12-05 `cmd/cluster` state8 coordinator 在 whole-transition capture 前做全成员认证状态读回；typed validator 负责固定成员、统一 term/leader、稳定 frontier 和唯一 leader，结果只用于选择采集 leader。见[记录](../docs/migration-rollout-status-readback-20261205.md)。
2026-12-05 state8 release plan 与固定 `.complete` sibling artifact 的合法父子布局已纳入 coordinator path preflight，其他输出重叠仍拒绝。见[记录](../docs/migration-rollout-transition-path-preflight-20261205.md)。
2026-12-05 state8 coordinator 兼容无 source-capture 的旧配置；仅显式 v11 才要求 capture path 进入规范化和 digest。见[记录](../docs/migration-rollout-transition-optional-capture-20261205.md)。
2026-12-05 [Authority migration operation hold](../docs/authority-migration-operation-hold-20261205.md): `MigrationOperation` uses a caller-supplied digest-bound token stored in `MigrationFence.OperationToken`; Begin/End are replicated after quorum/watermark/all-voter capability barriers, Clear is blocked in the public path and FSM, and the admin RPC exposes both operations. Restart/snapshot coverage is same-host HashiCorp evidence; started rollback, owner drain, cross-host, power-loss and formal performance remain OPEN.
2026-12-05 [Started rollback intent](../docs/migration-rollout-started-rollback-intent-20261205.md): `cmd/cluster` persists a nested, versioned intent only after `StartAttempted`, re-reads the source Authority fence, and binds the exact operation token and immutable fence digest. Legacy offline rollback and `Step` refuse the state until a dedicated fenced executor is connected; target drain/readback/quarantine/release and cross-host/power-loss qualification remain OPEN.
2026-12-05 [Started rollback proof](../docs/migration-rollout-started-rollback-proof-20261205.md): `cmd/cluster` validates a separate canonical owner/target proof envelope against the held source fence, operation token, and durable target map digests. This is a read-only proof-input boundary; it does not provide owner drain, target stop/readback, quarantine, End/Observe finalization, cross-directory atomicity, cross-host or power-loss evidence.
The codec also requires source and operation fence digests to be identical; its offline bbolt reread must not be called while a source Authority writer is open.
The file-facing loader applies the existing bounded non-symlink path guard before canonical decode and never treats command output as proof.
`MigrationStartedRollbackCheckpoint` is the separate durable stage sidecar; its fsynced monotonic records preserve partial member progress without extending rollout-state JSON or claiming executor completion.
The target proof codec recomputes the sorted member-ID digest internally; remote manifest and disk-map binding remain future executor responsibilities.
2026-12-05 [Product operation-hold route](../docs/authority-operation-hold-product-route-20261205.md): Meta and Auth authenticated migration-admin dispatch now includes exact `authority.migration.operation.begin/end`; the Authority handler remains the only quorum/watermark/capability owner, and lifecycle/executor proof remains OPEN.
2026-12-05 Started intent lifecycle remains monotonic: Prepare cannot claim the hold and Bind cannot replay an ended token; a post-End observer/finalizer is still required before closing state.
2026-12-05 Started rollback's post-End observer accepts only durable source-fence token removal with the same immutable digest/IDs and persists `hold_ended`; it does not infer target stop, owner drain or final closure.
`fs/cluster/authority` validates authenticated Begin/End operation responses against the exact token/base fence without offline bbolt reads; this is an executor input boundary.
2026-12-05 MigrationRollout consumes authenticated live Authority operation results for started rollback binding and End observation without reopening source bbolt; offline fence reads remain recovery-only. See [record](../docs/migration-rollout-live-operation-response-20261205.md).
2026-12-05 Started rollback owner/target proof input can now bind to an authenticated live Authority Begin result without an offline source-fence read; the lifecycle executor and stopped/drained proof producers remain open. See [record](../docs/migration-rollout-live-proof-response-20261205.md).
2026-12-06 Started rollback active checkpoint stages now bind authenticated live Begin responses without source bbolt reads; hold release and final closure remain separate recovery boundaries. See [record](../docs/migration-rollout-live-checkpoint-response-20261206.md).
2026-12-06 Started rollback ended checkpoint stages now bind authenticated live End responses with empty-token and stable base digest; this does not provide the lifecycle executor or cross-directory/distributed guarantees. See [record](../docs/migration-rollout-live-end-checkpoint-20261206.md).
2026-12-06 Started rollback checkpoint binding now rejects owner/target active stages without HoldStarted; prepared remains the pre-bind stage.
2026-12-06 Authority HashiCorp owned netns/veth majority isolation rerun at e0bd6eff passed normal 1.408s and race 3.624s; same-host Linux only. See [record](../docs/authority-hashicorp-netns-e0bd6eff-20261206.md).
2026-12-06 Meta/Auth HashiCorp product netns/veth rerun at 55be213f passed normal/race on disk4; see [record](../docs/meta-auth-hashicorp-netns-55be213f-20261206.md). Scope remains same-host Linux.

2026-12-06 Started rollback now has `StartedRollbackExecutor`, which requires a caller-owned authenticated `OwnerDrain` scope, binds live Authority Begin/status/End responses, validates owner/target proofs, retries per-member quarantine from the fsynced sidecar, and closes only after the exact operation ends. Target lifecycle producers and distributed physical qualifications remain outside this coordinator. See [executor record](../docs/migration-rollout-started-rollback-executor-20261206.md).
2026-12-06 Server `migration-authority-seed sidecar` checks the bundle parent before publishing member sidecars; final artifacts remain no-replace and retained. This narrows a deterministic partial-publication window but does not change the offline-only boundary or establish cross-directory atomicity.
2026-12-06 `server migration-authority-first-start` optionally consumes `--materialization-checkpoint` for marker-backed prepare/inspect and exposes the exact marker in JSON; rollback rejects it. The command still only validates offline pre-start artifacts. See [record](../docs/hashicorp-prestart-materialization-cli-20261206.md).
2026-12-06 MigrationRollout materialization binding: `cmd/cluster/migration_rollout.go` owns the optional marker config/state/status fields and initial/Start checks; `cmd/cluster/migration_rollout_prestart.go` loads/inspects the marker through `fs/cluster/authority`; `cmd/cluster/migration_rollout_transition_config.go` preserves transition digest v2-v4 and selects v5 only when the marker path is configured. See `docs/migration-rollout-materialization-binding-20261206.md`.
2026-12-06 The target phase calls `validateHashiCorpMaterializationBeforeTargetReadback` after StartCommand and before confirm/transition proof collection, binding readback to the same marker digest stored in state. This is a fail-closed TOCTOU check, not a target lifecycle or serving implementation. See `docs/migration-rollout-materialization-readback-20261206.md`.
2026-12-06 `cmd/cluster/migration_authority_operation_rpc.go` provides per-call authenticated Authority operation RPCs and exact token/fence validation for the started rollback executor boundary. Owner-drain session, target lifecycle and quarantine producers remain separate. See `docs/migration-authority-operation-rpc-adapter-20261206.md`.
`cmd/cluster/migration_owner_drain_adapter.go` provides the reusable exact-operation owner-drain scope adapter for started rollback. It wraps the complete executor callback in a caller-owned local `Quiesce` function; production Meta/Auth assembly and target lifecycle producers remain separate.
`fs/cluster/files/client.go` validates each bounded create-with-lease reply against one captured response-time clock value, preserving strict expiry checks while avoiding per-item clock reads. This is a local parser optimization only; durable and distributed boundaries are unchanged. See `docs/files-create-batch-expiry-clock-20261206.md`.
`docs/current-head-netns-multiwriter-20261206.md` binds the current HEAD to real Authority, Meta and Auth same-host netns/veth or iptables majority-loss gates. It does not claim cross-host, power-loss, weighted WAL/native conversion or production lifecycle completion.
The same record includes weighted Meta/Auth netns comparison runs separately from the HashiCorp engine gates; both are diagnostic same-host network evidence.
2026-12-06 Authority adds `Build/Publish/Load/InspectHashiCorpTargetStopIntent`, a strict canonical no-replace marker binding a rollout operation and source fence to one HashiCorp target member. It is an offline/durable intent boundary only; target stop, wait and readback remain open. See [record](../docs/hashicorp-target-stop-intent-20261206.md).
2026-12-06 Authority exposes the target stop-acceptance DTO/handler and `cmd/cluster` provides its authenticated client. It only confirms exact durable marker binding; product Run/supervisor and readback wiring remain open. See [record](../docs/hashicorp-target-stop-protocol-20261206.md).
2026-12-06 Shared HashiCorp pre-start marker publication now synchronizes the parent directory on exact retries and link races, with bounded regular-file reads. This is a local durability/concurrency repair; no rollout lifecycle or cross-host claim changes. See [record](../docs/hashicorp-prestart-publish-retry-fsync-20261206.md).
2026-12-06 Authority adds strict `Build/Publish/Load/InspectHashiCorpTargetStopCompletion` APIs for supervisor-owned post-stop evidence. They bind intent/member/supervisor and optional inventory SHA; runtime lifecycle and serving remain separate. See [record](../docs/hashicorp-target-stop-completion-20261206.md).
2026-12-06 `cmd/cluster` now supplies `HashiCorpTargetStopSupervisor`, which composes accepted target RPC, caller-owned cancel/wait, optional inventory and no-replace completion publication. Its opt-in `RequireInventory` mode requires a canonical lower-case inventory digest and rejects legacy empty-inventory completions before a started-rollback consumer can use them. It is a local lifecycle boundary, not distributed drain or Authority release. See [record](../docs/hashicorp-target-stop-supervisor-20261206.md).
2026-12-06 `HashiCorpTargetStopHandlerWithCallback` provides a fail-closed enqueue hook for a future external supervisor while the default handler remains side-effect free. Meta/Auth mux wiring and process lifecycle are still open. See [record](../docs/hashicorp-target-stop-callback-20261206.md).
2026-12-06 Meta/Auth admin dispatch has an explicit optional target-stop handler seam with fail-closed absence; Auth routes the method through admin authentication. Run lifecycle, supervisor channel and post-stop readback remain unconnected. See [record](../docs/hashicorp-target-stop-product-route-20261206.md).
2026-12-06 `cmd/server.MetaServer.TargetStopHandler` and `cmd/auth.AuthServer.TargetStopHandler` pass an external target-stop callback into product Run assembly. Nil remains unavailable; no callback lifecycle, stop/wait, readback or serving grant is inferred. See [record](../docs/hashicorp-target-stop-handler-injection-20261206.md).
2026-12-06 Meta/Auth server structs expose optional target-stop handler injection into migration-admin routing. This supplies assembly only; supervisor cancellation, wait and completion remain caller-owned. See [record](../docs/hashicorp-target-stop-handler-injection-20261206.md).
Target-stop runtime assembly is explicit: `cmd/cluster.BuildHashiCorpTargetStopHandler` binds an optional bounded acceptance callback to the exact Authority member intent marker, while `cmd/server` and `cmd/auth` pass it through `Run`. The callback never performs lifecycle cancellation or waiting; `cmd/cluster.HashiCorpTargetStopSupervisor` remains the caller-owned Stop/Wait/completion boundary. See [`docs/hashicorp-target-stop-handler-builder-20261206.md`](../docs/hashicorp-target-stop-handler-builder-20261206.md).
The target-stop acceptance hot path hashes the canonical bytes retained during strict intent loading instead of re-marshaling the decoded marker. This changes no wire, persistence or lifecycle boundary and has only local microbenchmark evidence. See [`docs/hashicorp-target-stop-intent-hotpath-20261206.md`](../docs/hashicorp-target-stop-intent-hotpath-20261206.md).
Scoped HashiCorp transition recovery re-inspects materialization and opened target state before `release_pending` grants serving, matching the fresh digest to the transition intent. See [`docs/migration-rollout-release-readback-gate-20261206.md`](../docs/migration-rollout-release-readback-gate-20261206.md).
Product Meta/Auth command entry points wrap their Run calls with `cmd/cluster.RunWithHashiCorpTargetStop`; accepted requests enter a bounded channel and a parent watcher cancels the child context. This is local process lifecycle ordering only; operation holds, quarantine and distributed serving proof remain external. See [`docs/hashicorp-target-stop-product-lifecycle-20261206.md`](../docs/hashicorp-target-stop-product-lifecycle-20261206.md).
`MigrationRollout.RunStartedRollback` provides the lock-safe admission seam for a caller-owned `StartedRollbackExecutor`: it validates the durable rollback intent while holding `LockState`, releases the lock, then lets the executor reacquire it for snapshots and checkpoints. The executor rechecks `rollback_in_progress`; production owner/target callback assembly remains open. See [`docs/migration-rollout-started-rollback-lock-boundary-20261206.md`](../docs/migration-rollout-started-rollback-lock-boundary-20261206.md).
Fresh current-head Meta/Auth HashiCorp netns/veth normal and race reruns are recorded in [`docs/current-head-target-stop-netns-3bb94f5c-20261206.md`](../docs/current-head-target-stop-netns-3bb94f5c-20261206.md); they remain same-host network evidence.
2026-12-06 The Auth HashiCorp netns/veth product gate now exercises a real authenticated target-stop RPC and verifies accepted→Run return in the target subprocess. It remains same-host evidence and does not prove completion/readback, Authority hold/quarantine, cross-host or power-loss behavior.
The exact current-head authenticated target-stop RPC rerun is recorded in [`docs/current-head-target-stop-rpc-netns-fb8a9d1b-20261206.md`](../docs/current-head-target-stop-rpc-netns-fb8a9d1b-20261206.md); it remains same-host lifecycle evidence.
2026-12-06 The Meta HashiCorp netns/veth product gate now exercises authenticated target-stop RPC acceptance and target process return, complementing the Auth gate; both remain same-host lifecycle evidence without completion/readback, Authority hold/quarantine, cross-host or power-loss claims.
The exact current-head Meta authenticated target-stop RPC rerun is recorded in [`docs/current-head-meta-target-stop-rpc-netns-671469b2-20261206.md`](../docs/current-head-meta-target-stop-rpc-netns-671469b2-20261206.md); it remains same-host lifecycle evidence.
2026-12-06 Target-stop supervisor cancellation now has an explicit already-stopping sentinel for the product callback→Run-cancel race; only that classified idempotent outcome reaches Wait/inventory/completion. Arbitrary cancellation failures remain fatal.
The current Auth HashiCorp netns gate launches the test ELF helper `TestAuthHashiCorpNetworkProcessHelper`, which calls `AuthServer.Run`; it is not the `compactfs auth` CLI binary. Keep Auth helper evidence separate from Meta product-ELF netns evidence until a CLI gate is run. See [`docs/auth-netns-scope-correction-20261206.md`](../docs/auth-netns-scope-correction-20261206.md).
`TestAuthHashiCorpNetworkIsolationProductNetNS` is the opt-in CLI boundary: with `CPFS_AUTH_HASHICORP_NETNS_BINARY` it launches an externally built `compactfs auth` binary in each namespace and reuses the same authenticated target-stop/quorum assertions. The default helper test remains unchanged.
The post-commit Auth CLI product-ELF netns evidence is bound to `ad6544f2`; see [`docs/current-head-auth-product-netns-ad6544f2-20261206.md`](../docs/current-head-auth-product-netns-ad6544f2-20261206.md). It remains same-host evidence.
In product mode the same gate runs `HashiCorpTargetStopSupervisor` with the target process as the Wait callback and records its completion marker; the callback deliberately supplies only the classified already-stopping result and no synthetic inventory or Authority End.
The response-aware lifecycle path propagates the current RPC context into the target-stop callback; `RPCResponseQueued` closes after the Accepted response is queued, and only then does the product watcher cancel Run. The legacy callback path remains available for non-RPC callers.
Final response-aware Auth product netns evidence is bound to `656f63fc`, including normal/race ELF hashes and supervisor completion; see [`docs/current-head-auth-response-aware-netns-656f63fc-20261206.md`](../docs/current-head-auth-response-aware-netns-656f63fc-20261206.md).
2026-12-06 Auth weighted/HashiCorp netns/veth gates verify the isolated follower and minority leader stay alive after endpoint loss before checking quorum rejection; this tightens evidence without changing transport or consensus. See [record](../docs/auth-netns-liveness-guard-20261206.md).
2026-12-06 Meta product HashiCorp/veth, weighted/veth and iptables gates verify that isolated followers remain alive before the minority-loss assertions; this closes a false-positive test path without changing consensus. Scope remains same-host Linux evidence. See [record](../docs/meta-netns-liveness-guard-20261206.md).
2026-12-06 The HashiCorp started-rollback factory can consume a copied, manifest/path-bound `HashiCorpTargetStopInventorySet` as its sole target evidence source, avoiding an untyped callback closure while preserving caller-owned lifecycle and proof validation. See [record](../docs/migration-rollout-hashicorp-executor-factory-set-20261206.md).
2026-12-06 Authority HashiCorp veth/netns fence-kill and read-admission tests assert all non-killed processes remain alive before interpreting replicated fence, quorum rejection, reactivation, replacement election or rejoin. See [record](../docs/authority-hashicorp-netns-liveness-guards-20261206.md).
2026-12-06 Authority target-stop acceptance now uses `HashiCorpTargetStopAcceptedMarker` in `fs/cluster/authority/hashicorp_target_stop_accepted.go`: canonical no-replace target-owned marker, exact ACK retry identity, and symlink/path guards. It does not imply callback delivery, stopped state, inventory, End, cross-host or power-loss qualification. See [record](../docs/hashicorp-target-stop-accepted-marker-20261206.md).
2026-12-06 Auth product netns now stages a valid empty-cut Authority migration and per-member HashiCorp target roots with `PlanAuthorityMigrationTo` + `PrepareHashiCorpAuthorityRootSet` before engine open. The real product gate passes same-host election/isolation/stale-writer/restart/target-stop; batch inventory and full rollback lifecycle are still caller-owned/open. See [record](../docs/hashicorp-auth-netns-manifest-assembly-20261206.md).
2026-12-06 Auth product netns now exercises `NewHashiCorpTargetStopInventorySetWithStateDirectories`: explicit per-member supervisors stop all targets, then one `InspectHashiCorpTargetState`/SHA pass feeds all completions. This is same-host product evidence only; started-rollback hold/quarantine/End and Meta wiring remain open. See [record](../docs/hashicorp-auth-netns-batch-inventory-20261206.md).
2026-12-06 Meta product netns now stages an empty-cut Authority migration and per-member HashiCorp roots with `PlanAuthorityMigrationTo`/`PrepareHashiCorpAuthorityRootSet` before engine open; target-stop reads the staged manifest and one batch Inspect+SHA feeds all completions. Same-host product evidence passes; full rollback lifecycle remains open. See [record](../docs/hashicorp-meta-netns-batch-inventory-20261206.md).
2026-12-06 Meta product netns now exercises manifest-bound `HashiCorpTargetStopInventorySetWithStateDirectories` over explicit Authority roots; all three stopped targets precede one inventory pass and shared completion digest. This is same-host product evidence only; started-rollback lifecycle wiring remains open. See [record](../docs/hashicorp-meta-netns-batch-inventory-20261206.md).
2026-12-07 The acceptance matrix is current through the `cee6700d` network behavior source (docs HEAD `a441f0bd`), with normal/race Authority/Auth/Meta same-host isolation evidence bound to its detailed record. Cross-host, power-loss, production conversion and formal performance remain open.
2026-12-07 [Owner-drain session boundary](../docs/migration-owner-drain-session-20261207.md): `cmd/cluster` now contains a channel-owned `MigrationOwnerDrainSession` that keeps a caller-supplied local Quiesce callback across the existing Authority operation Begin/End pair. It is not wired into Meta/Auth production Run or target lifecycle.
2026-12-07 `cmd/auth` now owns a life-scoped `MigrationOwnerDrainSession` for authenticated operation Begin/End. The Authority strict route injects session callbacks while preserving default direct behavior; this is an Auth-local barrier seam only, not full target rollback or production engine conversion. See [record](../docs/auth-owner-drain-operation-session-20261207.md).
2026-12-07 The Auth owner-drain record now includes a real weighted `AuthServer.Run` RPC regression for Fence→Begin→Status→End; it validates token visibility and cleanup only within one host/process. See [record](../docs/auth-owner-drain-operation-session-20261207.md).
2026-12-07 `MigrationOwnerDrainSession.Detach` preserves the exact operation after local Quiesce release for generation retirement and later End retry; it remains an unintegrated assembly seam, not a production Meta registry or rollback qualification. See [record](../docs/migration-owner-drain-detach-20261207.md).
2026-12-07 `cmd/cluster` adds `MigrationOwnerDrainRegistry`, a channel-owned generation/session registry that waits for pending Begin, releases retiring local barriers, and routes exact old-generation End retries. It is not yet wired into `MetaServer.Run` or target rollback. See [record](../docs/migration-owner-drain-registry-20261207.md).
2026-12-07 `MetaServer.Run` consumes the generation registry for Files activation/retirement and authenticated operation Begin/End; old detached operations remain routable while replacement generations serve. Target rollback and physical qualification are still separate. See [record](../docs/meta-owner-drain-registry-20261207.md).
2026-12-07 `MigrationOwnerDrainOperationAdapter` provides the Begin-backed owner callback for Session/Registry sources; it validates exact operation identity and leaves distributed End explicit so retryable rollback failures retain the local barrier. See [record](../docs/migration-owner-drain-operation-adapter-20261207.md).
2026-12-07 Started-rollback Authority/target runtimes now require explicit full HTTP control endpoints (`/v1/control` or `/v1/auth/control`); origin-only and unknown-path descriptors fail before credentials/dial, and no path is inferred from service labels or state paths. The live fixture mounts target RPC only at `/v1/auth/control`. See [`docs/migration-rollout-runtime-control-endpoint-20261207.md`](../docs/migration-rollout-runtime-control-endpoint-20261207.md).

2026-12-07 RPC target-stop lifecycle now waits for `RPCResponseWritten`
2026-12-07 Started rollback owner proof has a product-owned materializer:
`PrepareStartedRollbackOwnerProof` binds authenticated evidence to durable
intent and explicit owner identity, retains exact bytes no-replace, and emits
the owner envelope. Target and Authority lifecycle remain separate. See
[record](../docs/migration-rollout-owner-proof-materializer-20261207.md).
# Owner-proof transport (2026-12-07)

`authority.migration.operation.proof` is routed through the channel-owned
Meta/Auth owner-drain session. It samples the existing local QuiesceProof only
while the barrier is held and validates the exact operation/fence digest and
evidence response. It is an evidence transport seam, not a started-rollback
executor or cross-host qualification.
2026-12-07 Source commit `ce2a05ca` network evidence: rebuilt product ELF `98f69dfd...` passed Meta HashiCorp veth/iptables and Auth product netns gates normal/race on disk4 after census fixes. This remains same-host evidence only. See [`docs/current-head-netns-census-ce2a05ca-20261207.md`](../docs/current-head-netns-census-ce2a05ca-20261207.md).
2026-12-07 `server migration-rollout started-rollback` validates required paths in an explicit order, so missing-input errors are stable across runs. This is input diagnostics only; lifecycle and physical qualification remain open. See [`docs/migration-rollout-cli-validation-order-20261207.md`](../docs/migration-rollout-cli-validation-order-20261207.md).
2026-12-07 `InspectHashiCorpTargetState` precomputes the immutable target member configuration digest once before worker scans, avoiding repeated O(M) hashing while preserving per-member identity and file validation. See [`docs/hashicorp-state-inventory-static-digest-20261207.md`](../docs/hashicorp-state-inventory-static-digest-20261207.md).
2026-12-09 Started-rollback stable target-state projection: `fs/cluster/authority/hashicorp_state_inventory.go` adds a projection over `target_digest` + per-member `identity_sha256`/`bootstrap_sha256`; `HashiCorpTargetStopCompletion` v2 and `MigrationStartedRollbackIntent` v2 carry it, and `BuildMigrationStartedRollbackTargetProofFromCompletions` requires completion/intent equality while the full observed inventory digest remains the control-copy baseline. No directory or dependency change; no volume/wire/FSM/Sync/RF3 change. Package tests pass; full v2 product lifecycle, cross-host and power loss remain OPEN. See [record](../docs/started-rollback-stable-projection-20261209.md).
2026-12-09 Multi-parent prepared create primitive: `fs/meta.PrepareSizedBatchMultiParent` and `fs/core.PrepareCreateFileBatchMultiParent` accept 1..8 files across several directories under one namespace mutation reservation, one contiguous inode range and one replication payload with all distinct parent updates. Directory stripes are locked in canonical order; names are reserved/released per parent; Publish still requires the one exact bound sequence. Meta/core tests pass (8.878s/10.118s). No Files RPC, capability, volume or wire format change yet; throughput, cross-host, power loss and formal performance remain OPEN. See [record](../docs/core-multi-parent-create-batch-20261209.md).
2026-12-09 Files multi-parent batch: `create_data_with_lease_multi_parent_batch` + `VolumeInfo.CreateWithLeaseMultiParentBatch` let one create/prepare request span directories while preserving one namespace payload, one inode range and per-file lease/RF3/final confirmations. `CreateDataWithLeaseBatchMultiParent` and `CreateDataWriteCloseBatchMultiParent` fall back item-wise without the capability; the coalescer groups by generation when present and by `(parent,generation)` otherwise. Focused 6.222s and full `fs/cluster/files` 130.000s PASS. No wire/volume/Sync/RF3 change; 32-parent/10k/100k A/B, cross-host, power loss, 24h and formal performance remain OPEN. See [record](../docs/files-multi-parent-create-batch-20261209.md).
2026-12-09 Multi-parent coalescing A/B: test-only `CPFS_WHOLEFILE_BENCH_PARENT_COUNT` and `CPFS_WHOLEFILE_BENCH_DISABLE_MULTI_PARENT` compare 32 writers × 32 parents on the three-voter fixture. Old single-parent keys: 100.9/104.6/106.6 files/s, 2.275 proposals/file, 4.275 entries/file; multi-parent: 229.3/228.7/241.6 files/s, 0.3812 proposals/file, 2.381 entries/file, meta commits 2.000→0.2500/file and syncs 3.000→0.3750/file, p99 ~529→~181 ms. The 8-writer × 8-parent single run was slower (198.1 vs 219.4), so this is a shape-specific diagnostic, not a general throughput claim; product multi-process, 10k/100k, cross-host, power loss and formal performance remain OPEN. See [record](../docs/writepath-multi-parent-coalescing-20261209.md).
2026-12-09 RAID/EC real dm EIO during rebuild: `TestArrayRebuildDMIOErrorDuringWrite` starts a real background rebuild on a device-mapper+ext4 replacement member, switches linear→error once the replacement superblock exists, and proves persisted failed state, ErrArrayUnavailable+real kernel EIO/read-only on member-selecting writes with no records, readable committed data, then umount/linear/e2fsck/remount resume to complete and full readback. raid10 and ec(k4,m2) `-count=3` PASS 1.03/1.06/0.95s; full backend 13.693s. Same-host real block device; physical hot-swap/torn write/cross-host/power loss and formal performance remain OPEN. See [record](../docs/array-rebuild-dm-ioerror-20261209.md).
2026-12-10 `server meta|data` 的回环 pprof 增加默认关闭 `--pprof-block`/`--pprof-mutex`，用于有界采集写路径 Go block/mutex 等待；必须同时显式设置 `--pprof-listen`，关闭诊断时撤销/恢复运行时采样。它不改变业务 mux、RPC、Sync、RF3、Lease/Fencing、卷格式或确认边界，也不构成性能资格。见[记录](../docs/pprof-runtime-sampling-20261210.md)。
2026-12-10 Close-path decomposition (refactor only): [record](../docs/writepath-profile-628daf77-20261210.md) remains the profile source; `closeHandleLocked` now separates the core file lifecycle from Server bookkeeping, and the whole-file final separates exact lease/object validation from durable publication while retaining the legacy locked entry and its recovery semantics. Focused, package and focused race tests pass; no wire/format/Sync/RF3/Lease/CAS change, no `Server.mu` release and no performance claim.

2026-12-10 HashiCorp target runtime identity preflight: `cmd/cluster` accepts a canonical effective-member-to-product-config map and can require it, then assembles every target member's real Authority identity before external Stop/Fence/Start or started-rollback Authority Status/Begin. The check binds role/ReplicaID/cluster/group/generation/epoch, immutable or plan-derived destination target, live membership revision/digest, explicit hashicorp-raft and the effective mTLS peer-pin set; added voters therefore require their own post-AddVoter config while the original source target digest remains immutable. Rollout state v12 binds the path-map SHA-256 and required policy; v1-v11 remain readable and only an opted-in next write upgrades. A retained first product failure found and fixed an over-strict v12 legacy-hold interpretation; current ELF `eba68d9b...` then passed real four-member 10.89s and six-member 17.28s started-rollback runs. This is migration operator state only, not a volume/Raft/snapshot change. Weighted remains the production default; cross-host, physical power loss, operator/K8s, HSM/remote audit, 24h and formal performance remain OPEN. See [record](../docs/hashicorp-target-runtime-preflight-20261210.md).
