2026-12-08 CLOSED scoped started-rollback coordinator-crash row: after the real target-stop RPC stopped all three Meta targets and published target-owned stopped markers, the product-ELF target-proof coordinator was SIGKILLed at `owner_drained`. Offline recovery reads the byte-identical fence from every stopped HashiCorp target root, requires the checkpoint operation token and every stopped marker, rebuilds stopped completions/post-stop inventory/target proof without any Stop/Wait RPC, and advances to `target_stopped` without reopening the weighted source bbolt; the chain then completes whole-root control copies, three control-only processes (`meta-2` term 5), proof-bound quarantine and `closed`. PASS 11.18s at `/srv/compactfs-xfs/disk4/mw-startrb-crash5-mOBd5tmP`; post-stop inventory `2e54332e…`. New fence-bound unit tests rename the weighted source directory away before recovery. OPEN: coordinator crash before target markers, production operator drain, cross-host, physical power loss and formal performance. See [`started-rollback-target-proof-crash-recovery-20261208.md`](started-rollback-target-proof-crash-recovery-20261208.md).

2026-12-08 CLOSED scoped direct/session crash × replacement-instance orphan-sweep row: a child process commits a baseline, runs `direct.begin` → RF3 upload → `direct.publish` without a namespace mapping, fsyncs the exact lease/session/handle and orphan identities, then SIGKILLs itself. The parent reopens the same `index.db`/`meta.db`/three real Local Data trees as a replacement service instance, reads the baseline, gets `ESTALE` for the old lease and still finds the orphan placement. After `PrepareTTL=50ms` and `ProtectionTTL=50ms`, real `Store.GC` (`Grace=300ms`) prunes one placement, deletes 3 objects / 3×8192 bytes and removes the descriptor from every member; committed baseline replicas and readback survive. `-count=2` PASS 0.50–0.51s; focused race PASS 1.61s. Same-host child crash plus replacement authority instance, not a real three-Meta Raft leader election; the production 24h retention rehearsal, cross-host and power loss remain OPEN. See [`direct-crash-publish-gc-20261208.md`](direct-crash-publish-gc-20261208.md).

2026-12-08 CLOSED scoped RAID/EC real-Local rebuild-window sustained-write row: `TestArrayRealLocalWritesDuringRebuild` replaces one real `backend.Local` member tree, waits until a completed repair initialized the replacement superblock, then pauses a later rebuild step and runs four writers over 12 new keys (six selecting the replacement, six independent) while the remaining rebuild proceeds. Every write succeeds, all 12 seed and 12 concurrent payloads read back, and a reopened array reads everything; raid1/5/6/10/50/60/ec pass `-count=5` in 4.41s, backend 9.05s, focused race 4.83s. The test exposed and fixed a real false-busy defect: the 256-slot in-process mutation stripe could collide across unrelated keys and return `ErrArrayBusy` (observed on raid50); `beginMutation` now reports same-object busy only when the exact persistent owner marker exists and otherwise waits for the unrelated stripe holder. Cross-process same-object contention remains `ErrArrayBusy`; no TTL, lock stealing, record/volume format or confirmation change. Still OPEN: commit-record replication failing after the primary publish has no convergence policy beyond fail-closed reads and manual `Repair`, degraded writes, torn write, physical hot-swap, cross-host and power loss. See [`array-rebuild-window-sustained-writes-20261208.md`](array-rebuild-window-sustained-writes-20261208.md).

2026-12-08 CLOSED scoped RAID/EC partial-part-upload EIO row: `TestArrayPartUploadEIOLeavesNoCommitAndRetries` uses real `backend.Local` members for raid1/5/6/10/50/60/ec. A test member returns `syscall.EIO` on its immutable part upload only after `width-1` sibling parts are already durable, before any commit record. The write fails `ErrArrayUnavailable`, no selected member exposes `objects/<hash>`, logical `Stat`/`Get` stay `ErrNotFound`, and exactly `width-1` parts remain. Clearing the fault and retrying the identical `PutImmutable` validates/reuses the parts, publishes records on every selected member, and reads back byte-identically through the same and a reopened array. `-count=3` PASS 0.33s. Deterministic injection on real Local dirs, not physical device EIO. Still OPEN: commit-record published with incomplete replication (no rollback policy beyond fail-closed reads and explicit `Repair`), sustained writes during real member rebuild/replacement, degraded writes, torn write, physical hot-swap, cross-host and power loss. See [`array-partial-part-upload-eio-20261208.md`](array-partial-part-upload-eio-20261208.md).

2026-12-08 CLOSED scoped real-source serving-leader SIGKILL row: the same served target keeps a paused writer (durable lease/handle, published-but-uncommitted RF3 object), SIGKILLs the real serving leader and observes a replacement at term 3. The replacement fences the old token before expiry (fence 2→3); old `direct.begin`/`commit`/`publish_commit` return `EBADF` with zero remaining leases; a fresh handle commits; the killed member restarts and catches up. PASS 11.18s, `-count=2` PASS 22.005s at `/srv/compactfs-xfs/disk2/mw-run-20261208/meta-source-capture-2380074580` (binary `38b31b34…`): served `target-meta-1` term 2 → `target-meta-2` term 3; pre-cut inode 2/8192, post-cut and failover files read back. OPEN: cross-host partition, physical power loss, formal performance, production operator drain, simultaneous Data failure in rebuild windows, started-rollback real binding. See [`hashicorp-serving-leader-kill-20261208.md`](hashicorp-serving-leader-kill-20261208.md).

2026-12-08 CLOSED scoped real-source serving row: the activated captured target now completes a real whole-transition proof (`CollectHashiCorpInitializationTransition`: leader sandwich, three member captures, seed/hold/restore/Complete binding, six negative cases rejected), persists the verified serving release plan via `PrepareHashiCorpFirstStartServingReleaseForVerifiedTransition`, and publishes per-member authorization via `ResumeHashiCorpFirstStartServingRelease`. `-count=2` PASS 8.41s/8.65s at `/srv/compactfs-xfs/disk2/mw-run-20261208/meta-source-capture-2330495938` (binary `38b31b34…`): served leader `target-meta-2` term 2, `/healthz` 200, proof `6066a5c8…`, plan `8de0492c…`, pre-cut `before-source-capture` inode 2 size 8192, post-cut `after-cut-target.bin` write/read. The whole capture uses an explicit owned-Data quiescence window (not a product drain) and waits for in-flight heartbeat requests to drain. OPEN: serving leader SIGKILL/replacement, old-writer rejection, restart catch-up, operator drain, started-rollback real binding, cross-host, physical power loss and formal performance. See [`hashicorp-serving-from-real-source-20261208.md`](hashicorp-serving-from-real-source-20261208.md).

2026-12-08 CLOSED scoped real-source activation row: the actual captured three-weighted-Meta + three-RF3-Data target now activates. Three empty target Data processes satisfy the RF member gate; `Prepare/ResumeHashiCorpFirstStartActivationTransition` use the real receipt/seed/restore/state at `hold.CreatedAt` and publish per-member conversion evidence plus activation release. PASS 7.56s at `/srv/compactfs-xfs/disk2/mw-act-tHlkeWag/meta-source-capture-1804228930` (binary `0f6ae318…`): leader `target-meta-2` term 2, attempt+complete on the leader, all members `Active=true, Ready=true`, business still held with `Meta first-start serving authorization unavailable`. OPEN: serving release/authorization, pre-cut namespace readback, post-cut write, leader SIGKILL/replacement, old-writer rejection, production operator drain, cross-host, physical power loss and formal performance. See [`hashicorp-activation-from-real-source-20261208.md`](hashicorp-activation-from-real-source-20261208.md).

2026-12-08 CLOSED scoped real-source held HashiCorp target row: the actual three-weighted-Meta + three-RF3-Data product run continues from the captured conversion receipt through `PrepareHashiCorpAuthorityRootSet`/`Seed`, three first-start restore sidecars and bundle, activation/serving holds, three native roots, and three real `compactfs meta` processes with `hashicorp-raft`, mTLS and peer pins. PASS 7.68s at `/srv/compactfs-xfs/disk2/mw-target-zSKpmN7W/meta-source-capture-2165613825` (binary `0f6ae318…`): leader `target-meta-1`, term 2, held business RPC and health non-serving, activation hold SHA-256 `25d882e2…`. OPEN: activation/release, three target Data processes, pre-cut readback, post-cut write, leader SIGKILL/replacement, old-writer rejection, production operator drain, cross-host, physical power loss and formal performance. See [`hashicorp-target-from-real-source-20261208.md`](hashicorp-target-from-real-source-20261208.md).

2026-12-08 CLOSED scoped real-source conversion-receipt row: the actual three-weighted-Meta + three-RF3-Data product run now continues from the stopped native plan to a canonical conversion receipt. It publishes the captured membership sidecar, builds a real three-member HashiCorp target manifest with TLS pins, runs `PlanHashiCorpAuthorityConversion`, and re-runs `VerifyHashiCorpAuthorityConversion`. PASS 6.36s at `/srv/compactfs-xfs/disk2/mw-convert-ai6EUipL/meta-source-capture-3151415834`; receipt SHA-256 `5fd7fb324abee0e10bda98e3652674b48b0187ebc1d675bbf980b3cef1a91f0d`, native/fence ID `3761ac8efd3defebf4c7bb814bfe939e`, target digest `470b47010ecb367cff383e7932f556806f37dd57a297d4ca7df7f6397d3c610e`. OPEN: seed prepare/sidecar, first-start activation, three-process HashiCorp serving with pre-cut readback and post-cut write, leader SIGKILL/replacement, old-writer rejection, production operator drain, cross-host, physical power loss and formal performance. See [`real-source-conversion-receipt-20261208.md`](real-source-conversion-receipt-20261208.md).

2026-12-08 CLOSED scoped live native-preview fence row: the production ordering conflict is resolved at same-host three-process scope. A `MigrationNativePreviewRequest` supplied with the fence runs inside Meta `Files.Quiesce`, hashes already-materialized namespace/placement/writerlease files without their state locks, validates manifest digest/cut/domain watermarks, and installs the fence with that computed native ID in the same barrier. After every process stops, the normal offline Authority plan and the normal exclusively-locked native plan reproduce the fence ID byte-for-byte; the conversion receipt can then bind it. Snapshot-only domains are materialized from the authenticated capture with 0600 no-replace hard-link publication. Real three weighted Meta + three RF3 Data product-ELF PASS 5.84s: fenced write rejected, preview/native ID `c82edb44d19875b9e2b26c1cb10a37fd`, manifest SHA-256 `4daa3ca6fdaad480581e1dceefd2f94e023fd45ce376378302b27e39691ec3ba`, retained under `/srv/compactfs-xfs/disk2/mw-preview-Xikp0yF1/meta-source-capture-259832632`. New tests cover source-cut equality, missing preview service, manifest/cut/digest/domain drift and no fence on preview failure. OPEN: conversion receipt→seed/first-start→three-process HashiCorp serving, production operator drain, cross-host, physical power loss and formal performance. See [`native-preview-fence-20261208.md`](native-preview-fence-20261208.md).

2026-12-08 CLOSED scoped conversion-inspect row: `server migration-authority-conversion inspect` re-reads the artifact/receipt and all source evidence, compares the payload with the capture, and reruns `ValidateAuthorityConversionReceipt` plus the target binding without writing. Tampering one payload or receipt byte fails closed; focused `-count=3` 5.224s, focused race 3.023s. The real three-process capture→plan→conversion→seed→serving chain, cross-host and power loss remain OPEN. See [`authority-conversion-receipt-cli-20261208.md`](authority-conversion-receipt-cli-20261208.md).

2026-12-08 CLOSED scoped native-plan CLI row: `server migration-native plan` publishes the canonical `prepared` native migration manifest from a bounded `compactfs-native-migration-domains` v1 document. It requires a stable source cut, takes an exclusive state lock per source file (a DB still owned by a running process fails with `owned by another process` and leaves no manifest), records size/mode/SHA-256 and publishes no-replace; duplicate names, unknown fields, escaping targets and wrong versions fail closed. Focused `-count=3` 2.666s, focused race 2.112s. Production ordering (fence needs the native ID, plan needs stopped DBs), the real three-process capture→plan→conversion→seed→serving chain, cross-host and power loss remain OPEN. See [`native-migration-plan-cli-20261208.md`](native-migration-plan-cli-20261208.md).

2026-12-08 CLOSED scoped conversion-receipt CLI row: `server migration-authority-conversion plan` validates a stopped weighted source, its canonical capture/membership sidecar, a `prepared` native manifest whose domain watermarks equal CPFSAIM1, the durable fence's native/authority IDs and the target manifest, then publishes the image artifact and canonical receipt no-replace. Focused single-node weighted fixture positive/exact-retry/CLI-wiring/drift tests pass (`-count=3` 3.916s, focused race 2.522s). The real three-process capture→drain→native-plan→seed→HashiCorp-consumer chain, production operator drain ordering, cross-host and power loss remain OPEN. See [`authority-conversion-receipt-cli-20261208.md`](authority-conversion-receipt-cli-20261208.md).

2026-12-08 CLOSED scoped physical orphan-sweep row: `TestDirectOrphanObjectsDeletedOnAllMembersByRealGC` runs a real `Store.GC` against three healthy Data members with authenticated inventory/delete. After a published-but-uncommitted RF3 object's lease is dropped and both its placement `PrepareTTL` and Data `ProtectionTTL` windows expire, GC reports `RemovedPlacements=1`, `Deleted=3`, `Bytes=3×4096`; the orphan object and descriptor return `backend.ErrNotFound` on every member while the live object and committed mapping survive and peer readback is unchanged. PASS 0.43s, `-count=3` 2.56s, focused race 1.55s. TTLs are shortened for the test; still OPEN: crash/leader-change composition, production 24h retention rehearsal, cross-host and power loss. The fixture gained an opt-in Data-server config hook plus maintenance response-signature verification; ordinary fixtures are unchanged. See [`direct-orphan-physical-sweep-20261208.md`](direct-orphan-physical-sweep-20261208.md).

2026-12-08 REVIEW row (no new PASS): remaining-gap review and execution order recorded in [`multiwriter-remaining-gap-review-20261208.md`](multiwriter-remaining-gap-review-20261208.md). Corrects the stale “HashiCorp engine id not exposed” blocker: `cmd/cluster.AuthorityConfigChecked` plus `--consensus-engine=hashicorp-raft` and `--hashicorp-*` flags already open the engine with mTLS and target-manifest identity checks; what remains is a real operator-drain source, multi-member offline migration/rollback rehearsal, real three-process consumption, cross-host and power loss. It also orders the next work: write-path bbolt commit attribution → direct/session physical orphan sweep → RAID/EC background rebuild state machine → Authority A1–A3. Same-host evidence is not cross-host or power-loss qualification.

2026-12-08 CLOSED scoped orphan index reclaim row: a real Files/Data RPC publishes an unreferenced RF3 object, the lease is dropped and placement `PrepareTTL` expires; real `Store.GC` removes exactly that index record (`RemovedPlacements=1`) and leaves the live placement and namespace mapping untouched (3× normal PASS 0.40–0.50s, focused race PASS). Boundary: members declared unavailable so no physical replica sweep, no crash-leader-change composition, no 24h grace; cross-host and power loss OPEN. See [`direct-session-gate-inventory-20261208.md`](direct-session-gate-inventory-20261208.md).
2026-12-08 CLOSED scoped direct/session leader-change row: two same-host real-process product gates (veth-down 19.37s and iptables-DROP 7.86s, ELF `2e8dfdcd…`) fence the old leader, then reject the old session/handle with `EBADF` on `direct.begin`, `direct.commit` and `direct.publish_commit`; old `session.close` is idempotent with no mapping change and zero durable leases; a fresh open gets a new handle and begin/abort succeeds. OPEN: retention-GC deletion of a published-but-uncommitted object after a crash leader change, cross-host and power loss. See [`direct-session-gate-inventory-20261208.md`](direct-session-gate-inventory-20261208.md).
2026-12-08 SCOPED producer-only old/current row: clean `fba95e25` ran 2×(1,000/10,000) in 1,896.377s with zero stage failures; 10,000 write 120.023 vs 1,214.467 ops/s, stat 1,252.288 vs 798,136.439, list 73,100.254 vs 3,079,271.570. A 3×1k/10k declaration was refused before start because its 1,031,097 file/record floor exceeds the 1,000,000 cap. The independent verifier refused the nondetached producer provenance; its FAIL is retained and no formal PASS is claimed. Same-host with three Data processes sharing `nvme0n1`; cross-host, power loss and formal performance remain OPEN. See [`old-singlewriter-fba95e25-2x2-producer-20261208.md`](old-singlewriter-fba95e25-2x2-producer-20261208.md).

2026-12-08 NOT ADOPTED write-path row: a Linux `syncfs` generation for `backend.Local.Put` was 25.3% slower at 32 writers/2,000 ops on disk4 XFS/NVMe (100,020→125,364 ns/op) and was reverted in full; the single-writer generation used one ordinary `file.Sync()` so its delta is noise. No Sync/RF3/lease/volume boundary changed. See [`writepath-local-syncfs-screen-20261208.md`](writepath-local-syncfs-screen-20261208.md).

2026-12-08 direct/session gate inventory row: the five-track direct/session line now has a per-gate table instead of an undifferentiated OPEN note. It records that session, handle, read pin, pending begin and writeEpoch are process-local authorization views; cross-leader safety is supplied by durable writer lease, service-generation plus `DirectCommitAdmission`, FenceAll and rejection of unknown sessions. Closed local predicates are mapped to their tests (session close rotates epoch before draining; direct begin revalidates session/handle/writeEpoch; window CAS stays independent; combined publish revalidates durable lease inside the transaction; post-commit proof skips only a duplicate Sync). OPEN: a same-host real-process leader-change case that holds an old session's `direct.begin`, `direct.publish_commit` and `session.close` together, plus orphan cleanup; cross-host and power loss remain OPEN. No code, wire, volume or confirmation boundary changed. See [`direct-session-gate-inventory-20261208.md`](direct-session-gate-inventory-20261208.md).

2026-12-08 CLOSED scoped full started-rollback lifecycle row: the real product ELF chain passed end to end on disk4 loopback — `prepare`→`owner_drained`, real target-stop RPC on all three Meta processes→`target_stopped` + target proof, whole-root control copies, three `--authority-control-only` processes electing one ready leader (`meta-1` term=5), control-bound proof-bound quarantine, and control-bound End→`hold_ended`→`closed` (PASS 11.67s, binary `aa7b03f5…`, post-stop inventory `70ed6610…`, proof `2f439cb0…`). The final CLI status fix is narrow: a durable started-rollback `HoldStarted` retires the abandoned initialization intent, whose target roots quarantine is expected to move; without `HoldStarted` the same status still fails the intent check. Same-host, loopback, explicit fixture quiesce; cross-host, physical power loss, production operator drain and formal performance remain OPEN. See [`started-rollback-full-lifecycle-20261208.md`](started-rollback-full-lifecycle-20261208.md).

2026-12-08 CLOSED scoped control-root retention row: `started-rollback-control` now copies the complete stopped Authority root instead of only `<root>/hashicorp`; its manifest is v2 with an explicit `control_root` and `destination == control_root/hashicorp`. This is required because `server meta --authority-control-only` reopens the durable Authority journal and target manifest from that root before Raft starts, so a `hashicorp`-only copy cannot resume the exact fence/hold. `SourceRoots`+`ControlRoots` must match the target members exactly, be absolute, symlink-free, disjoint and directories; post-copy inventory still proves the aggregate `hashicorp` state digest. v1 is intentionally incompatible and must be rebuilt from untouched originals. focused normal/race pass. OPEN: the full product CLI chain target-stop RPC→proof→control→quarantine→three control-only→End→`closed`, cross-host, power loss and formal performance. See [`started-rollback-control-copies-20261208.md`](started-rollback-control-copies-20261208.md).

2026-12-08 CLOSED scoped quarantine control-binding row: `started-rollback-quarantine` now accepts the same `--started-rollback-control-manifest` + `control_members` input as End and runs on the single ready copied-cluster leader holding the exact operation, so the real topology no longer needs a live original Authority endpoint after target stop. Offline manifest×proof×operation×target binding is shared with End; missing/extra control members fail before any RPC; the legacy manifest-free path is unchanged. OPEN: the full product CLI chain target-stop RPC→proof→control→quarantine→three control-only→End→`closed`, cross-host, power loss and formal performance. See [`started-rollback-control-end-binding-20261208.md`](started-rollback-control-end-binding-20261208.md).


2026-12-08 CLOSED scoped started-rollback control-bound End row: `started-rollback-end` now accepts `--started-rollback-control-manifest` with an optional `control_members` runtime block. Offline binding requires the manifest's identity, target digest, recomputed target-proof digest, post-stop inventory and member set to equal the retained target proof and target manifest; the runtime must expose exactly one entry per member opening the recorded copy; leader resolution requires exactly one ready HashiCorp leader carrying the exact held operation with agreed term/leader/cluster across reachable members, and End runs there. Real three-process control-only test asserts product resolution (meta-2, term=3, PASS 3.87s) on disk4 loopback/mTLS. OPEN: real target-stop RPC→proof→control→quarantine→End→`closed` CLI chain, cross-host, power loss and formal performance. See [`started-rollback-control-end-binding-20261208.md`](started-rollback-control-end-binding-20261208.md).


2026-12-08 CLOSED scoped started-rollback control-copy row: `migration-rollout started-rollback-control` now runs between `target_stopped` and quarantine, validating the durable intent/proof/operation and every stop completion, re-inspecting the stopped sources, copying each Authority root byte-for-byte with synced atomic publication, re-inspecting the copies against the same aggregate digest, and publishing a canonical no-replace manifest. Fixture normal/race plus wrong-inventory, overlap, tampered-source and different-existing-destination negatives pass; the stopped originals stay unchanged. OPEN: real target-stop RPC product chain, control-cluster End and `closed`, cross-host, power loss and formal performance. See [`started-rollback-control-copies-20261208.md`](started-rollback-control-copies-20261208.md).

2026-12-08 CLOSED scoped three-process control-only row: three real product Meta processes committed one fence+hold, every member confirmed it applied the exact operation, all targets stopped, exact Authority roots were copied, and three control-only processes elected one ready leader from the copies. The leader refused `namespace.get`, returned the exact hold through owner-drain Begin (no Files/generation exists), rejected a foreign token and a duplicate End, and released only the exact End; the stopped originals stayed byte-identical. PASS 3.24s on isolated disk4 with loopback/mTLS. This is same-host copy-in-test evidence: the product root-copy manifest, real target-stop RPC→proof→quarantine→End→`closed` CLI chain, cross-host, power loss and formal performance remain OPEN. See [`meta-authority-control-three-process-20261208.md`](meta-authority-control-three-process-20261208.md).

2026-12-08 CLOSED scoped Authority control-only row: `cpfs server meta --authority-control-only` is now implemented as a default-off recovery mode. It requires a durable migration fence plus exact held operation, opens only the Authority directory and HashiCorp Raft, serves authenticated `/v1/control`, `/replicaz` and `/healthz`, refuses every serving method before Authority admission, and releases only the exact inactive durable End. It never opens native metadata, placement, Files or writer leases. Real single-node HashiCorp/mTLS test PASS 2.94s (focused race 4.31s): held status, serving refusal, owner-drain Begin replay, exact End, and refusal after End. OPEN: product root-copy manifest, target-proof to quarantine to End to `closed`, cross-host and power loss. See [`meta-authority-control-only-20261208.md`](meta-authority-control-only-20261208.md).

2026-12-08 CLOSED scoped restart/End row: real product-ELF `prepare` reached `owner_drained`, all three Meta target processes were stopped, then restarted from the same roots. The fenced quorum remained inactive; Files/health/node and serving RPCs were refused; authenticated exact-token End succeeded (PASS 11.44s, term=5, cut=35). Added and verified (a) stale HashiCorp snapshot startup only through an exact retained control tail and (b) exact durable End fallback only with no published Files and inactive Authority. OPEN: real target-stop RPC/stopped marker→target-proof→quarantine→End→`closed`, cross-host, power loss and formal performance. The `--authority-control-only` design is not implemented. See [`started-rollback-restarted-fenced-end-20261208.md`](started-rollback-restarted-fenced-end-20261208.md).

2026-12-08 SUPERSEDED DESIGN (not implemented; see newer restart row): started-rollback topology row: the End quorum blocker is structural — target stop cancels `MetaServer.Run`, which owns Authority/Raft before Files. Chosen path: a default-off Meta Authority control-plane mode gated on an existing durable fence+hold, serving only `/v1/control`, `/replicaz`, `/healthz`, with no native store/placement/Files/lease. Implementation and the real three-process target-proof→quarantine→End rehearsal are the remaining work; cross-host, power loss and formal performance stay OPEN. See [`started-rollback-control-plane-topology-20261208.md`](started-rollback-control-plane-topology-20261208.md).

2026-12-08 CLOSED scoped (re-run) started-rollback prepare row: source `cb5a13b0`, pure-build ELF `51561407…`; the real product-ELF Meta first-start→HashiCorp conversion plus `started-rollback-prepare` (cut=35, term=4, `owner_drained`, proof `8cb801b7…`) and the offline `started-rollback-owner-proof` replay passed in 9.85s on disk4 without rewriting the checkpoint. OPEN: target stop→quarantine→End requires a non-monolithic Authority/target process layout; fixture quiesce is not a production operator drain; cross-host, power loss and formal performance remain OPEN. See [`migration-started-rollback-product-cb5a13b0-20261208.md`](migration-started-rollback-product-cb5a13b0-20261208.md).

2026-12-08 CLOSED scoped fence commit-boundary SIGKILL row: `TestMigrationFenceEvidenceCommitSIGKILLRecoversExactHold` commits the v3 install+hold+owner-evidence command in a real child process and SIGKILLs it. The parent process recovers the byte-identical fence, operation and evidence from durable bytes without starting Raft (a fenced runtime stays inactive), accepts an exact retry, and refuses to replace the originally committed proof with a later evidence sample. The `before-command` stage proves a pre-proposal kill leaves no fence/hold/evidence and a fresh same-identity install still succeeds. Single voter, same host. OPEN: multi-voter simultaneous crash at the same boundary, target stop→quarantine→End, cross-host, physical power loss and formal performance. See [`migration-fence-commit-sigkill-20261208.md`](migration-fence-commit-sigkill-20261208.md).

2026-12-08 CLOSED scoped real device IO-error row: one array member lives on a mounted ext4 filesystem backed by device-mapper; replacing its `linear` table with `error` while mounted makes the kernel return real EIO/EROFS only to that member. Covered raid1/5/6/10/50/60/ec (raid0 excluded): the selecting write fails `ErrArrayUnavailable` at the member's first write-side access (per-object mutation-lock temp file or part-upload directory creation) with no commit record on any member; pre-existing objects stay degraded-readable; stripes excluding the member keep writing; after unmount, restoring `linear`, `e2fsck -f -y` and remounting, `Repair` plus the same write succeed with per-member shards and a reopened array reads everything back. Whole group PASS in 2.15s on disk4; no mounts/loop/dm residue. Same-host block-device evidence only; physical hot-swap, torn write, background rebuild, degraded writes, partially-uploaded-stripe rollback, cross-host and power loss remain OPEN. See [`array-member-device-ioerror-20261208.md`](array-member-device-ioerror-20261208.md).

2026-12-08 CLOSED scoped owner-evidence durability row: the canonical evidence sampled inside the Meta/Auth drain barrier is now committed in the same v3 fence+hold consensus command and retained by control marker v2, CPFSAIM1 v3 and CPFSAUS1 v4; old markers/images remain readable and reject evidence. `FenceAndBeginMigrationOperationWithEvidence`, `MigrationOperationEvidence`, `MigrationFencedOperation` read the exact durable proof, and Meta `authority.migration.fence.begin` resumes it through `metaDurableFenceBegin` after the serving generation retired; token-only holds fail closed. Real product ELF prepare `probe13-LaAnZk` PASS in 9.87s (cut=35, proof `e4511c63…`), four affected packages plus focused race pass. OPEN: SIGKILL-at-commit, target stop→quarantine→End, cross-host, power loss and formal performance. See [`migration-fence-owner-evidence-durability-20261208.md`](migration-fence-owner-evidence-durability-20261208.md).

2026-12-08 CLOSED scoped started-rollback fence+Begin+owner-proof row: the real product ELF `started-rollback-prepare` on the converted three-Meta target installs the target-owned fence, samples owner evidence, begins the exact token inside one Meta `Files.Quiesce` barrier, and retains the canonical owner proof plus `owner_drained` checkpoint; the separate `started-rollback-owner-proof` action replays offline. Probe `probe11-kvc9lj` PASS in 9.24s (cut=35, proof `8c0274d3…`). Fixed: BeginFence dropped in-barrier evidence; struct-ordered proof JSON failed canonical retention (canonicalized at capture with `UseNumber`); prepare never published the owner proof envelope. OPEN: the fence and Begin are still two consensus commands so a SIGKILL between them is not recovered; target stop→quarantine→End with surviving quorum, cross-host, power loss and formal performance remain OPEN. See [`migration-rollout-started-rollback-fenced-begin-20261208.md`](migration-rollout-started-rollback-fenced-begin-20261208.md).

2026-12-08 CLOSED scoped same-host network row: source `d5095796` with binary `2beb7617...` passed the real Meta veth/netns + iptables gate (7.96s) and the Auth product netns gate (6.58s). The Meta run observed a single active-ready leader under replacement, explicit exclusion of the replaced member, rejection of the old leader's stale write with unchanged cut, rejection of a pre-expiry lease after the fence/term change, and exact convergence to last=committed=applied=50. The Auth run observed the isolated old follower pinned at 3/3 while the replacement leader advanced to 4. Same-host only; cross-host, physical power loss, started-rollback target lifecycle and formal performance remain OPEN. See [`current-head-netns-iptables-d5095796-20261208.md`](current-head-netns-iptables-d5095796-20261208.md).

2026-12-08 CLOSED scoped Local cache availability fix: the durable-directory cache now drops a stale entry and recreates the directory once when `AcquireOwner`/`put` observe ENOENT, so an operator-replaced member tree can be rebuilt by `Repair` instead of failing permanently at `open owner directory`. Real Local put/owner regressions and a 4-member RAID5 tree-wipe/rebuild/reopen test pass. Physical hot-swap, real IO errors, background rebuild and power loss remain OPEN. See [`local-directory-cache-member-replacement-20261208.md`](local-directory-cache-member-replacement-20261208.md).

2026-12-08 CLOSED scoped same-host process row: source `a4f044ee` rebuilt ELF `92e28491...` passed the opt-in 3-Meta + 3-Data HashiCorp CLI/mTLS process test (5.27s) with follower isolation, majority loss, leader refusal and relay recovery. This remains loopback-relay same-host evidence; cross-host, netns/iptables equivalence, power loss, offline conversion executor and formal performance remain OPEN. See [`current-head-hashicorp-process-a4f044ee-20261208.md`](current-head-hashicorp-process-a4f044ee-20261208.md).

2026-12-08 CLOSED scoped RAID/EC online replacement and rebuild-window write gate: with one member replaced while the array keeps running, writes selecting that member fail `ErrArrayUnavailable` without publishing a record on any member, writes on stripes excluding the member continue, and pre-existing objects stay degraded-readable. After foreground `Repair` recreates the superblock, the same write succeeds and every selected member holds its shard. Covered for raid1/5/6/10/50/60/ec on in-memory members; raid0 excluded. Focused normal/race and full `fs/backend` pass. Physical device failure/hot-swap, real IO errors, torn writes, background rebuild/reshape, degraded writes, cross-host and power-loss remain OPEN. See [`array-online-member-rebuild-write-gate-20261208.md`](array-online-member-rebuild-write-gate-20261208.md).

2026-12-07 CLOSED scoped End crash recovery: a durable token-absent Authority result with the exact immutable migration/base-fence identity now advances `quarantine_partial` or `hold_ended` to `closed` without replaying Begin/End or quarantine. A validated `closed` checkpoint is rechecked against the retained target proof and durable rollout state before operation/runtime/manifest/credential loading or Authority access, so post-retirement retries stay local while drift fails closed. Completed members must exactly equal the target proof set at all three terminal stages; unknown, duplicate, extra or missing IDs fail closed, and the durable helper rejects an empty-member closed checkpoint. Focused normal/race, affected-package tests, full tests, vet and pure build pass. Real product target-process lifecycle, cross-host, power-loss and formal performance remain OPEN. See [`migration-rollout-end-crash-recovery-20261207.md`](migration-rollout-end-crash-recovery-20261207.md).
2026-12-08 CLOSED scoped activation readback continuation: the public coordinator now separates the historical activation proof from post-grant current state. Before any exact planned serving authorization exists, the target must reproduce the stored logical cut, inventory and member bindings exactly. After an exact grant is durable, only a coherent monotonic continuation is accepted: same identity/incarnation/epoch, non-regressing application and domain watermarks, no pending tail, one shared leader, and unchanged identity/bootstrap. Real three-process Auth and Meta state-8 rollout tests pass on isolated disk4 roots, including an Auth business write between partial and final release. Focused negative tests, race, affected packages, full tests, vet and pure build pass. Cross-host, physical power loss, complete operator drain, production conversion and formal performance remain OPEN. See [`migration-rollout-activation-readback-continuation-20261208.md`](migration-rollout-activation-readback-continuation-20261208.md).


2026-12-07 CLOSED scoped target terminal retry: `PersistStartedRollbackTargetProofCheckpoint` no longer requires a live Authority `Begin` result after `target_stopped`; it binds IDs/token/fence/map digests to durable intent, rejects a changed proof digest, and keeps live validation at `owner_drained`. Full target-process lifecycle, cross-host, power-loss and formal performance remain OPEN. See [`migration-rollout-target-terminal-retry-20261207.md`](migration-rollout-target-terminal-retry-20261207.md).

2026-12-07 CLOSED scoped owner terminal retry: `PersistStartedRollbackOwnerProofCheckpoint` no longer requires a live Authority `Begin` result after `target_stopped`; it still binds IDs/token/fence/service to durable intent, rejects foreign proofs, and keeps live validation at `owner_drained`. Full target-process lifecycle, cross-host, power-loss and formal performance remain OPEN. See [`migration-rollout-owner-terminal-retry-20261207.md`](migration-rollout-owner-terminal-retry-20261207.md).

2026-12-07 CLOSED scoped operation preflight: started-rollback operation artifacts now require a 32-character lower-case hex migration ID, 64-character lower-case hex token and 64-character lower-case hex fence digest before any Authority or target RPC. Focused malformed-input negatives pass. Full target-process lifecycle, cross-host, power-loss and formal performance remain OPEN. See [`migration-rollout-operation-identity-preflight-20261207.md`](migration-rollout-operation-identity-preflight-20261207.md).

2026-12-07 CLOSED scoped checkpoint preflight: `started-rollback-owner-proof` now requires its explicit durable checkpoint path before contacting Authority, preventing a late failure after live Proof work. Full target-process lifecycle, cross-host, power-loss and formal performance remain OPEN. See [`migration-rollout-owner-checkpoint-preflight-20261207.md`](migration-rollout-owner-checkpoint-preflight-20261207.md).

2026-12-07 SCOPED old/current evidence PASS: source `d06f8e03` completed 2×(1,000/10,000) on disk4 with a conservative 687,398/1,000,000 record floor; producer and independent verifier passed 18 checks over 26 rehashed artifacts with zero stage failures. 10,000-file write median was 117.340 current vs 1,195.404 legacy ops/s. Shared-host absolute throughput is not a formal performance target; cross-host, power-loss, multi-writer scaling, HashiCorp production hand-off and full started rollback remain OPEN. See [`old-singlewriter-d06f8e03-2x2-qualification-20261207.md`](old-singlewriter-d06f8e03-2x2-qualification-20261207.md).

2026-12-07 Current source `372a263f` product ELF `3e6cec5e...` reran Meta HashiCorp veth/iptables and Auth product netns normal/race on disk4; all six real-process gates passed. Coverage includes namespace firewall counters, majority loss, live stale-writer rejection/fencing, restart/catch-up and target-stop batch inventory. Same-host only; cross-host, power-loss, complete target-process rollback and formal performance remain OPEN. See [`current-head-netns-372a263f-20261207.md`](current-head-netns-372a263f-20261207.md).

2026-12-07 CLOSED scoped target-proof crash resume: when a canonical proof was retained before `target_stopped`, retry reloads manifest-bound completions, checks every inventory digest against durable intent, reproduces the proof digest, and advances without target Stop/Wait. Drift fails before checkpoint mutation. Real target-process CLI, cross-host, power-loss, cross-directory atomicity and formal performance remain OPEN. See [`migration-rollout-target-proof-retained-resume-20261207.md`](migration-rollout-target-proof-retained-resume-20261207.md).

2026-12-07 CLOSED scoped End terminal path: durable state/checkpoint binding is validated before Authority observation, and a validated `closed` checkpoint returns success without a live End result. This makes restart cleanup idempotent after credentials/service retirement; local mismatch still fails closed. Real product CLI, cross-host, power-loss, cross-directory atomicity and formal performance remain OPEN.

2026-12-07 CLOSED scoped End crash resume: a retained `hold_ended` checkpoint now advances to `closed` after exact token-absent Authority validation. The regression covers an interruption between the two final checkpoint writes and does not repeat End, target stop or quarantine. Real product CLI, cross-host, power-loss, cross-directory atomicity and formal performance remain OPEN. See [`migration-rollout-end-hold-retry-20261207.md`](migration-rollout-end-hold-retry-20261207.md).

2026-12-07 Scoped End row implemented: complete quarantine coverage now runs authenticated End inside the exact owner barrier, accepts only token-absent recovery after response loss, and persists hold_ended/closed. Real product CLI, cross-host, power-loss, cross-directory atomicity and formal performance remain open. See [`migration-rollout-started-rollback-end-20261207.md`](migration-rollout-started-rollback-end-20261207.md).

2026-12-07 Scoped quarantine preparation row implemented: active target proof/operation now drives pending-member manifest/inventory-bound quarantine and persists `quarantine_partial` without End. End/EndStatus, complete rollback, cross-host, power-loss and formal performance remain open. See [`migration-rollout-started-rollback-quarantine-20261207.md`](migration-rollout-started-rollback-quarantine-20261207.md).

2026-12-07 Scoped target-proof preparation row implemented: after owner_drained it re-enters the active exact-token hold, executes explicit target Stop/Wait/stopped-marker/inventory, binds completion inventory to durable intent, and persists target_stopped with no-replace proof. Quarantine/End, complete rollback, cross-host, power-loss and formal performance remain open. See [`migration-rollout-started-rollback-target-proof-20261207.md`](migration-rollout-started-rollback-target-proof-20261207.md).

2026-12-07 Scoped owner-proof preparation row implemented: the explicit action re-enters the live Authority owner barrier with the exact operation token, obtains authenticated Proof, retains callback evidence plus a canonical owner envelope with no-replace semantics, and persists owner_drained. It does not close target stop/quarantine/End, full rollback, cross-host, power-loss or formal performance rows. See [`migration-rollout-started-rollback-owner-proof-20261207.md`](migration-rollout-started-rollback-owner-proof-20261207.md).

2026-12-07 Current HEAD network row refreshed: Meta veth/iptables and Auth product netns real-process normal/race gates passed with binary-bound disk4 evidence. Scope remains same-host; cross-host, power-loss, complete rollback and formal performance are open.

2026-12-07 Scoped preparation row is implemented: explicit product action binds authenticated Authority Begin and rollback inventory digest to durable HoldStarted. Full started-rollback owner/target/quarantine/End lifecycle remains open.

2026-12-07 Scoped started-rollback owner-session recovery is covered: authenticated status detects an active durable operation and exact-token Begin replay rebuilds the Meta/Auth local owner barrier after coordinator restart. This does not close the full product-owned rollback lifecycle, cross-host, power-loss or formal performance rows. See [`migration-authority-owner-reentry-20261207.md`](migration-authority-owner-reentry-20261207.md).

2026-12-07 Scoped test-only PASS: Meta/Auth netns leader waiters now census every reachable `/replicaz` status, retain excluded/unreachable members, reject multiple active-ready leaders, and require a consistent non-zero Term/LeaderID. Focused normal/race census tests pass with opt-in real netns gates disabled; no new real network run, production protocol change, cross-host, power-loss or formal performance qualification. See [record](netns-leader-census-20261207.md).

2026-12-07 Scoped PASS: started-rollback runtime descriptors bind each explicit Cancel/Wait helper to a canonical executable SHA-256 and reject replacement before invocation; focused normal/race tests pass. This is local input hardening only and does not qualify full CLI lifecycle, owner drain, cross-host, power-loss or formal performance. See [record](migration-rollout-helper-executable-binding-20261207.md).

2026-12-07 Scoped optimization PASS: started-rollback server assembly batches pending quarantine members, performing one strict manifest/Authority/inventory reload and whole-root preflight per executor attempt; partial retry revalidates and the per-member fallback remains. No cross-directory atomicity, cross-host, power-loss or formal performance claim. See [record](migration-rollout-quarantine-batch-20261207.md).

2026-12-07 Scoped PASS: live Authority Begin responses can bind exact operation/fence identity into durable started-rollback intent without reopening bbolt; real weighted fixture normal/race coverage passes. This is a preparation seam only; owner/target artifacts, full CLI lifecycle, cross-host, power-loss and formal performance remain OPEN. See [record](migration-rollout-live-intent-prepare-20261207.md).

2026-12-07 Scoped PASS: product-owned operation/intent preparation publishes or reloads a canonical operation artifact, calls live Authority Begin, and binds durable HoldStarted; real weighted fixture covers same-token retry. Owner/target lifecycle, complete CLI, cross-host, power-loss and formal performance remain OPEN. See [record](migration-rollout-artifact-generator-20261207.md).

2026-12-07 Current HEAD `bcd210be` Meta HashiCorp netns/veth normal/race 15.769s/17.340s and Auth HashiCorp product-ELF netns normal/race 4.798s/7.015s pass. Coverage includes majority loss, replacement/stale fencing, restart/catch-up and target-stop batch inventory. Same-host Linux only; complete started rollback, cross-host, power-loss and formal performance remain OPEN. See [record](current-head-network-isolation-bcd210be-20261207.md).

2026-12-07 BLOCKED (honest): a full `server migration-rollout started-rollback` run cannot be qualified from the current target-stop fixture. Durable rollback intent/operation hold, owner proof, conversion receipt, Authority End/EndStatus, per-target helper credentials and quarantine roots are absent; no-op or hand-written evidence is forbidden. See [blocker](started-rollback-cli-live-blocker-20261207.md).

2026-12-07 Scoped optimization PASS: started-rollback server runtime opts into bounded parallel target Stop and completion callbacks. All stopped markers still precede one aggregate inventory; completion path overlap is rejected and errors remain manifest ordered. Focused normal/race authenticated three-member test passes. This is same-host orchestration only; formal performance, complete CLI lifecycle, cross-host and power-loss remain OPEN. See [record](migration-rollout-target-parallel-runtime-20261207.md).

2026-12-07 Follow-up test hardening: the backup restore readiness fixture now uses a 5s lease for its 30ms Data heartbeat, preventing race scheduling from expiring the lease between readiness and the single first mutation. This remains test-window stabilization only.

2026-12-07 Auth product HashiCorp veth target-stop/inventory rerun is bound to `ab3954d7` (normal 5.266s, race 5.964s) on isolated disk4 after the response-written lifecycle fix. Follow-up `2a750c0d` and `62dcc73d` change only started-rollback endpoint validation and do not add new product network measurements. The previous race EOF remains recorded as the defect that triggered the fix. This is same-host process/network and local writer evidence only; peer receipt, started-rollback CLI completion, cross-host, power-loss and formal performance remain OPEN. See [record](current-head-netns-multiwriter-20261207.md) and [transport record](rpc-response-written-20261207.md).

2026-12-07 Current HEAD `a397184c` fresh Meta product network reruns pass: HashiCorp veth normal/race 19.77s/15.80s and iptables normal/race 8.22s/7.99s, with real processes and disk4 roots. This is same-host network evidence only; started-rollback lifecycle, cross-host, power-loss and formal performance remain OPEN. See [record](current-head-netns-multiwriter-20261207.md).

2026-12-07 Follow-up PASS: nested started-rollback admin credential paths reject symlink escape before loading; focused normal/race and full gates pass. This remains local input hardening only.

2026-12-07 Follow-up PASS: started-rollback CLI binds Authority and each target admin credential `ClusterID` to the target manifest before any RPC dial; mismatch negative normal/race coverage passes. This is input hardening only and does not qualify full lifecycle, cross-host or power loss.

2026-12-07 PASS (scoped started-rollback CLI assembly): `server migration-rollout started-rollback` accepts only canonical operation/proof/runtime descriptors with explicit Authority and complete target-member endpoint/admin/request/completion/intent/Cancel/Wait inputs, rechecks hook executable identity, and composes the strict runtime/quarantine adapters. Focused CLI negative/loader tests pass. A real product three-member CLI run, cross-host, power-loss, cross-directory atomicity and formal performance remain OPEN. See [record](migration-rollout-started-rollback-cli-20261207.md).

2026-12-07 PASS (scoped started-rollback quarantine adapter): `NewHashiCorpStartedRollbackQuarantineSet` binds exact target/Authority manifests, rollback inventory digest and explicit member root maps; stopped/zero-write/non-serving proof plus complete-member preflight and idempotent partial whole-root retry pass in the disk4 same-host fixture. `End` and product CLI assembly remain OPEN, as do cross-directory atomicity, cross-host, power-loss and formal performance. See [record](migration-rollout-hashicorp-quarantine-adapter-20261207.md).

2026-12-07 局部 PASS：`MetaServer.Run` 已将 generation registry 接入 Files 激活/退休和 authenticated operation Begin/End 路由；退休先释放旧代本地 barrier，再撤销 active pointer/关闭 owners，旧 operation 可在新代存在时继续 End。现有 route normal/race 与 `cmd/server` 全包通过；范围仅同宿主生命周期接线，不覆盖 target Stop/inventory、quarantine、完整 rollback、跨机或掉电。见[记录](meta-owner-drain-registry-20261207.md)。
2026-12-07 局部 PASS：显式 StartedRollback runtime builder 的三成员 authenticated HTTP 回归验证 request→cancel→wait→stopped marker→shared inventory→completion 顺序，并重载每个成员证据。该测试限同宿主协议/回调，不覆盖产品 CLI、quarantine/End、跨目录、跨机、掉电或正式性能。见[记录](migration-rollout-hashicorp-runtime-live-boundary-20261207.md)。
2026-12-07 局部 PASS：`MigrationOwnerDrainOperationAdapter`、`MigrationAuthorityOperationRPC.OwnerDrainCallback` 与 HashiCorp rollback factory/runtime builder 已把 exact operation、Authority Begin/End、显式 per-member target endpoint/stop request、cancel/wait 与 inventory map 绑定到可验证的 StartedRollback 组装边界；normal/race 及全量门禁通过。CLI 仍未接入 OwnerProof/quarantine 生命周期，跨目录、跨机、掉电和正式性能继续 OPEN。见[记录](migration-rollout-hashicorp-runtime-builder-20261207.md)。
2026-12-07 局部 PASS（source `d33472b3`）：真实加权 `AuthServer.Run` 在隔离临时状态上完成 authenticated Fence→operation Begin→Status→End，确认 token 只在 Begin/End 窗口存在；normal 1.03s、race 五次 7.42s。该证据限同宿主单进程 Auth owner-barrier lifecycle，不覆盖 Meta generation 退休、target Stop/Wait/inventory、quarantine、跨机、掉电或完整 production rollback。见[记录](auth-owner-drain-operation-session-20261207.md)。

2026-12-06 Follow-up Auth product manifest-start attempt is FAIL/CLOSED-BLOCKED: target manifest alone was rejected before election because the Authority migration manifest was absent. No leader or completion PASS; production manifest publication/engine-open chain remains required. See [record](hashicorp-target-inventory-auth-peer-identity-20261206.md).

2026-12-06 Auth product netns Stop→batch inventory attempt is recorded as FAIL/CLOSED-BLOCKED: strict reader reached actual HashiCorp state but shared ordinary runtime peer identity conflicted with unique target-manifest identity. No completion PASS; versioned identity binding required before rerun. Same-host only; cross-host/power-loss remain OPEN. See [record](hashicorp-target-inventory-auth-peer-identity-20261206.md).

2026-12-06 Added explicit generic builder for future authenticated Meta/Auth assembly; it accepts exact manifest/supervisor/state maps and defers local Inspect+SHA until after stopped markers. No CLI or cross-host qualification is claimed. See [record](hashicorp-target-stop-batch-inventory-20261206.md).

2026-12-06 Batch inventory path now runs one strict local target-state inspection after all member stops and reuses its digest for completions; normal/race focused tests cover retry without redial and fail-closed identity drift. This is same-host caller-owned evidence only; authenticated product assembly, End/quarantine, cross-host and power-loss remain OPEN. See [record](hashicorp-target-stop-batch-inventory-20261206.md).

2026-12-06 Typed started-rollback factory now binds the manifest supervisor set to `RunAllStoppedThenInventory`; focused normal/race tests prove a pre-existing completion cannot bypass a missing stopped marker. This is same-host assembly ordering only; authenticated Meta/Auth inventory readers, CLI lifecycle, Authority End/quarantine, cross-host and power-loss remain OPEN. See [record](migration-rollout-hashicorp-executor-two-phase-20261206.md).

2026-12-06 当前 HEAD two-phase target-stop boundary：`Stop`/`Complete` 与 manifest-ordered `RunAllStoppedThenInventory` 已通过 normal/race focused；target-owned stopped marker 使重试不重拨，accepted-only/mismatch fail-closed。该证据仅限同宿主 stop-before-inventory，不包含 Authority End/quarantine、serving、跨机或掉电。详见[记录](hashicorp-target-stop-two-phase-20261206.md)。

2026-12-06 当前 HEAD target-owned stopped-marker 边界已接入 Meta/Auth lifecycle wrapper：accepted request 后同一 target Run clean return 才发布 canonical marker；supervisor 只读验证 accepted digest/stopped binding，accepted-only、损坏和 mismatch 均拒绝重拨。normal/race focused 通过；仅同宿主 owner-return 证据，不包含 inventory/End/跨机/掉电。详见[记录](hashicorp-target-stop-stopped-marker-20261206.md)。

2026-12-06 当前 HEAD `ed4396a3`：Authority target-stop 在 callback/ACK 前持久化 versioned target-owned accepted marker；exact retry 复用同一 `AcceptedAt`/digest，concurrent exact、fork、损坏/非 canonical/symlink marker normal/race 通过（focused 0.029s/1.092s）。该 marker 只证明 target-owned acceptance identity，不证明 callback 入队、Stop/Wait、inventory、End、跨机或掉电；完整 CLI lifecycle 仍 OPEN。

2026-12-06 当前 HEAD `6d8bb620` 的 Authority HashiCorp netns/veth 三项多数派/fence/read-admission回归 normal 25.953s、race 18.297s；新增存活断言覆盖 fence 复制、少数派拒绝、clear/reactivation、旧 leader 隔离、替代选主和重连。证据仍限同宿主 Linux 网络，不代表跨物理机、掉电或完整 production rollout。另有 `7939c4e5` typed target stop/inventory set 接入 rollback factory，但 CLI 生命周期接线仍 OPEN。

2026-12-06 范围纠偏：当前 `cmd/auth/hashicorp_network_netns_linux_test.go` 的 Auth HashiCorp netns 子进程通过 `os.Args[0] -test.run=...Helper` 启动测试 ELF，再调用真实 `AuthServer.Run`；它不是 `compactfs auth` CLI/product ELF。历史条目中把该 helper 简写为 “product ELF/product netns” 的表述不再作为产品 CLI 证据，当前 Auth 结论仅限 AuthServer.Run helper 的同宿主网络/多数派行为；Meta product ELF 证据保持独立记录。详见[纠偏记录](auth-netns-scope-correction-20261206.md)。

2026-12-05 局部 PASS：`MigrationRollout` 新增嵌套 started rollback intent，真实 weighted durable fence + Authority operation hold 的 prepare/bind、canonical state round-trip 和缺失 hold 拒绝通过；`Step`/旧 `Rollback` 对该状态 fail closed。目标 drain、成员 stop/readback、逐成员 quarantine、operation release、跨机/掉电仍 OPEN。见[记录](migration-rollout-started-rollback-intent-20261205.md)。
2026-12-05 局部 PASS：Meta/Auth authenticated migration-admin route 已接通 `authority.migration.operation.begin/end` 精确方法，normal 受影响包测试通过；仍只证明 RPC dispatch，started rollback executor、owner drain、target readback、跨机/掉电与正式性能保持 OPEN。见[记录](authority-operation-hold-product-route-20261205.md)。
2026-12-05 局部 PASS：started intent Prepare/Bind 生命周期拒绝 caller-claimed hold 和 ended-hold replay；该边界不提供 End 后恢复、owner drain、target readback 或完整回滚资格。见[记录](migration-rollout-started-rollback-intent-20261205.md)。
2026-12-05 局部 PASS：新增 End ACK-loss observer，真实 weighted fence 在 token 已移除且 base digest 不变时持久化 `hold_ended`，并保留 rollback_in_progress；缺失/替换 fence 仍拒绝。目标执行器、owner drain、最终关闭、跨机/掉电仍 OPEN。

2026-12-05 局部 PASS：Files direct uploadWindow缓存Volume规范化chunk policy，包normal与policy等价回归通过，25.63→3.38ns、均0 alloc。该micro不改变RF3/Lease/Sync/确认边界，也不构成端到端性能资格。见[记录](files-chunking-policy-cache-20261205.md)。

2026-12-05 Auth HashiCorp/weighted 真实 netns/veth 多数派丢失回归在 `d54fde02` 重跑通过（normal 5.820s/3.266s）：少数派写入 fail closed，replacement 选主、恢复追赶和 stale writer 拒绝后水位/head 精确不变。范围仍限同宿主 Linux kernel，不满足跨物理机、掉电或完整 production rollout 行。

2026-12-05 当前 HEAD `e84d0a79` 新增独立2×(1k,10k) old/current c=1 实跑；floor 687,398低于每独立矩阵1M，producer/verifier PASS。write 180.169/2320.931、append 102.681/1839.832、random_read 420.565/73858.366 ops/s。仅同宿主证据；默认3×矩阵超限拒绝、HashiCorp切换/跨机/掉电/正式性能仍OPEN。见[资格记录](old-singlewriter-e84d0a79-2x2-qualification-20261205.md)。

2026-12-05 `f4a764f2` 局部 PASS：RPC writer 对每条已认证响应复用连接私有 JSON encoder/buffer，标准 `json.Marshal` 字节回归、normal/race、全仓 normal、vet、纯 Go build 均通过；固定 1000 次 micro 为 523→236 B/op、2→1 alloc/op，且大于64KiB后释放 retained buffer。该项不代表 RPC/raft/quorum/RF3/Sync 或正式 old/current 性能资格。见 [记录](rpc-frame-encoder-reuse-20261205.md)。

2026-12-05 当前代码继续通过 opt-in Linux netns 多数派/换主 fencing 回归：`TestAuthorityHashiCorpNetNSMajorityIsolation` normal/race 1.157s/2.648s，`TestAuthorityHashiCorpNetNSMigrationFenceLeaderKill` normal/race 1.051s/2.090s。只证明同宿主 veth/netns 网络与 fencing 边界，不能外推跨机、掉电或正式性能。详见 [RPC 回归记录](rpc-frame-encoder-reuse-20261205.md)。

2026-12-05 当前 HEAD `6668b50d` 完成独立 3×1,000 old/current c=1 矩阵，floor 96,414；producer 与独立 verifier 均 `status=pass/success=true`。current/legacy write 178.977/2347.421 ops/s、append 97.571/1895.382、random_read 415.741/71818.737；这是同宿主结构性基线，不能写成 encoder 提速、跨机或掉电资格。见 [资格记录](old-singlewriter-f4a764f2-3x1-qualification-20261205.md)。

2026-12-05 当前 HEAD `3f94c946` 的真实 Meta HashiCorp iptables/netns 门禁 normal 6.846s、race 9.600s 通过；三 Meta+三 RF3 Data 覆盖 Raft 端口隔离、少数派拒写、旧 writer fencing、重启追赶与最终收敛。仅同宿主 Linux 证据，跨机、掉电、完整 migration executor 和正式性能仍 OPEN。见[记录](meta-iptables-network-isolation-3f94c946-20261205.md)。

2026-12-05 局部 PASS：`migration-authority-seed` 对 prepare/rollback/sidecar 拒绝 action 无法消费的非空参数，避免 TOML/CLI 静默忽略；每组 rejected flag normal/race 测试覆盖。该步只收紧输入门禁，不提升生产切换、WAL/native、跨机、掉电或正式性能资格。见[记录](migration-authority-seed-action-flags-20261205.md)。

2026-12-05 局部 PASS：`migration-authority-seed sidecar` 先构造并预检全体 member sidecar 与 bundle，非目录、坏 sidecar、bundle 漂移在任何写入前拒绝，精确重试保持幂等；normal/race CLI 回归通过。发布阶段仍是逐文件离线证据，不等于跨目录事务、Node.Start、WAL/native、operator fence、跨机或掉电资格。见[记录](migration-authority-seed-sidecar-preflight-20261205.md)。

2026-12-04 CLOSED scoped source-capture artifact loading: `LoadMigrationSourceCapture` enforces bounded stable-file and strict JSON checks; normal focused round-trip passes. Coordinator consumption, operator drain, full conversion and physical/network qualifications remain OPEN. See[record](migration-source-capture-loader-20261204.md).

2026-12-04 CLOSED scoped source-artifact gate: `ValidateMigrationSourceCaptureAtSource` binds real weighted capture to exact offline Authority manifest/source cut, durable membership/fence and native plan ID; focused normal/race pass. MigrationRollout capture-path/state bridge, operator drain, cross-host, power-loss and full conversion remain OPEN. See [record](migration-source-capture-source-binding-20261204.md).

2026-12-04 CLOSED scoped rollout ordering: target_confirming and state8 release_pending reread the durable weighted/HashiCorp source fence before Confirm/activation/resume; real weighted clear-fence negative plus cmd/cluster normal/race pass. This is same-host coordinator evidence only and does not close cross-host, power-loss, operator drain, full conversion or performance rows. See [record](migration-rollout-target-source-fence-20261204.md).

2026-12-04 当前 HEAD `616d655a` 重跑 Meta HashiCorp iptables/netns 三 Meta+三 Data 产品 normal/race；少数派拒写、旧 writer fencing、替代 leader、恢复和 `Last=Committed=Applied=50` 收敛通过。证据仅限同宿主 Linux，跨机、掉电、完整 operator drain/fence、正式性能仍 OPEN。见[当前记录](meta-iptables-network-isolation-616d655a-20261204.md)。

2026-12-04 weighted Auth live-stale veth 窗口 normal/race通过：旧进程存活、replacement commit、恢复后 stale mutation 拒绝及水位边界核对。仅同宿主证据，跨机/掉电仍OPEN。见[记录](auth-weighted-live-stale-netns-20261204.md)。

2026-12-04 当前Meta HashiCorp真实iptables/netns多数派隔离 normal/race通过；包含少数派拒写、旧writer fencing、替代leader和恢复收敛。仅同宿主网络证据，weighted Auth stale-live窗口及跨机/掉电仍OPEN。见[记录](meta-iptables-network-isolation-20261204.md)。

2026-12-04 old/current coordinator 新增 resolved disk2/disk4 root guard，宽根和 symlink escape 在 legacy/current 任何启动前拒绝；仅证据完整性，不提升正式性能资格。见[记录](old-singlewriter-root-guard-20261204.md)。

2026-12-04 CLOSED scoped：原Auth native image→raw DB、真实native ID绑定fence、停止全部三源→既有native executor/bundle，同宿主normal/race与全门禁/资源审计通过。完整Meta/Auth source operator、外部全owner drain、目标启动/started rollback、正式性能及物理资格仍OPEN。 见[实现与实测](auth-authority-source-checkpoint-20261204.md)。

2026-12-04 新增migration quiesce本地争用拒绝；资格按本步core/native API/串行产品Run实测分层记账，不关闭完整source operator、远端FSM/换主繁忙窗口、正式性能或跨机/掉电。 见[修复与实测](authority-migration-quiesce-lock-order-20261204.md)。

2026-12-04 新增认证weighted源端capture与实际group identity接线，真实Meta/RF3/Auth与原cut fence验证按本步报告验收。完整source operator、全员native drain/raw Auth checkpoint、Auth并发quiesce锁序、正式性能和跨机掉电仍OPEN。 见[实现与实测](weighted-source-capture-20261204.md)。

2026-12-04 新增Files.QuiesceProof真实queued writer死锁负控与callback scope修复；仅本地迁移proof活性，完整门禁实值见报告，不提升source operator/owner drain、正式性能或跨机掉电资格。见[记录](files-quiesce-proof-writer-lock-20261204.md)。

2026-12-04 新增实际coordinator OS重启验收：state8每次Step新PID，pending/首次serving返回后精确SIGKILL、真实Wait/管道回收与原件恢复；实测及五门禁/独审见本步报告。仅此phase-boundary本机证据，未提升完整source operator、Step内/Sync/grant中途、started fenced rollback、正式性能/物理资格。 见[进程恢复与实测](hashicorp-coordinator-process-recovery-20261204.md)。

2026-12-04 新增显式state8/proof5公开Step consumer与release_pending，真实同宿主Meta/Auth激活/全员认证采集/原计划业务后恢复、五主门禁与独立八变体464项资源审计通过；精确实值见本步报告。仅此lane修复原live inventory恢复冲突；完整source operator、started fenced rollback、正式性能及物理项继续OPEN，总体验收不提升为完成。 见[实现与实测范围](hashicorp-rollout-initialization-transition-20261204.md)。

2026-12-04 局部新增activation intent/固定原清单恢复：同宿主实际Meta/Auth和故障边界/主门禁实值见报告。仅该primitive闭合，旧coordinator post-activation读回、state8/whole-proof serving/release_pending、fenced rollback、正式性能与物理项继续OPEN，不提升整体验收。 见[实现与实测记录](hashicorp-activation-transition-intent-20261204.md)。

2026-12-04 局部新增认证全目标collector与完整artifact/member/source语义消费；实际Meta/Auth及重哈希负控/主门禁实值见报告，仅采集项闭合。新proof还未接serving，coordinator原读回、activation intent/release_pending、fenced rollback、正式性能与物理项继续OPEN，不提升整体验收。 见[实现与实测记录](hashicorp-whole-initialization-transition-20261204.md)。

2026-12-04 新增局部 PASS：同窗口初始化联合 producer、两 exact RPC/CLI、原 seed-tree 精确绑定与 no-attempt 拒绝；五主门禁、两组102叶子、真实4产品变体/20联合证据和资源审计通过。首轮漏 snapshots/ framing 的实际 FAIL 保留。完整认证全员 consumer/coordinator/release_pending/回滚、正式性能与跨机/掉电仍 OPEN，不提升整体验收。 见[实现与真实验证](hashicorp-initialization-transition-capture-20261204.md)。

2026-12-04 局部新增Authority seed-history严格验证，不提升整体生产切换资格：postseed无control需原index1 seed与完整日志，压缩缺口拒绝；whole-target联合consumer/coordinator/fenced rollback及正式性能/物理验收仍OPEN。 见[实现与真实回归](hashicorp-seed-history-verification-20261204.md)。

2026-12-04 新增局部注册控制入口优化：固定两轮bootstrap RPC A/B与独审通过，保留C1一轮回退12.16%；采用原真实quorum/nativeSync，不增加整体Multi-Writer、文件性能或物理资格。主门禁实值及环境限制见报告。 见[实现与固定A/B记录](meta-registration-cohort-20261204.md)。

2026-12-04 本步仅增加显式 protocol2 持久授权尝试历史、response2 和 state7 staging。初次真实 Meta/Auth capture QA FAIL 已保留并做版本化修复；局部门禁实值见报告。完整迁移 consumer、coordinator切换、性能与跨机/掉电仍 OPEN，不能据本步提升总体验收。 见[实现与实测记录](hashicorp-serving-authorization-history-20261204.md)。

2026-12-04 新增局部能力：固定leader锚的all-member LocalOnly native/durable捕获。最终五门禁与14份证据/真实产品资源审计通过，仅局部PASS，不能提升整体验收；Meta正面仅静止owned-Data heartbeat窗口，繁忙可用性/whole-target转换/物理和性能资格继续OPEN。 见[接口与实测记录](hashicorp-member-state-capture-20261204.md)。

2026-12-04 局部通过：serving release plan/resume 与本地 CLI 已有四包普通/race、全仓/vet/purebuild和真实Meta/Auth partial→business→resume→换主/冷恢复证据。证明内容仍由trusted operator负责，夹具proof未运行全员验证；完整v6转换、原coordinator读回、fenced rollback及性能/物理项继续OPEN，不提升整体验收状态。 见[执行与实测记录](hashicorp-serving-release-plan-20261204.md)。

2026-12-04 新增局部 PASS：真实同宿主 Meta/Auth 初始化应用效应捕获，完整 normal/race/全仓库/vet/build 及原失败证据齐备。完整生产切换、性能/跨物理机/掉电验收保持 OPEN。 见[实测记录](hashicorp-initialization-application-effects-20261204.md)。

2026-12-04 Auth native snapshot fixture releases final parent listener copies after all runtime 3→5→6/revocation/digest assertions and before original 8s serial stop/join. Original integrated race join FAIL is retained; logs/source support a backlog path without a failure-time stack. Isolated parent plus 8 test lines normal/race/full/vet/purebuild pass on 1650 frozen inputs; production unchanged, pending effects feature excluded and needs requalification. See [record](auth-native-final-listener-release-20261204.md).

2026-12-04 Actual Meta/Auth initialization capture v1 now binds immutable product owner milestones to one complete Authority durable/native/barrier window and exposes exact authenticated admin RPC/CLI. Same-host actual product normal/race and all five main gates pass on 1,650 frozen inputs after independent Gateway fixture repair a0c828d7. Historical local observation only; transition proof for every member, initialization effect classification, durable release plan and fenced rollback and performance/physical qualifications remain OPEN. This closes only local actual product initialization evidence production; complete production switch acceptance remainsOPEN. See [record](hashicorp-product-initialization-capture-20261204.md).

2026-12-03 Weighted Authority now preserves definite no-index preappend refusal without retiring activation; nonzero proposals and either existing unknown cause retain original ErrIndeterminate/retirement. Real old4FAIL+1positive, fixed Authority/Lease normal/race and all main gates pass on1639 frozen inputs. No API/format/Sync/quorum or throughput claim. See [record](authority-weighted-preappend-refusal-20261203.md).

2026-12-03 Weighted replication now treats a validated higher snapshot floor as a probe hint only, bounded by durable Commit/last and an owner-local search floor. Real lost-ACK old16-response loop and fixed2-response exact anchor/new two-voter quorum/full FSM/cold reopen pass normal/race; bad-hint controls retain quorum state. Main affected/race/full/vet/pure build pass, all1638 inputs frozen. ACK/Sync/format/default/API unchanged; no throughput or physical qualification. See [record](raft-snapshot-forward-floor-20261203.md).

2026-12-03 Weighted follower term-conflict scanning now stops at the first log index S+1 above committed snapshot S. Real old16HTTP fixed-loop FAIL and fixed normal/race6-response convergence/cold-reopen PASS retained, plus original fixture failures. Full affected/race/repository/vet/pure build pass; no ACK/quorum/Sync/format/API or throughput claim. Other below-snapshot forward-hint recovery and full production/physical/performance acceptance remain OPEN. See [record](raft-snapshot-conflict-floor-20261203.md).

2026-12-03 Current clean3989 SDK264 runtime diagnostic retained full reads/RF3,2complete parsed Meta/Data traces,11joined processes/14rebound ports and102artifact audit. External root preflight FAILED then shell continued: no quiet-window or overall/performance PASS, no rerun. Aggregate syscall/sched waits are diagnostic only, not ACK fractions; original Sync/quorum/RF3/fencing/Close and formats unchanged. This is a completed diagnostic record with failed external preflight, not completed performance acceptance or production cutover. See [record](multiwriter-runtime-trace-20261203.md).

2026-12-03 Linked File Close now retires local references under the existing topology read lock after original successful sync/opMu ownership; orphan observation stays inside that lock, and orphan fallback preserves the original write-lock recheck/reap/retry path. Actual old Create-gate timeout and predicate-outside-lock orphan negative retained; fresh affected normal/race and full test/vet/pure build all pass. No new API/format/durability or throughput qualification. This closes a local lifetime/contention defect only; formal current comparison/production cutover/physical acceptance remain OPEN. See [record](core-linked-close-topology-20261203.md).

2026-12-03 Fused Gate fold NOT_ADOPTED: fixed1584files/0failures/RF3 audit pass,3pair median+2.985007% below predeclared5%. Candidate withdrawn/all1634baseline inputs restored. Screen complete; performance/production migration acceptance remains OPEN. See [record](files-create-prepare-gate-screen-20261203.md).

2026-12-03 Scoped weighted read liveness repair: old-source real HTTP three-node skipped-peer retirement loses a notification and times out; fixed focused normal/race pass while ordinary-failure backoff remains. The separate clean1a79 SDK216 diagnostic passes full readback/RF3; no ordinary throughput/p99 improvement, formal current-head old/new, cross-host or power-loss qualification follows. See [record](raft-read-peer-retirement-20261203.md).

2026-12-03 Added scoped local durable verification: owned actual Raft/snapshot inventory and complete native reconstruction are consumed in one real barrier/Apply window; selected recovery coverage is explicit. Validation and retained failures are in the [record](hashicorp-durable-state-verification-20261203.md). This is not an all-member/product-init/authorized transition or production rollout PASS. Original coordinator, release intent/fenced rollback, formal performance, online RAID rebuild and physical gates remain OPEN. Final focused-v5 normal/race each pass44 leaves; final main-v3 affected normal/race, repository test, vet and pure trimpath build all exit0 on1633 frozen repository Go/module inputs. Actual product fixtures in both modes have independently rebound ports and no owned helper residue; full proof/physical/performance exclusions remain.

2026-12-03 Local online native verification PASS: actual owner quorum/apply window, full strict source-prefix/current-journal cut and all-domain private reconstruction, equal-cut contents included. Real runtime follower/quorum-loss/inflight/close/cancel/budget and actual three-native singleton bbolt/native tests plus per-owner Auth/Gob/lease/placement cases pass. Legacy/abort candidate FAILs and main-v1 interruption retained; final main-v2 affectednormal/race/fulltest/vet/purebuild all0, exact1628 inputs, actual product regressions/ports audited. This adds no distributed RPC or volume/ack change. Whole Raft coverage/product initialization/authorized transition/coordinator/release-intent/fenced rollback, formal performance/online RAID rebuild/physical gates remain OPEN. See [online verification](hashicorp-online-native-verification-20261203.md).

2026-12-03 Actual v2 Meta product mechanism now PASS on core28adcad7+sole test6ff: real3Meta/3RF3 normal-v11/race-v12, actual main opt-in normal/race and full test/vet/pure build all0, exact1617 source inputs. Includes business-held initialization, Complete distinct from FenceAll/Bind/services-ready, direct backend Sync/readback, higher-term replacement, minority refusal and native cold recovery. Original v6/v10 FAIL records retained; minority EOF only means unconfirmed remote close after local cancellation/join. External ProofSet remains fixture: verified production transition/coordinator/durable release intent/fenced rollback, formal current performance, cross-host and physical power loss remain OPEN. No new distributed API/format/Sync boundary. See [record](meta-hashicorp-first-start-serving-process-20261203.md).

2026-12-03 CLOSED scoped HashiCorp native-ahead cold replay: complete retained history/control/native reconstruction, crash-safe preserved Authority cut and completed-FSM snapshot guard pass final9-package normal/race/fullrepo/vet/pure-build gates on frozen1616 inputs. Original Meta restart FAIL and unsafe-rewind negative remain. Actual3Meta/3RF3 original fixture passes normal/race on identical final production code; isolated-test integration/committed-parent binding is separate. Resource-bound/active-fenced-old-snapshot exclusions, original coordinator transition/release intent/fenced rollback, formal performance, cross-host and physical loss remain OPEN. See [record](hashicorp-native-cold-replay-20261203.md).

2026-12-03 CLOSED same-host actual AuthServer.Run v2 first-start serving mechanism: normal/race three voters, real native restore, Complete still held, explicit fixture-digest authorization, signing/revocation, graceful failover, minority rejection and cold recovery; full1597 source match and main five gates0. OPEN verified external transition/coordinator, actual v2 Meta startup, full operator handoff/admitted-target rollback, cross-host/power-loss/formal performance. See [record](auth-hashicorp-first-start-serving-process-20261203.md).

2026-12-03 Final live first-start re-election main gates all exit0: Authority normal/race, full repository test, vet and pure trimpath build. Exact1596 inputs frozen (1592 parent unchanged/four modified); final v2 real3process missing/future-term negatives and same-PID new-term write pass normal/race, with old actual FAIL and prior invocation errors preserved. No complete production rollout/performance/physical claim. See [record](hashicorp-first-start-live-reelection-20261203.md).

2026-12-03 HashiCorp first-start live re-election now validates and reuses its historical Complete after the original fresh activation path, rejects future-term evidence and missing Complete after this process has successfully activated, and preserves original canonical bytes/no-replace publisher semantics. Real old-source three-process same-PID term3→4 fails; final normal/race and main gates are recorded separately. All volume/marker formats and public APIs stay unchanged. Coordinator activation/readback, verified whole-target transition and actual product qualification remain OPEN. See [record](hashicorp-first-start-live-reelection-20261203.md).

2026-12-03 Final first-start serving-hold main gates all exit0: affected normal/race (Authority, Files, cluster/server/Auth commands), repository test, vet and pure trimpath build. Exact1596 Go/module inputs remain frozen (1577 baseline unchanged,10 modified,9 new); complete source/log/binary hashes and fixture/failure scopes are recorded. Original activation/readback and verified whole-target consumer remain OPEN. See [record](hashicorp-first-start-serving-hold-20261203.md).

2026-12-03 CLOSED explicit local first-start product quarantine interfaces/wiring and scoped v6 staging/refusal. OPEN actual activation/readback repair, verified whole-target transition proof/consumer, admitted-target fenced rollback and actual v2 Meta/Auth product startup. Operator grant API alone does not verify proof contents or qualify conversion. Legacy formats/defaults and existing full-inventory gates remain. See [record](hashicorp-first-start-serving-hold-20261203.md).

2026-12-03 Authority.ObserveHashiCorp now joins a real quorum/FSM barrier, validates same-term leader and owned immutable identity, reads one persisted application/FSM/head cut, requires every registered native watermark, and consumes Node.ObserveStore under existing lifetime/apply guards. Mandatory shared bounds, owned result/digest and zero-on-error semantics are covered by real runtime tests and full normal/race/repository/vet/pure-build gates. This is a local observation only: snapshot/native-content/authorized-transition/service-ready proof remain excluded; actual coordinator activation/readback conflict stays OPEN. See [record](authority-hashicorp-runtime-observation-20261203.md).

2026-12-03 CLOSED local bounded consistent-store observation foundation: owner single-Tx Store records/Node identity+static config, strict corruption/cancel/lifecycle/MVCC tests and full main gates. OPEN real first-start coordinator activation/readback defect; APIs are not integrated and provide no snapshot/FSM/quorum/serving proof. No throughput/formal-current/cross-host/power qualification. See [record](raftstore-consistent-observation-20261203.md).

2026-12-03 OPEN actual production-coordinator first-start blocker: real3mTLS Authority/public-Step run exits1 after genuine completion/active leader because authorized activation barriers change full raft.db digest; exact app/test-domain/static cut+term unchanged. Full conversion/operator migration is not PASS. No gate relaxed/repair yet; owned processes joined and endpoints released. See [FAIL](migration-rollout-real-activation-readback-20261203.md).

2026-12-03 NOT_ADOPTED prepared-turnover screen: fixed three-pair scalar median+2.688042% falls below original+5%, with2positive; K8median+0.000463% passes guard. Six same-host3Meta/RF3Data cases, all5376 full-read files and single terminal audit pass, full-reserve observation count960430<990000. Candidate/API stays isolated; main has no performance change from this step. Full external rollout/conversion, formal current old/new, export latency and physical gates remain OPEN. See [record](files-prepared-turnover-screen-20261203.md).

2026-12-03 CLOSED local native HeadHash compatibility blocker: actual nonempty weighted32 head now passes public planner/executor/readback; legacy64, strict SHA256 and complete cut checks remain. Original-source FAIL plus fixed main affected normal/race/fullrepo/vet/pure build all recorded. Full production conversion/activation, cross-host and physical gates remain OPEN; suspected activation inventory conflict has not yet been reached. No new performance qualification. See [record](native-migration-headhash-20261203.md).

2026-12-03 CLOSED local scalar create panic cleanup ownership defect: before-callback, after-prepare and after-real-committed-range old regressions all fail; fixed early once-owned guard preserves token/permit lifecycle, definite no-proposal semantics and namespace/service fail-stop. Focused normal/race and main full Files normal/race, repository test, vet and pure-Go trimpath build all exit0. No throughput/physical qualification from this correctness repair. Prepared cleanup-turnover remains isolated/UNTESTED; overall write gap, new-HEAD formal comparison, external operator lifecycle and physical gates remain OPEN. See [record](files-scalar-create-panic-ownership-20261203.md).

2026-12-03 ADOPTED local weighted native-prefix/WAL-suffix completion: actual Authority journalTx3→2 with nativeUpdate1/Sync1 and RaftTx2 unchanged, original partial/replay and lease/RF3/ACK gates. Fixed scalar whole-file same-host AB/BA/AB passes median+5.69246%,3/3positive; K8secondary+0.93210%. All5376files full-read,28244actualRPC,RF3/126DB and one independent audit pass within967395 complete named observations/fullreserve; internal transient history UNPROVEN. Main affected normal/race, full repository tests, vet and pure trimpath build all0. Formal old/current/current-ELF, separate exports, full external operator lifecycle, cross-host and physical power loss remain OPEN. See [record](authority-native-wal-suffix-screen-20261203.md).

2026-12-03 Parallel server begin/prepare screen NOT_ADOPTED: fixed three-pair K8 median -0.93936%, only1/3 positive, below the declared >=5%/2-of-3 gate. 6912 created files/full reads, actual RPC and RF3 checks pass, but current product scheduling and the performance gap remain unchanged. The archived base7aa screen is not f95/current-HEAD or formal old/current qualification. See [record](files-begin-prepare-parallel-screen-20261203.md).

2026-12-03 CLOSED local independent Meta/Auth Authority service-scope mismatch: state v5/proof v4 explicitly select one group, preserve complete source-cut/selected+native/inventory gates, and reject wrong fence routing before RPC. Original real weighted/native adapter failures are retained; main affected normal/complete race, real producer→consumer normal/race, full repository test, vet and pure-Go build all pass. This is not an atomic Meta/Auth transaction or a complete external operator/conversion qualification. Parallel begin/prepare throughput remains unmeasured; cross-host and physical power loss remain OPEN. See [record](migration-rollout-authority-service-20261203.md).

2026-12-03 Completed opened-root rollback ordering repair passes affected normal/complete race, full repository normal, vet and pure-Go build: public synthetic proof regressions exercise whole-root isolation/partial retry; real same-host first-start subprocess/API tests check file/mode/SHA preservation only after all owned processes exit. This does not authorize rollback after serving/accepted writes or qualify a full operator migration. Half-open/detached recovery, independent Meta/Auth Authority service-scope binding, full external lifecycle, cross-host and power loss remain open.

2026-12-03 CLOSED local Auth same-canonical-fence retry through the real Auth barrier: exact fenced admission can reach the existing fresh Authority gate without reopening ordinary service. Tests use a real weighted singleton/native store plus unavailable/follower/role/cancellation guards, not a three-process or authenticated-network rollout. Whole-root post-start rollback and full external/physical qualification remain OPEN. See [record](auth-migration-fence-retry-20261203.md).

2026-12-03 CLOSED local first-start proof-evidence ordering: invalid Meta/Auth/native proof digests now reject before completed inventory/receipt/release. The existing post-finalize recheck remains. Public-Step/external-helper old FAIL/new PASS is synthetic runtime mechanism evidence; real operator lifecycle, conversion and physical qualifications remain OPEN. See [record](migration-rollout-evidence-before-release-20261203.md).

2026-12-03 First-start local phase/path regressions are fixed: sidecars at Authority roots, exact root/hashicorp state binding, separate opened-runtime validation after Node.Start, old-source FAIL controls and real three-process normal/race first-start. Full external MigrationRollout remains OPEN: proof evidence validation currently follows activation release and requires a separate ordering repair; weighted-WAL/native conversion and physical gates remain unqualified. See [record](migration-rollout-opened-roots-20261203.md).

2026-12-03 Current HEAD `343948de` same-host product gates pass after the canonical root staging test integrations: Authority HashiCorp netns MajorityIsolation 1.664s normal, Meta HashiCorp real-process isolation 3.966s, and Auth HashiCorp startup/failover 5.237s. This does not close external MigrationRollout, cross-host, physical power loss or weighted-WAL/native conversion.

2026-12-02 Weighted Meta live-stale window is CLOSED for the same-host Linux product gate at `814bfaea`: old leader stays alive through replacement, stale authenticated mutation after network restore is rejected without advancing its cut, then catch-up and SIGKILL/reopen readback pass. Cross-host, power-loss, operator fencing and weighted-WAL/native conversion remain OPEN. See [record](meta-weighted-netns-stale-leader-20261202.md).

2026-12-02 Current weighted Meta veth/netns product gate passes normal/race-harness for follower/majority isolation and replacement. Live old-leader stale-write rejection after restoring its network remains OPEN; see [record](meta-weighted-netns-current-2225bbc2.md).

2026-12-02 Current HashiCorp product iptables/netns majority-loss gate passes normal/race harness with real Meta processes and DROP rules; same-host only. It does not close cross-host, power-loss, operator fencing or Authority engine cutover. See [current gate](meta-hashicorp-iptables-netns-current-2225bbc2.md).

2026-12-02 NativeRange exact-ELF A/B is INCOMPLETE: frozen baseline case01-A stopped at one existing cleanup fallback, candidate B did not run. No pair, speed ratio or qualification is reported; raw artifacts remain isolated under disk2. See [stopped evidence](native-range-ab-incomplete-20261202.md).

2026-12-02 Weighted Meta native-range production wiring passes main affected normal/race/full test/vet/pure-Go build on c990d38a. Private old/new scalar/K3/K8 proof/nil and8SIGKILL cases pass; actualAuthority4->2 with originalnativeSync and bothlaneRaft2 in100/0/0. Earlier real pending-tail recovery FAIL is fixed separately and retained in evidence. Throughput/physical/full migration qualification remains OPEN; see [record](meta-native-range-wiring-20261202.md).

2026-12-02 New actual FAIL: old-lane ACK/SIGKILL cold recovery can strand the only campaign-eligible voter behind uncommitted follower tails. Deterministic scalar/batch reproduction and local-first repair pass main affected normal/race and full test/vet/pure-Go build; retain full original failure/cold evidence. See [record](raft-pending-noncampaigner-recovery-20261202.md). Existing historical-WAL repair, cross-host, power-loss and production migration qualification remain OPEN.

2026-12-02 UPDATE: [explicit native-domain range kernel](authority-native-range-20261202.md) proves two synchronous Authority journal Tx around unchanged native Apply/Sync on eligible complete patterns, including three-voter K1/K8 and original-command checks. It is not yet production-registered, cold-native/SIGKILL-qualified or throughput-measured; those remain OPEN.

2026-12-02 UPDATE: [four outer native batch/proof SIGKILL windows](files-native-batch-proof-sigkill-20261202.md) now cover native-before, native-Sync-before-Applied, proof-confirmed and SDK-durable_closed boundaries with cold complete original Raft range, exact-root replay, full RF3 bytes/accounting and subsequent writes. Internal native Tx-to-Sync, separate product-process failures, cross-host, physical power loss and scalar/export performance remain OPEN.

2026-12-02 UPDATE: [source/target fence fix](authority-fence-source-target-engine-20261202.md) closes the Authority runtime versus rollout/receipt engine-binding mismatch and adds fail-closed mixed-version cross-engine admission. Real weighted and mTLS mechanism tests do not close complete authenticated product migration/rollback, external drain/fence, cross-host or physical power-loss qualification.

2026-12-02 UPDATE: [native placement batch + exact proof integration](files-native-batch-proof-integration-20261202.md) passes three-voter normal/race/full-repository gates with actual transaction IDs, native watermarks and full replica readback. All voters run in one test process; true SIGKILL/reopen, native transaction-to-Sync, scalar/export performance and physical acceptance remain OPEN.

2026-12-02 UPDATE: [same-ELF K8/scalar diagnostic](wholefile-k8-three-round-8b1de811-20261202.md) passed three small alternating rounds, median ratio 2.552213x, full readback and RF3/journal checks. This is explicit SDK batching evidence only; scalar/export latency, formal old/current, combined batch/proof crash windows, full cumulative-history accounting, cross-host and power-loss acceptance remain OPEN.

2026-12-02 IMPLEMENTED, **A/B + FULL GATE PENDING**: weighted native placement commands can now use one ordered native transaction and one explicit Sync through `Authority.RegisterNativeBatch` + `Store.ApplyBatch`. Original journal entries, per-command `DomainApplied`, wire/snapshot/volume formats and scalar/HashiCorp paths remain. Same-domain predecessor mismatches and zero sequences fail before mutation (global sequence gaps may belong to other domains); exact/partial replay is idempotent; failed native Sync leaves committed/Pending for scalar replay without double counting. Focused normal/race pass. This does not qualify throughput; exact-ELF K=8 A/B, full repository gate, cross-host, SIGKILL/reopen and physical power loss remain OPEN. See [record](placement-native-batch-20261202.md).

2026-12-02 DIAGNOSTIC 2.16x, GAP OPEN: after adding concurrent K-file preparation, exact-ELF same-host c=1 write measured 143.318 scalar `CreateDataWriteClose` versus 309.463 K=8 `CreateDataWriteCloseBatch` files/s, p50 6.716 vs 3.102 ms/file, on 4,000+4,000 files with zero failures, full readback, RF3 content correlation and cleanup PASS. The batch still has two serial Authority ranges and per-command native Apply/Sync. This is not a formal old/current, cross-host or power-loss qualification; the ~7.15x legacy gap remains OPEN. See [diagnostic](wholefile-batch-concurrency-ab-20261202.md).
2026-12-02 IMPLEMENTED, **A/B PENDING**: optional `direct.publish_commit_close_batch` shares one ordered Authority range across K=1..8 prepared whole-file objects: K placement commands followed by one native namespace command containing all K mappings, then the original per-handle Close. One Meta mutation reservation and sorted core inode gates replace the draft's K independent plans, and panic-safe deferred release covers both batch and scalar prepared publication. Client only sends lease-bearing items, preserves completed scalar fallbacks, rejects stale generation before the RPC, treats unknown identity as definite and never replays a lost ACK. RF3, Lease/Fencing/CAS, native Apply/Sync, quorum and confirmation boundaries are unchanged. Full gate/commit and exact-ELF K=8 vs eight-scalar A/B are required before any throughput claim; the ~15.50x gap, cross-host and power loss remain OPEN. See [record](files-wholefile-close-batch-20261202.md).
2026-12-02 COMMITTED `71a58ee1`, CURRENT BOUND c1=142.691: exact-ELF smoke (1000x64 KiB, same-host loopback three weighted Meta/three RF3 Data) on the clean committed product recorded write c=1 `142.691 ops/s` (p50 6.716 ms), c=2 `180.070` stage ops/s, 0 failures and 1000/1000 combined durable-closed. The measured single-file action does not consume the new batch API; versus legacy `2211.629` the observed gap is ~15.50x, improved from ~20.54x but still OPEN. See [measurement](multiwriter-writepath-71a58ee1-smoke-20261202.md).
2026-12-02 Bounded create batch IMPLEMENTED, **A/B PENDING**: optional `Client.CreateDataWithLeaseBatch` folds K=1..8 same-parent fixed/raw namespace creates and their writerlease Acquires into one ordered Authority range (`seq`, `seq+1..seq+K`). It has a strict method-specific wire (recursive duplicate rejection, exact keys), immutable capability, bounded handle/file/cleanup reservations and close-ticket installation; release review fixed post-create fallback continuation, panic-safe core/meta publication lock release with sticky recovery, and decoder ambiguity. This is a mechanism change only: RF3, Lease/Fencing/CAS, native Sync and confirmation boundaries are unchanged. Full gate and exact-ELF K=8 vs scalar create A/B are required before any throughput claim; the historical 20.54x gap, cross-host and power loss remain OPEN. See [record](files-create-writerlease-batch-20261202.md).
2026-12-02 Create+writerlease single ordered range is **implemented but BELOW_GATE** as a performance optimization: three valid c=1 pairs measured +3.710304%/+3.340669%/+1.601430%, median +3.340669% <5%, with 3/3 positive, zero failures, RF3 and cleanup success. The earlier rejection is superseded only because namespace poison/fail-stop closed that correctness race. It reduces durable Raft ranges about 3->2, not application commands, remains optional rather than production default, and leaves the 20.54x gap OPEN. See [measurement](create-lease-c1-ab-20261202.md).

2026-12-02 REJECTED create+writerlease single-range candidate: a real repro shows an already-admitted same-name create can reuse the name after an indeterminate prepared create releases namespace locks; stickiness only filters new requests. No commit was made; closing this path needs namespace-level poison/fail-stop across all admission paths. The adopted begin_prepare +6.11% c=1 result and all other OPEN qualifications are unchanged. See [rejection](create-lease-batch-rejected-20261202.md).

2026-12-02 ADOPTED local c=1 control-RTT optimization, 20.54x OPEN: full-window raw `direct.begin_prepare` merges begin snapshot/Gates, durable writerlease Acquire, placement reservation and Data grants into one optional request while old peers and non-eligible windows stay scalar. Three predeclared paired 1000x64 KiB smoke runs measured +6.56%/+4.59%/+6.11% (median +6.11%), all 3 positive, zero failures, successful RF3/cleanup; full tests/vet/build and focused race pass. It does not reduce the four Authority commands, native Sync, quorum or RF3, so the historical 20.5397x gap, formal 10k/100k, cross-host and power loss remain OPEN. See [record](direct-begin-prepare-rebase-20261201.md).

2026-12-01 CLOSED weighted migration-fence capability gate: `AllVoterCapabilityBarrier` probes every positive-weight voter with exact versioned engine/command capabilities before local activation retirement or control proposal; old/missing/partitioned weighted voters fail closed despite a healthy majority. HashiCorp all-member capability probing, product-binary rollout, cross-host and physical-power qualification remain OPEN. See [weighted capability barrier](weighted-capability-barrier-20261201.md).

2026-12-01 CLOSED same-host replicated-fence failover gate at `2f324582`: three real HashiCorp members install the control fence, leader SIGKILL leaves replacement/survivors rejecting Check/Transact, quorum Clear reactivates and commits. Normal 1.111s/race 2.382s on disk4; cross-host, physical power, snapshot-v2 and mixed-version capability remain OPEN. See [leader-kill evidence](authority-migration-fence-leader-kill-20261201.md).

2026-12-01 Authority migration fence retry gate now requires a fresh quorum barrier, leader identity, exact source cut and native domain watermarks even when the same durable fence is already present. Same-host netns and local runtime/cut negatives pass; this closes only a local fail-closed retry gap. External operator drain/fence, weighted WAL/native conversion, cross-host and power-loss qualification remain OPEN. See [retry quorum gate](migration-fence-retry-quorum-20261201.md).

2026-12-01 Public `MigrationRollout.Rollback` now rehearses first-start seed rollback end to end through durable state/proof/evidence validation and all-member quarantine. This closes only the local coordinator path; weighted WAL/native conversion, external operator fence, cross-host and power-loss remain OPEN. See [public rollback rehearsal](migration-rollout-public-first-start-rollback-20261201.md).

2026-12-01 Authority HashiCorp same-host recovery evidence now requires exact `Last/Committed/Applied/HeadHash` plus equal `DomainApplied` maps across the recovered subset. MajorityIsolation normal/race 1.35/2.42s and ReadAdmissionBeforeLeaseExpiry 13.04/15.40s passed on disk4. Cross-host, power-loss, operator drain/fence and weighted WAL/native conversion remain OPEN. See [applied-cut evidence](authority-hashicorp-netns-applied-cut-20261201.md).

2026-12-01 Authority HashiCorp same-host network gate is rebound to source behavior commit `520495a0`: real Linux netns/veth MajorityIsolation normal/race 1.280/2.498s and ReadAdmissionBeforeLeaseExpiry 15.610/14.588s pass on disk4. The evidence covers majority loss, stale leader rejection, replacement, read admission and convergence; it does not close cross-physical-host, power-loss, operator drain/fence or weighted WAL/native conversion.

2026-11-30 First-start rollout evidence: `HashiCorpFirstStartRestore` now provides strict, versioned, canonical per-member sidecars bound to migration/target/receipt/initializing-seed digests with no-replace publication. Normal/race negative coverage passes. This does not close the production conversion item: no restore executor, all-member finalize/activation hold, operator drain/fence, rollback rehearsal, WAL/native conversion, cross-host or power-loss qualification.
The sidecar CLI now publishes the records only below existing regular member directories and a coordinator bundle, and rejects missing/symlinked destinations; a partial set has no serving meaning.
The all-member bundle now rejects missing, extra, or drifted sidecars and is still only preflight evidence; no finalization, serving promotion, or physical qualification is claimed.
The disk-bound loader also rejects missing/tampered sidecar files before Raft open; the production executor and activation hold remain OPEN.

2026-11-30 HashiCorp rollout boundary strengthened: explicit conversion receipt now requires bound target manifest and complete per-member state inventory before runtime preflight; missing/tampered evidence fails closed. Ordinary no-receipt materialized runtimes remain compatible. WAL/native restore, operator drain/fence, cross-host and power-loss remain OPEN. See [start gate](hashicorp-conversion-start-gate-20261130.md).
2026-11-30 HashiCorp 生产切换新增安全前置：versioned conversion receipt 已能严格绑定非空 weighted fence/cut、CPFSAIM1/native/target evidence 并 fail closed；它尚未接 Node.Start restore 或 WAL/native conversion，完整 production rollout、operator drain/fence、跨机和掉电仍 OPEN。见 [record](hashicorp-conversion-receipt-20261130.md)。
2026-11-30 Same-host network evidence strengthened: Meta HashiCorp independent mTLS Raft-port iptables gate passes normal/race with real namespace firewall counters, HTTP reachability, majority-loss rejection, exact recovery convergence and stale-writer rejection. This closes only the same-host firewall test gap; cross-physical-host partition, power loss, operator drain/fence, weighted→HashiCorp non-empty WAL/native conversion and default engine remain OPEN. See [record](meta-hashicorp-iptables-netns-20261130.md).

2026-11-30 Files FastCDC publication batch: correctness and race gates CLOSED for the bounded consumer (Files package normal/race, full Go, three-voter mechanism fixture). Formal old/current throughput, fixed 4KiB command reduction, cross-physical-host, power-loss and production HashiCorp rollout remain OPEN. The planned CDC A/B was rejected before execution because the conservative six-case record budget exceeded 1M. See [record](files-cdc-publication-batch-20261130.md).

2026-11-30 Placement explicit weighted PublishBatch kernel passes seven final QA roles and true authenticated3voter mechanism test: 3 original commands, leaderRaftTx1, eachnativeTx/Sync3 andAuthorityTx6. Local prefix/lateApply/Close cold recovery verified; not production Files wiring, measured throughput,4KiB reduction or physical qualification. Prior820180 unchanged. See [publication batch](placement-publication-batch-20261130.md).

2026-11-30 Bounded official CPU diagnostic completed36/36 on frozen6a020de3, same-host3weightedMeta/RF3: four full-coverage profiles with setup/idle/cleanup and small sample counts. It grants no A/B/current-HEAD/formal throughput or physical qualification; historical20× gap stays OPEN. Future additive budget prior820180. See [CPU evidence](multiwriter-cpu-diagnostic-20261130.md).

2026-11-30 Authority adds weighted-only explicit TransactBatch: one caller/prepare, independent original domain entries, term-bound durable Raft range and ordered native Apply/Sync. No automatic Files consumer, per-file command reduction or throughput qualification. New syscall evidence carries conservative786144 including trace/identity observations. See [implementation/evidence](authority-mixed-transact-batch-20261130.md).

2026-11-30 RPC exact-JSON writer candidate NOT_ADOPTED: fixed three-pair c1 median +3.6764% <5%, c8 +2.9146%, 712/712 integrity checks; original production codec retained. Carry cumulative747284 (including prior599310) into the next diagnostic budget. See [record](rpc-frame-encoder-screen-20261130.md).

2026-11-30 External single-check screen NOT_ADOPTED: same-host3Meta/RF3, fixed3pairs, c1median+1.1052%<5%, c8+0.6485%; 705/705 integrity and zero operation failures do not grant adoption. Source never merged; cumulative599310 includes physical/logical/files and samples. [Evidence](core-external-single-check-screen-20261130.md).

2026-11-30 Auth native snapshot capture/restore/shared registration now passes full same-host weighted-source→3HashiCorp native startup/tail/runtime recovery normal/race. Schema2/raw marker/hash and monotone revocation retained; not full operator rollout/physical/throughput qualification. See [record](auth-native-authority-snapshot-20261130.md).

2026-11-30 HashiCorp target runtime snapshots now validate producer pairs by trusted static manifest, preserving local/group identity. Actual same-host3process install/cold-reopen/append normal/race passes with test domains; native Auth/full migration/performance/physical qualification remain OPEN. See [record](hashicorp-snapshot-producer-binding-20261130.md).

2026-11-30 HashiCorp snapshot-covered sparse WAL restart fixed using verified snapshot cut and bounded actual-record inspection; corrupt/history-config and uncovered holes remain rejected. This is local Node.Start evidence, not cross-member install or performance qualification. See [record](hashicorp-snapshot-covered-wal-gap-20261130.md).

2026-11-30 Meta accepts existing valid long Incarnation during activation: bounded fence audit reason preserves complete Authority identity. Same-process Meta+RF3 Data real RPC/backend Sync/fullread and stopped-journal tests close this startup regression only. Performance/migration/cross-host/power-loss remain OPEN. See [record](meta-long-incarnation-activation-20261130.md).

2026-11-30 Auth first named namespace now atomically enables origin-AK policy; legacy header-only repair preserves all non-header raw records. This closes a local admission regression only; native snapshot/migration, formal performance, cross-host and power loss remain OPEN. See [evidence](auth-first-namespace-policy-20261130.md).

2026-11-30 current-HEAD formal old/current3×(1k,10k) is budget-blocked: mandatory cumulative floor1,031,097>1M, before all other replicas/native KV/Data files. Coordinator now refuses execution before build; no new benchmark or PASS. Historical qualification retains its original scope; see [budget](old-singlewriter-cumulative-budget-20261130.md).

2026-11-29 weighted Files release/acquire consumer passed fixed three-pair raw4KiB/backend-Sync diagnostic A/B: c1 paired median +10.744821906%, c8 +14.000828821%, zero failures/full readback; actual commands/file/replica 5.080910853→4.082364341 with all final leases empty. This is an adopted local optimization, not formal old/current or million-file requalification; the historical ~20× gap and physical/migration OPEN items remain. See [report](files-release-acquire-screen-20261129.md).

2026-11-29 Current corrective product gate: Auth HashiCorp netns/veth normal/race 4.28/4.92s and Meta 15.79/17.14s pass at `11daf32c` plus the fallback fix; the retained 45.57s Auth no-leader run is a failed regression attempt, not PASS. Same-host only. See [evidence](meta-auth-hashicorp-netns-current-11daf32c.md).

2026-11-29 Current HEAD `917ee031` Authority HashiCorp netns/veth gate passed normal/race: MajorityIsolation 1.30/1.46s and ReadAdmissionBeforeLeaseExpiry 12.52/19.86s. Live stale rejoin stayed at or below the replacement cut before catch-up. Same-host Linux evidence only; cross-host, power-loss, operator drain/fence and WAL/native conversion remain open. See [current Authority gate](authority-hashicorp-netns-current-917ee031.md).

2026-11-29 HashiCorp PeerNodeID fallback compatibility fix: ordinary multi-member runtimes retain shared `raft:<GroupID>` application identity while static member NodeID provides Raft uniqueness; target manifests remain authoritative when present. An over-strict missing-manifest guard was removed after the Auth product netns quorum regression. See [fallback compatibility fix](hashicorp-peer-node-id-fallback-regression-20261129.md).
2026-11-29 Auth HashiCorp product netns now keeps the old leader alive through replacement; after veth restoration its first direct `CreateNamespace` is rejected and `Last/Committed/Applied` cannot pass the replacement cut before catch-up. Normal/race opt-in passed on disk4 (4.28s/4.92s). Same-host Linux only; cross-host, power-loss, operator drain/fence and WAL/native conversion remain open. See [Auth live stale gate](auth-hashicorp-live-stale-netns-20261129.md).
2026-11-29 `MigrationRollout` v3 persists `start_attempted` before `StartCommand`; an ambiguous crash skips duplicate Start and requires target proof/readback or rollback evidence. State validation rejects impossible phase/marker combinations, and v1/v2 target/serving states infer the historical marker before write migration. v1/v2 migration and negative invariant tests pass. This closes only a local durable resume window and does not qualify operator drain/fence, WAL/native conversion, cross-host or power-loss behavior. See [start attempt marker](migration-rollout-start-attempt-marker-20261129.md).
2026-11-29 Meta HashiCorp product netns now keeps the isolated old leader alive through replacement; after veth restoration its first direct write is rejected and Last/Committed/Applied cannot pass the replacement cut before catch-up. Normal/race opt-in runs pass on disk4. This remains same-host Linux evidence only; cross-host, power-loss, operator drain/fence and WAL/native conversion remain open. See [live stale gate](meta-hashicorp-live-stale-netns-20261129.md).
2026-11-29 `MigrationRollout` now validates concrete Meta/Auth quiesce proof schemas (drained namespaces, service identity, Auth epoch/incarnation and exact `DomainApplied["auth"]` sequence) before accepting fence evidence; opaque or stale payloads remain in `fencing`. This closes a local evidence fail-open case only; operator drain/fence, WAL/native conversion, cross-host and power-loss qualification remain open. See [quiesce proof binding](migration-rollout-quiesce-proof-binding-20261129.md).
2026-11-29 写路径热点审查绑定 `c4084307` 与 disk4 4KiB direct fixed/raw 微基准/profile；未找到可安全生产旁路，正式 old/current 约 20× 写差距保持 OPEN。该诊断不改变 Sync/quorum/RF3/Lease/CAS 边界，也不构成跨机或掉电证据。见 [热点审查](multiwriter-writepath-hotpath-audit-20261129.md)。

2026-11-29 HashiCorp target rollout confirmation now requires proof v3 bound to a fresh post-start per-member inventory digest. `raft.db` changes from `Node.Start` are allowed; identity/bootstrap/snapshot drift or missing members fail closed. v2 remains valid for non-HashiCorp destinations. This is same-host rollout evidence only and does not close operator drain/fence, WAL/native conversion, cross-host or power-loss acceptance. See [target readback](migration-rollout-target-readback-20261129.md).

2026-11-29 HashiCorp target runtime preflight now binds every static member certificate fingerprint to the local mTLS pin table before opening Raft; remote pin drift fails closed with `ErrMigrationMismatch`. This is local identity wiring only and does not qualify WAL/native conversion, operator drain/fence, cross-host networking or power-loss recovery. See [runtime preflight](hashicorp-target-runtime-preflight-20261128.md).

2026-11-29 Current-head Meta product HashiCorp netns/veth gate passes normal 18.942s and race 15.813s after the per-run name fix; it covers real Meta/Data processes, RF3, lease fencing and restart readback. Same-host only; cross-host, power-loss, operator fence and WAL/native conversion remain OPEN.

2026-11-29 Authority HashiCorp netns MajorityIsolation/ReadAdmission and Auth product NetworkIsolation were rerun at current HEAD after fixing PID-only test object-name collisions; combined normal/race runs pass. This strengthens same-host evidence repeatability only and does not qualify cross-host, power-loss, operator fence or WAL/native conversion. See [record](netns-harness-unique-names-20261129.md).

2026-11-29 direct plan version reuse removes one duplicate immutable-entry hash in the client server path; matched local 5x100 screen observed about 7.8% median improvement, with no formal qualification. The current old/current 20x write gap remains OPEN and all Sync/quorum/RF3/Lease/CAS boundaries stay required. See [record](direct-snapshot-version-reuse-20261129.md).

2026-11-29 `MigrationRollout` durable `starting` crash-resume 在 transfer、target materialize 和 `Start` 前重新验证 source-cut Meta/Auth fence evidence；篡改证据时保持 `starting`、不调用 target start。该项只关闭本机 fail-open 回归，不增加 operator drain/fence、WAL/native conversion、跨机或掉电资格。见 [starting resume fence revalidation](migration-rollout-start-resume-fence-revalidation-20261129.md)。

2026-11-29 `TestPrepareHashiCorpAuthoritySeedFromLiveWeightedSource` 通过真实 weighted source planner/reopen/membership/fence 生成三成员 HashiCorp seed，并完成 mTLS Node.Start identity/domain readback、leader replacement 与追加；normal/race 1.48/2.10s。仅同宿主组合证据，不等于 WAL/native conversion、operator drain/fence、跨机或掉电资格，见 [live-source seed gate](authority-hashicorp-live-source-seed-process-20261129.md)。

2026-11-29 product commit `5a264c05`（随后仅有 documentation-only `d9f0e4a6`）的 old/current 3×(1k,10k) 正式实跑与独立 verifier 均 PASS（disk4）；10k write 112.066 vs 2260.045 ops/s、0.049586×，因此 20.5397×历史级别差距仍 OPEN，不能称性能达标或跨机资格。见 [报告](old-singlewriter-qualification-5a264c05.md)。

2026-11-29 真实 weighted rollout bundle 回归覆盖 missing/tampered/valid membership：前两者首次 Step 前不写 rollout state、不调用 Stop/Fence，后者进入 prepared；normal/race 仅同宿主 operator gate 证据，不闭合 WAL/native conversion、drain/fence、跨机或掉电。见 [回归](migration-rollout-weighted-source-regression-20261129.md)。

2026-11-29 `migration-authority-seed prepare` 真实 weighted source 正向生成 fresh member/inventory，缺 membership sidecar 在 destination 前返回 `ErrMigrationMismatch`；normal/race 仅组合回归，不闭合 WAL/native conversion、operator drain/fence、跨机或掉电。见 [CLI e2e](authority-hashicorp-seed-cli-e2e-20261129.md)。

2026-11-29 Authority migration planner now reads the source engine identity before foreign-state gating, so a real weighted source `raft/` directory can produce a weighted→HashiCorp manifest; paired/HashiCorp mixed state still fails closed. This only unblocks manifest planning and does not qualify WAL/native conversion, operator drain/fence, cross-host, or power-loss behavior. See [planner ownership](authority-migration-planner-source-engine-20261129.md).

2026-11-29 `MigrationRollout` 对 weighted→HashiCorp 新增 source membership sidecar gate：首次状态写入及 Stop/Fence/Start 恢复前复读 canonical sidecar、source durable fence 和 weighted ConfigHash；缺失/漂移不执行外部生命周期命令。该门禁不等同 WAL/native conversion、operator drain/fence、跨机或掉电资格，见 [rollout gate](migration-rollout-source-membership-20261129.md)。

2026-11-29 新增离线 `PrepareHashiCorpAuthoritySeed`：先绑定 source durable MigrationFence/quorum barrier，再由已验证 CPFSAIM1 为每个静态成员生成独立 fresh identity/configuration/raft.db/snapshot，初始化 marker 在真实 Node.Start 前保持 initializing；Linux 目录 no-replace 发布、seed inventory、目录 fsync、失败 quarantine 和跨秒幂等重试有定向回归。该能力不转换 weighted WAL、不证明 source 成员集合、operator drain/fence、跨机或掉电，HashiCorp 生产切换仍未闭合。详见 [fresh seed](authority-hashicorp-fresh-seed-20261129.md)。

2026-11-29 新增 T Meta 阶段诊断：固定两组、10,000 测量写入/完整读回、三 Meta 输出与独立 Auth size upper 审计通过；这是定位证据，不改变正式性能/跨机/掉电验收状态。见 [报告](multiwriter-meta-phase-diagnostic-20261129.md)。

2026-11-29 piggyback screen NOT_ADOPTED：固定c1三对中位4.778374048790468%/2正低于原5%，c8 guard通过；12k写/全读、候选两代17QA及独立拒绝审计不授性能资格。主树未引入候选API，20.5397倍差距与原正式/物理OPEN保持。 见[拒绝记录](raft-commit-piggyback-screen-20261129.md)。

2026-11-29 [私有写路径阶段诊断](multiwriter-writepath-phase-diagnostic-20261129.md)固定两例2k写/全读、38k spans全ok和停止态链/native marker验证完成；仅指向RPC阶段，不授优化/当前HEAD性能或物理资格。原v1 verifier FAIL保留，v2仅重验c1/首次c8，67966预算内；生产不改，20.5397倍差距及原OPEN保持，本步六QA已实测全部退出0。

2026-11-29 离线journal工具通过真实bbolt反例、停止旧案例兼容与集成六QA；范围仅original Entry v1/完整weighted日志及namespace-placement native水位。Tx.ID仅观察，原A FAIL与native checkpoint拒绝不改，无新吞吐/正式/物理资格，见[报告](multiwriter-offline-journal-verifier-20261129.md)。

2026-11-29 weighted native Applied checkpoint screen NOT_ADOPTED：固定三对 c1 中位 +2.6747598814% 未达原 5%，c8 +2.4210270531%；12k写/全读及候选17QA通过不授提速。七份生产及三份候选专用测试完整归档后撤回，当前无 RegisterDurableNative API；恢复首轮full FAIL与独立core夹具修复0e27357分开留证，最终1417/0a746538恢复六QA全部通过。历史20.5397倍差距及其余验收仍OPEN。 见[拒绝记录](authority-native-checkpoint-screen-20261129.md)。

2026-11-29 core 创建夹具等待 Namespace RAM 发布后再 Lookup，生产/API/格式未变；强制旧四叶失败、新normal/race各80+40叶PASS和隔离六QA通过。原恢复full FAIL与性能screen NOT_ADOPTED仍各保来源，无新正式/物理资格，见[报告](core-create-publication-fixture-20261129.md)。

2026-11-29 Acquire借用规划NOT_ADOPTED：原screen FAIL，c1三对−0.5002864706287635%且1正；micro和候选17QA通过不授采纳。生产回scalar clone、保留测试，原acdf fullFAIL及f9后新来源六QA分别记录；20.5397倍差距与正式/物理/迁移OPEN保持，见[报告](writerlease-acquire-borrow-screen-20261129.md)。

2026-11-29 RPC 完成交接修复通过旧 observer-only 两断言失败、新三例 normal/race 各150 PASS、Eventual 各20次与47项独立审核；完整17QA与独立审核已完成。仅控制 RPC 正确性，不覆盖旧Acquire screen/恢复full FAIL或授予性能/物理资格，见[报告](rpc-response-retirement-20261129.md)。

2026-11-29 Files读/删除夹具独立修复：旧race193 PASS/7 FAIL，新normal/race各400 PASS与六QA通过；只改变测试顺序，ELF无VCS字段，44项审计限于所列证据。Acquire候选原完整QA仍FAIL、E2E未开始，需新干净基线重绑；20.5397倍差距及正式/迁移/跨机/掉电OPEN不变。见[报告](read-unlink-fixture-order-20261129.md)。

2026-11-28 HashiCorp Bootstrap 改等真实 ReadBarrier/FSM future并在等待后复核ctx/poison，普通写仍VerifyLeader，原term/quorum/native Sync/格式保持。旧四失败叶由离线WAL两条不同seq1证实；五case×20 normal/race各100叶PASS、三overlay负控真实FAIL，完整17QA/四实际ELF/八normal-race网络门禁通过。1415输入110d4d38…冻结，无文件吞吐A/B，不修已有poison WAL，20.5397倍写差距与迁移/在线重建/跨机掉电继续OPEN。 见[实现与证据](authority-hashicorp-bootstrap-prefix-20261128.md)。

2026-11-28 weighted Bootstrap fresh-zero准入已补，unfixed三真实反例和activation-before-Active正控、修复4case×20 normal/race及三机制负控完成；完整17QA/八项真实normal-race网络门禁通过；18项/47引用独立审计完成，原after多6veth与later恢复baseline只属不同cut。只防新seed从旧/未完成前缀prepare，无新格式/API/性能或poison WAL修复保证；20.5397倍差距与原物理/迁移OPEN保持。 见[记录](authority-bootstrap-cut-20261128.md)。

2026-11-28 weighted decoder筛选NOT_ADOPTED：真实三对c1中位−0.2922779556%/1正未达到≥5%且2正，c8+0.3231007384%；12k写/全读零失败、micro及完整QA均不能覆盖主性能门槛。生产恢复b188并保留兼容tests/Fuzz，恢复6QA独立通过；未授正式旧/新/current1M/跨机/掉电资格，20.5397倍写差距仍OPEN。 见[记录](weighted-entry-decode-screen-20261128.md)。

2026-11-28 HashiCorp读准入仅删除新Barrier前的重复VerifyLeader，真实still-Active多数派隔离、正常activation下FSM/取消/Close、新durable日志与migration install/clear边界、完整QA和实际race Meta/Auth通过。两个移除Barrier负控精确失败；无吞吐A/B，不关闭weighted单Writer20.5397倍差距或迁移/物理验收。 见[实现与真实验证](hashicorp-read-admission-20261128.md)。

2026-11-28 clean detached8cd3639的正式old/current声明矩阵3×(1k/10k)完成，原独立verifier18检查PASS、12rawround+6current summary，wall2192.968275s。10k write107.676 vs2211.629289 ops/s（current/legacy0.04868628，仍慢20.5397倍），random_read391.996 vs71188.052931；PASS仅指证据/正确性矩阵，不是性能目标达成。 本次仅闭合8cd提交的声明规模正式证据，未覆盖1M/多Writer扩展/跨机/掉电，未减少确认边界。 见[正式对比记录](old-singlewriter-qualification-8cd3639.md)。

2026-11-28 weighted Files fresh Gate cohort通过预声明同宿主诊断：三对c8+10.3548865741%、c1−0.2645906961%、12k写/全读零失败，实际race产品netns通过。它不授正式old/current或当前1M/跨机/掉电资格；Authority Tx未减少、历史单Writer差距与迁移/在线重建等继续OPEN。 见[实现与实测](meta-files-gate-cohort-screen-20261128.md)。

2026-11-28 Files range collector筛选NOT_ADOPTED：三对c8中位4.9902600961%未达原5%，尽管真实组/少2,994 Authority Tx与12k全写全读零失败。候选已撤回、生产Files仍scalar；8986159内核保留，正式旧/新、1M当前复验与历史写差距/物理验收继续OPEN。 见[筛选记录](files-acquire-range-screen-20261128.md)。

2026-11-28 [WAL-only range Apply](authority-wal-range-apply-20261128.md)已实现显式多命令应用事务合并与 Lease 虚拟规划，保持原格式/Sync/quorum/Apply；Files 自动收集与实际性能改善尚未闭合，历史约20.6倍写差距、当前正式资格及物理验收继续 OPEN。

2026-11-28 [Meta FD诊断](multiwriter-meta-fd-20261128.md)绑定clean523c6f7与1k写/全读：69/21/12/35项受限验证通过，Authority/WAL为80.712%选中pwrite与99,318 fdatasync；仅打印包络内syscall诊断，无吞吐/物理资格，实际多command合批及历史写差距仍OPEN。

2026-11-28 [分进程I/O诊断](multiwriter-process-io-20261128.md)新增128进程有界身份首末sidecar及独立验算。真实2k写/2k全读/32抽查零失败，Meta约94% sampled write_bytes；没有matched A/B，不授吞吐或物理资格。具体DB归因、历史20.6×写差距和原OPEN项继续保留。

2026-11-28 [NoFreelistSync候选](raft-freelist-screen-20261128.md)NOT_ADOPTED：局部36项syscall及889项真实A/B一致性PASS、12k写/12k读零失败，但c1中位−0.0615%未达原5%而完整撤回；当前写性能差距和正式资格仍OPEN。

2026-11-28 [begin+prepare实验](direct-begin-prepare-screen-20261128.md)NOT_ADOPTED：12k写/12k完整读回零失败与887项受限审计PASS只证明诊断一致性，c1中位4.9929637955%未达原5%且完整撤回；生产无新capability，正式性能和历史写差距仍OPEN。

2026-11-28 format-2读取漏接既有BatchIssuer已修，3对真实三Meta/三RF3同机A/B通过预声明筛选，c1配对吞吐中位观察+23.715%、c8+1.823%，36k完整读校验零失败。该256文件诊断不授正式旧/新、1M、跨机或掉电资格；写入约20.6倍差距仍OPEN。见 [读票批签](read-page-grant-batch-20261128.md)。

2026-11-28 fresh HashiCorp staging 新增只读验收，复核 identity、initializing marker、term/index-1 bootstrap log、snapshot metadata/CRC/adapter envelope 与可选外部 payload SHA。它不启动节点、不修改 marker，完整生产切换继续 OPEN。见 [staging validation](hashicorp-fresh-snapshot-validation-20261128.md)。

2026-11-28 Authority fence evidence crash-resume now accepts the exact durable fence after a pre-response process loss and rejects a different fence; first stable/quorum/watermark checks remain. This is local rollout recovery only, not full operator fencing, WAL/native conversion, cross-host or power-loss qualification. See [fence evidence retry](authority-fence-evidence-retry-20261128.md)。

2026-11-28 HashiCorp `stopping` crash-resume 现在在重试 Stop 前重验全部 source member state，inventory 不变但目录漂移时 fail-closed；这是本机 rollout 边界修复，不关闭 operator drain/fence、WAL/native conversion、跨机或掉电验收。见 [stopping-resume preflight](migration-rollout-stop-resume-preflight-20261128.md)。

2026-11-28 RAID5/EC foreground Repair 现在有不同对象写入/读回的确定性 normal/race 回归；这是 per-object 并发证据，不是后台全量重建、reshape、物理盘故障或正式性能资格。见 [repair concurrency](array-repair-different-key-concurrency-20261128.md)。

2026-11-28 weighted Raft commit probe now uses one bbolt read transaction per descending candidate scan while retaining per-entry WAL/checksum validation; the affected normal/race package tests pass. This is a local optimization only, with no formal throughput or confirmation-boundary change. See [commit range read](raft-commit-range-read-20261128.md).

2026-11-28 `cmd/auth` weighted AuthServer 三进程 netns/veth gate 已实测通过（normal 2.861s，race 3.862s），覆盖多数派提交、无多数拒写、替代选主和重启追赶。该项只关闭同宿主默认 weighted Auth 的网络证据缺口；跨物理机、掉电、operator drain/fence、HashiCorp WAL/native conversion 和正式性能资格仍 OPEN。见 [gate report](auth-weighted-netns-20261128.md)。

2026-11-28 当前 HEAD `2d94533` 的三个 rollout 边界修复已独立通过：`05b28b5` 在
HashiCorp source transfer 首次 intent 与 stop/fence 前重验全部源成员，已知失配不进入停机窗口；
`ed20408` 拒绝 target-state quarantine root 的最终/祖先 symlink；`2d94533` 拒绝 target
manifest 发布路径的最终/祖先 symlink。它们只改善本机 fail-closed/路径安全，不生成或转换
WAL/native，不提供 operator drain/fence、跨机或掉电证据；完整 HashiCorp 生产切换仍 OPEN。
见 [source preflight](migration-rollout-source-state-preflight-20261128.md)、[quarantine guard](hashicorp-target-quarantine-path-guard-20261128.md) 和 [manifest guard](hashicorp-target-manifest-path-guard-20261128.md)。

2026-11-28 当前纯 Go product ELF（source `1c7050e`，SHA-256
`1a563839b0524c77bdf0242291946b25d5f84516f8ccc6183e83694791f270bb`）的 Meta
HashiCorp 与 weighted veth/netns gates normal/race 全部通过：15.665/17.369s、
21.859/23.999s；disk4 隔离根、namespace 和进程清理完成。覆盖三 Meta/三 RF3
Data 的多数派丢失、少数派拒写、替代选主、旧 leader 重开追赶及 HashiCorp
paused-writer/native admission。race 只 instrument harness，spawned product
仍是上述纯 Go ELF；证据仅限同宿主，不覆盖跨机、掉电、WAL/native conversion、
operator drain/fence 或默认 engine。见 [当前 product gates](meta-auth-hashicorp-product-netns-current-1c7050e.md)。

2026-11-28 当前 HEAD `fdfa36b` 的 HashiCorp Authority Linux netns/veth gate
normal/race 通过（1.204s/2.479s），TMPDIR 在 disk4 隔离根且测试目录清理完成；
覆盖多数派提交、少数派拒写、旧 leader 隔离失活、替代选主和追赶。证据仅限
同宿主 Linux 网络，不覆盖跨物理机、共享块 fencing、掉电、WAL/native
conversion、operator drain/fence 或默认 engine 切换。见 [当前 gate](meta-hashicorp-authority-netns-current-fdfa36b.md)。

2026-11-28 当前 HEAD `9a78c5c` 的 HashiCorp target-state rehearsal normal/race
重新通过（0.916s/2.067s）：三成员 mTLS materialize、目标选主、leader
SIGKILL 后高任期替代、状态追赶和逐成员 rollback quarantine 均通过，disk4
隔离根清理完成。该证据只覆盖同宿主 lifecycle；copy-only transfer 未生成
weighted→HashiCorp WAL/native conversion，不覆盖 operator drain/fence、跨机、
掉电或默认 engine switch。见 [当前 rehearsal](authority-hashicorp-target-rehearsal-current-9a78c5c.md)。

2026-11-28 当前 HEAD `412a0fa` 在 `2e5b4d0`/`c4e6314` 的基础上闭合
HashiCorp target identity 的 rollout 落点：`starting` 阶段把外部、已校验
manifest 原子 no-replace 发布到目标 Authority 的固定
`hashicorp-target.json`，真实 start 可读取精确 per-member `PeerNodeID`；
rollback 对已存在的目标 manifest 做 Authority migration 与 durable target
ID/digest 校验，篡改时 fail closed。该项不生成/转换 WAL，不证明多成员
durable state、operator drain/fence、跨物理机或掉电；完整 HashiCorp 生产
切换仍 OPEN。

2026-11-28 当前 HEAD `b9e5a74` 的 weighted/HashiCorp normal/race veth/netns 门禁重新通过（22.874/36.336s、1.306/2.300s），四次均清理自有资源；证据只限同宿主 Linux 多数派/替代选主/追赶，不覆盖跨物理机、掉电或默认 engine。见 [当前记录](meta-auth-hashicorp-netns-current-b9e5a74.md)。

2026-11-28 `fc29951` current smoke 回归报告已保留：三 Meta/三 RF3、0 failures/errors、CAS/snapshot/cleanup 通过；`write-c1/c2` 99.430/121.689 ops/s 只作同宿主方向性观察，不升级旧/新或百万级性能资格。见 [报告](core-create-durable-generation-current-smoke-20261128.md)。

2026-11-28 durable Create 与 external pre-drain 回归已修复：外部 immutable publish 继续执行显式 Sync，失败/retry/History boundary 测试恢复；普通 generation 复用仍只覆盖已确认 durable 的快照路径。无新的性能或跨机资格。详见 [记录](core-external-pre-drain-after-durable-create-20261128.md)。

2026-11-28 当前 HEAD 的 HashiCorp admission 复用 VerifyLeader/ReadBarrier 后 status snapshot，删除预检重复 Node.Status；只属本地锁读优化，默认 weighted、quorum/Apply/native Sync、跨机/掉电和正式性能资格均不变。详见 [记录](hashicorp-status-snapshot-reuse-20261128.md)。

2026-11-27 当前 HEAD `243277f` 的 strict Create durable-generation A/B 已绑定 disk4：write c1/c2 单次配对 wall 观察 -4.84%/-4.04%，两次成功报告零 failures/errors；候选首跑 Data 503 原件保留。该证据限同宿主 loopback smoke，不升级正式旧/新或百万级性能资格，确认边界未变。详见 [A/B 记录](core-create-durable-generation-ab-20261127.md)。

2026-11-27 当前 HEAD 范围补充：direct.prepare 读证明候选完成完整门禁、产品和固定三对 A/B，但 c8 +0.138715%、仅1/3正向，NOT_ADOPTED；不改变历史 PASS 条目的原始范围。详见 [筛选报告](direct-prepare-read-proof-screen-20261127.md)。

2026-11-27 Acquire cohort候选未采纳：三对c1/c8中位观察−0.579312%/+0.518242%，未达预声明5%；36DB无可观察整轮事务减少/多请求合批证明，完整QA/产品/首审PASS不能称提速。候选6prod+5newtests仅留disk4，当前Authority/Acquire生产仍single。 见[未采纳筛选](writerlease-acquire-cohort-screen-20261127.md)。

2026-11-27 新增weighted显式Raft batch primitive功能证据：3命令单Tx、两负控、真实HTTP/SIGKILL/重放与完整门禁通过；Authority仍single，不升级生产groupcommit/吞吐或跨机掉电验收。 见[实现](weighted-durable-batch-20261127.md)。

2026-11-27 cleanup gate cohort NOT_ADOPTED：完整候选/产品/首审通过但c8+1.944%未达5%，主树无新接口/格式或性能资格。 见[筛选](cleanup-gate-cohort-screen-20261127.md)。

2026-11-27 [Raft复制owner交接修复](raft-replication-handoff-20261127.md)以真实HTTP/bbolt确定性回归保留busy peer的即时kick，原远端ACK/quorum/Sync/Apply不变；不把周期run被park时的超时外推为生产永久不可用或整体性能提升。其余验收保持各自范围。

2026-11-27 [namespace单Tx候选](namespace-native-atomic-screen-20261127.md)的v2完整/真实产品门禁与独立首审通过，但性能NOT_MET且从未合入main；每副本整轮Tx8399→5866不升级吞吐、正式旧新或物理资格。整体性能差距与剩余验收继续OPEN。

2026-11-27 新增V测试资源所有权闭合：原eventual重开EADDRINUSE失败保留，私有factory/FD生命周期回归与完整root验证通过；U namespace候选整体仍INCOMPLETE待新基线，不新增正式吞吐/跨机/掉电资格。 见[端口所有权修复](metadata-replica-listener-ownership-20261127.md)。

2026-11-27 新增普通weighted admission-cut正确性闭合：原journal→RAM/取消/reactivation真实负控，修复拒绝prepare前旧cut，完整root及三Meta三RF3普通/实际race产品通过。R native-first placement三对c8+3.80%未达原5%筛选且后发现重入缺陷，NOT_ADOPTED。正式性能与其余全项目验收仍OPEN；不授Bootstrap任意并发、既有diverged WAL修复或物理资格。 见[准入修复](authority-admission-cut-20261127.md)与[拒绝筛选](placement-native-atomic-screen-20261127.md)。

2026-11-27 [publish_commit长锁候选](direct-publish-commit-lock-screen-20261127.md)正确性/真实产品/首审1553项通过但提速screen失败，NOT_ADOPTED并撤回；c1−0.317%、c8−4.550%，c8 0/3正向。候选namespace进展用例不关闭当前convoy，正式性能及跨物理机/掉电资格保持OPEN。

2026-11-27 性能screen新增[未采纳状态锁候选](files-state-wakeup-screen-20261127.md)：root/真实weighted+Hashi普通及实际race/1553审计通过，但三对c1−2.16%、c8−1.12%未达采纳门，主树原锁已恢复；性能总项不关闭。W6000写/155回读/36kRF3与4strict trace只为同宿主等待诊断，不是跨机/掉电/正式旧新资格。

2026-11-27 [direct.begin锁边界](direct-begin-lock-boundary-20261127.md)通过root全量/八包race/实际weighted与Hashi三Meta三RF3普通及race、首轮1553项审计，4800实测写0失败；只关闭本机begin响应阻塞回归。c1−0.805%、c8+0.454%无整体收益，正式性能、剩余direct/global退役/rollout/RAID/物理资格保持OPEN。

2026-11-27 [RPC loop HMAC](rpc-frame-authenticator-20261127.md)通过root全量/八包race/实际weighted及Hashi三Meta三RF3普通及race与首轮1540项审计，4800写0失败。小帧分配显著下降但c1 +2.10%、c8 −1.71%，不关闭正式性能/整体吞吐；诊断profile/trace严格包含仍INCOMPLETE，其他跨机/掉电/rollout/RAID/全局退役验收保持open。

2026-11-27 [HashiCorp listener handoff](hashicorp-listener-handoff-20261127.md)独立修复真实进程测试端口预选后关闭的竞态；保留原 race 失败，新增确定性负控和实际继承 FD/restart/最终释放回归。测试修复不增加性能、跨机、掉电或生产 rollout 资格。

2026-11-27 [同RPC quorum proof](postcommit-quorum-proof-20261127.md)通过root全量、真实weighted/Hashi三Meta三RF3普通与实际race、独立1024项AB审计；原native Sync/第三失败保持。四case c1 −1.85%、c8 +3.78%，不关闭整体/正式性能；最多省一次读quorum的源码/确定性证据不替代生产hit ratio、跨机/掉电或完整rollout。

2026-11-26 [Hashi dispatch生命周期](hashicorp-dispatch-readiness-20261126.md)独立修复通过真实旧代码负控、root完整Go门禁和三Meta三RF3 netns普通/实际race；保留全部quorum/Sync。原file.sync EOF未唯一归因，proof仍parked/AB0，不关闭正式性能、跨机/掉电或生产rollout。

2026-11-26 [709百万报告补审](multiwriter-cap1m-topology-erratum-20261126.md)确认历史权重误报：实际1/1/1、priority100/80/60。原20PASS检查不含此维度，拓扑元数据完整资格撤回；四阶段原数值由97worker复算支持，未重测/未重授其他资格。

2026-11-26 [Writer Lease WAL-only单事务](writerlease-wal-atomic-apply-20261126.md)在完整root/真实weighted与Hashi三Meta三RF3产品门禁通过后完成四case诊断：3200写0失败；c1中位观察+0.76%、c8 -1.69%，没有整体收益。Tx计数减少不关闭正式性能/真正group commit；跨机/掉电/全局退役/完整rollout仍open。

2026-11-26 [节点注册短租约退避](node-registration-backoff-20261126.md)将完整失败扫描等待限制到heartbeat以内（最大1s）；单次短barrier恢复与持续超期Data拒绝分别验证。原backup E2E通用403未保留AuthCode，历史事件归因仍open；本步不关闭性能、跨机或掉电资格。

2026-11-26 [Writer Lease 重放幂等修复](writerlease-replay-idempotence-20261126.md)用原 Register/Apply 的实际单 voter Hashi、注入 Apply error、raw committed Pending 与正常重启证明旧代码失败/修后通过。full/race/vet/build及独立三 Hashi Meta/三 RF3 netns 普通/实际 race 通过；只修恢复边界，无吞吐、物理跨机/掉电或完整生产 rollout 新资格。

2026-11-26 [基准权重修复与历史勘误](benchmark-topology-reporting-20261126.md)：14 current raw/14 summary 错误权重已与 42 Meta 配置逐项核定，实际等权/优先级100/80/60；历史拓扑元数据完整资格撤回，原数值与 PASS 原件保留但不能重追认。producer/consumers 已修、200次真实写 smoke 与完整 Go 门禁通过，仅报告正确性，不新增性能或跨机/掉电/生产切换资格。

2026-11-26 [weighted pending原子提交](weighted-pending-atomic-commit-20261126.md)通过真实1笔/旧2笔事务、错误计票因果负控、SIGKILL、全门禁及独立产品snapshot/隔离/恢复。四case3200写0失败，c1/c8观察+10.88%/+5.41%；raw权重字段错误与实际1/1/1配置明确绑定，仅诊断观察，不升级正式性能、元数据完整资格、跨机/掉电或groupcommit完成。

2026-11-26 [Meta Files generation](meta-files-generation-20261126.md)关闭新入口/health与direct native mapping的服务代际窗口，未FenceAll旧lease仍valid的真实本地协议负控实际提交，修复拒绝且保留mapping/owner。affected/full/race/vet/build及独立既有三Meta/三RF3产品netns普通/实际race通过；新增代际时序未做多进程注入，generic/HTTP/background与脏owner退役、正式吞吐差距、完整rollout/跨机/掉电仍分别open。

2026-11-26 optional direct.publish_commit 在fixed/raw非append的新对象window少一次控制RPC，RF3 receipt/canonical/CAS/native lease与两原Authority事务保留。affected/full/race/vet/build 与普通/实际 race 产品 netns 均通过；两组交错诊断 3200 writes/0 failure，中位 c1/c8 观察 +3.80%/+4.31%，仅同宿主小矩阵，未关闭正式性能差距。只限同宿主诊断，不新增完整生产迁移、跨机或掉电资格，见 [报告](direct-publish-commit-20261126.md)。

2026-11-26 HashiCorp 正常 native Apply Pending 不再额外撤销 Ready/Active，避免生命周期采样将正常提交当作退役；完整 prefix/barrier/持久确认保留。本步没有性能资格或跨机/掉电增量，原候选 race EOF 的逐事件原因仍未证实，详见 [修复记录](hashicorp-native-apply-readiness-20261126.md)。

2026-11-26 HashiCorp target inventory 跨秒同状态重试修复属于离线 starting/resume 正确性；保留首次 observation/member 校验与 NOREPLACE，不增加完整生产迁移、跨物理机、掉电或吞吐资格。见 [修复记录](authority-hashicorp-inventory-idempotence-20261126.md)。

2026-11-26 HashiCorp同live plan native admission增量：原RPC/session/handle与已publish plan在admin Fence前后lookup仍存，原commit必须ESTALE且含ErrStale；Version/Size/Index/Ref、Authority namespace apply watermark和完整正文不变。固定5f82ad6产品真实netns普通20.443s、实际race产品+harness25.887s通过；仅跳过Engine admission负控11.713s精确失败（旧commit成功、水位39→45）。见 [报告](hashicorp-native-admission-netns-20261126.md)。只关闭该同宿主因果回归，完整生产rollout/跨机/掉电仍待验。

2026-11-26 Authority raw legacy strict inspection复用减少重复解析与分配，微基准耗时-39.54%/-33.75%；四有效同宿主小矩阵仅观察c1/c8 +0.70%/+2.51%，不足以确认稳定总体收益。两次SDK预备超时无操作，完整记录保留；不改Sync/quorum/RF3，不升级正式旧/current结果或跨机/掉电资格。见 [报告](authority-command-inspection-20261126.md)。

2026-11-26 [dcdfbae 正式旧/current 对比](old-singlewriter-dcdfbae-qualification-20261126.md)完成预先声明的3轮×1k/10k：12份raw、22条配对聚合、896,301条工作负载记录，strict verifier/provenance/runtime均PASS且无残留。10k write中位数legacy 2250.352、current 91.898 ops/s，性能差距仍未闭合；只限共享主机loopback c=1，历史3×3 INCOMPLETE保留，不外推100k/1M对照、多Writer扩展性、跨机或掉电。

2026-11-26 HashiCorp paused-writer产品netns增量：固定e7749eb产品，三Meta/三RF3 Data在RF3 publish后暂停旧writer，旧leader隔离并SIGKILL；真正Files health后一次fresh List证明Expires前Fence2→3、Epoch7→8、旧record消失，同范围新writer立即提交读回、旧state追赶。纯Go17.665s、实际race产品+harness29.953s；跳过后续FenceAll负控在旧Expires前约28秒按预期失败。只关闭该同宿主组合回归，旧ESTALE不升级native Validate，完整rollout、跨机/掉电和正式性能仍未闭合。见 [报告](hashicorp-paused-writer-netns-20261126.md)。

2026-11-26 weighted Raft decode cache增量：相对5d3c3b1，真实3 Meta/3 RF3 Data、两组400×c1/c8诊断800成功/轮、0失败，吞吐中位数观察70.830→81.141与86.826→102.179 ops/s（+14.56%/+17.68%）；每次仍实际读取/逐字节复核WAL，8项/1MiB有界，Sync/quorum/RF3未删。相关normal/race和full test/vet/build通过，cold microbench耗时反增4%–8%，CPU GC未降。只升级诊断记录，不升级正式旧/新、跨机、掉电或最终签收，见 [完整报告](raft-entry-decode-cache-20261126.md)。

2026-11-26 性能增量仍只作同宿主诊断：3a7a1dc/a30b97c共享Meta view与external Auth batch；dbb92fb修复Close清理等待；44d1591有界cleanup在32-plan真实会话关闭中从32条释放合为1条，常规写无合批收益。本步direct.prepare把Store/签票移出状态锁，真实四轮400×c1/c8均0失败，但wall中位数观察增加0.91%/1.10%，不升级正式性能/无回归/跨机资格。见 [cleanup](lease-cleanup-batch-20261126.md) 与 [prepare](direct-prepare-lock-boundary-20261126.md)；剩余direct与持久共识瓶颈未闭合。

2026-11-26 rollout `rollback_in_progress` 现在能在任一 destination 已 rename 进 quarantine 后恢复：Authority 缺失时用只读 quarantine 校验（canonical manifest、engine marker、stable cut、migration stamp）并比对 durable ID；native 缺失时要求同 migration 的 quarantine manifest，并按 size/mode/SHA-256 复核 domains，`target_installed` 的 rename-before-phase 窗口验证后补写 `rollback_closed`；两者都缺失或身份不符 fail closed。仍无跨目录原子性、真实 operator drain/fence、跨物理机或掉电证据，详见 [quarantine resume](migration-rollout-quarantine-resume-20261126.md)。

2026-11-26 current `8bddbdf` Auth/Meta HashiCorp 产品 netns/veth 门禁已重新通过：Auth 普通/race 5.937s/7.625s，Meta 普通/race 13.080s/10.970s；当前纯 Go `bin/compactfs`、disk4 隔离根和自有 namespace/bridge/process 均已清理。Meta race harness 启动的 product binary 仍不是 race 构建。该结果只绑定同宿主 Linux 多进程网络，不能代替跨物理机、掉电、native/WAL 或完整 operator rollout 证据；详见 [8bddbdf netns 记录](meta-auth-hashicorp-netns-8bddbdf.md)。

2026-11-26 current `dac78fe` Auth/Meta HashiCorp 产品 netns/veth 门禁已重新通过：Auth 普通/race 6.704s/6.766s，Meta 普通/race 10.086s/11.358s；使用 disk4 隔离根和当前纯 Go `bin/compactfs`，owned namespace/bridge/process/临时目录均清理。Meta race harness 启动的 product binary 仍为纯 Go，不能写成 product binary race 资格。该结果只绑定同宿主 Linux 多进程网络，不能代替跨物理机、掉电、native/WAL 或完整 operator rollout 证据；详见 [当前 netns 记录](meta-auth-hashicorp-netns-dac78fe.md)。

2026-11-26 `migration-fence fence --evidence-file` 已能把成功 Meta/Auth authenticated response 以 0600、fsync、原子 rename 和父目录同步发布为 rollout 输入；quiesce 字段仍必须由服务 callback 提供，native drain 与跨机/掉电证据不由 CLI 生成。

2026-11-27 当前 `5264885` product ELF 重新通过 weighted Meta netns normal/race（26.857/36.046s）和 HashiCorp Meta/Auth netns normal/race（19.748/28.684s、5.204/7.895s）；三项均为 disk4 同宿主 Linux veth/netns 证据，不能覆盖跨物理机、掉电、shared-block fencing、native/WAL migration 或默认 engine switch。详见 [weighted current](meta-weighted-netns-current-5264885.md) 与 [HashiCorp current](meta-auth-hashicorp-netns-current-5264885.md)。

2026-11-27 当前 `8d619a6` HashiCorp Meta/Auth product netns/veth normal/race 通过（Meta 19.377/25.318s，Auth 5.371/7.160s），真实 race product ELF 覆盖多数派提交、少数派拒写、替代选主和重启追赶。范围仅同宿主 Linux，不覆盖跨物理机网络、掉电、native/WAL conversion 或默认 engine switch。详见 [当前 HashiCorp netns 记录](meta-auth-hashicorp-netns-current-8d619a6.md)。

2026-11-27 当前 `8d619a6` weighted Meta product netns/veth gate normal 29.012s、race product+harness 29.897s 通过；真实三 Meta/三 Data owned namespace 覆盖多数派提交、无多数拒写、旧 leader SIGKILL、替代选主和重启追赶。证据仅同宿主 Linux，不覆盖跨物理机网络、掉电、shared-block fencing 或默认 HashiCorp 切换。详见 [当前 weighted netns 记录](meta-weighted-netns-current-8d619a6.md)。

2026-11-28 MigrationRollout `fencing` resume 在重复 Fence 前重验 durable bundle 和 HashiCorp source member state；漂移时不调用 helper、phase 保持 fencing。该项只收敛本机 crash window，不改变 operator fence、WAL/native、跨机或掉电验收状态。见 [fencing preflight](migration-rollout-fence-resume-preflight-20261128.md)。

2026-11-28 当前 detached `4e75209` 的 3×(1k/10k) old/current 报告通过 18 项独立 verifier；10k write current/legacy=0.04853。该结果只绑定同宿主 single-writer durability comparison，不能覆盖 1M、多 Writer 扩展性、跨机、掉电或 HashiCorp WAL/native conversion。见 [正式对比](old-singlewriter-qualification-4e75209.md)。

2026-11-28 `090bc4a` disk4 pprof smoke 的 12/12 profile 完整且 benchmark 成功，但仅为诊断；Meta durable bbolt/Raft/RPC/JSON 仍是主要采样栈，未授正式性能资格，也没有改变 HashiCorp WAL/native、operator fence、跨机或掉电验收状态。见 [pprof 记录](multiwriter-pprof-diagnostic-20261128.md)。

2026-11-28 `4ac8947`/`1657ad3`/`ba683b2` 补齐 Authority neutral image 的三段只读边界：CPFSAIM1 payload+sidecar 以 migration/source cut、SHA、size 和 destination 绑定并 fsync/NOREPLACE 发布；prepared preflight 必须重新核验 source/destination/stamp 后才加载 artifact；live `CaptureAuthoritySnapshotImage` 复用 ViewBarrier/FSM apply serialization 捕获 stable applied prefix。三项都不生成 HashiCorp WAL、不证明 source weighted membership/quorum、不执行 operator fence，也不放宽 2+ 成员 non-empty-history gate。见 [artifact](authority-snapshot-image-artifact-20261128.md)、[preflight](authority-prepared-image-preflight-20261128.md) 和 [capture](authority-snapshot-image-capture-20261128.md)。

2026-11-28 `e64ba61` 修复 MigrationRollout 的 fencing→starting 窗口：FenceCommand exit 0 后必须有绑定当前 rollout、Authority/native IDs、durable fence/quiesced 和 freshly rechecked source cut 的 Meta/Auth evidence；缺失/错误证据保持 fencing，不调用 Start。native drain 仍只在 target_confirming 校验；这只是本机 evidence gate，不是跨机/shared-block fencing、WAL/native conversion 或掉电资格。见 [pre-start fence evidence](migration-rollout-prestart-fence-evidence-20261128.md)。

2026-11-28 `7df93fc` 为 `PrepareFreshStaticSnapshot` 增加可选 payload SHA-256：artifact bytes 在任何 identity/raft.db/snapshot/marker 写入前校验，错 digest/uppercase/非法长度不会留下 staging 文件。它只收紧 fresh staging 输入完整性，仍不转换 weighted WAL、不证明 source quorum/membership、不执行 fencing，也不放宽多成员 non-empty-history gate。见 [payload digest](hashicorp-fresh-snapshot-payload-digest-20261128.md)。

2026-11-28 `fe86eb0` 为 MigrationRollout 构造和每次外部命令执行增加 executable identity 重验；构造后 shell symlink replacement 保持 durable phase、不执行替换命令。该项是本机 argv hardening，仍不等同 exec-FD pin、跨机/shared-block fence、服务 drain 或掉电资格。见 [executable identity](migration-rollout-executable-identity-20261128.md)。

# CompactFS 分布式 Multi-Writer 验收矩阵

2026-11-26 新增 Auth HashiCorp product netns/veth gate：三个真实 `AuthServer` 子进程覆盖 follower 隔离、多数派继续提交、双 follower 丢多数派拒写、替代选主、旧 state 重启及 `Last/Committed/Applied/HeadHash` 追赶；普通/race 均 PASS。该结果只绑定同宿主 Linux 内核网络，不覆盖跨物理机、掉电、native/WAL target-state 或生产 HashiCorp rollout，详见 [Auth netns 记录](auth-hashicorp-netns-20261126.md)。

2026-11-26 rollout proof 现在必须绑定 operator 写出的 Meta/Auth/native 三份 bounded evidence 文件并由协调器重算
SHA-256；缺失、替换或摘要不符 fail closed。它只收紧 proof 输入，不证明 evidence 内容语义、三节点统一 drain、
native/WAL 转换、跨物理机网络、掉电或生产切换，详见 [binding 记录](migration-rollout-evidence-binding-20261126.md)。

2026-11-26 `6b5fe12` 的 Data inventory group commit 已在 disk4 隔离根完成 33-stage 真实多进程 smoke：
`success=true`、0 failures、owned cleanup 清零；catalog microbenchmark 的 32→1 bbolt commit 合并仍只属
单进程本机优化。该 smoke 绑定正确性和无明显回归，不把 inventory batching 写成 Data/RF3、跨物理机或正式吞吐资格，
详见 [smoke 记录](multiwriter-inventory-group-smoke-20261126.md)。

`6b5fe12` 的 Data 变更随后复跑 product HashiCorp netns/veth gate，`TestMetaHashiCorpNetworkIsolationNetNS`
在 13.766s 通过，三 Meta/三 RF3 Data 的多数派、少数派拒写、替代选主、旧 leader 重开与 tail 追赶仍通过；
owned namespace/process 清理干净。该结果仍只绑定同宿主 Linux，不升级为跨物理机、掉电、native/WAL 或生产切换资格，
详见 [netns 记录](meta-hashicorp-netns-20261126.md)。

2026-11-26 current `48992ca` 的 Authority-only/product HashiCorp netns/veth gate 已复跑
通过（1.456s/11.991s；race harness 2.671s/13.112s），三 Meta/三 RF3 Data 的多数派、少数派拒写、替代选主、旧 leader
重开追赶均有真实 namespace/veth 多进程证据；仍限同宿主 Linux，不覆盖跨物理机、掉电、
native/WAL target-state 或生产切换，详见 [当前记录](meta-hashicorp-netns-20261126.md)。

2026-11-25 current `87de481` 在 durable target-state rollout 接线后复跑真实 Linux netns/veth：Authority-only
三节点 1.45s，三 Meta/三 Data product 10.03s，均为纯 Go、disk4 隔离根，owned namespace/bridge/process 清理完成。
该结果只重绑同机 Linux 多数派/少数派/替代选主/追赶证据，不覆盖 target-state transfer、跨物理机网络、掉电或
正式生产切换。

2026-11-25 durable rollout 已把 HashiCorp source inventory/map 接入 `starting` intent：旧服务 stop/fence
后直接调用 target-state transfer，三成员 destination inventory 复核通过才执行 start；rollback proof 后先
quarantine target members，再处理 Authority/native 目录；source inventory SHA-256 绑定 durable state，变更时拒绝恢复。
隔离 fixture 覆盖 transfer 中途 start 失败、重试和
rollback，仍是逐目录操作，不提供跨目录、跨物理机、掉电或正式生产切换资格。

2026-11-25 新增 `cpfs server migration-target-state transfer|rollback` 离线 operator 入口：canonical
manifest/inventory/map 输入会复用 Authority wrapper，支持逐成员 transfer、部分发布重试和 quarantine rollback。
这只闭合命令层接线，不闭合服务 stop/fence/start、native/WAL 导入、跨目录原子性、跨物理机网络、掉电或正式
HashiCorp 生产切换资格。

2026-11-25 HashiCorp target-state transfer wrapper 已接入离线边界：从 canonical manifest/source inventory
复核三成员 state 后逐目录 staging/rehash，NOREPLACE 发布 destination inventory；显式 rollback 按 inventory
校验仍在场成员并 quarantine，支持部分发布重试。它不扩展 Authority DB executor、不转换 WAL/native、不启动
Raft、不提供跨目录、跨物理机、掉电或生产切换资格。

2026-11-25 HashiCorp rollout target preflight 已接线：`hashicorp-raft` rollout 现在必须提供 canonical
target manifest、逐成员 inventory 和目录 map；每次 resume/start/target proof 重新计算成员摘要，并把 target
migration ID/digest 绑定 durable state。该步只收紧离线证据，不复制/转换 WAL、不启动 Raft、不证明 native
切换、跨物理机、掉电或正式生产资格，HashiCorp 生产切换项目仍未完成。

2026-11-25 current `7ae727a` full HashiCorp product netns/veth gate passed in
10.17s: three Meta/three Data processes covered majority commit, minority
write rejection, replacement election and same-state catch-up. The owned
network namespaces, bridge and process state were cleaned up. This is still
same-host Linux evidence only; it does not upgrade cross-physical-host,
power-loss or production migration qualification.

2026-11-25 `7ae727a` RPC frame-size 优化后的 disk4 smoke 仍为 33 阶段、0 failure、
12/12 profile、owned 进程清零；`write-c1` 66.959 ops/s、`append-c1` 73.029、
`randomwrite-c2` 83.983。与旧 smoke 单轮差异不作收益或资格结论；最终 marshal、
HMAC、quorum、native Sync、RF3 和持久确认边界未变。

2026-11-25 `fs/cluster/rpc.go` 的 `fitsFrame` 对常见 RPC 帧消除入队前重复
JSON marshal（约 360ns/0 alloc 对比 1.08us/502B/2 alloc 微基准），特殊
转义与非法 RawMessage 回退标准库。该步保持最终 marshal/HMAC/消息上限和
所有持久、quorum、RF3 边界，仅记录诊断优化，不升级端到端性能资格。

2026-11-25 current `07f882a` Authority-only HashiCorp netns/veth gate passed
again in 1.441s (`CGO_ENABLED=0`) and 2.502s under `-race` (`CGO_ENABLED=1`),
with temporary state rooted on disk4 and owned namespaces/bridge cleaned up.
The result covers same-host Linux leader isolation, majority commit, minority
write rejection, replacement election and catch-up only; it does not upgrade
cross-physical-host, power-loss, or production migration qualification.

2026-11-25 current `e50fd9d` also drains Auth Apply during callback-scoped quiesce and resumes
durable `rollback_in_progress` intents after a rollout crash. A disk4 smoke pprof run completed
12/12 captures and found syscall/fsync plus JSON/Raft/bbolt samples as diagnostic hotspots; it is
not a performance qualification and does not justify removing Sync, quorum or RF3 confirmation.

2026-11-25 current code line `4dff148..5dfb0c0` adds a versioned
HashiCorp target-member identity manifest, validates it when present on the
fresh-bootstrap migration exception, upgrades rollout target/rollback proofs
to v2 with Meta/Auth/native drain digests, and removes an avoidable view
admission watermark-map clone. These changes preserve the fail-closed
multi-member gate; they do not complete per-node WAL/snapshot materialization
or production HashiCorp cutover. The current Authority-only and Meta/Data
product netns reruns passed (1.457s and 10.049s) but remain same-host Linux
network evidence.

2026-11-25 新增 durable operator rollout controller 及
`cpfs server migration-rollout step|rollback` CLI：每次外部 stop/fence/start/confirm/rollback argv
前持久化意图，target/rollback 要求 canonical proof，serving 前重新执行 bundle preflight。该接口让离线
切换可执行且可重启续做，但不等于生产 HashiCorp 切换；真实三节点跨物理机、服务 fence/quiesce、配置发布、
跨目录原子性和掉电证据仍未闭合。

2026-11-25 `TestMetaHashiCorpNetworkIsolationNetNS` 在当前 HEAD `b144ea2` 复跑通过（12.94s）：
真实三 Meta/三 Data 产品进程、bridge/veth 隔离、少数派拒写、替代选主和同 state 追赶均重现；
Authority-only `TestAuthorityHashiCorpNetNSMajorityIsolation` 在此前 clean `5cccb9d` 通过（1.397s，race 2.516s）。
证据仍只属于同机 Linux network namespace，不升级跨物理机、掉电或生产迁移资格。

2026-11-25 当前 HEAD `9694af8` 完成真实 2×(1k,10k) old/current c=1 短矩阵：生产者
`status=pass`、4 对 fresh volume、0 errors，原始报告 SHA `0df0c568…7045`；current
write/append/random-write 约 66–82 ops/s，p50 约 12–15ms。由于本次 producer 以
`--allow-nondetached` 运行，独立 verifier 明确以 `current source must be detached`
拒绝，故不升级第 2/19 项正式资格；完整 3×(1k,10k,100k) 仍不是本步结论。详见
[短矩阵记录](old-singlewriter-short-20261125.md)。

2026-11-24 小写写路径增量（隔离 `perf/write-profile`，基准 `b54ebfd`）：`184b2a1` 让 60s CPU profile 从首个 small-write stage 触发；`d3f004a` 把 `CreateFile` 初始 size 并入 `Namespace.CreateSized` 的 inode/dentry 事务，删除 create 后的第二次 size metadata transaction；`afe280c`/`ea4d14f` 把 quota reservation 前移到名字发布前，并以 `quotaSync` 隔离 create admission/publication 与全局 reconcile。真实 1 Gateway + 1 Auth + 3 weighted Meta + 3 RF3 Local Data 的 2,000×256 B `CreateData+WriteAt+Sync(true)+Close` 静默 A/B：c=1 50.314→55.231 ops/s（+9.77%，P50 19,957→18,076µs），c=8 57.233→63.421 ops/s（+10.81%，P50 136,240→123,397µs）；均 0 failure/0 error，c=1 RF3 4,000 个新增对象路径在三个 Data 根的逐对象 SHA-256 一致。Profile 仍显示 Authority 的双 `storeEntry` + `applyEntry` bbolt 提交、Raft log、JSON RPC/frame 与 RF3 publish 等待；没有 comparator/group commit，也没有解决普通 Write 的既有 `Grow`/陈旧 `Reconcile` 窗口。本项只升级第 21/22 项的 profile/门禁记录，不升级第 18/19 项正式性能资格。详见[小写 profile 报告](multiwriter-smallwrite-write-profile.md)。

2026-11-24 后续增量（只登记代码/回归证据，不升级吞吐或跨节点故障结论）：`ed7da1f`/`34a57cb` 把 `remove` 与 `unlink` 的真实 core 提交和 idle `CloseLocal` 移出 `Server.mu`；`a8e132b`/`eda42d9` 完成 `rename_entry`（含 Exchange 单次 close、源 Sync 持锁到提交）与 inode 路径 `rename` 的状态锁边界；四者都有真实 WebSocket+bbolt+Local 阻塞/取消/Quiesce/EIO 重试/CAS 冲突回归和负控。`fa15c61` 给 Authority 根目录增加 canonical `authority-engine.json` 与双向 engine 所有权拒绝；`280d33e` 让 HashiCorp Raft 通过 `Authority.RaftFSMHooks()` 驱动既有状态机，含持久 raft 水位、幂等重放、快照/恢复顺序门禁；`f0cc6cc` 提供 mutual-TLS `raft.StreamLayer`，把 cluster/group/generation/epoch 与静态成员叶证书指纹绑定，并有真实三子进程选主/leader `SIGKILL`/非成员 intruder 拒绝；新增 `cmd/server` 显式 opt-in gate 进一步用真实三份 `MetaServer.Run` 验证 mTLS 选主、文件提交、少数派拒写和旧节点恢复；`6cdf1a1` 增加 operator-owned native bundle 的停机文件锁/SHA/原子 staging/quarantine 证据。生产 Meta/Auth 默认仍是 weighted 引擎，HashiCorp 尚无 native 逻辑快照切换、成员变更和切换演练。`/data1` round f 另回收 7.66 GiB、21,211 inode，只迁移已停止的旧测试根，活动负载未动。

日期：2026-11-24。静态审计基线曾是 `21855b8`；strict 远端双 FUSE 矩阵绑定 clean `ef98deb`（tree `179a9ef`），old/current 非合格资格记录绑定 clean `8f8c9b6`。RAID/EC 八布局真实矩阵绑定 clean `9c9b16d`（tree `ed40b63`），二叉树核对其后的 `a60a771`、`b1d684d`、`95d8585` 只改 `fs/cluster/files`、文档和笔记，没有改 Array/backend/chunk/runner 产品路径。本矩阵只记录源码、自动化回归、真实产品进程报告和已归档原始 JSON 能支持的结论；运行中的任务不计为通过。`2f211af` cap1m 绑定其当时源码；两物理主机 Multi-Writer 功能报告绑定干净 clone `34ff102`。这些是不同运行，不能互相回填为性能、扩展性或 current-HEAD 峰值。最终签收仍须从当前干净提交重新构建并复跑门禁。正式 old/current 3×3 已完成，但独立 verifier 返回 `INCOMPLETE`：r2 n=10000、r3 n=1000、r3 n=100000 三个整秒边界无法证明配对顺序，且 producer 未发布 coordinator SHA/argv；不升级第 2/19 项。current HEAD 的百万级报告和最终 test/vet/race/build 也均未完成。

`e903556` 曾把 volume/heartbeat、namespace/inode 只读、xattr 读、readdir 和已绑定 file.stat 的会话准入缩为短锁，并在锁外执行；后续修复了其 Stat 临时引用与最终关闭的竞争，也外移了部分句柄数据和计划的慢路径。句柄关闭、direct、Store/Raft 和 Quiesce 仍有全局串行边界。`74ea2fe` 已把 authority Gate 等待移出 `s.mu`。这些只是并发安全基础，尚无干净隔离的吞吐 A/B；详见[锁审计](server-handle-lock-audit-20261123.md)与[只读并发](server-read-concurrency-20261123.md)。现行共识仍是自维护 weighted Raft，不是已验证的 HashiCorp/etcd 成熟引擎；原地替换与无损升级不可行，必须新增版本化的 fresh equal-weight/single-voter 模式并完成离线迁移，详见[Raft 成熟性审计](raft-engine-maturity-audit-20261123.md)。

当前 `file.setattr/truncate/discard/sync/flush/fsync` 也已在短锁 admission 后释放 `s.mu` 执行，目标全包普通/race、vet 与 Pure Go build 通过；不同 inode 不再是该组操作的全局串行点，但 plan/direct/close/sync/命名与 Store/Raft 仍保留原门禁，且尚无正式 before/after。详见[handle-data 并发](server-file-operation-concurrency-20261123.md)。

兼容 HTTP 的 `read.plan/write.plan` 已进一步缩小状态锁，使用 pending 容量、session epoch 和签票后句柄/活动 lease/期限复核；同一进程内成功建立 direct lease 后，旧 HTTP 写计划也按本地代次拒绝，独立 writer 子进程与三 Local Data 的正常重开测试已覆盖该顺序。此代次非持久，HTTP 后台元数据提交未继承持久 lease admission，不能声称跨 leader durable fencing。direct/close/全局 sync/命名和 Store/Raft 仍按原门禁；既有受控阻塞诊断不是正式吞吐 A/B。详见[传输计划并发](server-transfer-plan-concurrency-20261123.md)和[HTTP 写代次](server-http-write-epoch-20261123.md)。

`getattr/file.stat` 与最后句柄关闭的临时引用误计已修复：共享 Stat 只在文件锁下执行，真实最后关闭和零引用清理不会因读引用跳过 `Close/Release/CloseLocal`。受控失败/并发回归及真实 HTTP/RPC + Local 重开覆盖了该边界；close 在状态锁内等待文件锁仍不可取消。条件同 inode rename 的独立自锁现已修复，且仍执行最终事务 CAS，见[回归](server-rename-same-inode-20261123.md)；详见[Stat 生命周期](server-stat-lifecycle-20261123.md)。

`ef98deb` 的 clean detached source 已完成真实串行 strict 双 FUSE 缓存一致性矩阵：独立 Gateway/Auth、三 Meta voter、三 RF3 Data，direct 与 proxy 两套真实挂载；49/49 required checks PASS、1 observational、0 failure，覆盖旧 FD 的外部写/truncate/扩展、rename/unlink/同名重建、双 writer append、不同窗口与重叠窗口，source/binary/harness SHA 前后绑定、cleanup 和 `/cpfs` 不变均有原始 JSON。该证据只升级第 14 项的 strict TTL0 路径，不覆盖正 TTL、本地 cached FUSE、Afero/NBD 外部页失效、跨主机或物理故障；详见[缓存矩阵](multiwriter-cache-consistency-20261123.md)。

2026-11-24 Array 提交记录补充两项 current-HEAD 证据：①不同 tombstone representation 并存时，Get/Stat/List/Repair/Put/PutImmutable/Delete 全部 fail closed 且不改成员对象，相同部分 Delete tombstone 仍收敛 `ErrNotFound`（真实 Local 全成员顺序矩阵）；②RAID1/RAID5 独立子进程在 primary record 发布、replica 间和 shard Delete 间被 `SIGKILL`，重开后 owner marker 阻止写入、分叉记录不被自动选择，只有停写后人工选择完整代次并显式发布才能 Repair。它们升级第 12 项的 fail-closed 与崩溃后离线恢复，不改变“无 generation/epoch、物理掉电与在线 takeover 未证”的边界；见[记录](array-record-ordering-fail-closed-20261123.md)。

兼容 HTTP 写计划的 410 现在映射为 `errors.Join(syscall.ESTALE, ...)`，上层可把已撤销的陈旧写与普通 HTTP 错误区分；仍不自动重试，也不改变该项非持久、非跨 leader 的结论。真实独立 writer 子进程的半包竞争、后端 Sync 与重开读回仍只覆盖单 Meta/三 Local Data。

`e67b933` 补齐 Authority 块层 `drop-writes-crash-reset` 的 sentinel/fault 效力与 reset 派生证明，Python 67 项和两个 dry-run 通过；真实 loop/dm/ext4 四格矩阵仍未执行。因此第 15/16 项不因该静态门禁升级，Authority/Raft WAL 块层注入继续保持“待真实运行”。详见[证明门禁](authority-block-fsync-proof-20261123.md)。

2026-11-23 旧单 Writer/当前分布式 c=1 的 n=1000 单轮[同机对比 smoke](old-singlewriter-smoke-a896.md)已 PASS；正式 3×3 也已实际完成，但独立 verifier 结论为 **`INCOMPLETE`**：18 份 raw 的 SHA 链、逐 stage 数值重建、抽样读回和清理检查通过，r2 n=10000、r3 n=1000、r3 n=100000 三个整秒时间边界无法证明 legacy/current 配对顺序，且 producer 未发布 coordinator SHA/argv。生产者自述 PASS 不构成资格，本矩阵仍不升级第 2 项单机不回归或第 19 项多 Writer 扩展性，也不引用任何正式旧/当前性能数值。旧侧是精确 `f761ef6` 的 Native Afero/bbolt/Local 单进程，当前侧是三 Meta Raft voter/三 RF3 Data 的单 SDK writer；`c=1` 不能被改称旧实现。证据边界见[非合格资格](old-singlewriter-formal-3x3-incomplete-20261123.md)。

`98a6f1c` 的干净 worktree 已完成三节点 local-only 三轮真实回归，覆盖 open-handle rename/unlink、多数派与全链路切断、恢复收敛、active Meta SIGKILL、重启、authority-only 丢失和 RF3 repair；三轮 `success=true` 且清理干净。该结果升级第 6/10/16 项的进程故障功能证据，但不覆盖物理掉电、RAID/EC、跨物理机或正式性能。

`eed2ad4` 增加默认关闭的 loopback-only Meta/Data pprof 诊断（`--pprof-listen` / TOML `[meta].pprof_listen`、`[data].pprof_listen`），只接受字面回环地址，使用独立 listener 与白名单路由，不并入业务 mux；无认证，仅限本机受控维护。它不构成性能证据；正式数据写路径 profile 仍须在最新源码的真实集群上显式启用后采集。

`f97823c` 已从 clean detached source 完成新的独立 1M 空文件 cap1m：51m22s、`success=true`、110 个 owned 进程清理干净，独立验证 51 checks 全通过。seed/lookup/stat 各 1,000,000 次均为零错误，c=1 list 1,000,000 entries 的 sidecar 非零、全局唯一且严格递增。结果为 451.780 seed ops/s、3,644.662 lookup ops/s、1,829.388 stat ops/s、71,921 entries/s list。该结果只绑定 `f97823c`，是 namespace 基数而非数据量，且不覆盖 RAID/EC、崩溃恢复、旧版单 Writer 或跨物理机。详见[资格报告](multiwriter-cap1m-f97823c-qualification.md)与[精简 JSON](multiwriter-cap1m-f97823c-qualification.json)。

`bd163ca` 已完成此前一次独立 1M 空文件 cap1m：50m59s、`success=true`、110 个 owned 进程清理干净；seed/lookup/stat 各 1,000,000 次均为零错误，c=1 list 1,000,000 entries 的 sidecar 非零、全局唯一且严格递增。结果为 454.88 seed ops/s、3,706.0 lookup ops/s、1,840.7 stat ops/s、72,230.4 entries/s。该结果只绑定 clean detached `bd163ca`，是 namespace 基数而非数据量，且不覆盖 RAID/EC、崩溃恢复或跨物理机。

`766eae3` 产品在 clean harness `38ea61f` 上完成 RAID0/1/5/6/10/50/60/EC 八布局真实多进程矩阵：每布局 4 个 helper 子进程同 gate 写不同对象，最终 86 个逻辑对象、117,747,172 bytes 精确 SHA 读回；同 key/同 partial-final-stripe 几何竞争均 fail closed，丢成员、Repair/删除边界、chunk 去重/SIGKILL marker 和 EC FUSE 操作重叠通过。产品没有共享 partial stripe 原位更新，矩阵明确记为不支持。详见[并发证据](multiwriter-arrays-concurrency-766eae3.md)与[精简 JSON](multiwriter-arrays-concurrency-766eae3.json)。该结果仍是同盘 Local 目录成员，不是物理盘、跨机、旧 Writer/Afero、S3 或吞吐结论。

`ea1a7c6` 的干净 worktree 已完成 QEMU VM 三轮真实硬复位：每轮确认 Native+Local 写后，精确复核 QEMU 身份并 `SIGKILL`，同一 qcow2 overlay 冷启动后由产品 `format` 和 helper 校验完整 payload、元数据、rename 和二次重开；3/3 轮 `success=true`、`failures=[]`、`cleanup.safe=true`、六个 QEMU 代次停止。该结果只升级第 16 项的 VM guest 进程硬复位功能证据，不证明物理市电/宿主重启、torn write、控制器缓存重排、Raft Authority/WAL 崩溃恢复或跨机。

`6c64cc1` 的干净 worktree 已完成 Native checkpoint 块层六次真实 PASS：`fsync-error` 3/3、`drop-writes-crash-reset` 3/3，六份报告均 `success=true`、`cleanup_safe=true`、`errors=[]`、`cleanup_errors=[]`，相同测试 ELF、boot ID、kernel、Go 和空设备终态均有原始 report/`commands.jsonl` SHA 绑定。该结果补充第 15/16/20/21/24 项的 Native checkpoint 目录 fsync EIO、fail-closed、`SIGKILL` 加自有块栈重建证据；不证明物理掉电、kernel crash、torn write、设备/控制器缓存重排、真实重启或 Raft Authority/WAL，也不代表全仓 test/vet/build 通过。

状态含义：

- **真实**：有本机真实多进程/网络/产品二进制证据。
- **实现，证据部分**：实现已接通，但当前版本、故障矩阵或物理节点覆盖不足。
- **待证**：只有单元/集成测试、旧版本结果或正在运行的任务。
- **明确边界**：文档已限制能力范围，不能外推为任务要求。

| # | 验收项 | 状态 | 当前证据 | 未闭合部分 |
|---:|---|---|---|---|
| 1 | Pure Go、`CGO_ENABLED=0` 构建 | 实现，证据部分 | 根 `AGENTS.md` 的统一 test/vet/build 门禁；当前提交历史持续使用纯 Go 构建 | lease ratchet 与块层 harness 合入后的全仓 test/vet/build 尚待最终串行运行 |
| 2 | 单机模式不回归 | 实现，证据部分 | 本地FUSE/native/Afero既有回归；[dcdfbae正式3×2对比](old-singlewriter-dcdfbae-qualification-20261126.md)通过来源/数值/清理资格，历史3×3 INCOMPLETE保留 | 正式对比显示明显吞吐差距，不能宣称性能不回归；全部兼容挂载及同干净提交门禁仍需按路径复验 |
| 3 | 同机多进程 Multi-Writer | 真实 | [暂停 writer 与 Fence](multiwriter-delayed-writer-validation.md)的10项检查；[Quorum 验证](multiwriter-quorum-validation.md)的真实 Meta/Data 故障；[不同窗口写](multiwriter-window-validation.md) | 已充分覆盖同机逻辑节点；正式性能矩阵仍待补 |
| 4 | 多节点 Multi-Writer | 真实（单次两物理主机功能） | `34ff102` 的[两机 PASS 报告](multiwriter-crosshost-validation.md)：不同 boot ID、同 inode 两个 1 MiB 窗口、两 host append、远端精确 revoke ESTALE、Meta SIGKILL 后 fence 前进/旧 writer 不发布/新 writer 可写、恢复后四路读回 | 单次功能运行，不是吞吐基准；未做受控任意跨机网络分区、跨机 direct、物理掉电或全部 leader/Data/Auth 故障组合 |
| 5 | 分布式元数据一致 | 真实 | namespace/placement/writerlease 共用 [Authority](../fs/cluster/authority/weighted_authority.go)；[Raft 快照验证](raft-snapshot-validation.md)；显式 HashiCorp 的 `cmd/server` mTLS/选主/少数派拒写 gate；[独立进程 HashiCorp relay gate](meta-hashicorp-process-network-20261125.md)，含同 state/relay 重启后的 native domain 重建与 tail 追赶；[产品 netns/veth gate](meta-hashicorp-netns-20261125.md)，实际 bridge/veth 隔离三份 Meta/Data 进程 | 活动 Store hot swap、在线成员变更与自动日志压缩不在已验收范围；生产默认仍是仓库既有自维护加权 `utils/raft`，HashiCorp gate 的 HTTP 控制面保持直连，relay/netns 证据都不能代替 native 迁移、跨物理机升级或掉电证明 |
| 6 | Raft 选主 | 真实 | [Quorum 验证](multiwriter-quorum-validation.md)的多数分区、无多数拒绝、SIGKILL 选主；[两机 SIGKILL/FenceAll](multiwriter-crosshost-validation.md)；[快照安装](raft-snapshot-validation.md)；[98a6f1c local-only 三轮](multiwriter-weighted-cluster-98a6f1c.md)每轮全断网恢复后单一 active leader，再 SIGKILL 并自动选出替代者，三轮 leader 分别为 meta-2/meta-1/meta-3；[产品 netns/veth gate](meta-hashicorp-netns-20261125.md)覆盖真实 veth down/up、替代选主与同 state 追赶 | 两机运行的实际 killed leader 与 replacement 都在本机；远端 leader、任意非 relay 分区、全部恢复路径和长期压力仍待证 |
| 7 | Lease 与旧 Writer Fencing | 真实 | [Writer Lease 验证](multiwriter-lease-validation.md)：提交门禁、精确撤销、ESTALE、epoch/fence；[暂停 writer](multiwriter-delayed-writer-validation.md) | 上传 heartbeat、跨 leader 物理 GC、真实 OS 改钟和 Manager 重启后的严格 TTL 尚未闭合 |
| 8 | 同文件并发无 Lost Update | 真实（不同范围） | [不同窗口](multiwriter-window-validation.md)两个独立 writer 逆序提交仍保留两窗口；[原子追加](multiwriter-append-validation.md) | 重叠范围按 lease 确定性拒绝，不提供并发读改写合并；当前证据主要为 raw/固定窗口 |
| 9 | CAS | 实现，证据部分 | [路径项 CAS](entry-version-cas.md)：`EntryVersion`/`RenameEntryCAS`/`UnlinkEntryCAS`，真实两客户端一 winner；benchmark harness 已增加两进程竞争 | token 是完整 dentry image 的 SHA-256，不是单调 revision；无整文件正文 CAS、持久 idempotency 与 lost-reply exactly-once |
| 10 | Rename/Delete 原子 | 真实（local-only 三轮） | [路径项 CAS](entry-version-cas.md)、[开放句柄 unlink/orphan](../fs/cluster/files/unlink_kind_test.go)、真实 FUSE 删除共享对象回归；[98a6f1c local-only 三轮](multiwriter-weighted-cluster-98a6f1c.md)由独立 SDK 进程持句柄跨真实三 voter/RF3 rename/unlink，核对同 inode、Nlink 1→0、正文和 close；活跃 writer 持窗口时另行验证 truncate 拒绝 | 活跃 writer 与 open handle 同路径重叠、跨机 rename/unlink 和任意故障组合仍未形成完整矩阵 |
| 11 | Chunk Mapping 一致 | 真实（两物理主机 RF3，单次功能） | `direct.publish` 要求三 Data 持久 receipt，随后 Meta CAS/同步；[两机报告](multiwriter-crosshost-validation.md)验证两台本机 Data 加一台远端 Data 的 RF3 字节路径与恢复；[窗口验证](multiwriter-window-validation.md)与[Quorum 验证](multiwriter-quorum-validation.md) | 条件对象存储、全部 Data 故障/修复组合、物理掉电和长期 durability 仍待补 |
| 12 | RAID/EC 多 Writer 安全 | 真实（八布局功能矩阵；绑定 `9c9b16d`，其后 Array 产品路径无 diff） | 当前证据：[RAID/EC 八布局验收](raid-ec-current-head-9c9b16d-acceptance.md)和[JSON](raid-ec-current-head-9c9b16d-acceptance.json)：clean detached `9c9b16d`/tree `ed40b63`，runner `status=pass`、8/8 layout、86 objects/117,747,172 bytes 全 SHA 读回、EC FUSE+direct 重叠 4 objects、0 残留进程/挂载；覆盖不同对象并发、同 key 唯一 winner、partial final stripe、丢成员 fail closed、repair 中写/读、1/2-shard 降级读回、RAID5/EC gzip/zstd dedup 和 SIGKILL owner marker 清理。历史 `766eae3` 矩阵、[锁验证](array-multiwriter-lock-validation.md)与[d23299d 单 Writer 回归](multiwriter-arrays-nine-layout-d23299d.md)保留为演进/底层证据 | 该 run 不是当前 HEAD 重跑；“当前可用”依据是 `9c9b16d..95d8585` 对 `fs/backend`、`fs/chunk`、`fs/core`、array runner/helper 的 diff 为空，Array 或格式路径一旦再变必须重跑。共享 partial stripe 原位更新明确 unsupported；未确认写失败且成员缺失时 degraded read 仍可能看到已发布 payload，需要 generation/epoch fencing。repair 仅覆盖单成员丢失；压缩/去重仅 RAID5/EC；members 是同宿主 Local 目录，不含物理盘/控制器/掉电/torn write、跨机、S3、旧 Writer/Afero 或在线 TTL takeover；metadata backup 关闭，EC FUSE+direct 只覆盖 4 objects |
| 13 | 压缩与去重不回归 | 真实（三 codec 单次功能） | [DataVolume 功能验证](data-volume-validation-20261118.md)真实多进程去重；[d23299d 三 codec 报告](multiwriter-gateway-three-codec-d23299d.md)：raw/gzip/zstd 各一次，两个 FUSE 客户端重复写后三 Data objects/bytes 不变，删除首引用后另一挂载完整读回 | 仅 4 MiB 单数据集、单机 loopback；未覆盖大文件、压缩 CPU 饱和、并发 miss/winner 压力和跨物理机 |
| 14 | 缓存一致 | 真实（strict 远端双 FUSE；其余边界未闭合） | clean `ef98deb` 的[缓存矩阵](multiwriter-cache-consistency-20261123.md)：62 operations、40 commands、49/49 required checks PASS；两个独立 strict FUSE helper 覆盖旧 FD 的外部写/truncate/扩展、rename/unlink/同名重建、原子 append、不同/重叠窗口，完整文件 SHA 与稳定 stat，cleanup 无残留；[客户端元数据缓存](metadata-client-cache.md)默认 TTL=0/strict | 仅单机 loopback、TTL0、关闭 kernel metadata cache；正 TTL 与内核租约可叠加近 2×TTL，在途/eventual 响应可能更久，已发出的 attr/dentry 租约不能撤回；本地 cached FUSE 与另一导出/挂载、Afero/NBD 外部 writer、多主机 NBD 仍无页失效协议；不是吞吐基准 |
| 15 | Backend Durable | 真实（API 边界） | RF3 durable receipts → placement publish → metadata commit/sync；NBD FLUSH/FUA 走共享 `Sync`；[6c64cc1 Native checkpoint 块层六次](native-block-fsync-fault-validation-20261123.md)观察真实目录 fsync EIO，以及 `drop_writes` 成功返回后的 payload 丢失 | API 成功返回不等于物理介质/易失缓存掉电保证；Native 证据只覆盖同宿主、同 backing 的 checkpoint 目录边界和受控块栈重建，不覆盖物理掉电、torn write 或缓存重排 |
| 16 | 崩溃恢复 | 真实（进程故障 + VM guest 硬复位 + Native 块层故障） | Meta SIGKILL/重选/读回、InstallSnapshot、自动重开、WAL compaction 两个 SIGKILL 窗口；[两机 PASS](multiwriter-crosshost-validation.md)另覆盖本轮 Meta SIGKILL/FenceAll、Meta 重启、远端 authority-only 丢失恢复和 spare Data repair 后四路读回；[98a6f1c local-only 三轮](multiwriter-weighted-cluster-98a6f1c.md)在完整切断恢复后 SIGKILL active Meta，新 leader 提交读回并在被告知 Meta 重启、authority-only 丢失和 Data repair 后恢复；[ea1a7c6 QEMU 三轮](vm-hardreset-ea1a7c6.md)对确认的 Native+Local 写复核 QEMU 身份后 `SIGKILL`，用同一 overlay 冷启动并验证产品 format、完整 payload SHA、inode/size/mode/kind、rename 和二次重开；[6c64cc1 Native 块层六次](native-block-fsync-fault-validation-20261123.md)覆盖 checkpoint 目录 fsync EIO/poison，以及 `drop_writes` 后 `SIGKILL`、卸载和同 backing 换 loop/dm/ext4 的冷重开；[e67b933 Authority runner 静态 proof](authority-block-fsync-proof-20261123.md)新增 fault 前 sentinel、fault 效力、普通卸载与派生 reset 门禁 | 仍不是物理市电掉电、宿主重启、torn write 或控制器缓存重排；QEMU 和 Native 块层验证的宿主、页缓存均存活。Native 只覆盖 checkpoint 目录，不覆盖 Raft Authority/WAL、`publishSnapshot`、其他 metadata fsync 点、分布式 RF3 或跨机；Authority/Raft 的真实 loop/dm/ext4 四格矩阵仍未执行，静态 67 项不能替代；两机单次运行未覆盖全部 leader 恢复路径、Meta/Data 故障组合或 Auth crash/HA |
| 17 | Native/Afero/FUSE/NBD 兼容 | 真实（NBD 单主机功能） | Native+Afero+FUSE 的真实追加、CAS、窗口与导出回归；[46781d8 真实 /dev/nbd0](nbd-real-device-34787775.md)：四个独立进程写 64 MiB，fsync/syncfs/FLUSH/fstrim、只读冷重挂、e2fsck 和完整 SHA 均通过，设备终态空闲 | NBD 只覆盖单主机 Local backend；多主机共享块盘 fencing、物理掉电/控制器缓存、长期压力和吞吐仍未证明 |
| 18 | 百万级真实基准 | 1M 为 `f97823c` 真实（当前最新 1M）；100k evidence 为 `34ff102` 真实；dcdfbae old/current 3×2合格 | `f97823c` 的[cap1m 资格](multiwriter-cap1m-f97823c-qualification.md)及[精简 JSON](multiwriter-cap1m-f97823c-qualification.json)：clean detached source、1M 空普通文件/0 目录、c=32 seed/lookup/stat 各 1M 零错误、c=1 list 1M 且 sidecar 非零/全局唯一/严格递增；451.780 seed ops/s、3,644.662 lookup ops/s、1,829.388 stat ops/s、71,921 entries/s list；独立验证 51 checks；`bd163ca`、`2f211af` 与 `dca050b` 历史资格保留；`34ff102` 的 [evidence 资格](multiwriter-evidence-34ff102-qualification.md)：326 stages、100k 文件、成功退出；[old/current 正式 3×3](old-singlewriter-formal-3x3-incomplete-20261123.md) 完成且 raw SHA/数值链通过，但 verifier 为 `INCOMPLETE`；[dcdfbae正式3×2](old-singlewriter-dcdfbae-qualification-20261126.md)的12 raw/22聚合严格资格PASS | cap1m 只绑定 `f97823c` 的 metadata 基数；seed 为 setup-only，共享主机 loopback，不是隔离峰值；1M mutation/open、RAID/EC、崩溃恢复和跨物理主机吞吐不由该报告覆盖；old/current 3×3 的三个整秒配对边界和缺失 coordinator provenance 使其不能提供正式性能对照，也没有 1M comparison |
| 19 | 多 Writer 扩展性数据 | 真实（`34ff102` evidence，观测非因果；inventory A/B 中性；dcdfbae old/current c=1 3×2合格） | [evidence 资格](multiwriter-evidence-34ff102-qualification.md)：1k/10k 全并发；100k lookup/stat/list/open 为 c=1/32，create/delete/rename/random read 仅 c=32；10k 的 c=1→c=32 观测比值 create 1.05×、rename 1.07×、delete 1.07×、write 1.19×、append 1.07×、random read 1.46×、random write 1.25×、list 3.93×；write 约 58 ops/s、3.6 MiB/s，append 约 63 ops/s；[inventory A/B](multiwriter-data-put-inventory-ab.md) 三轮真实 smoke 的 data median 变化仅 -1.94%～+0.88%，明确未证明吞吐收益；[old/current 3×3](old-singlewriter-formal-3x3-incomplete-20261123.md) raw 实际跑完但 verifier `INCOMPLETE` | cell 按并发升序各执行一次并复用热数据，不能称纯并发加速；[dcdfbae旧/current 3×2](old-singlewriter-dcdfbae-qualification-20261126.md)已合格，但仅c=1，10k write91.898 vs2250.352 ops/s，不能证明多Writer扩展性；old/current 的 100k 诊断中位数不进入资格；数据写吞吐明显是下一阶段 pprof 优化对象 |
| 20 | 测试环境可复现 | 真实，部分待补 | [实际环境](multiwriter-environment.md)、固定动态端口/隔离目录/所有权校验/清理规则；[两机报告](multiwriter-crosshost-validation.md)记录双 host/boot、kernel、binary/runner/helper SHA、work root 和原始 report/log SHA；[Native 块层六次](native-block-fsync-fault-validation-20261123.md)绑定干净 source、测试 ELF/runner、boot ID/kernel/Go、六个 report 与 `commands.jsonl` SHA 和设备终态 | dcdfbae正式c=1 3×2已绑定clean源码/ELF/严格runtime清理；全部兼容与多Writer性能复验仍待补；Native 六次只覆盖同一 kernel/宿主，不能外推为物理故障或真实重启 |
| 21 | 文档与研发记忆 | 实现，持续收敛 | 分层 `AGENTS.md`、`codemap/`、`.agents/note/{CURRENT,NEXT,ISSUES}.md`；f978 cap1m、evidence、两机 PASS 和 Native 块层六次 PASS 的 Markdown、精简索引及原始 artifact SHA 均已回填 | dcdfbae正式3×2对照及本步全仓test/vet/build已回填；吞吐优化、全部兼容与最终整体签收仍未闭合 |
| 22 | Git 历史清晰 | 真实 | 每个独立修复/验证有独立 commit；本轮 lease ratchet 为 `133eefe` | 最终干净 worktree、最新门禁和最终报告 commit 尚待完成 |
| 23 | 无已知严重数据一致性问题 | 不能签收 | 已有锁、fencing、CAS、候选校验和 fail-closed 修复 | ISSUES 仍记录旧 Writer/Afero 绕过、无在线 Array takeover、有界陈旧缓存、跨重启时钟等边界 |
| 24 | 未完成能力明确标记 | 真实 | 本矩阵与 [ISSUES](../.agents/note/ISSUES.md)逐项列出能力边界；Native 块层文档明确区分 fsync EIO、`drop_writes` payload 丢失与物理掉电/torn write；f978 cap1m 明确是 metadata 基数而非数据量；[old/current 3×3](old-singlewriter-formal-3x3-incomplete-20261123.md)明确 verifier `INCOMPLETE`，不把 producer PASS 文案当资格 | dcdfbae声明3×2旧/current已合格且性能差距明确；继续数据写优化、兼容与完整rollout验收；old/current 诊断数值、Native 六次、evidence 与两机 PASS 均不是全部故障组合或物理掉电证据 |

## 2026-11-24 current-HEAD 1M 复测（`709218d`）

clean detached `709218debca4916d73b470385917202c41bae884`、单共享宿主 loopback、1 Gateway + 1 Auth + 3 Meta voter + 3 RF3 Local Data，运行 53m47s、`success=true`，拥有 110 个进程且 `still_running_owned=[]`、8 个动态端口全部释放：

| Stage | 并发 | 操作 | 失败 | 速率 | P50 / P95 / P99 |
|---|---:|---:|---:|---:|---|
| Seed（setup-only） | 32 | 1,000,000 files | 0 | 429.873 files/s | 73,739 / 83,043 / 103,253 µs |
| Lookup | 32 | 1,000,000 | 0 | 3,559.473 ops/s | 9,039 / 9,784 / 10,590 µs |
| Stat | 32 | 1,000,000 | 0 | 1,761.788 ops/s | 18,437 / 19,566 / 21,179 µs |
| List | 1 | 1,000,000 entries（3,908 页） | 0 | 72,250 entries/s | 3,564 / 3,708 / 4,520 µs/page |

同 inode 两个独立进程各写 16 MiB 不同范围、第三方 SHA-256 校验通过。1M 是 **namespace cardinality**（零字节普通文件），不是 1M 字节或 1M 数据对象；seed 是 setup-only，不含 1M write/append/sync/chunk/snapshot/open，也不含 RAID/EC、SIGKILL/分区/掉电或旧单 Writer 对照。独立 auditor 20 项检查 `status=pass`（stock verifier 只支持 evidence profile，故本次为 run-specific 只读 auditor）。二进制无 `vcs.revision` stamp（linked worktree），provenance 依赖同 tree 重建二进制逐字节相同。详见[资格报告](multiwriter-cap1m-709218d-qualification.md)与[精简 JSON](multiwriter-cap1m-709218d-qualification.json)。

## 最终门禁（`916459d`，2026-11-24）

- `CGO_ENABLED=0 GOWORK=off go test -p=2 -count=1 ./...` → `EXIT=0`，54 个包 `ok`、10 个无测试文件、0 FAIL。
- `CGO_ENABLED=0 GOWORK=off go vet ./...`、`go build -trimpath -o bin/compactfs .` 均通过（本机二进制 SHA-256 前缀 `406503f92cbdbd15`）。
- `CGO_ENABLED=1 GOWORK=off go test -race -count=1 ./fs/cluster/files ./fs/cluster/authority ./utils/hashicorpraft ./fs/meta ./fs/core ./fs/replica` 全部 `ok`（30.056s / 25.005s / 6.529s / 18.385s / 11.114s / 10.109s）。
- 期间修掉 `TestCreateDataCancellationRecovers`/`TestRemoveCancellationRecovers` 对异步 cancel frame 的时序假设（`492b1c6`）：先等待已准入 mutation 排空，再覆盖“frame 丢失后仍原子完成”的分支。该修复不改变产品语义——客户端取消仍是 best-effort，服务端已提交的 create 句柄归 session 所有，直至 `session.close` 回收。

## 旧单 Writer / 分布式 c=1 对比（`709218d`，非资格）

1 轮 × `n={1000,10000}`、256 B data / 64 B append：current write 55.3/54.1 ops/s、append 56.1/56.8、random write 65.0/65.9、create 473.3/438.1、open 749.2/703.8、stat 1247.2/1303.7、list 67149/74505 entries/s；legacy 同项分别为 2444.6/2334.8、1936.0/1908.5、2025.7/1910.2、16263.7/14222.5、545715/519523、943605/920289、3.6M/3.4M。仓库自带正式 verifier 要求 3 轮 × 1k/10k/100k 且固定 `8f8c9b6`，因此直接拒绝本轮；本记录是真实、可复算但**非正式资格**的对比，比率主要反映“单机无网络无 RF3 的 legacy”与“3 Meta Raft + RF3 网络提交”的路径形状，不是算法 speedup。current 侧前约 8 分钟与一次仓库门禁有 CPU 重叠，已在该报告披露；写类 54–66 ops/s 与 `34ff102` evidence 的 53–63 同量级，瓶颈稳定在 RF3 + 单 Raft group 提交。详见[对比记录](old-singlewriter-comparison-709218d.md)。

## 最短收口顺序

1. `98a6f1c` 的三节点 local-only 三轮已 PASS，cleanup、open-handle、全断网恢复和 SIGKILL leader 已回填；后续代码变化触及这些路径时必须从新干净提交重跑，不能回填本轮结果。
2. gateway raw/gzip/zstd 已在 `d23299d` 三次 PASS；真实 NBD 已由干净 `46781d8` 完成 `/dev/nbd0` PASS（单主机 Local、四个独立进程写 64 MiB、fsync/syncfs/FLUSH/fstrim、只读冷重挂、`e2fsck` 和完整 SHA），不再列为待补 smoke。RAID/EC 八布局当前产品路径已由 clean `9c9b16d` 完整矩阵 PASS（86 objects/117,747,172 bytes、EC FUSE+direct、零残留），且 `9c9b16d..95d8585` 对 Array/backend/chunk/runner 无 diff；Array 或格式路径再次变化时必须从新 clean 提交重跑。这些结果不外推为多主机共享块盘 fencing、物理故障或跨机性能。
3. Native 块层 `fsync-error` 3/3 与 `drop-writes-crash-reset` 3/3 已由干净 `6c64cc1` 完成，六份报告均 success/cleanup-safe 且设备终态为空；回填第 15/16/20/21/24 项。该证据只限同一存活 kernel/宿主，不升级为物理掉电、torn write、控制器缓存重排、真实重启或 Authority/WAL 结论；Native 写路径、同步边界、runner 或环境变化时重跑。
4. QEMU 三轮硬复位已由干净 `ea1a7c6` PASS，回填第 16 项；该证据只覆盖 VM guest `SIGKILL` 与同一 overlay 的 Native+Local 冷重开。独立 cap1m 已在 clean `f97823c` 完成（51m22s、1M 文件、51 checks），回填第 18 项；dcdfbae声明3×2旧/current严格资格已PASS；继续数据写优化、全部兼容与后续源码全仓门禁，不把 `bd163ca`、`34ff102` 或 old/current 非合格诊断值回填为后续优化结果。
5. `34ff102` 的正式 `evidence` 已完成并单独资格化（326 stages、`success=true`、无残留）；两物理主机 Multi-Writer 仅为单次功能 PASS。代码变化或正式复验要求出现时再从干净 current HEAD 重跑。
6. 串行完成全仓 `go test ./...`、vet、race 目标和 `CGO_ENABLED=0` build，更新本矩阵、notes/codemap 后提交。
7. 对仍不能闭合的物理掉电、跨物理主机、旧 Writer/Array 互操作和严格跨重启 lease TTL，保留为真实阻塞或明确能力边界，不以单元测试或本地 loopback 替代。
# 2026-11-26 rollout evidence envelope

rollout proof 现在先解析并绑定版本化 Meta/Auth fence envelope 与 native drain envelope，再检查三份 SHA-256：kind、phase、migration/authority/native IDs、destination、quiesce/drained 状态和 JSON payload 必须匹配；任意字节、旧证据和 Meta/Auth 互换会 fail closed。该步只收紧本地 proof 输入，不产生真实 native drain、跨节点/跨物理机、掉电或生产 engine 切换资格，详见 [envelope 记录](migration-rollout-evidence-envelope-20261126.md)。

## 2026-11-27 当前 HashiCorp target rehearsal

`e41a6bb` 的 `TestHashiCorpTargetStateMaterializeRestartFailoverRollback` 在 disk4 隔离根 normal/race 通过（0.982s/2.125s）：三成员 mTLS source 停止后逐成员 materialize，真实 target 启动/选主，leader SIGKILL 后替代 term，post-run inventory 与逐成员 rollback quarantine 均通过。该证据只覆盖同宿主 target-state lifecycle；copy-only materializer 未生成 weighted→HashiCorp WAL/native conversion，跨目录原子切换、operator drain/fence、跨物理机、掉电和默认 engine switch 仍 OPEN。详见 [current rehearsal](authority-hashicorp-target-rehearsal-current-e41a6bb.md)。

`9161252` 之后的当前 target-state rehearsal normal/race 通过（1.222s/2.286s）；symlink-ancestor inventory guard 变更后，三成员 mTLS materialize、restart/failover 和 rollback quarantine 仍通过。范围仍仅同宿主 lifecycle，不闭合 WAL/native conversion、跨目录原子、operator drain/fence、跨机、掉电或默认 engine switch。详见 [current rehearsal](authority-hashicorp-target-rehearsal-current-9161252.md)。
2026-11-28 当前 HEAD `b9e5a74` 的 weighted/HashiCorp normal/race veth/netns 门禁重新通过（22.874/36.336s、1.306/2.300s），四次均清理自有资源；证据只限同宿主 Linux 多数派/替代选主/追赶，不覆盖跨物理机、掉电或默认 engine。见 [当前记录](meta-auth-hashicorp-netns-current-b9e5a74.md)。
## 2026-11-28 当前 HashiCorp target rehearsal

`b9e5a74` 的 `TestHashiCorpTargetStateMaterializeRestartFailoverRollback` 在 disk4 隔离根 normal/race 通过（1.181s/2.239s）：三成员 mTLS target materialize、重启/选主、leader SIGKILL、高任期替代、post-run inventory 与 rollback quarantine 均通过。该证据只覆盖同宿主 target-state lifecycle；copy-only materializer 未生成 weighted→HashiCorp WAL/native conversion，跨目录原子切换、operator drain/fence、跨物理机、掉电和默认 engine switch 仍 OPEN。详见 [current rehearsal](authority-hashicorp-target-rehearsal-current-b9e5a74.md)。
2026-11-28 当前 HEAD `b461404` 的 weighted/HashiCorp veth/netns 门禁重新通过：weighted normal/race 21.663/30.408s、HashiCorp Authority normal/race 1.462/2.355s；disk4 二进制 SHA 和清理结果已记录。证据仅同宿主 Linux，不覆盖跨物理机、掉电、默认 engine 或 native/WAL rollout。见 [当前记录](meta-auth-hashicorp-netns-current-b461404.md)。
2026-11-28 当前 HEAD `48a04af` 的 HashiCorp target-state materialize/restart/failover/rollback rehearsal normal/race 通过（0.995s/2.338s），disk4 隔离且清理完成；仍不覆盖真实 operator drain/fence、WAL/native conversion、跨机、掉电或默认 engine switch。见 [当前 rehearsal](authority-hashicorp-target-rehearsal-current-48a04af.md)。
2026-11-28 Authority FSM apply now avoids one redundant read-only `DomainApplied` copy per serialized command; clone-before-publish, bbolt durability, quorum, native Apply and confirmation semantics are unchanged. The benchmark is allocation-only and does not close the formal old/current or distributed performance qualification.
2026-11-28 HashiCorp now has a staging-only fresh snapshot primitive using upstream BootstrapCluster and the validating snapshot store; one- and three-member same-host restore/election/propose regressions pass, but multi-member weighted→HashiCorp WAL/native migration, image binding, quorum proof, operator fencing and rollback remain OPEN.
2026-11-28 HEAD `800a2e1` weighted and HashiCorp Auth veth/netns gates pass normal/race with clean owned resources; this closes only current same-host Auth majority/replacement evidence, not cross-host, power-loss, operator fencing or WAL/native migration.

2026-11-28 migration image cut preflight: PASS for local canonical validation
and exact source-cut field binding; NOT QUALIFIED for weighted-to-HashiCorp WAL
conversion, multi-member quorum equivalence, operator fencing, cross-host
transfer, power-loss recovery, or production engine switch.

2026-11-28 old/current c=1 qualification: PASS for detached `6a04b6c`, 3×(1k/10k) with independent verifier; OPEN for later HEAD rebinding, 100k/1M comparison, multi-writer scaling, cross-host, power-loss and RAID/EC.

2026-11-28 direct snapshot proof: local normal/race PASS; E2E throughput effect OPEN pending a fresh exact A/B. Durability, RF3, lease/CAS, quorum and Sync confirmation boundaries remain qualified as before.

2026-11-28 direct snapshot proof A/B: directional PASS (one pure-Go 1k pair, zero failures); formal performance qualification OPEN.
2026-11-29 新增 `Authority.CaptureWeightedSourceMembershipEvidence`：在 weighted fresh ViewBarrier 后采集固定成员与 durable ConfigHash，绑定 manifest/fence id，供 sidecar 离线校验；capture 与 InstallMigrationFence 非原子，未关闭 operator drain、WAL/native conversion、跨机或掉电项。详见 [capture](authority-weighted-source-membership-capture-20261129.md)。
2026-11-29 `PrepareHashiCorpAuthoritySeed` 现在对 weighted source 强制消费 membership sidecar，并在任何 target bytes 前复读 source fence/weighted hard-state ConfigHash；缺失/篡改负控通过，仍不闭合 live operator fence、WAL/native conversion、跨机或掉电。
2026-11-29 current HEAD `21c41a95` 的 HashiCorp Authority netns/veth gate（含 live stale rejoin probe）通过：MajorityIsolation 1.15/1.56s，ReadAdmissionBeforeLeaseExpiry 16.39/14.09s；旧 leader 重连后的第一次写在 replacement cut 上 fail-closed，资源清理为空。证据仍只限同宿主 Linux，不等于跨机、掉电或生产 rollout。详见 [current netns gate](authority-hashicorp-netns-current-20261129.md)。
2026-11-29 current HEAD `6257b9f6` fresh-seed 三成员真实 process regression normal 0.765s、race 1.753s PASS；覆盖 seed 后 mTLS start/readback、post-seed append、leader SIGKILL、higher-term replacement/reconverge。该证据仍限同宿主，不闭合跨机、掉电或 weighted WAL/native conversion。
2026-11-30 HashiCorp seed boundary strengthened: optional conversion receipt is bound to source fence/membership and CPFSAIM1 image before per-member target writes; drift fails closed. Initializing seed inventory is not serving evidence, so first-start restore and full operator rollout remain OPEN.
2026-11-30 HashiCorp evidence promotion primitive now preflights completed target inventory and publishes fixed Authority receipt/inventory paths with no-replace; first-start restore remains OPEN.
2026-11-30 MigrationRollout now has optional receipt-aware starting wiring with durable receipt digest binding; no receipt keeps compatibility. Positive conversion remains offline evidence only; first-start restore, WAL/native conversion, cross-host and power-loss remain OPEN.
2026-11-30 新增 offline evidence promote CLI：实际 Node.Start 完成后才检查并发布 completed inventory；first-start restore 仍由 operator/真实 HashiCorp process 负责，验收不将命令本身当作跨机或掉电证据。
2026-11-30 真实三成员 receipt-gated seed/Node.Start/cold-reopen normal+race 通过；范围是同宿主 mTLS process，跨物理机、掉电、operator drain/fence 和正式 native manifest 仍 OPEN。

2026-11-30 MigrationRollout receipt promotion now requires an explicit NodeID→Authority runtime-root map for multi-member targets and publishes in stable order; map validation/CLI parsing pass normal tests. This is offline same-host metadata wiring only; cross-directory rollback, operator drain/fence, cross-host and power-loss remain OPEN.

2026-11-30 Runtime-map regression adds a pre-stop/pre-fence manifest gate; missing or drifted member roots fail before durable rollout state and external lifecycle commands. This remains same-host operator-input evidence.

2026-11-30 Multi-runtime receipt rollback now has an explicit per-member quarantine map and durable map binding; each rename/readback is retryable, while cross-directory atomicity, operator drain/fence, cross-host and power-loss remain OPEN.

2026-11-30 HashiCorp receipt rollout now checks the canonical native manifest digest and every native domain watermark/file identity before state or fencing; this closes only local input binding, not WAL/native conversion, operator drain/fence, cross-host or power-loss acceptance.

2026-11-30 Disk4 opt-in HashiCorp target rehearsal passed normal/race for materialize, restart/readback, leader SIGKILL failover, post-run inventory and rollback quarantine; same-host target-state evidence only, WAL/native/operator-fence/cross-host/power remain OPEN.

2026-11-30 Authority TransactBatch now prevalidates all planned domains under one immutable registry read lock before encoding; normal/race correctness passes, with no Sync/quorum/Lease/RF3 change and no end-to-end throughput claim.

2026-11-30 FastCDC publication batching now uses exact incremental page-size accounting before flush; files normal/race pass with unchanged wire JSON and durability boundaries. No formal throughput or 20× gap claim.

2026-11-30 Follow-up `23b05561` removes the residual per-candidate page scan from FastCDC preflight; this remains local optimization evidence only, with no formal throughput qualification.

2026-11-30 current HEAD `dca71fd3` Authority HashiCorp netns/veth MajorityIsolation + ReadAdmissionBeforeLeaseExpiry normal/race PASS；同宿主 Linux evidence only，跨机、掉电、operator drain/fence、WAL/native conversion remain OPEN。

2026-11-30 HashiCorp fresh-seed quarantine API normal/race 通过：部分 rename 可重试、完成 inventory 不可混用、状态不删除；first-start restore、operator drain/fence、跨机和掉电仍 OPEN。

2026-11-30 `migration-authority-seed rollback` normal/race CLI regression now exercises real fresh-seed quarantine readback; it does not close first-start restore, activation finalize, operator drain/fence, cross-host or power-loss acceptance.
2026-12-01 Current HEAD `849b8c44` closes two local first-start failure windows: initializing seed rollback now uses the seed inventory quarantine validator, and pre-Start sidecar startup rechecks the local seed member digest. Real three-process seed/readback normal/race passes (0.690s/1.914s). Production conversion, operator drain/fence/rollback qualification, weighted WAL/native conversion, cross-host and power-loss remain OPEN. See [e2e record](hashicorp-first-start-seed-readback-e2e-20261201.md).
2026-12-01 CLOSED HashiCorp authenticated capability gate: `Node.AllVoterCapabilityBarrier` probes every static voter over mTLS with exact versioned engine/migration-fence capabilities before `InstallMigrationFence` retires the source term or proposes the control record. The additive `CPFS-CAP1` frame follows the unchanged `CPFS-RFT1` hello and lazy demux preserves ordinary Raft bytes; old/missing/partitioned voters fail closed. Same-host transport/Authority tests pass; product ELF rollout, offline executor/rollback, weighted WAL/native conversion, cross-host and power-loss remain OPEN. See [record](hashicorp-capability-barrier-20261201.md).
2026-12-01 CLOSED local HashiCorp rollout identity gap: `MigrationRollout.validateStateConfig` now binds durable target migration ID/digest to the currently configured canonical target manifest before rollback/status/quarantine reads or moves target state. Missing/replacement/drifted manifests fail closed without creating quarantine. This does not close operator drain/fence, weighted WAL/native conversion, product rollout, cross-host or power-loss qualification. See [record](migration-rollout-target-identity-state-20261201.md).
2026-12-03 Added a fresh first-start Authority root-set executor for multi-member HashiCorp staging: per-member manifest-only roots, no-replace publication and quarantine rollback are covered by focused normal/race tests. MigrationRollout now preflights an explicit root map and source cut before external lifecycle commands and rolls back through explicit per-member exactly-one quarantine paths; cross-directory atomicity, weighted-WAL/native conversion, operator fence, cross-host and power-loss qualification remain OPEN; see [root-set record](hashicorp-authority-root-set-20261203.md).
2026-12-03 Added `server migration-authority-root-set prepare|rollback` as the
strict operator wrapper for the same root-set API. Canonical member maps,
manifest/target digests and `wal_converted:false` are emitted; the command does
not start members or qualify WAL/native conversion, fencing, cross-host or
power-loss behavior. See [CLI record](hashicorp-authority-root-set-cli-20261203.md).

2026-12-04 MigrationRollout source-capture bridge: state v9 and `--hashicorp-source-capture`/TOML wiring bind a real weighted capture to Authority/native IDs, membership and durable fence; artifact replacement fails closed in Status. Normal/race focused and full cmd/cluster gates pass. Scope is unscoped legacy weighted→HashiCorp only; owner drain, receipt/first-start/state8 consumers, WAL/native conversion, cross-host and power-loss remain OPEN. See [bridge record](migration-rollout-source-capture-bridge-20261204.md).

2026-12-04 source-capture bridge v10 adds receipt cross-binding for image/fence/cut/Authority/native IDs while preserving receipt-native-domain proof. Focused MigrationRollout normal passes; first-start/state8/scoped and full operator/WAL/native/cross-host/power-loss acceptance remain OPEN. See [bridge record](migration-rollout-source-capture-bridge-20261204.md).

2026-12-04 当前 HEAD `5788e80a` Authority HashiCorp 三 namespace/veth 多数派、fence leader-kill 与 read-admission-before-lease-expiry normal/race 通过（17.494s/19.459s），真实旧 leader 重连拒写与 fence 继承/clear 均覆盖；证据只限同宿主 kernel 网络，跨机、掉电、完整 rollout 和正式性能仍 OPEN。见 [记录](authority-hashicorp-netns-current-5788e80a.md)。
2026-12-04 离线 HashiCorp seed 新增可选 source-capture gate：精确绑定 source manifest/fence/native ID 与 CPFSAIM1 image，目标写入前拒绝漂移；真实 `migration-authority-seed prepare` CLI normal/race 通过。该项不授 WAL/native 转换、Node.Start、operator drain、原子 fence→start、跨机、掉电或正式性能资格。见 [记录](hashicorp-seed-source-capture-20261204.md)。
2026-12-04 离线 migration executor source/destination flock 改为绝对路径确定性锁序，反向并发 normal/race 回归通过并保留 source 双锁后复核；只闭合同机锁活性，不授跨目录事务、WAL/native、原子 fence→start、跨机或掉电资格。见 [记录](migration-executor-lock-order-20261204.md)。
2026-12-05 当前 HEAD `7c931129` 新增 HashiCorp target offline quarantine 全成员预检：先验证所有 destination/inventory/quarantine 路径，再首次 rename；后续 tamper 不会留下前序 member 已移动。authority normal/race、全仓 normal、vet、纯 Go build 通过。跨目录原子性、WAL/native executor、operator drain/fence、跨机、掉电和正式性能仍 OPEN。见[记录](hashicorp-quarantine-preflight-20261205.md)。

2026-12-05 当前 HEAD `28d3016e` 的 RPC 大帧 HMAC follow-up 只在完整输入超64KiB后计算 metadata budget，普通小帧不增加第二次扫描；legacy oracle、normal/race、固定1000x micro benchmark和 Auth HashiCorp netns normal/race通过。256KiB reuse sign/verify 为约229.7/229.6µs、64/0 B、1/0 alloc；仅局部 micro 证据，不是端到端性能资格。见[记录](rpc-frame-authenticator-large-payload-20261205.md)与[Auth回归](auth-hashicorp-netns-current-28d3016e.md)。
2026-12-05 RPC HMAC oversized-metadata chunking: complete-input overflow now streams string fields through a 1KiB connection-local buffer. The 2.25MiB fixture reduced reuse sign/verify allocations to 1/0 (64/0 B/op) with legacy oracle and normal/race regressions passing. This is a local authenticator micro-optimization; it does not qualify end-to-end throughput, durability, cross-host networking or power loss.
2026-12-05 RPC HMAC streaming fallback 已完成 oracle、normal/race 和 2MiB metadata allocation micro 验证；它只减少临时复制，不提升 Multi-Writer 正式性能验收。见[记录](rpc-frame-authenticator-streaming-metadata-20261205.md)。
2026-12-05 CLOSED scoped path-integrity gap at `38a55492`: HashiCorp multi-member destination and quarantine maps now reject parent/child and cross-map overlaps before lifecycle commands or publication. Focused cmd/cluster tests and post-commit Authority/Auth/Meta same-host netns normal/race regressions pass. This does not close WAL/native conversion, operator drain/fence, started rollback atomicity, cross-host, power-loss or formal performance rows. See [runtime-map record](migration-rollout-runtime-map-overlap-20261205.md).

2026-12-05 CLOSED scoped seed idempotence gap at `a4f736b4`: an all-present `PrepareHashiCorpAuthoritySeed` retry revalidates every initializing member against the current CPFSAIM1 payload SHA; image-A→image-B returns `ErrMigrationMismatch` without changing member directories or inventory. Normal/race focused tests and full normal/vet/pure-build gates pass. WAL/native conversion, serving switch, operator drain/fence, cross-host, power-loss and formal performance remain open. See [seed image-binding record](hashicorp-seed-idempotent-image-binding-20261205.md).

2026-12-05 `aadd0e6f` local RPC optimization: queued requests/responses carry the prior conservative frame-size proof, so the connection writer skips duplicate admission work while preserving the final wire/HMAC/sequence/limit path. Boundary regression, fs/cluster normal/race and 0-allocation microbenchmark pass (about 450→225 ns for duplicate versus one admission). This does not qualify end-to-end throughput, quorum/Sync/RF3, cross-host or power-loss behavior. See [record](rpc-frame-size-admission-reuse-20261205.md).

2026-12-05 Post-commit regression for `aadd0e6f`: real Auth HashiCorp+weighted product veth/netns normal/race passed in 9.155s/10.032s; real Meta HashiCorp three-Meta/three-Data product veth/netns normal/race passed in 15.663s/17.701s, all with isolated disk4 roots. These are same-host network/process evidence only and do not qualify cross-host, power-loss or formal performance.

The same RPC source also passed the Authority three-gate HashiCorp veth/netns suite (MajorityIsolation, MigrationFenceLeaderKill, ReadAdmissionBeforeLeaseExpiry) in 26.473s normal and 23.348s race, with isolated disk4 roots. Scope remains same-host only.
2026-12-05 CLOSED scoped Auth evidence gap: HashiCorp and weighted product netns minority writes now require exact unchanged `Last/Committed/Applied/HeadHash` before/after rejection. Combined normal/race passed 6.568s/10.130s on disk4. Same-host only; cross-host, power-loss, operator fencing, WAL/native conversion and formal performance remain open. See [record](auth-netns-minority-cut-20261205.md).
2026-12-05 CLOSED scoped: Authority `MigrationOperation` is a durable consensus hold bound to the fence digest. Begin/end require fresh quorum, native watermark and all-voter `migration-operation-hold/v1`; Clear is blocked both before proposal and in the FSM. Real three-process mTLS replication plus restart/snapshot retains the token. This closes only the Authority protection primitive; coordinator started/admitted rollback, owner drain, cross-directory atomicity, cross-host, power-loss and formal performance remain OPEN. See [record](authority-migration-operation-hold-20261205.md).
2026-12-06 当前 HEAD e0bd6eff 的 Authority HashiCorp owned netns/veth 多数派门禁重跑通过：normal 1.408s、race 3.624s。该回归只绑定同宿主 Linux 网络隔离/替代选主/恢复边界，不外推跨物理机、掉电、operator drain/fence、完整 production rollout 或正式性能。见[记录](authority-hashicorp-netns-e0bd6eff-20261206.md)。
2026-12-06 当前 HEAD `55be213f` 的 Meta/Auth HashiCorp 三进程产品 netns/veth 门禁重跑通过：Meta normal/race 15.858s/17.520s，Auth normal/race 3.878s/5.181s。隔离根为 disk4；仅同宿主 Linux 网络证据，不外推跨机、掉电、operator drain/fence、完整 production rollout 或正式性能。见[记录](meta-auth-hashicorp-netns-55be213f-20261206.md)。
2026-12-06 PASS (fixture assembly only): the Auth product netns gate now publishes a canonical Authority migration manifest and target manifest per member through the existing root-set executor before HashiCorp open; product-ELF election, veth majority loss/recovery, stale-writer rejection, restart/catch-up and authenticated target-stop passed on disk4. This does not close Stop→batch inventory or full rollback lifecycle, and remains same-host evidence. See [record](hashicorp-auth-netns-manifest-assembly-20261206.md).
2026-12-06 PASS (Auth product local inventory): the pure-Go product ELF stopped all three manifest members over authenticated mTLS, verified target-owned stopped markers, ran one explicit state-map Inspect+SHA, and published three completions with the shared digest in normal/race runs. This closes only same-host local Stop→batch inventory; Authority hold/quarantine/End, Meta wiring, weighted conversion, cross-host and power-loss remain open. See [record](hashicorp-auth-netns-batch-inventory-20261206.md).
2026-12-06 PASS (Meta product local inventory): three Meta+three Data product processes start from canonical migration/target roots, pass election/isolation/stale-writer/restart/native admission/target-stop, then stop all three target members and publish completions from one shared Inspect+SHA digest in normal/race runs. Started-rollback hold/quarantine/End and cross-host/power-loss remain open. See [record](hashicorp-meta-netns-batch-inventory-20261206.md).
2026-12-06 PASS (Meta product local inventory): three Meta product members stop over authenticated RPC, target-owned stopped markers are verified, one strict state-map Inspect+SHA runs, and all completion markers carry the same digest in normal/race netns runs. This does not close owner drain/Authority hold/End/quarantine, weighted conversion, cross-host or power loss. See [record](hashicorp-meta-netns-batch-inventory-20261206.md).
2026-12-07 Current source evidence is bound to behavior commit `cee6700d` (documentation HEAD `a441f0bd`): real same-host Linux Authority HashiCorp netns/veth majority/fence/read-admission, Auth product netns and Meta product iptables isolation passed under both normal and race settings on isolated disk4 roots. The exact commands and timings are in [current-head-netns-multiwriter-20261207](current-head-netns-multiwriter-20261207.md). This closes only the same-host network rows; cross-host, power-loss, weighted→HashiCorp production conversion, long-lived owner-drain/Authority End/quarantine and formal performance remain OPEN.
2026-12-07 Current HEAD `62dcc73d` Auth product HashiCorp veth target-stop/inventory rerun passes normal 6.62s and race 6.35s on isolated disk4 after explicit endpoint hardening. This is same-host process/network evidence only; complete started-rollback owner hold/quarantine/End, cross-host, power-loss and formal performance remain OPEN. See [record](current-head-netns-multiwriter-20261207.md).

2026-12-07 CLOSED scoped runtime endpoint assembly: started-rollback Authority/target descriptors now require explicit full control endpoints before credentials/dial; the live target fixture mounts only `/v1/auth/control`, catching root-origin regressions. Complete CLI Begin→stop/inventory→quarantine→End, cross-host, power-loss and formal performance remain OPEN. See [record](migration-rollout-runtime-control-endpoint-20261207.md).

2026-12-07 Current HEAD `ab3954d7` Auth product HashiCorp
2026-12-07 Scoped PASS: started-rollback CLI now fetches authenticated `operation.proof` per owner attempt, requires explicit service/evidence/identity/incarnation, binds fence source identity and retains callback evidence plus canonical owner envelope with exact-byte no-replace retries. This does not qualify full lifecycle, Authority End/quarantine, cross-host, power-loss or formal performance. See [record](migration-rollout-cli-owner-proof-live-20261207.md).
2026-12-07 Source commit `ce2a05ca` scoped network PASS: rebuilt ELF `98f69dfd...` ran Meta HashiCorp veth/iptables and Auth product netns normal/race gates on disk4; all six passed after census correction. Same-host only; cross-host, power-loss, complete rollback lifecycle and formal performance remain OPEN. See [record](current-head-netns-census-ce2a05ca-20261207.md).
2026-12-07 Scoped PASS: started-rollback required-input validation now reports missing paths in a stable explicit order; no lifecycle or protocol qualification follows. See [record](migration-rollout-cli-validation-order-20261207.md).
2026-12-07 Scoped optimization PASS: HashiCorp target inventory reuses one validated static configuration digest across member scans; identity/file hashes and boundaries are unchanged. This is not a formal throughput qualification. See [record](hashicorp-state-inventory-static-digest-20261207.md).
