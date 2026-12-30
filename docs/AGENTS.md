2026-12-15 Deployment evidence: clean `532c6513` (ELF SHA-256 `1e824bf5…65397`) is now running on the local RAID0 `local-export` owner, the storage-host `/cpfs` client, and `gpu-t1` `/cpfs`; the independent `/mnt/cpfs-fio` client was left untouched. The raw-codec post-change 256 MiB FIO diagnostic measured 95.9/117 MB/s write/read with matching SHA, cleanup, and 14T StatFS. This is a real-path diagnostic only; the approximately 100 MB/s write target and formal/cross-host qualification remain open. See [foreground/raw record](writepath-foreground-compaction-raw-20261215.md).

2026-12-15 Added [direct Data client reuse](writepath-data-client-reuse-20261215.md): direct windows/RF3 objects share an exact-Transfer credential table and short-lived client without changing transport, slot, receipt or durable boundaries. Validate affected Files normal/race/vet/build only, not FIO or unrelated matrices.

2026-12-15 Added [raw-first fallback descriptor reuse](writepath-raw-fallback-descriptor-20261215.md): busy `begin_prepare` fallback raw leaves reuse the known hash while encoded/mismatched cases retain full descriptor hashing. Validate only affected Files normal/race/vet/build and links, not FIO or unrelated matrices.

2026-12-15 Added [raw direct-read hash reuse](writepath-raw-read-hash-reuse-20261215.md): canonical raw Data transfers avoid a second content hash after descriptor verification; encoded/CDC/mismatched refs keep full decode verification. Validate only affected Files normal/race/vet/build and links, not FIO or unrelated matrices.

2026-12-15 Added [raw-first multi-window write pipeline](writepath-raw-first-window-pipeline-20261215.md): in-EOF complete aligned windows may use eight bounded workers after a read-only stat; extension and legacy paths remain serialized and per-window durable boundaries are unchanged. Validate only affected Files normal/race/vet/build and links, not FIO or unrelated matrices.

2026-12-15 Added [remote direct-read batching](writepath-direct-read-batch-20261215.md): fixed-chunk sessions can retrieve up to 64 contiguous plans per control RPC and fetch up to eight Data windows concurrently; old peers remain scalar-compatible and RF3/version/Sync boundaries are unchanged. Validate only affected Files normal/race/vet/build and links, not FIO, fixed-replica or long matrices.

2026-12-15 Added [raw-first descriptor hash reuse](writepath-raw-first-descriptor-hash-20261215.md): `begin_prepare` reuses the already computed raw hash instead of scanning the window twice; identity and durability boundaries stay unchanged. Validate only the affected Files tests/race/vet/build and links, not FIO or unrelated matrices.

2026-12-15 Added [raw-first direct window concurrency](writepath-raw-first-window-parallel-20261215.md): one remote `File` can overlap disjoint fixed complete windows only when the raw-first/full-window capabilities are negotiated; server lease/fence, RF3 and mapping CAS remain unchanged. The focused same-handle PUT barrier is a correctness regression, not a cross-host/FIO/formal performance result. Validate only affected Files tests/race/vet/build and documentation links.

2026-12-15 Added [raw-first scanner scheduling](writepath-raw-first-scanner-20261215.md): periodic recovery snapshots now defer while the bounded compactor has queued/in-flight work, avoiding duplicate namespace cloning during foreground raw writes; the next tick after drain still scans. Validate only the affected raw-first package tests/race and documentation links; do not rerun FIO, fixed-replica or long matrices.

2026-12-15 Added [remote FUSE MaxWrite negotiation](remote-fuse-maxwrite-20261215.md): zero `MaxWrite` follows the immutable Files `MaxIO` handshake, explicit limits and unknown wrappers remain compatible, and reconnect rejects a changed bound. This is a transport scheduling note only; validate links and the affected normal/race tests, with no GPU FIO, fixed-replica matrix or long test.

2026-12-15 Raw-first worker accounting docs: the capability record now documents `AsyncCompactor.Stats` as process-local diagnostic counters only; link and wording checks must preserve the RF3/namespace confirmation boundary and avoid performance claims.

2026-12-15 Raw-first crash-prefix evidence: `writepath-raw-first-crash-20261214.md` now records both child SIGKILL windows, including placement representation CAS completed before namespace CAS. Documentation must state that replacement scan finishes the namespace CAS without replaying RF3 upload and remains same-host only; validate only the affected raw-first tests/race and documentation links, not unrelated long matrices.

2026-12-14 Added [remote StatFS capability](remote-statfs-capability-20261214.md): Files `volume` now carries an optional authoritative `core.FSStats` sample, and the remote client implements `core.StatFSProvider`; old peers remain unknown-capacity compatible. This fixes remote FUSE `df -Th` zero-capacity display without changing write/fsync boundaries or claiming cross-host performance.

2026-12-11 Added [current-HEAD group-commit screening](writepath-group-commit-current-head-615aa1fc-20261211.md): clean `615aa1fc` and one exact product/client/harness identity ran two fresh 10,000 x 4 KiB c8 writepath cells, off then 250us group commit. Off measured 74.684548s/133.897 files/s and on measured 82.467143s/121.260 files/s, with p99 +14.870%; both had zero failures, full readback, RF3 checkpoint content correlation and clean teardown. Shared namespace/writerlease domains prevented safe scalar-create coalescing, so the window added scheduling/retry latency. This is a negative same-host screening, not an optimization result, 100k/1M, cross-host, power-loss, 24h or formal-performance qualification; the default remains off.
2026-12-11 Added [migration rollout source quorum preflight](migration-rollout-source-quorum-preflight-20261211.md): production preflight/step now requires an admin source config and verifies a fresh quorum-backed source leader bound to the migration manifest before any rollout state or StopCommand. A real same-host netns/iptables majority-loss probe failed closed and the restored-majority probe passed with final ELF `c0c19cef...`; cross-host, power loss, 24h and formal performance remain OPEN.

2026-12-11 Added [HashiCorp membership transfer error classification](hashicorp-membership-transfer-error-classification-20261211.md): transfer recovery now runs only for a live-context, untyped transport loss. A typed server `RPCError` is returned immediately instead of being hidden behind a ten-second target-leader observation; the real change plan and target identity are still required before an ambiguous handoff can be accepted. Focused normal/race tests cover classification, zero observe calls on a conflict, the existing recovery path and wrong-target rejection. No membership/Raft/audit/TLS/wire/volume/Sync/RF3/Lease change; production default and distributed gates remain OPEN.

2026-12-11 Added [five-track review and execution plan at `fcb0df78`](multiwriter-five-track-review-fcb0df78-20261211.md): clean-HEAD review of the five requested tracks, the read-only `authority-engine2` audit, and ordered work packages. It records that the transfer CLI currently treats every RPC error as an ambiguous handoff and hides typed server refusals behind a ten-second observation; the next implementation fixes that classification before the write-path, direct/session and RAID/EC gates. No PASS is added; production default remains weighted and cross-host, power loss, 24h, K8s/HSM/remote audit and formal performance remain OPEN.

2026-12-11 Added [RPC persistent read-buffer mixed c32 A/B](writepath-rpc-reader-buffer-ab-20261211.md): clean `f4191803` and `ec014e40` each ran four fresh 10,000 x 4 KiB cells with 24 SDK plus eight FUSE writers. All eight had zero failures, full readback, direct `combined`+`durable_closed`, lane overlap, 20,000-path RF3 content correlation and clean teardown. Four-per-arm medians moved wall -1.618%, effective -1.493%, stage throughput +1.651%, direct p99 -5.071% and FUSE p99 -3.629%. The initial no-`--build-binary` preflight rejection is retained and not counted. Sequential same-host evidence only; cross-host, power loss, torn write, 24h and formal performance remain OPEN.

2026-12-11 Added [five-minute RAID/EC sustained writes under real dm-error](array-rebuild-dm-error-sustained-5m-20261211.md): exact `backend.test` SHA `9ce2bf76...` ran RAID10(6) and EC(k4,m2) at the harness maximum `5m`; both passed with real kernel EIO, selected/independent writes, immediate successful readback, persisted failed state and same-state-directory recovery to `complete/Failed=0/PendingRepairs=0`. RAID10 recorded 275,380 successes / 360,915 definite failures / 5 overlap failures; EC recorded 0 / 472,596 / 9. It remains same-host loop/dm/ext4 evidence; physical hot swap, torn/controller-cache power loss, cross-host, 24h, formal performance and 2–4h steady remain OPEN.

2026-12-11 Added [canonical RPC-frame old/new mixed c32 A/B](writepath-rpc-fastpath-ab-9748bac5-20261211.md): clean `364770c0` and `9748bac5` each ran twice in `old/new/new/old` order at 10,000 x 4 KiB with 24 SDK plus eight FUSE writers. Every cell had zero failures, full readback, direct `combined`+`durable_closed`, lane overlap, 20,000-path RF3 content correlation and clean teardown. Paired medians moved wall -2.568%, effective -2.681%, stage throughput +2.755%, direct p50/p95/p99 -2.595%/-2.528%/-2.182% and FUSE -2.730%/-0.666%/-1.161%; the fast path is retained. Two cells per arm on one ordered host run are diagnostic, not randomized repeats, formal performance, crash-prefix, cross-host, power-loss, torn-write or 24h evidence.

2026-12-11 Added [mixed direct+FUSE c32 adaptive publish-close A/B](writepath-mixed-c32-current-head-b1faa1e3-20261211.md): clean `b1faa1e3`, one runner ELF, 24 direct plus 8 FUSE writers, 10,000 x 4 KiB, four fresh clusters in `off/auto/auto/off`. All cells had 0 failures, full readback, direct `durable_closed`, lane overlap, 20,000-path RF3 content correlation and clean teardown. Paired medians moved wall -16.411%, effective -18.282%, stage throughput +19.634%, direct p50/p95/p99 -26.022%/-46.455%/-43.781%, FUSE -0.501%/-37.327%/-44.397%. The default remains off; two observations per arm on one host are diagnostic, not randomized repeats, formal performance, cross-host or power-loss evidence.

2026-12-11 Added [started-rollback control-leader failover](started-rollback-control-leader-failover-20261211.md): after the durable `quarantine_partial` checkpoint, the six-member real lifecycle SIGKILLs the active control-only leader, requires a five-voter replacement at a higher term, preserves the six completed members, restarts the killed copied root as a follower, and requires exact `Term/LeaderID/Last/Committed/Applied` convergence before exact End. `-count=3` passed 3/3 (package 66.065s) and the focused race run passed in 57.25s; every round reached End `closed` and reverse. A retained race invocation failed only because the requested base directory did not exist and is not counted. This remains same-host loopback/SIGKILL evidence, not cross-host, power loss, external operator, 24h or formal performance.

2026-12-11 Added [exact-ELF direct/session 3000-round soak](direct-session-3000-soak-exact-elf-1f76fdbb-20261211.md): source `1f76fdbb`, product ELF `e85036ae...`, 3000/3000 PASS, 0 FAIL, package 7678.222s, immutable SHA match and clean process/mount/temp state. It remains exact-ELF same-host evidence, not current HEAD, 24h, cross-host, physical power loss or formal performance.

2026-12-11 The exact `3679f31d` product/test binaries passed current-HEAD production-switch and started-rollback regressions: three supervised HashiCorp voters plus RF3 Data with leader-child SIGKILL/rejoin in 9.49s, and a six-member AddVoter→fence/begin→two coordinator SIGKILL windows→stop/proof/control-copy→control-only→quarantine→End `closed`→post-closed read/write→reverse weighted serving chain with leader SIGKILL in 19.28s. Preflight address/TLS/plan negatives passed 0.038s. This is same-host loopback evidence; production default, cross-host, physical power loss, 24h, K8s/HSM/remote audit and formal performance remain OPEN. See [record](hashicorp-started-rollback-current-head-3679f31d-20261211.md).

2026-12-11 Added [RAID/EC sustained dm-error online writes](array-rebuild-dm-error-sustained-20261211.md): `TestArrayRebuildDMErrorSustainedOnlineWrites` pauses a real RAID10/EC rebuild, switches the loop/dm/ext4 replacement to the kernel `error` target, and keeps selected/independent writers active for `5s..5m`. Every success is immediately read back; every failure must be `ErrArrayUnavailable` with real EIO/read-only denial and no visible record, with at least one failure overlapping the live rebuild. Recovery fsck/remounts and resumes the same state directory to `complete/Failed=0/PendingRepairs=0`, then reads all retained objects through the array and a fresh open. Exact `backend.test` `9ce2bf76...` passed 30s in 61.01s (RAID10 27,232 success / 35,573 failure / 4 overlap; EC 0 / 46,322 / 9), focused race 11.18s and full backend 17.856s. Test-only same-host kernel fault; physical hot swap, torn/cache power loss, cross-host, 24h, formal performance and 2–4h steady remain OPEN.

2026-12-11 Added [five-track execution plan at `9b2b58c4`](multiwriter-five-track-execution-plan-9b2b58c4-20261211.md): the plan records the exact-SHA direct/session soak still running, the quorum-confirmed drain preflight now on main, and ordered work packages for HashiCorp production-switch regression, started-rollback external lifecycle, write-path mixed-client/default gates, RAID/EC online-fault sustained writes, and direct/session 24h/cross-host. It is a plan and evidence-boundary audit, not a new PASS. The production default remains weighted; cross-host, physical power loss, 24h, K8s/HSM/remote audit and formal performance remain OPEN.
2026-12-11 Added [serving-drain quorum preflight](serving-drain-quorum-preflight-20261211.md): `server drain preflight` now confirms the unique candidate leader through `authority.serving_drain.status_quorum`, which returns Authority status and the active drain set from one `ViewBarrier` callback. It binds exact NodeID/ClusterID/incarnation/epoch/engine/term, stable applied cut and active readiness, and fails closed on RPC error, old members, ambiguity or a regressing cut. Focused Authority and `cmd/server` normal/race tests pass. No serving/migration mutation, wire/volume or Sync/RF3/Lease/Fencing/CAS change. Cross-host, physical power loss, 24h, K8s/operator, HSM/KMS, remote audit and formal performance remain OPEN.
2026-12-11 Added [migration rollout target TLS preflight](migration-rollout-target-tls-20261211.md): every effective HashiCorp target member's CA, key pair, current leaf chain, server-name SAN, serverAuth/clientAuth EKU and exact local leaf pin are now checked before rollout Stop/Fence/Start or started-rollback actions. The check runs while the source is untouched; address/loopback policy remains the separate opt-in production gate. Signed-CA static/plan positives and wrong-SAN, expired, missing-clientAuth and untrusted-CA negatives pass. DNS, reachability, peer certificates, HSM/KMS, rotation, cross-host, physical power loss, 24h and formal performance remain OPEN.
2026-12-11 Added [HashiCorp production address preflight](hashicorp-production-preflight-20261211.md): the default-off command/TOML gate rejects loopback, unspecified, link-local/multicast, zone-scoped, malformed or ambiguous Meta service, consensus, bind, advertise, static and effective-plan voter addresses after identity/plan validation and before listeners/Authority. A built `server meta` loopback probe exited before creating metadata/placement/Authority or listening. DNS remains unresolved, so the check is not cross-host proof. Focused Meta/Auth/cluster tests, full repository test/vet/build pass, and no wire/volume/Sync/RF3/Lease/Fencing/CAS/default changed. Production weighted default, cross-host, power loss, K8s/operator, HSM/KMS, remote audit, 24h and formal performance remain OPEN.
2026-12-11 Added [mixed direct+FUSE adaptive publish-close A/B](writepath-mixed-publish-close-ab-20261211.md): clean `d39f806b`, runner ELF `cc4e42ca...`, four fresh off/auto/auto/off clusters at 10,000 x 4 KiB and d24/f8. Every cell had 0 failures, full readback, direct durable-close evidence, lane overlap, 20,000-path RF3 content correlation and clean teardown. Paired medians moved wall -15.356%, stage throughput +18.141%, direct p95/p99 -44.847%/-42.461% and FUSE p95/p99 -37.243%/-45.554%; FUSE p50 rose 1.545%, so no all-percentile claim is made. The default remains off and this is only a same-host opt-in diagnostic; cross-host, power loss, torn write, 24h and formal performance remain OPEN.
2026-12-11 Added [mixed publish-close benchmark tooling](writepath-mixed-publish-close-benchmark-tooling-20261211.md): the existing default-off server publish-close auto/window switch now reaches every Meta for both writepath and mixed, and the mixed plan records the actual off/auto/window state. Undeclared profiles remain rejected, auto/window remain mutually exclusive, and direct/FUSE clients keep separate paths. The static benchmark suite passes 92 tests; product code, wire/volume formats and RF3/Sync/lease/fence/CAS semantics are unchanged. No real mixed A/B or performance result was produced. Cross-host, power loss, 24h and formal performance remain OPEN.
2026-12-11 Added [all-target mixed profile evidence](writepath-all-target-mixed-125ope58-20261211.md): clean `a22e7d1f`/ELF `c13f7a01...` completed the 10,000-operation d24/f8 cell with 0 failures, full readback, 42/42 captures and mount 6/6. FUSE p99 was 2.506 s versus direct 0.349 s. The Meta leader's 20-second CPU capture contains about 25.34 CPU-seconds, led by Raft apply, bbolt Update/commit/fdatasync and native range/WAL suffix; Data and mount remain low-CPU. This localizes the next experiment to the shared Meta apply path and rules out mount CPU or a single mount lock as the explanation. The next gate is mixed adaptive publish-close off/auto/auto/off with full readback, direct `durable_closed`, RF3 correlation and clean teardown. Diagnostic only; no lock change, performance qualification, cross-host or power-loss claim.

2026-12-11 Added [workload-aligned mixed profile evidence](writepath-stage-finish-mixed-jvymp9jb-20261211.md): clean `69c407f6`/runner ELF `f35009a4...` completed a real d24/f8 10,000-file mixed cell with 0 failures, full readback, 18/18 captures and mount 6/6. FUSE p95/p99 were 1.954/2.483 s versus direct 0.280/0.348 s. Mount CPU was 1.65% over 20 s and product mutex delay was 16.08 ms; block profiling points to remote RPC waits, not a mount CPU spin or product mutex. Only leader Meta, data-1 and the mount were captured, so all three Data nodes must be sampled before a candidate is selected. Diagnostic only; no lock change, performance qualification, cross-host or power-loss claim.

2026-12-11 Added [workload-aligned mixed runtime capture](writepath-stage-finish-runtime-capture-20261211.md): the mixed benchmark emits a bounded stage-finish event after both lanes end and before teardown; wrapper manifest v4 can defer heap/allocs/goroutine/mutex/block to a validated matching finish marker. The first clean-ELF real run at `f4a3597f` correctly released all 15 runtime captures but completed only 15/18 because wrapper v5 canceled active downloads immediately when the benchmark child exited. Wrapper v6 now wakes only unobserved trigger waiters and lets active downloads finish within their bounded timeouts; 36 collector/wrapper tests pass. The incomplete evidence is retained as negative tooling evidence; 18/18 must be reproved on a clean ELF before tail attribution or product optimization.

2026-12-11 Added [first real mixed write-path mount pprof run](writepath-mount-pprof-mixed-d0a172f0-20261211.md): clean `d0a172f0`, runner-built ELF `936c9795...` completed the real d24/f8 10,000 x 4 KiB mixed cell with 0 failures, full readback and 18/18 profile captures. FUSE p95/p99 reproduced at 1.912/2.327 s versus direct 276.939/350.125 ms. The non-CPU profiles were still readiness-time, so they cannot attribute the tail. Diagnostic only; no optimization or performance qualification.

2026-12-11 Added [write-path mount pprof tooling](writepath-mount-pprof-tooling-20261211.md): optional loopback-only pprof on the real FUSE mount, benchmark locator after mount readiness, wrapper manifest v3 with separate mount capture completeness, and admission-stop/handler-join close semantics. No causal performance claim; cross-host, power loss, 24h and formal performance remain OPEN.

2026-12-11 Added [current-head five-track revalidation](multiwriter-current-head-revalidation-0dd7441f-20261211.md): HEAD `0dd7441f`, product ELF `48488bfe...`, evidence root `mw-current-head-reval-20261211.UrEC3a`. HashiCorp three-voter supervisor+leader SIGKILL PASS 8.69s; six-member started-rollback→reverse→weighted PASS 18.68s; RAID10/EC real dm EIO with rebuild writes PASS 0.83s; direct/session supervisor/fence/reconnect 3 rounds PASS 8.029s with the new SHA gate and reconnect ESTALE 3/3. Same-host loopback/SIGKILL/dm EIO only; cross-host, physical power loss, 24h, K8s/HSM/remote audit, production default and formal performance remain OPEN.

2026-12-11 Added [direct/session soak binary identity binding](direct-session-soak-elf-sha-binding-20261211.md): the real supervisor/fence/client reconnect fixture logs the product ELF path and SHA-256 before the first child and fails fast on a mismatched `CPFS_SUPERVISOR_BINARY_SHA256`. The existing 7436s 3000-round soak remains unbound to a start-time ELF and is not retroactively qualified; future long soaks must set the variable and retain the `-v` log. Test-only; 24h, cross-host, physical power loss and formal performance remain OPEN.

2026-12-11 Added [five-track review at `466d05fd`](multiwriter-five-track-review-466d05fd-20261211.md): the five requested tracks are re-audited against current source and retained scoped evidence without adding PASS. It records the just-landed adaptive auto K=8 crash prefix, the first full-suite run's known concurrency-sensitive authority failure and the passing single-package/full-suite reruns, then orders current-HEAD revalidation of HashiCorp three-voter/leader-SIGKILL, the full started-rollback chain, direct/session ELF-SHA binding, RAID/EC dm EIO plus rebuild writes, and direct+FUSE c32/long-tail work. Production default, cross-host, physical power loss, 24h, K8s/HSM/remote audit and formal performance remain OPEN.

2026-12-11 Added [mixed direct+FUSE c32 diagnostic](writepath-mixed-direct-fuse-104d906d-20261211.md): clean `104d906d`/ELF `eb16764b...` ran 24 independent SDK plus 8 FUSE POSIX writers in one shared-window 10,000-file cell. All files read back, direct writes were 7,500/7,500 combined+`durable_closed`, FUSE verified 2,500/2,500, RF3 correlated 20,000 paths/SHA and cleanup released every process/mount/port. Wall/effective were 90.935/82.203s; FUSE p95/p99 1.880/2.252s versus direct 270.899/352.423ms. The high start load and single cell prevent causal attribution; this is not an A/B, crash, RAID/EC, cross-host, power-loss or formal-performance qualification. Next compare standalone direct-c32/FUSE-c8/mixed on one ELF and window, then profile the tail.

2026-12-11 Added [adaptive publish-close K=8 crash prefix](writepath-publish-close-auto-k8-crash-prefix-20261211.md): the real-child SIGKILL matrix now covers `PublishCloseCoalesceAuto` with eight independently authenticated files, one real `group=8 batches=1` range, both non-fused and fused native tails, and cold reopen at before-native, after-native-sync, after-proof-confirm and after-durable-closed. Two package-private test seams (nil in production) delay only the local worker until all eight callers own queue slots; authentication, per-file session/handle/lease, fence/CAS, RF3 receipts, Sync and durable-close boundaries are unchanged. Normal PASS 10.323s and focused race PASS 15.742s; same-host child SIGKILL only, default remains false, and cross-Client/FUSE, cross-host, power loss, torn write, 24h and formal performance remain OPEN.

2026-12-11 Added [publish-close adaptive auto A/B](writepath-publish-close-auto-ab-20261211.md): one clean `b2e5b1f6` ELF ran off/auto/auto/off across four fresh three-Meta+three-RF3-Data clusters at 10k x 4 KiB for c=1/8/32. All 12 cells had zero failures, full readback, 10,000/10,000 combined+durable-closed writes and clean process shutdown. Paired descriptive medians moved wall time -4.21%/-20.78%/-25.63% and stage throughput +4.41%/+26.17%/+34.75%. The historical reports' stale c1/c8 `not_run` prose is superseded by their real stage keys. Auto remains default-off; crash-prefix, cross-Client/FUSE, cross-host, power loss, 24 h and formal performance remain OPEN.
2026-12-11 Added [started-rollback control retirement fallback](started-rollback-control-retirement-fallback-20261211.md): a real six-member run retained from `a3d32ab6` lost `/v1/control` with a frame-header EOF after `owner_drained` because the route still targeted the retiring Files generation. Retirement now switches only `/v1/control` to the stable bootstrap handler while data paths, authentication, serving admission and the applied fence stay unchanged. The fixed ELF `a351d20a...` passes three consecutive six-member runs plus one fresh run; same-host loopback only, with cross-host, power loss, 24h, formal performance and the weighted production default still OPEN.
2026-12-11 Added [coalesced publish-close crash prefix](writepath-publish-close-coalesced-crash-prefix-20261211.md): a real child driven by three independently authenticated clients must form one K=3 server-coalesced final and is SIGKILLed at four native/proof/close boundaries, then cold-reopened for Authority/Raft/native, RF3, mapping, watermark and lease audits. Same-host SIGKILL only; physical power loss, cross-host, torn-write, 24h and formal performance remain OPEN, and the default window stays 0.
2026-12-11 Added [publish-close adaptive peer wait](writepath-publish-close-adaptive-peer-wait-20261211.md): local scheduling avoids repeated collection windows for isolated callers while retaining queued-peer batching. Clean `83724ac0` alternating pair reduced c8 wall by 20.2% at paired medians and kept c1 flat, with all cells successful/full-readback and a 40k-object RF3 content spot check. Crash-prefix, cross-host, power loss and formal performance remain OPEN; default stays off.
2026-12-11 Added [publish-close coalescing A/B](writepath-publish-close-coalesce-ab-20261211.md): clean `16bfd2c3` c8 3ms gains 24–25% wall with lower p50/p99, 5ms is faster still but c1 regresses 130.224→179.989s; default remains off and all cross-host/power-loss/crash-prefix/formal claims remain OPEN.
2026-12-10 Added [server publish-close coalescing](writepath-server-publish-close-coalesce-20261210.md): opt-in 0..5ms server scheduling into the existing K-file final range, exact ownership/outcome rules, focused normal/race evidence, unchanged wire/volume/Sync/RF3/Lease/CAS, and OPEN performance/cross-host/power-loss claims.
2026-12-10 HashiCorp target runtime identity gate: [hashicorp-target-runtime-preflight-20261210.md](hashicorp-target-runtime-preflight-20261210.md) records the canonical member-to-product-config CLI, exact role/identity/plan/destination/mTLS checks, pre-fence started-rollback placement, v12 map/required state binding, v11 read/next-write compatibility, and the independent v12 runtime-binding/legacy-hold forms. The first product run exposed an over-strict v12 interpretation; that failure is retained, fixed before commit, then four-member PASS 10.89s and six-member PASS 17.28s completed. Production remains weighted; cross-host, power loss, operator/K8s, HSM/remote audit, 24h and formal performance remain OPEN.
2026-12-10 Migration rollout preflight: [migration-rollout-preflight-20261210.md](migration-rollout-preflight-20261210.md) records the state-read-only `Preflight`/CLI, phase-to-action matrix, strict legacy rollback reporting, byte-invariance tests, and real product state8 invocation before every step. Two current-ELF runs pass 8.77s/9.33s; same-host loopback only, with production default, cross-host, power loss, supervisor drain, 24h and formal performance OPEN.
2026-12-10 HashiCorp serving-drain mixed-version lifecycle: [authority-hashicorp-mixed-version-lifecycle-20261210.md](authority-hashicorp-mixed-version-lifecycle-20261210.md) records real old/current product-ELF rolling upgrade and downgrade refusal on the same roots, the complete serving-leader drain/failover/exact-End lifecycle, restart of every voter before all-voter End, and both legal election outcomes. `-count=3` PASS 22.181s on current `92f777f2...` and old `43ff0f90...`, with three retained disk4 roots. A retained run proves the fixture must wait for published Files generation retirement, not merely an applied-drain 503, before sending the separate End RPC. Same-host loopback only; cross-host, power loss, production operator, 24h and formal performance remain OPEN.
2026-12-10 Serving-drain exact-End replay history: [authority-serving-drain-end-replay-history-20261210.md](authority-serving-drain-end-replay-history-20261210.md) records the restart-only defect where an older retained End became unprovable after a later begin changed `last/`. Exact End now writes a canonical content-addressed `history-end/` marker in the same bbolt transaction; replay validates that marker, tampered commands still fail closed, and begin history remains separate. The regression covers multiple cycles, reopen and epoch reuse. Public records, Raft/wire/snapshot/volume formats and Sync/RF3/Lease/Fencing/CAS are unchanged; the real mixed-version lifecycle record is separate.
2026-12-10 Started-rollback race-fixture stabilization: [started-rollback-quiescent-cuts-20261210.md](started-rollback-quiescent-cuts-20261210.md) records two test-only timing gates in the six-member real product lifecycle. Cold-restarted members must converge on one quiescent applied/head/domain cut before process stop and native-open; the post-End full-Meta restart must cover the control-only End applied cut, report no operation hold and retain the immutable fence before product fence clear. Focused `-race -count=3` passes 51.63/50.42/50.85s (package 153.956s) and normal passes 17.04s on ELF `2af61300...`. External product children are not race-instrumented; cross-host, power loss, external operator, 24h and formal performance remain OPEN.
2026-12-10 HashiCorp consensus bootstrap preflight: [authority-hashicorp-bootstrap-preflight-20261210.md](authority-hashicorp-bootstrap-preflight-20261210.md) records early join/plan/bootstrap validation before listener or Authority publication, including positive bootstrap/join cases and fail-closed absent bootstrap, absent/missing plan and foreign-bootstrap plan cases. Focused and package tests pass; no wire/volume/default change. Cross-host, physical power loss, K8s/HSM, remote audit, 24h and formal performance remain OPEN.
2026-12-10 Serving-drain v2 mixed-version gate: [authority-serving-drain-v2-mixed-version-20261210.md](authority-serving-drain-v2-mixed-version-20261210.md) records the independent `compactfs.authority.serving-drain-v2` capability on weighted and HashiCorp runtimes, all-voter gates for new begins and active v2 ends, unchanged cut/state on definite refusal, and v1-compatible end commands. Real three-voter filtered-capability begin/end negative and recovery tests, full Authority, focused race and real HashiCorp three-process advertisement pass. A two-product-ELF rolling drill, cross-host, physical power loss, 24h and formal performance remain OPEN.
2026-12-10 Migration-hold follower serving drain: [authority-serving-drain-under-migration-follower-20261210.md](authority-serving-drain-under-migration-follower-20261210.md) records the exact applied-hold follower begin/end lane, Meta-to-Meta status forwarding, v2 preserving record, operator ordering and real weighted three-Meta/three-RF3-Data lifecycle. Wrong hold/status failures are fail closed; exact End preserves the fence/token and inactive serving state. Same-host loopback only; mixed-version rolling upgrade, real `>3` under-hold choreography, cross-host, power loss, 24h and formal performance remain OPEN.
2026-12-10 HashiCorp Authority root-set resume: [hashicorp-authority-root-set-resume-20261210.md](hashicorp-authority-root-set-resume-20261210.md) records resumable validation of partial destination/deterministic staging roots, fail-closed ambiguous/drifted evidence, and a real product CLI SIGKILL after 5/128 roots followed by exact retry to 128/128 in 1.46s. Source and adopted-root bytes stayed unchanged; focused and full Authority tests pass. Cross-directory atomicity, cross-host, physical power loss and serving qualification remain OPEN.
2026-12-10 DIAGNOSTIC（clean HEAD 写路径 profile）：在 `628daf77` 同一产品 ELF `73cc8027...` 上重采 10k×4KiB c8 CPU/block/mutex：stage 78.594s、p50 48,652us、p95 76,719us、p99 91,686us、0 失败、10,000/10,000 durable_closed、全量读回。Meta focus 显示 create/prepare 94.49s cumulative，其中 create 50.86s、begin/prepare 43.63s；create handler 发布后等待 `s.mu` 安装 handle 29.53s。源码同时显示 `tryLegacyDirect` 与 final batch 在 publication/mapping/fresh-Sync/Close 期间持有 `s.mu`，而不同 inode 因此可能被进程内全局锁串行化。Data CPU 仅 4.01s/20s，inventory submit block 1.15s、payload 约 92ms；不能单独推断 Data 是 wall 上限。该 profile 只支持下一步“短锁最终发布 + 完整 final revalidation”候选，尚未证明收益；不改变 Sync/RF3/Lease/Fencing/CAS/卷格式，也不是跨机、掉电、24h 或正式性能证据。见 docs/writepath-profile-628daf77-20261210.md。
2026-12-10 Five-member migrated started-rollback: [migrated-started-rollback-five-member-20261210.md](migrated-started-rollback-five-member-20261210.md) records two real authenticated AddVoter calls (meta-4/meta-5), typed InstallSnapshot restarts for both empty-root voters, a five-process committed-plan cold restart, and the complete started-rollback lifecycle over five target/control members. Product ELF normal PASS 10.88s, `-count=2` 11.36/12.28s, race 58.86s and four-member regression 10.86s. Test-only same-host loopback; unbounded membership, cross-host, physical power loss, 24h and formal performance remain OPEN.
2026-12-10 RAID10/EC 100k rebuild-write matrix: [array-rebuild-sustained-100k-20261210.md](array-rebuild-sustained-100k-20261210.md) records clean-HEAD `8e477ff5` real Local runs with 100,000 objects, 8 writers and a background rebuild. RAID10 used 375,146 operations, 4m35.284s of writes, 4m51.058s rebuild and 10.192s readback; EC(k4,m2) used 277,493 operations, 5m20.220s writes, 6m15.128s rebuild and 38.043s readback. Both were rebuild-covered, `complete/Failed=0/Repaired=100000`, and read every final payload byte-for-byte. The 1h duration was an upper bound; no 1h/2–4h, physical-fault, cross-host, 24h or formal performance claim is made.

2026-12-10 Follower pre-serving drain: [authority-follower-serving-drain-preserving-20261210.md](authority-follower-serving-drain-preserving-20261210.md) records the authenticated follower-status forward, leader-side exact voter/applied validation, v2 `phase=preserving` consensus record, activation refusal after later election, and content-addressed replay history that fixes HashiCorp FSM poison after a retained older begin. Real weighted and HashiCorp three-Meta/three-RF3-Data lifecycles passed; same-host loopback only. Migration-hold follower drain, mixed-version rolling upgrade, real `>3`/`>4` members, cross-host, power loss, 24h and formal performance remain OPEN.

2026-12-10 Pair→scalar coalescer lane: [writepath-coalescer-pair-scalar-20261210.md](writepath-coalescer-pair-scalar-20261210.md) records the opt-in per-Client scheduling change: after two successful two-call batch windows, the second in-flight caller uses the existing scalar fused lane while a third caller clears the pair evidence and keeps K≤8 batching. In-flight reservations cover coalesced, scalar and panic returns; each successful pair batch advances evidence once, and definite pre-mutation batch refusal does not count as pair evidence. Wire, volume format, capabilities, Sync/RF3/Lease/Fencing/CAS, receipts and `durable_closed` are unchanged. Focused `-count=5` 37.400s and race 10.531s; final same dirty ELF `529b117b...` 10k × 4 KiB off/on wall c=1 129.463/133.945s, c=2 92.313/93.111s, c=4 84.952/72.380s, c=8 79.500/58.558s. Every cell wrote 10,000 files with zero failures and full readback; `rf3_verification=not_run`. Sparse c=2 arrivals, interleaved repeats, 32+ tails, cross-Client/process/FUSE, cross-host, power loss, 24h and formal performance remain OPEN.

2026-12-10 Five-track review at HEAD `5ecd2230`: [multiwriter-five-track-review-5ecd2230-20261210.md](multiwriter-five-track-review-5ecd2230-20261210.md) records the current scoped closures and orders the next work without adding qualification. P0 is follower serving drain: target-local Files quiesce proof and Authority status must be forwarded by Meta identity to the stable leader, committed under the exact target NodeID, and observed by the target before its barrier is released; leader self-drain remains unchanged. P1 is the already-running direct/session 3000-round soak; P2 is a bounded RAID/EC long-steady harness under the one-million-operation ceiling; P3 is the `>4` started-rollback member projection; P4 is one crash-prefix write-path protocol change with same-ELF A/B. Production default, cross-host, physical power loss, 24h, K8s/HSM/remote audit and formal performance remain OPEN.

2026-12-10 Reverse native serving: [reverse-native-serving-cut57-20261210.md](reverse-native-serving-cut57-20261210.md) proves the retained control-copy cut 57 can be reverse-converted, replayed, served by real three-Meta/three-Data processes, read back byte-for-byte for pre-cut and post-closed files, and survive two leader SIGKILL/restart rounds. Same-host loopback only; single-chain R4, cross-host, power loss and production default remain OPEN.

2026-12-10 Five-track review at HEAD `477a2c2b`: [multiwriter-five-track-review-477a2c2b-20261210.md](multiwriter-five-track-review-477a2c2b-20261210.md) records scoped facts for the HashiCorp production switch, started-rollback, write-path performance, RAID/EC online faults and direct/session gates, plus the 3h direct/session soak FAIL. It orders soak-fixture port/lifecycle hardening, live-leader self-removal, 10k c8 production-shape write measurement, bounded RAID/EC long-steady and an operator/external-blocker update. No new qualification; cross-host, power loss, 24h, K8s/HSM/remote audit and formal performance remain OPEN.

2026-12-10 Reverse native replay: [authority-hashicorp-reverse-native-replay-20261210.md](authority-hashicorp-reverse-native-replay-20261210.md) adds `server migration-authority-reverse replay-native`. It copies (never opens) the validated reverse genesis, refuses existing authority/metadata/index paths, opens the weighted Authority inactive, replays namespace/placement/writerlease to the manifest cut and reopens the durable natives. Real retained cut 47 reached 46/45/47 with the source still re-validatable; Data readback, serving, double SIGKILL and cross-host remain OPEN.

2026-12-10 Five-track review at HEAD `07a51ceb`: [multiwriter-five-track-review-07a51ceb-20261210.md](multiwriter-five-track-review-07a51ceb-20261210.md) reorders the remaining work after the reverse primitive and operator lifecycle landed: P0 is offline native replay of the reverse artifact to the retained cut, then real multi-process serving with byte readback and native-stage double SIGKILL, then the single migration→HashiCorp→started-rollback→reverse chain. It records write-path, RAID/EC, direct/session and partition-membership gaps without adding qualification; cross-host, power loss, 24h and production-default flips remain OPEN.

2026-12-10 RAID/EC rebuild ENOSPC: [array-rebuild-enospc-20261210.md](array-rebuild-enospc-20261210.md) adds `TestArrayRebuildENOSPCPartFailsClosedAndResumes` on real raid10 and ec(k=4,m=2) `backend.Local` members. With member 0 replaced, eight seeded keys select it; every replacement part publish returns `ENOSPC` during rebuild. The sidecar persists `failed/Failed=1` with empty cursor and `Processed=0`, the replacement has no commit record, and the failed key's `Stat` is `ErrArrayUnavailable`. Clearing the fault and resuming the same sidecar reaches `complete/Failed=0` with 8/8 repaired, byte-identical readback, superblock and clean reopen. `-count=1` 0.19s, `-count=3` 0.688s, focused race 1.326s. Test-only; no production/wire/volume/Sync/RF3/Lease/CAS change. Same-host Local injection only; physical full disk, dm EIO, hot-swap, torn write, cache power loss, cross-host, 24h and formal performance remain OPEN. See [record](array-rebuild-enospc-20261210.md).

2026-12-10 Migration Authority prepare interruption: [migration-authority-prepare-interrupt-20261210.md](migration-authority-prepare-interrupt-20261210.md) adds a real product-process SIGKILL gate. The executor was killed after 6,127,616 of 117,473,280 source bytes (1.54–2.72 MiB across repeats); source and destination are on different isolated disks so `copy_file_range` cannot hide the copy window. The source SHA-256 stayed identical, no destination appeared, and the deterministic staging directory contained only the partial hidden temp copy. A blind retry failed closed without consuming staging; archiving that directory and rerunning the exact command published a destination accepted by `ValidatePreparedAuthorityMigration`, and rollback/repeated-rollback preserved quarantine. PASS 20.80s, `-count=3` 38.791s, product ELF `27fc58b4...`, disk4 source root `compactfs-migration-authority-source-2328636289` and disk2 destination root `compactfs-migration-authority-destination-359431819`. Test-only; no wire/volume/Sync/RF3/Lease/CAS change. Automatic staging cleanup, multi-member interruption, migration→HashiCorp→started-rollback→weighted composition, default cutover, cross-host, power loss, 24h and formal performance remain OPEN. See [record](migration-authority-prepare-interrupt-20261210.md).

2026-12-10 Five-track review at `69c4f55f`: [multiwriter-five-track-review-69c4f55f-20261210.md](multiwriter-five-track-review-69c4f55f-20261210.md) records current status and next steps without new qualification. Write path is bounded by Authority/Raft durable boundaries and ordered ranges, not lock polling; both `lockContext` adaptive polling and legacy-direct `Server.mu`/`f.mu` wait release were neutral/negative and reverted. The 10k c8 lane is ~77.5–78.9s (~126–129 files/s). HashiCorp is product-selectable with scoped three/four-member election, SIGKILL, approval, certificate, started-rollback and systemd evidence, but production default, migration→HashiCorp→started-rollback→weighted composition, prepare failure injection, cross-host, power loss and operator integration remain OPEN. RAID/EC short-source × ENOSPC now has seven-layout fail-closed tests; physical faults and 24h remain OPEN. direct/session and netns tracks are scoped; 24h/cross-host OPEN. Same-host loopback only.


2026-12-10 Write-path lockContext A/B rejected: clean `82c0d22a` versus a temporary candidate that replaced the fixed 1 ms `lockContext` poll with 25µs→1ms adaptive backoff (`53d80a42`, not retained), fresh three-Meta/three-RF3-Data, 10k×4KiB c8, two alternating pairs. Median wall 78.854→78.719s (+0.17%), p50 -0.99%, p99 +6.2% (worse), 0 failures and RF3 seed correlation over 20,000 objects; the candidate was reverted. Fixed-tick polling is not the main bottleneck. Next is the structural `Server.mu`/`f.mu` window in `tryLegacyDirect` and `direct.publish_commit_close`, which must be pinned and proven against session close/abort/Quiesce races with crash-prefix tests before any same-ELF A/B. Same-host loopback; not cross-host, power-loss or formal performance. See [record](writepath-lock-context-ab-82c0d22a-20261210.md).

2026-12-09 Direct client reconnect session handover: `Client.reconnect` now closes the fenced previous session through the recertified transport before publishing the new generation (`session.close`, bounded 5s, idempotent; a lost reply keeps the SessionTTL fallback). This immediately releases old handles and unpublished direct plans so a reconnected writer can commit the same file instead of blocking on its own orphan plan for two minutes. Regression `TestDirectReconnectRejectsStaleHandleAndOrphanPublish` uses a real Files/RF3 direct fixture: old handle write/publish `ESTALE`, old session/plan absent, committed baseline byte-identical, orphan absent from placement, fresh write commits and reads back. Same-host loopback only; cross-host, power loss, 24h retention and formal performance remain OPEN. See [record](direct-reconnect-session-handover-20261209.md).

2026-12-09 10k product write-path matrix at `524a6f18`: [writepath-10k-product-matrix-20261209.md](writepath-10k-product-matrix-20261209.md) records two same-host fresh-cluster matrices at 10,000 × 4 KiB files. `batchcmp` three alternating rounds: scalar median 73.50 files/s vs K=8 121.87 files/s (1.658x), scalar p50 9.404 ms vs K=8 request p50 31.470 ms (3.934 ms/file), all 0 failures/full readback. `writepath` c=1 vs c=8 independent SDK processes: 74.74 vs 126.72 files/s (1.695x), c=8 p50 48.652 ms per file, p99 91.686 ms, all 0 failures/full readback. Product ELF `2a9e0402…`. The small multi-writer gain is attributed to scalar create-with-lease still crossing three Authority ranges and per-command durability; group commit cannot merge shared writerlease domains. Not 100k/1M, 32-writer tail, formal performance, cross-host or power loss.

2026-12-09 Old/current 2×(1k/10k) qualification at `156a34a0`: [old-singlewriter-156a34a0-2x2-qualification-20261209.md](old-singlewriter-156a34a0-2x2-qualification-20261209.md) records a PASS for the declared 2-round × 1,000/10,000 matrix (report SHA-256 `61c44232…`, wall 1,958.739 s, 22 stages, `success=true`, `errors=[]`). Legacy `f761ef6e` single-process Afero versus current `156a34a0` three Meta + three RF3 Data + one SDK writer (product ELF `3c30ec53…`, client `d4a861c9…`). 10k paired medians current/legacy: create 462.2/7,790.3 (0.0593), write 113.5/1,232.2 (0.0921), append 65.2/1,085.6 (0.0600), random_read 290.9/29,074.7 (0.0100), stat 1,145.8/879,223.8 (0.0013), list 80,365.5/2,825,675.1 (0.0284). `file_record_floor` 687,398, `not_proven`, below the 1,000,000 cumulative limit. Not 3 rounds, 100k/1M, cross-host, power loss or formal performance.

2026-12-09 Four-member started-rollback under real systemd units: [migrated-started-rollback-systemd-20261209.md](migrated-started-rollback-systemd-20261209.md) makes `CPFS_META_SYSTEMD_SUPERVISOR=1` launch the full process set as product ELF under `systemd-run --property=Type=exec --collect`: initial three Meta + `meta-4` + three RF3 Data, four control-only copies and the post-`closed` full restart. Each run records 18 unit starts over 11 unique units, all `ppid=1`; control-only and post-closed are covered. `-count=2` PASS 12.92/12.42s (25.361s), roots `/srv/compactfs-xfs/disk4/mw-startedrb-sysd-20261209j/...`; non-systemd lane still PASS 11.29s. The operator snapshot now rediscovers the post-drain leader instead of reusing the cold-start endpoint. Same-host systemd only; not K8s/operator, cross-host, power loss, 24h or formal performance.

2026-12-09 Membership approval leader-change negative: [meta-membership-approval-leader-change-20261209.md](meta-membership-approval-leader-change-20261209.md) adds a store-level process-local test and extends the real four-Meta/three-RF3-Data product lifecycle under `CPFS_META_MEMBERSHIP_APPROVAL=1`: a two-principal token issued by the old leader for plan revision 2 is rejected by the replacement with `unknown or already used`, the replacement plan revision stays 1, and the same token is also rejected after the killed process restarts and catches up. `-count=3` PASS 11.69/9.12/11.98s (32.803s), retained 8.83s, binary `ca48177f...`, root `/srv/compactfs-xfs/disk4/compactfs-hashicorp-membership-2427334315`. The fixture now passes the installed revision file on post-successor restarts. Same-host loopback only; distributed dual control, HSM/KMS, remote audit, K8s/operator, cross-host and power loss remain OPEN.

2026-12-09 Five-track review at HEAD `156a34a0`: [multiwriter-five-track-review-156a34a0-20261209.md](multiwriter-five-track-review-156a34a0-20261209.md) records the current closure and remaining gaps without adding PASS. HashiCorp engine/FSM/mTLS, planned dynamic membership, dual approval, audit, certificate rotation and systemd drain each have scoped same-host evidence, but the production composition of approval/audit/certificate/started-rollback and a leader-change token negative remain OPEN. started-rollback full four-member lifecycle is closed scoped; the external-systemd composition, >4 members, cross-host and power loss remain OPEN. Write path has product K=8 1k and a running 2x2 old/current matrix; 10k/8/32-writer and 100k/3-round qualification remain OPEN. RAID/EC online/rebuild evidence is scoped; physical EIO/hot-swap/torn-write and bounded long-steady remain OPEN. direct/session leader-change fencing is scoped; client-level ESTALE recovery, 24h retention, cross-host and power loss remain OPEN. Execution order: finish the running old/current verification, then the approval-token leader-change negative, started-rollback under real systemd, K=8 10k/8-writer, bounded RAID/EC long-steady, and client-level direct/session evidence.

2026-12-09 Product K=8 deferred-grant A/B: [writepath-deferred-grants-product-ab-20261209.md](writepath-deferred-grants-product-ab-20261209.md) runs the real product ELF as three Meta/three RF3 Data with one independent writer process on disk4, `batchcmp` at 1,000 files, three paired fresh-cluster rounds. Control `1c49bf16...` from `d361b24b` vs candidate `72d88d60...` from HEAD: K=8 median 228.03→255.22 files/s (+11.92%), p50 34.745→30.853 ms, p99 38.362→35.440 ms; scalar lane 109.61→108.21. Zero failures, full readback, RF3 correlation passed. Same-host loopback diagnostic; 10k/100k/1M, 32-writer tails, cross-host, power loss and formal performance remain OPEN.

2026-12-09 Meta membership approval real process lifecycle: [meta-membership-approval-process-20261209.md](meta-membership-approval-process-20261209.md) runs the real four-Meta/three-RF3-Data product ELF with `CPFS_META_MEMBERSHIP_APPROVAL=1`: a second admin identity is injected before startup, and add/remove/plan r2/r3/r4/certificate mutations each require two distinct principals and a one-use exact token. `-count=3` PASS 28.749s, retained run 8.25s, binary `2701df25...`, root `/srv/compactfs-xfs/disk4/compactfs-hashicorp-membership-3497624031`. Same-host loopback only; cross-host, power loss, K8s/operator, HSM/KMS and remote audit remain OPEN.

2026-12-09 Meta membership two-principal approval: [meta-membership-approval-20261209.md](meta-membership-approval-20261209.md) adds an opt-in per-process approval gate for `authority.membership.plan|certificate|add|remove`. Two distinct admin principals approve the exact action/plan digest/target/evidence tuple; the second receives a one-use token consumed before the mutation. `server membership-approve` prints pending/token and `server membership-certificate` accepts `--approval-token`. Pending/token state is in-memory and discarded on restart (re-approval required); this is not distributed dual control, HSM/KMS, remote audit or K8s/operator. Focused normal/race tests pass.

2026-12-09 Added [hashicorp-certificate-rotation-operations-20261209.md](hashicorp-certificate-rotation-operations-20261209.md): admin-only `authority.membership.certificate` and per-node `server membership-certificate` install a replacement mTLS leaf against the exact live v2 old+new plan. The server validates bounded PEM material, swaps the single leaf+hello snapshot, rejects a pinned foreign-CA leaf, and returns the active fingerprint; the CLI verifies that fingerprint and private-key permissions. Real four-Meta/three-RF3-Data product ELF: v1 r1→AddVoter meta-4→r2 three survivors→v2 r3 old+new→per-node rotation→32 KiB write/read→v2 r4 new-only→leader SIGKILL→replacement write/read→killed member restart with new files and plan r4. `-count=2` PASS 8.53/9.81s, binary `26757dce...`, evidence `/srv/compactfs-xfs/disk4/certops-20261209`. Same-host loopback; cross-host, physical power loss, 24h, K8s/operator, dual approval/audit, CA/HSM rotation and formal performance remain OPEN.

2026-12-09 Extended [array-rebuild-dm-second-fault-20261209.md](array-rebuild-dm-second-fault-20261209.md) to four layouts: the same real two-device loop+dm+ext4 gate now also covers raid50(6,group3) and raid60(8,group4) beside raid10 and ec(k4,m2). RAID10's fully failed pair and RAID50's two-of-three group fail reads closed; RAID60 reconstructs from two parity shards; EC reads from the remaining four. Failed-group writes and every EC write fail closed with zero records, intact groups commit, and the same sidecar converges after recovery (28/28 raid10/raid50/raid60, 24/24 EC) with byte-identical readback and commit records. `-count=1` 3.068s, `-count=3` 9.250s, focused race 4.998s. Same-host kernel EIO only; physical hot-swap, short/torn writes, power loss, cross-host, 24h and formal performance remain OPEN.

2026-12-09 Added [array-rebuild-dm-second-fault-20261209.md](array-rebuild-dm-second-fault-20261209.md): `TestArrayRebuildTwoDeviceEIOFailsClosedAndResumes` uses two independent real loop+dm+ext4 members per layout. With the empty replacement already rebuilding, member 0 turns to `error`, persists `failed` at `cursor=chunks/dm2-seed-002`/`processed=3/18`; member 1 then also turns to `error` (verified by direct block-device EIO reads) without changing the sidecar. RAID10 reads needing the fully failed mirror pair return `ErrArrayUnavailable`, all other RAID10 reads and every EC(k4,m2) read return byte-identically; RAID10 writes to the failed pair fail closed with no record while `[4,5]` writes commit; every EC write fails closed. A second rebuild attempt with both devices EIO fails closed. The test exposed a fail-open inventory defect: a stripe group with no enumerable member shrank `Total` from 24 to 17 and published `complete`. `rebuildInventory` now requires each stripe group to have an enumerable member and persists `failed/Failed=1/LastError` while retaining the previous cut; a deterministic Local-fault regression covers it. After restoring both members the same sidecar reaches `complete` (28/28 raid10, 24/24 EC), all seed/window/independent payloads and commit records read back identically, and a reopened array matches. `-count=3` 4.881s, race 3.146s, backend 15.175s, full repository test/vet/pure build pass. Same-host loop+dm kernel EIO only; physical hot-swap, short/torn writes, power loss, cross-host, formal performance and raid50/60 combinations remain OPEN.

2026-12-09 Added [deletion-fence-meta-activation-bind-20261209.md](deletion-fence-meta-activation-bind-20261209.md): `activateMetaPlacementIdentity` now binds a Meta's identity under the generation-only `AdmitSweep` admission and installs the full publication admission (including a replicated deletion fence) only after the bind succeeds and before Files opens. The previous ordering made a startup online-GC fence block every standby activation with `EBUSY: deletion fence is active`; Data could not register, so the real three-process gate timed out at Data `/healthz` 20s. The new unit regression proves an active fence does not block the bind while the subsequent publication admission still returns `EBUSY`/`ErrDeletionFenceActive`; the real three-process gate passes `-count=3` 4.05/3.64/3.14s (10.854s), including leader change, exact end and crash-orphan GC. No W1/W2 wire, bucket, snapshot version or FSM change; cross-host, power loss, 24h retention and formal performance remain OPEN.

2026-12-09 Added [meta-migrated-addvoter-four-member-cold-restart-20261209.md](meta-migrated-addvoter-four-member-cold-restart-20261209.md): the real migrated three-member HashiCorp target now takes an online AddVoter of meta-4 and cleanly cold-restarts all four product processes. The empty-root voter gets the authoritative InstallSnapshot, the runtime FSM records an exact restart cut, startup installs and verifies namespace/placement/writerlease natives, committed membership becomes four, and post-restart write/read succeeds. The index-1 imported bootstrap log is pruned only after snapshot/configuration validation; fresh native targets fail closed on missing/drifted snapshot identity, domains or non-empty state. PASS 6.50s, warm add 469ms, cold restart 1.87s, disk4. Same-host loopback only; started-rollback, cross-host, power loss, 24h, production supervisor and formal performance remain OPEN.
2026-12-09 Added [data-admission-queue-20261209.md](data-admission-queue-20261209.md): `ServerConfig.AdmissionWait` (default 2s) and `AdmissionQueue` (default 4096) turn the Data slot check into a bounded FIFO wait shared by Server and Forwarder. A full queue or expired wait returns the same pre-body/pre-lock/pre-staging `ErrBusy`, so `IsCapacityBusy` retry semantics are unchanged. At the production 16-slot default, whole-file K=8 moved from 4 failed lanes at 8 writers and 25 at 32 writers to passing all cells; 32-writer off repeats were 260.1/271.6/284.7 files/s. v4 had no throughput win and a worse 32-writer p99 in the single paired run. Same-host fixture only; cross-host, power loss, 24h and formal performance remain OPEN.

2026-12-09 Added [authority-hashicorp-systemd-supervisor-20261209.md](authority-hashicorp-systemd-supervisor-20261209.md): the HashiCorp serving-drain lifecycle now also runs with every product Meta/Data member as a real systemd transient unit (`CPFS_META_SYSTEMD_SUPERVISOR=1`). The helper launches `systemd-run --property=Type=exec --collect` units, kills with `systemctl kill --signal=KILL`, stops with `systemctl stop`, asserts each service MainPID is reparented to PID 1 and writes unit/MainPID/ppid/InvocationID evidence. Disk4 `-count=3` PASS 6.87/7.68/5.86s (20.420s) across follower-forwarded begin, drain EBUSY, leader SIGKILL, term+1 replacement, same-root catch-up, second SIGKILL, both legal election outcomes, exact End and reactivation. Test-only; no wire/format/Sync/RF3/Lease change. Same-host systemd is an external service supervisor, not Kubernetes/operator, dual-control approval/audit, certificate hot rotation, cross-host, power loss or formal performance.

2026-12-09 Added [writepath-capacity-busy-budget-20261209.md](writepath-capacity-busy-budget-20261209.md): `putReplica`'s exact pre-admission `503`+`ErrBusy` retry budget rises from 10 (~1.9s) to 30 bounded jittered attempts (~6.5s). The clean 32-writer × K=8 v4 lane that failed at batch 0/writer 26 now passes; a matched off/v4 single 64x run gives 270.0 vs 262.3 files/s and p99 179.3 vs 205.7ms, so this is a saturation-resilience fix, not a throughput claim. Only pre-admission capacity refusals are retried; RF3, receipts, lease/fence/CAS, Sync and formats are unchanged. Same-host fixture only; cross-host, power loss, 24h and formal performance remain OPEN.

2026-12-09 Added [array-rebuild-record-replica-eio-20261209.md](array-rebuild-record-replica-eio-20261209.md): on real `backend.Local` raid10 and ec(k4,m2) arrays, a replacement member publishes superblock and all parts but its commit-record write fails with injected EIO during `RunRebuild`. The run persists `failed/Failed=1` with cursor `""`/processed 0, sibling records exist but `Stat` stays unavailable; after clearing the fault the same sidecar resumes to `complete/Failed=0`, converges all nine record copies (eight live plus one tombstone), reads live payloads back and keeps the tombstone hidden. `-count=3` 0.662s, focused race 1.341s, backend 16.000s. Test-only same-host injection; physical EIO/hot-swap/torn write, cross-host, power loss and formal performance remain OPEN.
2026-12-09 Extended [array-rebuild-dm-ioerror-20261209.md](array-rebuild-dm-ioerror-20261209.md) with a current-HEAD rerun at `01e9d980`: `-count=3` PASS 3.012s over raid10 and ec(k=4,m=2), each with a real loop+device-mapper `linear→error` member under ext4 during background rebuild. Rebuild persists failed, selected writes fail `ErrArrayUnavailable` with the real kernel EIO/read-only error and leave no record, committed data reads back, and the same state directory resumes to `complete/Failed=0` after unmount→linear→e2fsck→remount. Same-host only; physical hot-swap, short/torn writes, cross-host, power loss and formal performance remain OPEN.
2026-12-09 Added [writepath-release-batch-v4-20261209.md](writepath-release-batch-v4-20261209.md): writerlease journal v4 carries 2..64 exact release targets under one fence and no domain-epoch advance; apply validates the complete set before removal. The fused K-file final range drops from `placement×K, namespace×1, writerlease×K` to `placement×K, namespace×1, writerlease×1` (K=8: 17→10 commands), with a separate all-voter v3+v4 capability gate. Real three-voter/three-RF3 Local tests cover K+2 payloads, per-lease fallback and altered-target zero-state rejection. No throughput claim; product K=8 journal shape, crash prefix, 8/32 A/B, cross-host and power loss remain OPEN.
2026-12-09 Added [hashicorp-effective-membership-projection-20261209.md](hashicorp-effective-membership-projection-20261209.md): the immutable three-member migration target plus an online four-member plan previously could not cold-restart because peer resolution and snapshot producer coverage used only the target manifest. Membership plans now carry optional per-member PeerNodeID/Incarnation/Epoch bound by digest; runtime resolution and snapshot projection use the live plan as the effective set while retained target members must still match exactly, and plan-only members without identity fail closed. Focused assembly/preflight, snapshot projection, successor-identity and live FSM refresh tests pass; a real migrated-target four-member cold restart and started-rollback remain OPEN, as do cross-host, power loss, 24h, production supervisor and formal performance.
2026-12-09 Added [hashicorp-membership-direct-session-fencing-20261209.md](hashicorp-membership-direct-session-fencing-20261209.md): test-only extension of the real four-Meta/three-RF3-Data membership product test holds a real direct writer lease (uncommitted RF3 publish, Fence=1/Epoch=6), SIGKILLs the current leader, and proves the replacement rejects the old session begin/commit/publish_commit with EBADF, keeps zero old leases, returns ESTALE for the old plan, and grants Fence=2 with a verified mapping before old-leader catch-up and a second plan/leader-SIGKILL cycle. PASS 7.48s single and 7.77/9.49/7.40s `-count=3`, binary `534a98d4...`. Same-host loopback only; cross-host, power loss, 24h, production supervisor and formal performance remain OPEN.
2026-12-09 Added [hashicorp-membership-online-plan-install-20261209.md](hashicorp-membership-online-plan-install-20261209.md): live HashiCorp plan revision install validates the exact successor and full mTLS pin table, fsyncs the per-engine plan, then swaps transport routes/pins and configuration-log authorization without restart. Real four-Meta/three-RF3-Data product run covers online plan r2 on three survivors, RemoveServer of meta-3, 32 KiB writes before/after leader SIGKILL, replacement and old-leader catch-up, PASS 5.72s. Same-host loopback only; existing-member certificate hot rotation, new-member snapshot/restore, cross-host, power loss, 24h, production supervisor and formal performance remain OPEN.
2026-12-09 Added [started-rollback-current-head-901a964e-20261209.md](started-rollback-current-head-901a964e-20261209.md): current-HEAD product-ELF rerun of the full started-rollback lifecycle after HashiCorp membership wiring; two real SIGKILL windows, offline proof rebuild, three control-only, quarantine, closed and post-closed full-Meta serving, PASS 12.86s. Same-host loopback only; cross-host, power loss, 24h, production supervisor and >3-member choreography remain OPEN.
2026-12-09 Five-track review at HEAD `28f98d40`: [multiwriter-five-track-review-28f98d40-20261209.md](multiwriter-five-track-review-28f98d40-20261209.md) is review/plan only, no new PASS. It keeps HashiCorp dynamic membership/production supervisor, started-rollback operator composition/>3 members, write-path fixed cost/product profile, RAID/EC 100k bounded audit and physical faults, and direct/session dynamic-membership/24h/cross-host gaps OPEN; next is a versioned membership plan plus engine-side AddVoter/RemoveServer and a real add/remove drill.
2026-12-09 Extended [writepath-coalescing-product-ab-20261209.md](writepath-coalescing-product-ab-20261209.md) with a 10k-file product A/B at clean `40e724ab` (`--coalesce-files 10000`, four cells totalling 40,000 operations, separate fresh clusters and disk4 roots). Off: 107.78 / 142.48 / 156.21 / 159.72 files/s. On (200 µs, max 8): 97.01 / 127.25 / 145.78 / 207.30, so only 8 threads gain (1.30x) while 1–4 threads lose 7–10%; c=8 p99 improves from 116.3 to 89.9 ms. Every cell wrote 10,000 files, all `durable_closed` with zero `rejected`/`unknown` and 10,000/10,000 read back. The default stays off; enabling it is only defensible for high-concurrency, same-parent shapes. 100k, cross-Client aggregation, 32+ writer tails, cross-host and power loss remain OPEN.

2026-12-09 Added [writepath-fuse-mount-baseline-20261209.md](writepath-fuse-mount-baseline-20261209.md): the new `benchmark-multiwriter.py --profile fuse` runs one real kernel FUSE mount process over the three-voter/three-RF3 cluster while c=1/2/4/8 independent POSIX processes create 1,000 new 4 KiB files each with `O_EXCL`+`Write`+`Sync`+`Close`, then read every file back. Clean `34fbc450` on disk4: 64.73 / 107.73 / 113.35 / 113.13 files/s, p50 15.36 / 18.41 / 35.16 / 70.39 ms, p99 17.99 / 22.56 / 39.59 / 76.33 ms, 4,000 files verified with zero failures. It is not a coalescing A/B: separated FUSE writes use the core chunked `WriteAt` path, not the SDK `CreateDataWriteClose` lane, so the profile rejects coalescing flags and no on/off claim is made. Close `EINTR` after an explicit fsync is counted rather than retried (Linux detaches the descriptor), and every non-EINTR close error still fails. FUSE-side whole-file aggregation needs a deferred-create protocol and remains OPEN, together with 10k/100k, 32+ writer tail latency, cross-host, RAID/EC, crash and power loss.

2026-12-09 Added [writepath-scalar-coalescing-20261209.md](writepath-scalar-coalescing-20261209.md): an opt-in per-Client coalescer (`EnableWholeFileCoalescing(window<=25ms, 2..8)`) groups concurrent scalar `CreateDataWriteClose` calls into the existing K<=8 create/prepare/publish batch protocol. No server method, wire, volume format or capability changed; each call keeps its own session/handle, lease/fence/epoch/CAS, descriptor, RF3 receipts and exact `durable_closed`, a lone call still uses the scalar fused lane, the queue is bounded, a definitely-refused batch (for example a duplicate name) is re-run per call so an unrelated name still succeeds, and indeterminate/transport outcomes are never replayed. Real three-voter + three `backend.Local` disk4 A/B: 8 writer 90.37→187.3 files/s (2.07x), proposals 3.006→0.387/file, meta-syncs 3.000→0.381/file, about 84% of the explicit K=8 lane; 32 writer 95.42→162.9 files/s. Seven focused tests `-count=3` 13.018s, race 5.898s, full files package 124.263s. Cross-process aggregation, product wiring/default, formal old/new 1k/10k/100k, cross-host, power loss and 24h remain OPEN.
2026-12-09 Added [multiwriter-five-track-review-acfed92a-20261209.md](multiwriter-five-track-review-acfed92a-20261209.md): re-ranks the five tracks at HEAD acfed92a with no new PASS. OPEN: follower drain forwarding, production operator supervisor/approvals/dynamic membership/>3 members; operator-supervised started-rollback composition; write-path coalescer (scalar 70.79 files/s, 3.016 proposals/file, 3.000 meta-syncs/file) and any fixed-cost merge without a committed/Pending crash-prefix proof; physical EIO/hot-swap/long rebuild; 24h retention; cross-host and power loss. Closed scoped: three-process HashiCorp drain lifecycle, same-host started-rollback, RAID/EC online rebuild x detach x sustained write, direct/session publish-crash x leader change x fence GC. Profile under /srv/compactfs-xfs/disk4/profile-acfed92a/.
2026-12-09 Updated [authority-serving-drain-under-migration-20261209.md](authority-serving-drain-under-migration-20261209.md): the product surface is wired. `authority.serving_drain.begin_under_migration` accepts only `migration_id`+`token`, and the contacted leader resolves the immutable fence/operation/canonical evidence from its applied state before calling `Authority.BeginServingDrainUnderMigration`; caller-supplied fence/evidence is rejected. Both admin routers include the method, and `compactfs server drain begin --migration-id --token` requires both flags together (plain empty-object begin unchanged), with wrong hold/id/token mapped to `conflict` without a drain record. Real weighted Authority + product RPC/CLI E2E passes (`-count=3` 4.690s/0.658s, race 2.788s/1.383s); full `go test ./...`, vet and pure build pass. Three-process supervisor choreography, started-rollback composition, >3 members, cross-host and power loss remain OPEN.
2026-12-09 Added [authority-serving-drain-under-migration-20261209.md](authority-serving-drain-under-migration-20261209.md): `Authority.BeginServingDrainUnderMigration` composes a per-member drain with an operator-held migration fence. It requires the exact applied hold (migration id, operation token and fence digest) and a stable retired leader (`Active=false`, `Activation!=0`); ordinary `BeginServingDrain` still returns `ErrNotReady` on that member, so the `Active` check is not bypassed. The drain binds the retired cut, consumes no application sequence, leaves serving retired, and the exact self End still works while fenced. Real single-node HashiCorp and weighted Raft tests pass; product CLI/RPC wiring, three-process supervisor choreography, >3 members, cross-host and power loss remain OPEN.
2026-12-09 Added [writepath-concurrent-prepared-create-20261209.md](writepath-concurrent-prepared-create-20261209.md): prepared creates now reserve `(parent,name)` plus their inode range under the short directory lock and hold only the shared side of `Namespace.mutationMu`, so unrelated creates reach Authority concurrently while structural mutations still exclude the whole range; duplicate names get a non-blocking `ErrExists`, definite aborts skip in-process inode numbers, and out-of-order publishes only move parent times forward. Concurrent execution exposed and fixed a real product ABBA deadlock (create fail-closed took `Server.mu` while holding the namespace gate, while publish holds `Server.mu` then the namespace write gate) plus two fixture accounting defects. Scalar whole-file lane, 64x×2: 8 writer 97.28/102.3 files/s vs 83.99/87.16 before, 32 writer 95.09/97.24 vs 84.89, with `proposals/file` 3.006 and `meta-syncs/file` 3.000 unchanged. Group commit now refuses shared-domain callers with a definite `ErrGroupCommitDomainConflict`, and a caller refused during encoding no longer reserves domains. Same-host only; cross-host, power loss, 24h retention and formal performance remain OPEN.
2026-12-09 Updated [network-isolation-head-570b006f-20261209.md](network-isolation-head-570b006f-20261209.md) with the opt-in asymmetric phases (`CPFS_IPTABLES_ASYMMETRIC=1`): outbound-only and conntrack-ESTABLISHED-reply-only partitions on the real three-Meta/three-Data HashiCorp iptables gate, `-count=3` PASS 12.47/12.37/13.40s. Both refuse the write with an unchanged committed/applied/head cut and recover after allow; the record also documents that the first dport-based inbound rule was a rig false negative because leader dials from ephemeral ports. Same-host only; long/partial partitions, cross-host and power loss remain OPEN.
2026-12-09 Added [network-isolation-head-570b006f-20261209.md](network-isolation-head-570b006f-20261209.md): the weighted netns, HashiCorp netns and HashiCorp iptables gates were re-run at HEAD `570b006f` with the real product ELF (three Meta + RF3 Data), `-count=3` PASS 34.409s/54.726s/24.958s. They prove follower isolation with a committing majority and heal, `Active=false` plus refused minority writes (the iptables gate also proves the cut is unchanged), higher-term replacement, and stale-old-leader write rejection. Same-host only; dynamic membership, external supervisor, cross-host, power loss, 24h retention and formal performance remain OPEN.
2026-12-09 Updated [writepath-group-commit-20261209.md](writepath-group-commit-20261209.md) with the 8-writer A/B: group commit stays at 3.006 proposals/file for 0/250µs/3ms windows (83.99/87.16 → 79.22/80.86 → 56.29 files/s), because `Namespace.mutationMu` serializes the whole prepare→publish window and per-command journal/Apply/Sync still dominate. The capability stays off by default; the next step is per-name/inode prepared reservations with Authority CAS conflict retry.
2026-12-09 Added [writepath-group-commit-20261209.md](writepath-group-commit-20261209.md): `Authority.EnableGroupCommit` coalesces independent callers' ordered command plans into one weighted Raft range through `transactBatchMany`, keeping per-caller prepare, sequences, results, errors and per-command journal/Apply/Sync; failing or queued-cancelled callers are dropped alone, only the tail caller may carry the exact post-commit proof, and a full queue falls back to a single-caller proposal. Real two-voter weighted RPC tests cover merging, failure isolation and queued cancellation; `-count=3` PASS 4.656s, race 2.818s, authority 139.435s. Product wiring, 8/32-writer A/B, cross-host, power loss and formal performance remain OPEN.
2026-12-09 Added [authority-serving-drain-product-20261209.md](authority-serving-drain-product-20261209.md): `server drain begin` samples `Files.Quiesce` + canonical `QuiesceProof` and records the exact leader cut; the same generation admission now refuses active drains with `EBUSY`, Meta retirement/restart keeps Files unpublished, and authenticated `status`/exact `end` are exposed through the product CLI. Real single-voter Authority + real bolt/Memory Files tests cover the barrier proof, repeat-begin conflict, wrong-id/epoch rejection and admission recovery. The queued owner evidence is canonicalized by key, fixing the existing migration-fence path that used Go struct field order. External-supervisor three-process, follower drain, cross-host, power loss, 24h retention and formal performance remain OPEN.

2026-12-09 Added [meta-reactivation-admission-20261209.md](meta-reactivation-admission-20261209.md): the real iptables/netns gate exposed a product defect after the two-follower DROP phase was removed. A former leader regained leadership at a new term/activation but `BindAuthorityIdentity` — itself a placement commit — ran while the placement store still held the retired generation's publication admission, so the strict generation gate rejected it with `ESTALE` (2,716,857 retry lines) and `/healthz` stayed 503. `activateMetaPlacementIdentity` installs the new publication/sweep admission before the bind and activation failures back off one second. New unit test reproduces the retired-gate rejection; real netns `-count=3` PASS 7.71/8.74/8.77s, placement 9.109s, authority 135.788s, full suite/vet/build PASS. Same-host only; cross-host, power loss, 24h retention and formal performance remain OPEN.

2026-12-09 Added [deletion-fence-end-classification-20261209.md](deletion-fence-end-classification-20261209.md): a SIGQUIT dump proved a demoted Meta's GC defer retried `ErrNotReady` until the 30s cleanup deadline, blocking `RPCServer.Close`/`Authority.Close` and SIGTERM exit. `EndDeletionFence` now returns `ErrNotLeader` on role loss, `ErrNotReady` when not activated, and `ErrUnstableCut` only for a changing applied cut; the GC cleanup retries only that last case. Two-node follower, three-voter TCP and three-process SIGTERM evidence; cross-host, power loss and 24h retention remain OPEN.

2026-12-09 Updated [deletion-fence-three-process-20261209.md](deletion-fence-three-process-20261209.md) with the W5 orphan sweep on top of the leader-change composition: a real child writer publishes an RF3 object and descriptor with no namespace mapping and SIGKILLs itself; the orphan is asserted byte-present after the crash and after the operator end (so the held sweep and leader change did not delete it), then a real `authority.maintenance gc` on the replacement begins/ends its own fence and deletes it on all three Data roots (`Deleted=3` including the two EBUSY-attempt objects) while the baseline, post-end file and crashed writer's baseline still read back and a post-sweep write commits. `-count=3` PASS 3.56/2.92/3.14s, focused race 4.196s. The gated netns test keeps its retained-orphan negative. Same-host only; cross-host, power loss, 24h retention and formal performance remain OPEN.

2026-12-09 Added [online-gc-startup-fence-gate-20261209.md](online-gc-startup-fence-gate-20261209.md): `server meta --maintenance-gc` no longer refuses unconditionally. Startup now requires a non-nil replicated Authority scope; otherwise it fails with an explicit message. The GC Freeze callback uses the same predicate and still fails closed at runtime. Three-process partition/leader isolation and the orphan sweep remain OPEN.

2026-12-09 Added [deletion-fence-operator-recovery-20261209.md](deletion-fence-operator-recovery-20261209.md): authenticated `authority.deletion_fence.status`/`end` and `compactfs server deletion-fence` expose the applied fence and clear only an exact id+epoch; a mismatched end is rejected before it can enter the Raft log (the earlier shape closed the weighted node after a failed apply). Tests cover non-admin, strict JSON, wrong identity, exact clear, idempotent replay and no-Authority fail-closed; three-process partition and orphan sweep remain OPEN.

2026-12-09 Added [deletion-fence-gc-freeze-20261209.md](deletion-fence-gc-freeze-20261209.md): W4a makes `Store.GC`'s Freeze begin the replicated fence, run local `Files.Quiesce`, then end the exact fence; cleanup runs after both success and failure, only an unstable-cut error is retried, an uncleared fence is reported for explicit operator recovery, and a Meta without the replicated Authority scope fails closed. `--maintenance-gc` remains refused; three-process partition and operator recovery are OPEN.

2026-12-09 Added [deletion-fence-publication-gate-20261209.md](deletion-fence-publication-gate-20261209.md): W3 checks the replicated fence inside the Authority Transact prepare, refuses direct/create/placement publication with a definite EBUSY, holds the Authority gate across begin/end, and gates placement commits via `Store.SetAdmission` while GC pruning uses the generation-only sweep admission. A real single-node weighted test parks a prepare to prove begin ordering; three-process partition, GC begin/end wiring and `--maintenance-gc` remain OPEN.

2026-12-09 Updated [authority-deletion-fence-control-20261209.md](authority-deletion-fence-control-20261209.md) with W2: CPFSAIM1 v4 and CPFSAUS1 v5 carry the optional deletion fence, older versions stay readable and reject the field, capture no longer refuses, and every restore path installs the fence in the same durable transaction without clearing a local active fence. W3 later wired admission; `Store.GC` remains unwired.

2026-12-09 Added [authority-deletion-fence-control-20261209.md](authority-deletion-fence-control-20261209.md): replication-only deletion-fence control records reach both weighted and HashiCorp Apply paths, persist in a versioned bucket, advance epoch across begin/end, and refuse snapshot capture while active because versioned fence images do not exist yet. No admission check, GC wiring or `--maintenance-gc` opening; single-node real Raft tests only. See the record for the exact gap.

2026-12-09 Added [multiwriter-execution-plan-20261209.md](multiwriter-execution-plan-20261209.md): review/plan only at HEAD `1f2c0aa5`, no PASS. It decomposes the remaining work into W1 Authority deletion-fence control record, W2 snapshot versions, W3 commit-point admission, W4 GC wiring/enablement, W5 online orphan sweep, W6 operator drain, W7 write-path fusion/group commit, W8 dynamic membership, and records the F1-F5 invariants the fence must satisfy. The key code fact: `CommitAdmission` runs inside the Authority `Transact` prepare, while the current Meta generation check never reads a replicated deletion epoch; `Files.Quiesce` is process-local and cannot be promoted. Physical RAID/EC, cross-host, power loss, 24h retention and formal performance remain externally OPEN.

2026-12-09 Added [retention-config-windows-20261209.md](retention-config-windows-20261209.md): product Meta/Data now expose explicit GC grace, placement prepare TTL, Data protection TTL and minimum GC age. Zero preserves library production defaults (24h/10m); nonzero must be 1ms..24h and is intended only for isolated tests or an explicit recovery window. No confirmation, Sync, RF3, fencing, CAS or freeze change. TOML/CLI validation passes; `cmd/server` 55.227s.

2026-12-09 Added [raid-ec-current-head-ec2981a3-acceptance.md](raid-ec-current-head-ec2981a3-acceptance.md) and JSON: clean detached `ec2981a3` re-runs the eight-layout real multi-process RAID/EC matrix; runner pass, 8/8 validation, 86 objects/117,747,172 bytes SHA-256 readback, EC FUSE+direct overlap, zero failures, stable source/artifacts and terminal cleanup. Expected false checks are partial-stripe in-place update and RAID0 redundancy/loss gates. Replaces the stale `9c9b16d` binding; physical hot-swap/EIO/torn write, sustained writes during rebuild, cross-host, power loss and formal performance remain OPEN.

2026-12-09 Added [multiwriter-five-track-review-6096181f-20261209.md](multiwriter-five-track-review-6096181f-20261209.md): review-only status at HEAD `6096181f` with the product-CLI started rollback and persistent-Tx attribution closures. It orders RAID/EC sidecar v2 format/compat, EC tolerant rebuild, direct/session leader-change×crash×test-TTL GC, then batch-prepare design. No PASS added; production drain, dynamic membership, cross-host, power loss, 24h retention and formal performance remain OPEN.

2026-12-09 Added [writepath-persistent-tx-attribution-20261209.md](writepath-persistent-tx-attribution-20261209.md): the whole-file benchmark now reports per-file bbolt Tx deltas for leader placement, Authority, Raft and namespace. Three runs show scalar `8.031` Authority + `6.031` Raft + `1.031` placement Tx/file; K=8 `2.758` Authority + `0.762` Raft + `1.004` placement Tx/file. Raft amortizes ~7.9x, Authority ~2.9x, placement not at all; per-file begin/prepare remains the blocker. Test-only; no Sync/RF3/Lease/format/confirmation change. Same-host only; product multi-process, cross-host and formal performance remain OPEN.

2026-12-09 Added [started-rollback-product-cli-three-member-20261209.md](started-rollback-product-cli-three-member-20261209.md): the real started three-member seeded target is now passed to the product `server migration-authority-root-set rollback` CLI after committing `namespace=4`. It fails before quarantine with `fresh Authority root contains authority.db`; no quarantine appears and every `authority.db`/`hashicorp/raft.db` SHA-256 is unchanged. Focused PASS 1.343s / race 21.021s. Test-only; production supervisor drain, dynamic membership/removal, cross-host, power loss and formal performance remain OPEN.

2026-12-09 Added [authority-hashicorp-started-member-restart-20261209.md](authority-hashicorp-started-member-restart-20261209.md): the real three-process seeded HashiCorp target now proves a cleanly stopped member root restarts, rejoins and catches up the post-cut sequence, while a reduced two-member runtime set exits before `ready` with the target-manifest count mismatch. Focused PASS 0.69s / `-count=3` 2.302s / race 16.82s / package 137.572s. Test-only; no dynamic removal, operator drain, cross-host or power-loss claim.

2026-12-09 Added [multiwriter-five-track-review-4fb98462-20261209.md](multiwriter-five-track-review-4fb98462-20261209.md): review-only five-track plan at HEAD `4fb98462` (clean tree). It records that HashiCorp engine selection/mTLS/identity and the same-host real-source serving chain are already wired; the remaining code-adjacent work is started-group restart/rejoin and membership-removal evidence, then the product-CLI three-member rollback negative. It orders the remaining queue: direct/session leader-change×crash×test-TTL GC, versioned RAID/EC tolerant rebuild with explicit unavailable members, then placement/raft attribution before any >64-plan policy. Production supervisor drain, cross-host, physical power loss, 24h retention and formal performance stay OPEN. The separate authority-engine2 worktree is clean at `7dd4e39d` and its HashiCorp runtime commit is superseded by main; no cherry-pick. No PASS added.
2026-12-08 Added [writepath-batch-admission-20261208.md](writepath-batch-admission-20261208.md): `direct.begin_prepare_batch` reserves the whole K-item batch against production `MaxPlans=64`, subtracts its own remaining reservation per item, waits only under the request context and still returns definite `EAGAIN`; first writes now adopt their create-with-lease cleanup permit instead of needing `MaxPlans+1` permits. 8 concurrent K=8 batches are fully admitted and `durable_closed` through the combined lane; same-host production-plan benchmark median ~219.9 files/s, 0.619 commits + 0.744 syncs/file. No Sync/RF3/Lease/format/wire change; non-FIFO wait, 9+ batches, 32×K=8, cross-host, power loss and formal performance remain OPEN.

2026-12-08 Added [authority-rollback-started-three-member-20261208.md](authority-rollback-started-three-member-20261208.md): a real three-process seeded HashiCorp target commits at cut+1, stops cleanly, and every member independently refuses the legacy offline rollback with "not at the source cut", leaving no quarantine and intact `authority.db`/`hashicorp/raft.db`; a prepared-never-started baseline still rolls back. PASS 0.48s / `-count=3` 1.109s / race 9.588s. Cross-host, power loss and member restart remain OPEN.

2026-12-08 Added [started-rollback-partial-marker-crash-20261208.md](started-rollback-partial-marker-crash-20261208.md): the real product started-rollback lane now covers the partial stopped-marker window — one non-leader target stopped with its own marker, two real targets still serving behind a test-owned non-forwarding listener, SIGKILL at `owner_drained`, resume that recovers the stopped marker without redialing, a second SIGKILL after all three markers and before proof, and offline completion/inventory/proof rebuild through `closed`. PASS 13.22s / `-count=2` 22.881s. Same-host injected transport hold; cross-host, power loss, operator drain and formal performance stay OPEN.

2026-12-08 Added [test-infra-parallel-port-retry-20261208.md](test-infra-parallel-port-retry-20261208.md): the recorded `EADDRINUSE` flake in `TestPrepareFreshStaticSnapshotThreeMemberGroup` is fixed test-only by retrying the whole three-member setup with fresh addresses on a real bind collision (max 5). It explicitly does not claim the remaining `testTCPAddr` probe-to-bind window in other callers is gone.

2026-12-08 Added [array-rebuild-degraded-reads-20261208.md](array-rebuild-degraded-reads-20261208.md): real Local raid5 and ec(k=4,m=2) serve 1,152 byte-identical full reads while a replaced member is partially rebuilt (zero failures; raid5 p50 ~4.3ms, ec ~6.6ms), then complete and recover `Stat`/readback/reopen. It also records that a second missing EC member still stops the rebuild at the unreadable path with a resumable cursor, so tolerant repair remains OPEN. Test-only; degraded writes stay rejected.

2026-12-08 Added [writepath-whole-file-concurrency-matrix-20261208.md](writepath-whole-file-concurrency-matrix-20261208.md): 1/8/32-writer × scalar/K=8 on the real-bbolt/Local fixture, three runs. 8-writer K=8 median 203.7 files/s, 4.909 ms/file, 0.633 commits + 0.758 syncs/file (2.378x its scalar lane); 32-writer scalar 84.89 files/s. It records that production `MaxPlans=64` is exactly saturated by 8×K=8 (partial busy fails the batch closed), that the fixture raises limits only for the matrix, and that 32×K=8 is opt-in with no throughput claim. Same-host only; cross-host and formal performance remain OPEN.

2026-12-08 Added [writepath-capacity-busy-retry-20261208.md](writepath-capacity-busy-retry-20261208.md): placement retries only the Data server's definite pre-admission capacity refusal (503 + exact `ErrBusy`, before body/lock/staging) with 10 bounded jittered attempts, sharing the path between RF3 upload and maintenance re-upload. Focused tests cover 3-busy-then-success and persistent-busy exhaustion with no placement record. No Sync/RF3/lease/format change; other 503s and unknown results remain single-shot.

2026-12-08 Added [multiwriter-five-track-plan-a13de0da-20261208.md](multiwriter-five-track-plan-a13de0da-20261208.md): refreshed queue at HEAD `a13de0da` after the native commit/sync attribution and raid5/ec concurrent degraded reads closed scoped. Remaining order: 8/32-writer K=8 matrix, rebuild-window concurrent degraded reads, product partial-marker crash, multi-member rollback of an already-started HashiCorp target, then leader-change×publish-crash×retention×GC. It also records the test-cost finding (product ELF gates dominate; fix recorded port flake before shortening real fault windows) and keeps production drain, 24h retention, physical EIO/hot-swap, cross-host/power-loss and formal performance OPEN. No PASS added.

2026-12-08 Added [array-degraded-reads-20261208.md](array-degraded-reads-20261208.md): real `backend.Local` raid5 and ec(k=4,m=2) arrays lose tolerated members to injected read EIO, then run 16 goroutines × 25 full-object reads byte-identically. `Stat` stays fail closed while redundancy is incomplete; one further loss fails `Get`, and restoring members restores reads/Stat. Test-only; no degraded write, rebuild, format or confirmation change.

2026-12-08 Updated [writepath-whole-file-batch-lane-20261208.md](writepath-whole-file-batch-lane-20261208.md) with bbolt commit/sync attribution: the same three alternating pairs measure median 14.127→5.179 ms/file (2.728x) and exactly 2.000→0.250 leader meta commits per file plus 3.000→0.375 Syncs per file. The 8-file batch performs 2 commits + 3 syncs total, proving both ordered ranges are amortized without changing per-file begin/prepare, RF3, Sync/Close, lease or CAS. `BoltEngine.CommitCount` is a read-only diagnostic. Counts exclude placement.db, raft.db and Data fsync; cross-host and formal performance remain OPEN.

2026-12-08 Added [multiwriter-five-track-review-d61bfea4-20261208.md](multiwriter-five-track-review-d61bfea4-20261208.md): review-only status at HEAD `d61bfea4` with per-track closed scopes, hard gaps and ordered next actions. It records the two new scoped closures (scalar/batch whole-file 2.827x; seven-layout partial commit-record convergence on real Local) and keeps production supervisor drain, cross-host, power loss, formal performance, product partial-marker crash, leader-change×crash×GC, unreadable-member partial records, degraded-write policy, physical EIO/torn write/hot-swap and long-retention rehearsal OPEN. No new PASS.

2026-12-08 Added [array-partial-record-replication-20261208.md](array-partial-record-replication-20261208.md): real `backend.Local` raid1/5/6/10/50/60/ec members store every part, then one member's commit-record `PutImmutable` fails with injected EIO. The write fails closed, the missing record blocks `Stat`, and clearing the fault lets the next `Stat` replicate the identical record to all members; readback and reopen pass. The test also records that an identical immutable retry returns `ErrExists`, so callers must reconcile ambiguous writes by Stat/readback. `-count=3` 0.390s, focused race 1.238s. Physical EIO/torn write/hot-swap and cross-host/power loss remain OPEN.

2026-12-08 Added [writepath-whole-file-batch-lane-20261208.md](writepath-whole-file-batch-lane-20261208.md): `BenchmarkDirectWholeFileWriteLanes` compares scalar `CreateDataWriteClose` with K=8 `CreateDataWriteCloseBatch` on one three-voter fixture with real bbolt and three Local Data trees. Every item must report `combined`/`durable_closed`, so capability fallback cannot be counted. Three alternating pairs: median 14.278 → 5.050 ms/file, 70.04 → 198.0 files/s (2.827x), with lower per-file allocation. The run required `CPFS_WHOLEFILE_BENCH_ROOT` on disk4 and left no data behind. Test-only; Sync/RF3/Lease/format unchanged. OPEN: bbolt commits/object, 8/32-writer batch matrix, cross-host and formal performance.

2026-12-08 Added [writepath-sync-grouping-attribution-20261208.md](writepath-sync-grouping-attribution-20261208.md): a new `TestBoltConcurrentSynchronousUpdatesShareCommits` runs 32 goroutines × 20 synchronous `Update` calls against a real bbolt file and observes 61–69 commits for 640 updates (0.095–0.108 commits/write). That rules out a synchronous-barrier grouping defect; the 1/8/32-writer matrix's ~1.09 `meta.db` commits/write is caused by per-write arrival order (each mapping commit follows its own placement commit and RPC round trips), so widening the batch window or adding sync delay would only raise latency. No production, Sync, RF3 or format change. The supported amortization path is the existing batch surface (`CreateDataWriteCloseBatch`, `direct.publish_commit` combined/batch); batch-lane matched A/B, cross-host and formal performance remain OPEN.

2026-12-08 Added [array-rebuild-member-loss-20261208.md](array-rebuild-member-loss-20261208.md): with a RAID5 four-member real-Local array already rebuilding into an empty replacement (superblock initialized), two further members are detached during the rebuild pause by moving their trees aside and leaving a regular file at each configured path so `Local` cannot silently recreate them. The resumed rebuild fails with `ErrArrayUnavailable` at the first undecodable object, keeps the previous success in `cursor` and the state at `failed` with `processed` excluding the failed object. Restoring both trees and rerunning with the same state directory reaches `complete`, `repaired = total - processed_at_failure`, and a reopened array reads every seeded object byte-identically. `-count=3` PASS 0.42s, focused race PASS 1.26s. No production code, format, Sync, owner-marker or degraded-write change; physical hot-swap/EIO/torn write, concurrent degraded reads, commit-record convergence, cross-host and power loss remain OPEN.

2026-12-08 Added [started-rollback-target-proof-crash-recovery-20261208.md](started-rollback-target-proof-crash-recovery-20261208.md): the real product-ELF started-rollback coordinator is SIGKILLed at `owner_drained` after the target-stop RPC stopped all three Meta targets and published target-owned stopped markers, but before the target proof or `target_stopped` checkpoint. Offline recovery reads the identical fence from every stopped HashiCorp target root, requires the checkpoint operation token and every stopped marker, rebuilds completions, post-stop inventory and the canonical target proof without Stop/Wait, and advances the checkpoint without reopening the weighted source bbolt. The chain then completes whole-root control copies, three control-only processes (`meta-2` term 5), proof-bound quarantine and `closed`. PASS 11.18s at `/srv/compactfs-xfs/disk4/mw-startrb-crash5-mOBd5tmP`; new fence-bound unit tests remove the weighted source directory before recovery and reject different fences, tokens, proofs and completion inventories. Same-host loopback only; coordinator crash before target markers, production operator drain, cross-host, power loss and formal performance remain OPEN.

2026-12-08 Added [direct-crash-publish-gc-20261208.md](direct-crash-publish-gc-20261208.md): a real child process commits a baseline, publishes one RF3 object without a namespace mapping, fsyncs the lease/session/handle witness and SIGKILLs itself. The parent reopens the identical placement/meta/three real-Local Data trees as a replacement service instance, reads the baseline, gets `ESTALE` for the old lease, and after short TTLs a real `Store.GC` prunes the orphan placement, deletes 3 objects / 3×8192 bytes and removes the descriptor from every member while committed replicas survive. `-count=2` PASS 0.50–0.51s; focused race PASS 1.61s. Same-host replacement authority instance, not Raft leader election; 24h retention, cross-host and power loss remain OPEN.

2026-12-08 Added [array-rebuild-window-sustained-writes-20261208.md](array-rebuild-window-sustained-writes-20261208.md): a real `backend.Local` member tree is replaced, the background rebuild pauses after initializing the replacement superblock, and four writers write 12 new keys (selecting and independent) while the remaining rebuild proceeds. All writes and seeds read back, including after reopen; `-count=5` PASS 4.41s and focused race PASS 4.83s. The test exposed a real false-busy bug: the 256-slot in-process mutation stripe could collide for unrelated keys, so `Put` returned `ErrArrayBusy`; `beginMutation` now reports same-object busy only when the exact persistent owner marker exists and otherwise waits for the unrelated stripe holder. Cross-process same-object contention is unchanged.

2026-12-08 Added [array-partial-part-upload-eio-20261208.md](array-partial-part-upload-eio-20261208.md): real `backend.Local` RAID/EC members store `width-1` sibling parts, then one member returns injected `syscall.EIO` before any commit record. The write fails `ErrArrayUnavailable`, every selected member lacks the record, logical reads stay not-found, and exactly `width-1` parts remain; clearing the fault and retrying the same immutable put validates/reuses the parts, publishes all records, and reads back byte-identically through the array and after reopen. `-count=3` PASS 0.33s; deterministic injection, not physical device EIO.

2026-12-08 Added [writepath-redundant-meta-fsync-20261208.md](writepath-redundant-meta-fsync-20261208.md): `BoltEngine.Sync` now issues a file sync only when a successful bbolt commit happened since the previous successful sync. The first boundary is forced; a failed sync is retried for real; a racing commit advances the sequence so the next boundary covers it. Paired 25x 4 KiB direct A/B: `meta.db` fdatasync 63–64 → 36–37 per round. Wall time is unchanged within noise on this host, and Memory RF3 Data/same-host boundaries still apply.

2026-12-08 Added [hashicorp-serving-leader-kill-20261208.md](hashicorp-serving-leader-kill-20261208.md): the real served target now survives a serving-leader SIGKILL. A paused writer holds a durable lease/handle and a published-but-uncommitted RF3 object; the fixture SIGKILLs the real Meta process, the replacement leader takes over at a higher term and fences the old token before expiry, old handle/lease mutations return `EBADF` with zero leases, a fresh handle commits, and the killed member restarts and catches up. PASS 11.18s and `-count=2`; served `target-meta-1` term 2 → `target-meta-2` term 3; all files read back. `assertOldSessionFenced` must run before `assertReplacement`. Cross-host, power loss, operator drain and formal performance remain OPEN.

2026-12-08 Added [hashicorp-serving-from-real-source-20261208.md](hashicorp-serving-from-real-source-20261208.md): the activated captured target now reaches real serving. `CollectHashiCorpInitializationTransition` produces the whole-transition proof on the real three-process cluster (leader sandwich, three member captures, seed/hold/restore/Complete binding; six negatives rejected), `Prepare...ForVerifiedTransition` persists the plan, `Resume...` publishes per-member authorization, and the served leader returns `/healthz` 200. A direct RF3 client reads the migrated pre-cut entry (inode 2, 8192 bytes) and writes/reads `after-cut-target.bin`. `-count=2` PASS 8.41s/8.65s, leader `target-meta-2` at term 2. The capture needs explicit owned-Data quiescence and an in-flight-heartbeat drain; that is a test window, not an operator drain. Leader SIGKILL, old-writer rejection, restart catch-up, operator drain, cross-host and power loss remain OPEN.

2026-12-08 Added [hashicorp-activation-from-real-source-20261208.md](hashicorp-activation-from-real-source-20261208.md): the real-source held HashiCorp target now activates. Three empty target Data processes satisfy the RF member gate; the activation transition intent is collected from the real receipt/seed/restore/state with `ReleaseAt = hold.CreatedAt`, then Resume publishes per-member conversion evidence and activation release. The real three-process cluster reaches `Active=true, Ready=true`, the leader writes attempt+complete, and business stays held with the serving-authorization refusal. PASS 7.56s, leader `target-meta-2` at term 2. Serving release, pre-cut readback, post-cut write, leader SIGKILL, operator drain, cross-host and power loss remain OPEN.

2026-12-08 Added [multiwriter-five-track-plan-6b70b4fc-20261208.md](multiwriter-five-track-plan-6b70b4fc-20261208.md): status review and ordered execution for the five requested tracks at HEAD `6b70b4fc` — HashiCorp production cutover (held target done; activation/release/serving/leader-kill open), started-rollback (scoped lifecycle done; real receipt/drain binding open), write-path control-plane performance, RAID/EC online failure/rebuild writes, and direct/session crash×leader-change. Document-only; no new PASS.

2026-12-08 Added [hashicorp-target-from-real-source-20261208.md](hashicorp-target-from-real-source-20261208.md): the real captured source now seeds and starts a three-member held HashiCorp target. `PrepareHashiCorpAuthorityRootSet`/`Seed`, three first-start restore sidecars plus bundle, activation/serving holds and three native roots feed real `compactfs meta` processes with `hashicorp-raft`, mTLS and peer pins. The cluster elected a leader (term 2); business RPC and health stayed non-serving while held, and the activation hold digest matched. PASS 7.68s. Activation/release, target Data, pre-cut readback, post-cut write, leader SIGKILL, old-writer rejection, operator drain, cross-host and power loss remain OPEN.

2026-12-08 Added [real-source-conversion-receipt-20261208.md](real-source-conversion-receipt-20261208.md): the real three-weighted-Meta + three-RF3-Data product capture now continues through stopped Authority/native plans, membership publication, a real three-member TLS target manifest, `PlanHashiCorpAuthorityConversion`, and read-only `VerifyHashiCorpAuthorityConversion`. PASS 6.36s; the receipt binds source fence/Authority/native IDs and target digest, and inspect reproduces its digest. Seed/first-start/three-process HashiCorp serving, operator drain, cross-host and power loss remain OPEN.

2026-12-08 Added [native-preview-fence-20261208.md](native-preview-fence-20261208.md): the fence/native-plan ordering conflict is resolved at same-host three-process scope by computing the canonical native manifest inside the Meta `Files.Quiesce` owner barrier, installing the fence with that ID in the same barrier, and requiring the later stopped, exclusively-locked native plan to reproduce it byte-for-byte. Snapshot-only `writerlease` is materialized from the authenticated capture with 0600 no-replace hard-link publication. The new CLI surfaces are `migration-fence fence --native-preview-file` and `migration-native materialize`; source-cut equality, missing service, digest/cut/domain drift and no-install-on-failure are tested. Real three weighted Meta + three RF3 Data PASS 5.84s (ID `c82edb44…`, disk2 owned root); conversion→seed→HashiCorp serving, operator drain, cross-host and power loss remain OPEN.

2026-12-08 Added [writepath-writer-matrix-20261208.md](writepath-writer-matrix-20261208.md): `BenchmarkDirectConcurrentRawWriteMiss` runs 1/8/32 independent in-process writers against real bbolt `meta.db` and `index.db` with in-memory RF3 Data. Placement commits fall from ~1.02 to ~0.58 per write as writers grow (real bbolt merging), while namespace mapping commits stay ~1.26→1.09 per write on the acknowledgement path; aggregate throughput is 443.5→900.5→1221 writes/s but p50/p99 rise from 2.06/3.33 ms to 20.03/74.39 ms. Widening a bbolt batch window would not remove the confirmed-write mapping commit, so no production code, Sync, RF3 or confirmation boundary changed. Same-host control-plane evidence only; cross-host, power loss and formal performance remain OPEN.
2026-12-08 Added [array-background-rebuild-20261208.md](array-background-rebuild-20261208.md): `Array.RunRebuild`/`ReadRebuildStatus` now provide a versioned external-state rebuild state machine (`idle/rebuilding/complete/failed`, durable cursor, counts, last error) and `compactfs array rebuild --state-dir ... [--status|--restart|--json]`. Keys are unioned from reachable members, every object still goes through the original `Repair`/owner marker, RAID0 refuses a missing member, cancel/failure resumes after the last success, and completion is terminal without `--restart`. The sidecar is outside member namespaces, so CPFSAO01/superblock/part/volume formats and confirmation boundaries are unchanged; selected-group writes stay fail closed until the first repaired object initializes the replacement superblock, while independent stripes keep writing. Seven-layout backend tests plus a real TOML RAID5 CLI test with the serving storage open pass; physical hot-swap, rebuild SIGKILL, partial-upload rollback, degraded writes, cross-host and power loss remain OPEN.

2026-12-08 Orphan placement reclaim now has integration evidence: [direct-session-gate-inventory-20261208.md](direct-session-gate-inventory-20261208.md) records `TestDirectOrphanPlacementPrunedByRealGCAfterLeaseDrop`. A real Files/Data RPC publishes an RF3 object without committing a mapping, the lease is dropped, placement `PrepareTTL` expires, and a real `Store.GC` reports `RemovedPlacements=1` while the live placement and namespace mapping stay intact. The Data members are declared unavailable so only the index prune runs; physical replica sweep (inventory + ProtectionTTL/24h grace), crash-leader-change composition, cross-host and power loss remain OPEN.
2026-12-08 Closed the same-host real-process direct/session evidence gap: [direct-session-gate-inventory-20261208.md](direct-session-gate-inventory-20261208.md) now carries the result. In both the veth-down and iptables-DROP product gates, an old leader was replaced and the old session/handle sent to the new leader: `direct.begin`, `direct.commit` and `direct.publish_commit` all returned `EBADF`, the old `session.close` stayed idempotent with an unchanged mapping and zero durable leases, and a fresh open received a new handle whose begin/abort succeeded. Netns PASS 19.37s, iptables PASS 7.86s, product ELF `2e8dfdcd…`. OPEN: retention-GC deletion of a published-but-uncommitted object after a crash leader change, cross-host and power loss.
2026-12-08 Recorded [old-singlewriter-fba95e25-2x2-producer-20261208.md](old-singlewriter-fba95e25-2x2-producer-20261208.md): a clean `fba95e25` producer run of 2×1k/10k finished in 1,896.377s with zero stage failures (write 120.023 vs 1,214.467 ops/s, stat 1,252.288 vs 798,136.439, list 73,100.254 vs 3,079,271.570). A 3×1k/10k declaration was refused before workload start because its 1,031,097 file/record floor exceeds the chosen 1,000,000 cap. The independent verifier refused the report because `--allow-nondetached` recorded `detached=false`; its FAIL is retained and this is producer-only evidence, not a formal qualification. Same-host, three Data processes share `nvme0n1`; cross-host and power loss remain OPEN.

2026-12-08 Recorded [writepath-local-syncfs-screen-20261208.md](writepath-local-syncfs-screen-20261208.md): a Linux `syncfs` group-commit candidate for `backend.Local.Put` was measured and rejected. At 32 writers/2,000 ops on disk4 XFS/NVMe it was 100,020→125,364 ns/op (+25.3%) versus per-file fsync; the single-writer generation still called one `file.Sync()`, so its difference is noise. Candidate source and tests were reverted; no field, option, wire, volume or confirmation boundary remains changed. Do not repeat this candidate without a different durability primitive.

2026-12-08 Added [direct-session-gate-inventory-20261208.md](direct-session-gate-inventory-20261208.md): the direct/session track now has an explicit trigger/durable-evidence/failure-semantics table. It records that session/handle/read-pin/writeEpoch are process-local authorization views and that cross-leader safety comes from durable writer lease, service generation plus `DirectCommitAdmission`, FenceAll and unknown-session rejection. Existing tests are mapped per gate; the remaining evidence gap is a same-host real-process leader-change case covering an old session's `direct.begin`, `direct.publish_commit` and `session.close` together, plus orphan cleanup. Cross-host and power loss remain OPEN; no code, wire, volume or confirmation boundary changed.

2026-12-08 Updated [started-rollback-control-copies-20261208.md](started-rollback-control-copies-20261208.md) with whole-Authority-root retention: the control manifest is now v2 with an explicit `control_root` (`destination == control_root/hashicorp`) and the copy step works on complete stopped Authority roots (`SourceRoots`/`ControlRoots`) instead of only `<root>/hashicorp`. A control-only process reopens the durable journal and target manifest from the same root before Raft starts, so the v1 copy layout could not recover the fence/hold. Sources must be absolute, symlink-free, disjoint directories; copies are still verified by the aggregate HashiCorp state digest. v1 is intentionally incompatible and must not be repaired by rewriting stopped originals. focused normal/race pass; the real target-stop→proof→control→quarantine→control-only→End→`closed` chain, cross-host and power loss remain OPEN.

2026-12-08 Updated [started-rollback-control-end-binding-20261208.md](started-rollback-control-end-binding-20261208.md) with the quarantine half: `started-rollback-quarantine` now shares `resolveControlBoundAuthority` with End, so it runs on the copied control-only leader after target-proof has stopped every target, using the same manifest×proof×operation×target binding and exact-copy runtime check. Legacy manifest-free path unchanged; full target-stop→proof→control→quarantine→End→`closed` rehearsal, cross-host and power loss remain OPEN.


2026-12-08 Added [started-rollback-control-end-binding-20261208.md](started-rollback-control-end-binding-20261208.md): `started-rollback-end` now accepts the control-copy manifest plus an optional `control_members` runtime block, binds manifest/proof/operation/target offline (identity, target digest, recomputed proof digest, post-stop inventory, member set), requires exactly the recorded copies, resolves the single ready HashiCorp leader holding the exact operation with agreed term/leader/cluster, and runs the exact End there. Unit gates cover drift and leader-selection negatives; the real three-process control-only test asserts product resolution (meta-2, term=3, PASS 3.87s). The real target-stop RPC→proof→control→quarantine→End→`closed` CLI chain, cross-host and power loss remain OPEN.


2026-12-08 Added [meta-authority-control-only-20261208.md](meta-authority-control-only-20261208.md): the previously design-only `server meta --authority-control-only` flag is now implemented and tested. It requires a durable fence plus exact held operation, opens only the Authority/HashiCorp Raft control plane with authenticated `/v1/control`, `/replicaz` and `/healthz`, refuses serving methods before Authority admission, and releases only the exact inactive durable End. Real single-node HashiCorp/mTLS PASS 3.22s, focused race PASS 4.42s. Three-node stopped-target lifecycle, inventory-safe control-root choice, quarantine→End→`closed`, cross-host and power loss remain OPEN.

2026-12-08 Added [started-rollback-restarted-fenced-end-20261208.md](started-rollback-restarted-fenced-end-20261208.md): the same-root three-Meta restart after `owner_drained` and exact-token End PASS (11.44s, term=5, cut=35), including stale-snapshot/retained-control-tail startup and inactive-registry durable End fallback. It explicitly excludes the real target-stop RPC marker, target-proof/quarantine/`closed`, cross-host, power loss and formal performance; the `--authority-control-only` design is not implemented.

2026-12-08 Fenced owner-drain read barrier recorded in [authority-fenced-owner-drain-read-20261208.md](authority-fenced-owner-drain-read-20261208.md): an exact migration-scoped context lets a read barrier observe the stable inactive leader cut while every write remains fenced. The live started-rollback probe advances to the next blocker, a retired Meta generation.

2026-12-08 Named initialization-transition config rejections recorded in [migration-rollout-init-transition-diagnostics-20261208.md](migration-rollout-init-transition-diagnostics-20261208.md): field/path/member context replaces bare sentinel rejections without changing accepted inputs. The message exposed a missing membership input in the started-rollback product-ELF probe.

2026-12-08 Started-rollback baseline-inventory fallback recorded in [migration-rollout-started-rollback-target-baseline-20261208.md](migration-rollout-started-rollback-target-baseline-20261208.md): preparation now prefers a `.rollback` inventory but falls back to the completed pre-start target inventory when no rollback snapshot exists, keeping the manifest-bound canonical digest. Same-host unit evidence only; complete lifecycle, cross-host and power loss remain open.

2026-12-08 Real product-ELF conversion rehearsal recorded in [migration-rollout-product-elf-20261208.md](migration-rollout-product-elf-20261208.md): the existing three-Meta/RF3-Data first-start fixture now drives every mutating step through `compactfs server migration-rollout step ...` instead of the test coordinator helper. Nine separate product processes reach prepared→fencing→starting→target_confirming→release_pending→serving, with the real external stop/fence/start/confirm lifecycle, canonical JSON maps, an admin-only CLI credential file, and a `driver=product-elf` record. Same-host, loopback and explicit source quiesce/native-drain fixtures only; Auth service, started-rollback CLI lifecycle, cross-host, power loss and formal performance remain open.

2026-12-08 RAID/EC Local-directory replacement gate recorded in [array-local-member-directory-replacement-20261208.md](array-local-member-directory-replacement-20261208.md): the online rebuild-window gate now runs on real `backend.Local` member trees with an operator-style rename-away/empty-directory swap. Seven layouts (raid1/5/6/10/50/60/ec) times online/quiesced pass 14 subtests: the replaced member's superblock is really gone, a write selecting it fails closed with no visible record, unaffected stripes keep writing, degraded reads work, foreground `Repair` restores superblock and shards, and reopening the same directories reads everything back. Same-host, same-process, foreground Repair only; physical hot-swap, real IO errors, torn writes, background rebuild, degraded writes and power loss remain open.

2026-12-08 Direct-commit version reuse recorded in [writepath-external-version-image-20261208.md](writepath-external-version-image-20261208.md): structural equality against the owned snapshot image proves `ExternalVersion` equality and skips a full re-encode, falling back to the canonical hash on any difference. Matched A/B on the fallback lane is 3/3 positive, median −8.49% (2.568→2.350 ms/op) with allocations −18%. Window CAS keeps its own predicate through an explicit flag (a real test caught the early mistake). Batch-lane A/B, cross-host and power loss remain open.

2026-12-08 Durability-share record added: [writepath-durability-share-20261208.md](writepath-durability-share-20261208.md). A new `BenchmarkDirectFixedRawWriteMissDisk` keeps the same control plane but stores each Data replica in `backend.Local`; same-window 4 KiB results are 2.491 ms (memory) versus 3.157 ms (local disk), so data durability is +0.68 ms / 22–29% of one write. Group commit therefore has a bounded ceiling and control-plane reduction comes first. Same-host, loopback, no power-loss or formal-performance claim.

2026-12-08 Five-track review at `563f5d75` recorded in [multiwriter-five-track-review-563f5d75-20261208.md](multiwriter-five-track-review-563f5d75-20261208.md). It corrects a standing premise: the 4 KiB direct micro runs Data replicas on `backend.NewMemory()` over loopback with only metadata in bbolt, so its ~2.47 ms/op contains no data-disk fsync; the profile attributes the cost to JSON (cum 16.58%), GC (cum 14.97%) and at least three `ExternalVersion` hashes per commit. Order is now product-CLI conversion rehearsal, then real-disk Data segmentation and one control-plane reduction, then real started-rollback on the resulting receipts, then real Local RAID/EC replacement, then the direct/session gate ledger. Cross-host, power loss and formal performance remain open.

2026-12-08 Current-HEAD real network isolation rerun recorded: source `d5095796` with binary `2beb7617...` passed the Meta veth/netns + iptables gate (7.96s) and the Auth product netns gate (6.58s), including single-leader census under replacement, majority loss, stale-writer/lease rejection and exact convergence. Same-host netns only; cross-host, physical power loss, started-rollback target lifecycle and formal performance remain open. See [record](current-head-netns-iptables-d5095796-20261208.md).

2026-12-08 Same-window paired A/B completed for the direct fixed-raw micro: `c4084307` vs `f15a8028`, three old→new pairs, median paired delta −0.73% (1/3 positive), both at 2.30–2.55 ms/op for 4 KiB. The historical 1.635 ms/op is a different host window; no 40% regression exists. The ~2.3 ms/op value becomes the group-commit before baseline. See [record](writepath-direct-ab-c4084307-vs-f15a8028-20261208.md).

2026-12-08 Direct fixed-raw write micro baseline recorded at source `5574fb4c` on disk4: two rounds put 4 KiB medians at 2.22–2.33 ms/op, versus the historical 1.635 ms/op at `c4084307`. Host windows differ, so no regression claim is made; the next step is a same-window paired A/B with both source builds before any group-commit work. See [record](writepath-direct-baseline-20261208.md).

2026-12-08 Local durable-directory cache now self-heals after a member tree is removed underneath a live process: `AcquireOwner` and `put` drop the stale entry and recreate the directory once on ENOENT, so a replaced member can be rebuilt instead of wedging on `open owner directory`. Real Local put/owner/4-member RAID5 regressions pass; physical hot-swap, real IO errors, background rebuild and power loss remain open. See [record](local-directory-cache-member-replacement-20261208.md).

2026-12-08 Current-HEAD HashiCorp product-cluster rerun recorded: source `a4f044ee` with binary `92e28491...` passed the opt-in 3-Meta + 3-Data CLI/mTLS process test (5.27s), including follower isolation, majority loss, leader refusal and recovery on loopback relays. Same-host only; cross-host, netns/iptables equivalence, power loss and formal performance remain open. See [record](current-head-hashicorp-process-a4f044ee-20261208.md).

2026-12-08 Five-track plan and scope audit recorded in [multiwriter-five-track-plan-20261208.md](multiwriter-five-track-plan-20261208.md): HashiCorp production cutover, real started-rollback lifecycle, write-path group commit, RAID/EC online failure, direct/session gates, each with next steps and what remains blocked. It also closes the activation-readback/plan-loading order question: grants cannot exist at `target_confirming` through the state machine, so the current fail-closed order stays.

2026-12-08 RAID/EC online member replacement now has an explicit rebuild-window write gate: writes selecting the replaced member fail closed with no visible record, unaffected stripes keep writing, degraded reads keep working, and foreground Repair restores the member's superblock and shard before the same write is admitted. Same-host in-memory evidence only; physical failure, background rebuild and power loss remain open. See [record](array-online-member-rebuild-write-gate-20261208.md).

2026-12-07 Started-rollback End crash recovery is documented: exact token-absent Authority status may advance a retained `quarantine_partial`/`hold_ended` checkpoint to `closed` without replaying End, and completed quarantine members must exactly match the target proof. Scope remains same-host state-machine evidence. See [record](migration-rollout-end-crash-recovery-20261207.md).

2026-12-07 `PersistStartedRollbackTargetProofCheckpoint` now treats stages at or after `target_stopped` as local terminal retries: target IDs/token/fence/map digests are bound to durable intent and the retained proof digest is checked without a live Authority result. `owner_drained` retries still require live validation. See [record](migration-rollout-target-terminal-retry-20261207.md).

2026-12-07 `PersistStartedRollbackOwnerProofCheckpoint` now makes `target_stopped` and later checkpoints terminal without a live Authority `Begin` result while still binding the supplied owner proof to durable intent/service. `owner_drained` retries still require live validation and exact proof digest. See [record](migration-rollout-owner-terminal-retry-20261207.md).

2026-12-07 Acceptance matrix and final report now index the started-rollback input preflight fixes and the source `d06f8e03` 2×(1,000/10,000) evidence. Cross-host, power-loss, multi-writer scaling and formal performance targets remain open.

2026-12-07 Added current-head old/current 2×(1,000/10,000) evidence for source `d06f8e03`: producer PASS, 18 independent verifier checks over 26 artifacts, 1,889.881s wall, zero stage failures. Same-host shared load; no cross-host, power-loss or formal performance-target claim. A prior verifier FAIL caused only by an incompatible `--keep-current-work` flag is retained. See [record](old-singlewriter-d06f8e03-2x2-qualification-20261207.md).

2026-12-07 Added `migration-rollout-operation-identity-preflight-20261207.md`, documenting strict lower-case hex admission for started-rollback operation artifacts before remote lifecycle calls. Full CLI lifecycle, cross-host, power-loss and formal performance remain open.

2026-12-07 Added `migration-rollout-owner-checkpoint-preflight-20261207.md`, documenting local fail-closed CLI validation before owner-proof Authority RPCs. Full CLI lifecycle, cross-host, power-loss and formal performance remain open.

2026-12-07 Recorded source `372a263f` product network reruns: Meta veth/iptables and Auth product netns normal/race all passed with binary-bound disk4 evidence. Scope remains same-host; cross-host, power-loss, full target-process rollback and formal performance remain open.

2026-12-07 Added `migration-rollout-target-proof-retained-resume-20261207.md`, documenting no-replace target-proof crash recovery through completion/inventory digest reconstruction without rerunning target Stop/Wait. Real product CLI, cross-host, power-loss and formal performance remain open.

2026-12-07 Added `migration-rollout-end-hold-retry-20261207.md`, documenting crash recovery from a retained `hold_ended` checkpoint to `closed` without repeating End or reopening a token. Cross-host, power-loss, real CLI lifecycle and formal performance remain open.

2026-12-07 Added `migration-rollout-started-rollback-end-20261207.md`, documenting complete quarantine coverage, authenticated End, token-absent response-loss recovery and hold_ended/closed checkpointing. Cross-host, power-loss, cross-directory atomicity and formal performance remain open.

2026-12-07 Added `migration-rollout-started-rollback-quarantine-20261207.md`, documenting pending-member whole-root quarantine under the active operation and `quarantine_partial` checkpoint. Authority End, cross-host, power-loss and formal performance remain open.

2026-12-07 Added `migration-rollout-started-rollback-target-proof-20261207.md`, documenting the explicit active-hold target Stop/Wait/inventory boundary and target_stopped checkpoint. Quarantine, End, cross-host, power-loss and formal performance remain open.

2026-12-07 Added `migration-rollout-started-rollback-owner-proof-20261207.md`, documenting authenticated Status/Begin re-entry and no-replace owner evidence/envelope retention. Target stop, quarantine, End, cross-host, power-loss and formal performance remain open.

2026-12-07 Added current HEAD network evidence `current-head-netns-2ee1c541-20261207.md`, binding the product ELF SHA and disk4 Meta/Auth normal/race netns gates. Cross-host, power-loss, complete rollback and formal performance remain open.

2026-12-07 Added `migration-rollout-started-rollback-prepare-20261207.md` documenting the explicit product-owned live fence/Begin and rollback-inventory digest hand-off. Full owner/target lifecycle and cross-host/power-loss evidence remain open.

2026-12-07 Added `migration-authority-owner-reentry-20261207.md`: authenticated OwnerDrain status detects an active durable operation and replays exact-token Begin to rebuild a service-local owner barrier after coordinator restart. Evidence remains same-host/product-lifecycle scoped; cross-host, power-loss and formal performance are open.

2026-12-07 Test-only netns leader census now reads every reachable Meta/Auth `/replicaz` member before leader waiters return, records excluded/unreachable members, rejects multiple active-ready leaders, and requires consistent non-zero Term/LeaderID. Focused normal/race census tests pass with opt-in real netns gates unconfigured; no production API/protocol change and no cross-host/power-loss/performance qualification. See [record](netns-leader-census-20261207.md).

2026-12-07 Started-rollback helper descriptors now bind canonical executable SHA-256 identities and recheck before each Cancel/Wait invocation; replacement and missing-helper negatives pass normal/race. This closes only a same-host descriptor replacement window; full lifecycle, cross-host, power-loss and formal performance remain open. See [record](migration-rollout-helper-executable-binding-20261207.md).

2026-12-07 Added the product-owned started-rollback operation/intent generator record. It retains the operation on response loss and binds live Begin to durable intent; owner/target lifecycle and physical qualifications remain open. See [record](migration-rollout-artifact-generator-20261207.md).

2026-12-07 Added the live Begin→durable started-rollback intent preparation record. It validates authenticated operation/fence identity without reopening bbolt; it does not claim owner/target lifecycle or physical qualification. See [record](migration-rollout-live-intent-prepare-20261207.md).

2026-12-07 Started-rollback quarantine batch record documents one manifest/inventory preflight per executor attempt with idempotent retry and retained per-member fallback. No cross-directory, cross-host, power-loss or formal performance qualification is claimed. See [record](migration-rollout-quarantine-batch-20261207.md).

2026-12-07 Recorded current-HEAD Meta/Auth HashiCorp network isolation reruns: real Linux netns/veth normal/race passed on disk4. The record is same-host evidence only and does not close cross-host, power-loss, complete started-rollback lifecycle or formal performance. See [record](current-head-network-isolation-bcd210be-20261207.md).

2026-12-07 Recorded the concrete blocker for a real started-rollback CLI run: existing fixtures lack durable operation/intent, owner proof, conversion receipt, Authority End and target helper/quarantine artifacts. No-op or hand-written evidence is prohibited. See [record](started-rollback-cli-live-blocker-20261207.md).

2026-12-07 Started-rollback production assembly now opts into bounded parallel target Stop and completion callbacks while retaining the all-stopped inventory barrier and path-overlap rejection. Same-host callback evidence only; no formal performance, cross-host or power-loss qualification. See [record](migration-rollout-target-parallel-runtime-20261207.md).

2026-12-07 The backup restore readiness record now documents a 5s fixture lease margin for its 30ms Data heartbeat; this prevents race scheduling from invalidating the readiness test without retrying mutations.

2026-12-07 备份恢复回归新增 Data lease + Meta Raft leader 稳定屏障，首个 CreateData 仍单次执行；仅记录同宿主测试稳定性，不外推跨机、掉电或性能资格。见 [记录](raft-backup-readiness-20261207.md)。

2026-12-07 `registerNode` 连续失败日志增加 1 秒窗口限流并汇总 suppressed 次数；仅减少 stderr I/O，不改变节点注册 RPC、租约、退避或持久化边界。见 [记录](node-registration-retry-log-throttle-20261207.md)。

2026-12-07 The Auth product target-stop race gate exposed an EOF window between RPC response queueing and WebSocket write completion. `RPCResponseWritten` now keeps the target process alive through the local write attempt; normal/race product netns reruns pass. This is same-host transport lifecycle evidence only; peer receipt, cross-host and power-loss remain open. See [record](rpc-response-written-20261207.md).

2026-12-07 Current HEAD `a397184c` reran the real Meta HashiCorp veth and iptables product network gates under normal/race settings; both passed on disk4. This refreshes same-host network evidence only and does not qualify started-rollback lifecycle, cross-host, power-loss or formal performance. See [record](current-head-netns-multiwriter-20261207.md).

2026-12-07 Started-rollback runtime descriptor admin-config paths now reject symlink escape before credential loading.

2026-12-07 Started-rollback CLI follow-up binds all admin credential cluster identities to the target manifest before RPC dialing; mismatch is a fail-closed input error.

2026-12-07 Recorded the explicit `migration-rollout started-rollback` CLI assembly. Canonical descriptor/operation/proof and complete per-member endpoint/credential/request/Cancel/Wait inputs are required; shell hooks and malformed or incomplete JSON fail before RPC. The path composes existing runtime/quarantine adapters but has no cross-host, power-loss or formal performance qualification. See [record](migration-rollout-started-rollback-cli-20261207.md).

2026-12-07 Added the HashiCorp started-rollback quarantine adapter record. It binds target/Authority manifests, rollback inventory digest and explicit root maps, validates stopped zero-write non-serving member proofs, and reuses the strict whole-root helper for complete preflight and idempotent retries. It is same-host assembly evidence; CLI lifecycle, cross-directory atomicity, cross-host, power-loss and formal performance remain OPEN. See [record](migration-rollout-hashicorp-quarantine-adapter-20261207.md).

2026-12-07 Recorded the three-member authenticated target-stop runtime regression: accepted/stopped markers and shared inventory completion are checked in canonical order. It remains a same-host protocol fixture, not product CLI, cross-host, power-loss or performance qualification. See [record](migration-rollout-hashicorp-runtime-live-boundary-20261207.md).

2026-12-07 Recorded the explicit HashiCorp started-rollback runtime builder. It rejects inferred endpoints/hooks and incomplete member/path maps before dialing, while leaving owner proof, quarantine and CLI lifecycle explicit. This is same-host assembly evidence only; cross-host, power-loss and formal performance remain open. See [record](migration-rollout-hashicorp-runtime-builder-20261207.md).

2026-12-07 Recorded the started-rollback factory owner-source seam: one explicit Begin/End source derives OwnerDrain and End, while explicit mixing is rejected and Begin remains caller-bound because its callback lacks an operation argument. No target lifecycle, CLI, cross-host, power-loss or formal performance qualification is claimed. See [record](migration-rollout-owner-source-factory-20261207.md).

2026-12-07 Added `MigrationAuthorityOperationRPC.OwnerDrainCallback`, a strict remote scope adapter for `StartedRollbackExecutor`. It validates exact operation identity and leaves Meta/Auth barrier ownership to authenticated Begin/End callbacks; focused normal/race tests prove ordering. Production target lifecycle, quarantine, cross-directory, cross-host, power-loss and formal performance remain open. See [record](migration-authority-operation-rpc-owner-drain-20261207.md).

2026-12-07 Recorded current-HEAD `cee6700d` real Authority, Auth product and Meta iptables namespace regression passes under normal and race settings. The record separates intentional skips and leaves cross-host, power-loss and formal performance qualification open. See [record](current-head-netns-multiwriter-20261207.md).

2026-12-07 Recorded the explicit `ParallelComplete` target completion scheduling option: at most four independent callbacks run concurrently, all join before manifest-order error selection, and overlapping completion directories fail closed. The default and production CLI remain serial; this is not physical or formal performance qualification. See [record](hashicorp-target-completion-parallel-20261207.md).

2026-12-07 Recorded the transition-boundary refusal test optimization: one real weighted fixture is reused through deep-copied configuration maps, with distinct source paths and the existing no-side-effect assertions retained. This is test wall-clock work only, not a product performance qualification. See [record](migration-transition-boundary-test-reuse-20261207.md).

2026-12-06 Recorded bounded HashiCorp state inventory scans: independent member reads use a four-worker cap and canonical indexed results, with existing descriptor, hash, format and durability semantics retained. No performance or physical qualification is claimed. See [record](authority-hashicorp-state-inventory-parallel-20261206.md).

2026-12-06 Recorded the explicit `ParallelStop` target-stop scheduling option: independent callbacks use a four-worker cap, all join before manifest-order failure selection, and inventory remains after the all-stopped boundary. It is not enabled by the production CLI and is not a physical/performance qualification. See [record](hashicorp-target-stop-parallel-20261206.md).

2026-12-06 Recorded the bounded HashiCorp state materialization staging optimization: independent member copies overlap behind a four-worker cap while preflight, final inventory, publication and durability boundaries remain unchanged. No throughput or physical qualification is claimed. See [record](authority-hashicorp-materialization-parallel-20261206.md).

2026-12-06 Recorded a real Auth product netns inventory failure: ordinary shared `raft:<GroupID>` runtime peer identity conflicts with the unique per-member target-manifest identity required by strict inventory. No completion PASS was recorded; the next implementation must resolve the versioned binding. See [record](hashicorp-target-inventory-auth-peer-identity-20261206.md).

2026-12-06 Recorded the explicit `NewHashiCorpTargetStopInventorySetWithStateDirectories` assembly seam for future Meta/Auth integration; it binds caller-supplied maps and keeps process/RPC/owner lifecycle external. See [record](hashicorp-target-stop-batch-inventory-20261206.md).

2026-12-06 Recorded the batch inventory optimization: one strict local HashiCorp state inspection runs after all stopped markers, then its aggregate digest is reused for per-member completions. It is caller-owned same-host evidence; product lifecycle, End/quarantine, cross-host and power-loss remain open. See [record](hashicorp-target-stop-batch-inventory-20261206.md).

2026-12-06 The typed HashiCorp started-rollback factory now invokes `RunAllStoppedThenInventory`, so every manifest member's target-owned stopped marker is verified before any post-stop inventory. A stale completion cannot bypass an accepted-only or missing stopped marker. The legacy callback remains caller-owned; Meta/Auth CLI assembly, End/quarantine, cross-host and power-loss remain open. See [record](migration-rollout-hashicorp-executor-two-phase-20261206.md).

2026-12-06 Recorded the additive stop-all-then-inventory supervisor boundary and its accepted-only fail-closed retry semantics. It remains same-host owner-return evidence; Authority End/quarantine, serving, cross-host and power-loss are open. See [record](hashicorp-target-stop-two-phase-20261206.md).

2026-12-06 Recorded the stopped-marker recovery ordering: valid target-owned stopped state is read before requiring live Cancel/Wait callbacks, while accepted-only and mismatched state remain fail-closed. See [record](hashicorp-target-stop-stopped-recovery-20261206.md).

2026-12-06 Recorded the target-owned stopped-marker lifecycle boundary and accepted-only fail-closed recovery. The evidence remains same-host target Run return only; inventory, End/quarantine, serving, cross-host and power-loss are open. See [record](hashicorp-target-stop-stopped-marker-20261206.md).

2026-12-06 Added a directory-binding negative control for accepted-marker publication: the canonical intent path must belong to the target member root. This remains a local caller-owned path guard, not lifecycle or cross-host evidence. See [record](hashicorp-target-stop-accepted-marker-binding-20261206.md).

2026-12-06 验收矩阵、环境账本和最终报告已绑定 `ed4396a3` 的 target-owned accepted marker 与 normal/race/full checks；明确该 marker 只固定 ACK 身份，不证明 callback/Stop/Wait/inventory/End、跨机或掉电，生产 lifecycle 仍 OPEN。

2026-12-06 Added the manifest-bound per-member HashiCorp target stop/inventory adapter. It requires strict inventory supervisors, runs canonical member order, and verifies returned completion markers against immutable intents; retries consume persisted markers idempotently. This remains caller-owned same-host assembly evidence, not cross-host or power-loss qualification. See [record](hashicorp-target-stop-inventory-set-20261206.md).

2026-12-06 Added the explicit `NewHashiCorpStartedRollbackExecutor` factory. It validates all caller-owned lifecycle callbacks and exact HashiCorp manifest member maps, then invokes the supplied target stop/inventory callback before loading canonical markers. The factory does not alter the legacy CLI or fabricate lifecycle evidence. See [record](migration-rollout-hashicorp-executor-factory-20261206.md).

2026-12-06 Started rollback now consumes a configured HashiCorp target manifest plus exact per-member completion/intent directory maps through the existing strict proof adapter. Missing, extra, swapped, partial, ambiguous, or weighted-target sources fail closed; this is offline evidence only and does not claim target lifecycle or cross-host/power-loss completion. See [record](migration-rollout-started-rollback-manifest-completion-executor-20261206.md).

2026-12-06 Started rollback completion-file loader now binds each retained completion to a separately loaded canonical stop-intent marker, matching intent path, digest and member ID before proof adaptation. Supervisor output directories may be external; this remains offline evidence and does not prove live stop/readback or cross-host semantics. See [record](migration-rollout-target-completion-file-loader-20261206.md).

2026-12-06 Files create-batch decode removes short-lived duplicate maps with bounded prefix scans. The focused benchmark records allocation diagnostics only; wire, durability and distributed confirmation semantics remain unchanged. See [record](files-create-batch-decode-20261206.md).
2026-12-06 Started rollback executor coverage now includes durable `hold_ended` recovery through authenticated `EndStatus` and idempotent closed retries. The record remains same-host orchestration evidence, not cross-directory atomicity, cross-host or power-loss qualification. See [executor record](migration-rollout-started-rollback-executor-20261206.md).
2026-12-06 Added the exact-operation `MigrationOwnerDrainAdapter` for keeping a caller-owned local mutation barrier around a complete started-rollback attempt. It is a scope primitive only; no production Meta/Auth coordinator, target Stop/readback or distributed lease is implied. See [record](migration-owner-drain-adapter-20261206.md).
2026-12-06 Current HEAD `ac0e1e8d` reran the real Authority HashiCorp, Meta product iptables, and Auth product netns/veth majority-loss gates normal/race on disk4. This rebinds same-host network evidence only; cross-host, power-loss, weighted WAL/native conversion and production lifecycle remain open. See [record](current-head-netns-multiwriter-20261206.md).
2026-12-06 The same current HEAD record now includes weighted Meta/Auth netns/veth comparison gates (normal/race 11.110/12.535s and 3.472/4.681s). These remain same-host evidence only and do not qualify cross-host, power-loss or production rollout.

2026-12-05 当前源码绑定的 Auth HashiCorp/weighted netns/veth 多数派回归 normal 5.820s/3.266s 通过，拒写前后水位保持；仅同宿主网络证据，跨机、掉电、operator drain/fence 和正式性能仍开放。见[记录](auth-netns-minority-cut-d54fde02-20261205.md)。

2026-12-05 State8 serving release now rechecks the durable source fence before each member grant and fails closed on a changed fence while preserving earlier durable bytes. The hook is not an atomic distributed fence; operation token and started rollback remain open. See [record](hashicorp-serving-release-fence-recheck-20261205.md).

2026-12-05 Whole-transition read-window recovery now retries only explicit fixed-leader `CodeUnavailable` and accepts only barrier-only Raft history suffixes between the two leader captures. Real three Meta/three Data transition and normal/race/full gates pass; cross-host, power-loss, serving grant and formal performance remain open. See [record](hashicorp-whole-transition-read-window-retry-20261205.md).

2026-12-05 Pre-start rollback now resumes after per-directory rename/Sync interruption and accepts an already quarantined package after exact selected-copy validation. The change is a local retry boundary; it does not claim cross-directory atomicity, Node.Start, WAL/native conversion, cross-host or power-loss evidence. See [record](hashicorp-prestart-rollback-retry-20261205.md).

2026-12-05 Added the `migration-authority-first-start` server CLI for offline HashiCorp pre-start package prepare, inspect and unstarted rollback. It is bound to the exact source fence/membership and existing package artifacts; it does not claim Node.Start, WAL/native conversion, serving authorization, cross-directory atomicity, cross-host or power-loss evidence. See [record](hashicorp-prestart-package-cli-20261205.md).

2026-12-05 Data `RequestTransfer` now reuses an exact-header-bound decode inside one request, removing the second parse added by response-scope hardening. Fixed micro is 6.15--6.93us/19 allocs to 89.1ns/0 alloc; PUT remains sync-dominated. No wire/Sync/RF3 change. See [record](data-request-transfer-cache-20261205.md).

2026-12-05 Request-auth context review closed an exact-request binding gap: response-secret reuse now includes the signature and original request/scope, while changed verified contexts fail closed. Normal/race package regressions pass; this is a correctness/hot-path boundary only, not end-to-end performance or distributed evidence. See [record](request-auth-context-binding-20261205.md).

2026-12-05 Data request authentication now carries the verified temporary response secret only on the current HTTP request, reuses claims for revocation and falls back to VerifyCredentials when no verified context exists. This removes duplicate token parsing/MAC work without a cross-request cache or any RF3/quorum/Sync change. See [request MAC hot path](request-mac-direct-fields-20261205.md).

2026-12-05 当前 HEAD `e84d0a79` 完成 disk4-only、2轮×(1k/10k) old/current 实跑；保守下限687,398低于每独立矩阵1M，producer与独立verifier均PASS。write 180.169/2320.931、append 102.681/1839.832、random_read 420.565/73858.366 ops/s；仅同宿主c=1证据，不外推跨机/掉电/正式性能。见[记录](old-singlewriter-e84d0a79-2x2-qualification-20261205.md)。

2026-12-05 当前 HEAD 的真实 HashiCorp iptables/netns 产品门禁已重跑并绑定 disk4 根、日志和纯 Go ELF SHA；证据范围仍限同宿主，不外推跨机/掉电/正式性能。见[记录](meta-iptables-network-isolation-3f94c946-20261205.md)。

2026-12-05 Seed CLI action-scoped input validation rejects non-empty flags that the selected prepare/rollback/sidecar action cannot consume; this is input fail-closed behavior with no format or serving change. See [record](migration-authority-seed-action-flags-20261205.md).

2026-12-05 First-start sidecar CLI publication now builds and preflights the complete member/bundle set before writes; tests cover non-directory and artifact-drift rejection. This remains offline non-serving evidence and does not provide a cross-directory transaction. See [record](migration-authority-seed-sidecar-preflight-20261205.md).

2026-12-04 Added bounded source-capture artifact loader evidence: descriptor-backed regular-file read, 48MiB bound and strict JSON checks pass. Coordinator state bridge remains open. See[record](migration-source-capture-loader-20261204.md).

2026-12-04 新增 authenticated source-capture source-side binding 记录：exact manifest/cut、durable membership/fence 和 native migration ID 的只读校验已通过 normal/race；coordinator 消费 capture 文件仍待版本化接线。见[记录](migration-source-capture-source-binding-20261204.md)。

2026-12-04 Added target proof source-fence recheck evidence: weighted durable fence clear is rejected before Confirm, and state8 release_pending uses the same ordering. Same-host coordinator evidence only; cross-host, power-loss and formal performance remain open. See [record](migration-rollout-target-source-fence-20261204.md).

2026-12-04 当前 HEAD `616d655a` 的 Meta HashiCorp iptables/netns 产品 normal/race 证据已重跑并保留 disk4 原始日志/ELF SHA；仅同宿主多数派隔离与恢复边界，不宣称跨机、掉电、operator 或性能资格。见[记录](meta-iptables-network-isolation-616d655a-20261204.md)。

2026-12-04 记录 Auth stopped-source checkpoint preflight 的真实三进程 normal/race 证据，并明确其本地只读范围。见[记录](auth-checkpoint-stopped-source-preflight-20261204.md)。

2026-12-04 Meta aligned-heartbeat byte reuse is documented as a micro-optimization; normal/race package evidence is retained and no throughput or durability qualification is inferred. See [record](meta-registration-heartbeat-reuse-20261204.md).

2026-12-04 weighted Auth live-stale veth 窗口已用真实三进程 normal/race 补测，首个恢复后 mutation 拒绝且水位不越 replacement cut；不构成跨机/掉电/性能资格。见[记录](auth-weighted-live-stale-netns-20261204.md)。

2026-12-04 当前 HEAD 的 Meta HashiCorp iptables/netns 三节点多数派隔离 normal/race 真实门禁通过；记录 HTTP 保活、少数派拒写、旧 writer fencing 和恢复收敛，保持同宿主边界。见[记录](meta-iptables-network-isolation-20261204.md)。

2026-12-04 old/current coordinator work-root 预检拒绝宽根与 symlink escape，避免 legacy 先启动后 current 子 runner 拒绝；本步只修证据/清理顺序，不提供性能资格。见[记录](old-singlewriter-root-guard-20261204.md)。

2026-12-04 新增Auth离线checkpoint与真实三产品源侧闭环报告；区分native/Authority代数、发布后失败保留、实际Go验证与Python工件关联，以及未启动目标/外部drain/rollback/性能/物理边界。 见[实现与实测](auth-authority-source-checkpoint-20261204.md)。

2026-12-04 迁移quiesce记录区分可取消gate等待、ctx不能中断的raw Apply.Lock、singleton实际native API与实际产品Run串行回归；保留旧失败与最终输入/门禁，不把拒绝耗时写成吞吐提升或完整迁移资格。 见[修复与实测](authority-migration-quiesce-lock-order-20261204.md)。

2026-12-04 新增认证weighted source联合捕获记录，区分真实Meta/Auth产品、synthetic native单测、原失败与完整operator/native drain/raw Auth checkpoint未完成项；不生成性能或物理资格结论。 见[实现与实测](weighted-source-capture-20261204.md)。

2026-12-04 Added exact queued-writer QuiesceProof deadlock and callback-scope repair record; preserve original failure and evidence boundaries. See [record](files-quiesce-proof-writer-lock-20261204.md).

2026-12-04 coordinator进程恢复报告须分开计36协调器启动/8检查点SIGKILL与原52产品/8源/16lifecycle命令，实值以最终审计为准。不得把Step返回后的kill称写状态或grant中途kill；原source/前缀fixture范围保持。 见[进程恢复与验证](hashicorp-coordinator-process-recovery-20261204.md)。

2026-12-04 state8报告区分真实目标产品Step、源weighted/native helper、Meta源quiesce fixture、Auth实际adapter、stopped-source drain与精确grant前缀fixture；主门禁/失败/资源数以实测绑定，不能称完整source operator/跨机/掉电或性能资格。 见[实现与验证范围](hashicorp-rollout-initialization-transition-20261204.md)。

2026-12-04 activation intent记录必须区分原inventory raw SHA与排除CreatedAt的semantic SHA，并保留可见文件Sync失败/partial release的真实恢复语义。仅局部API及同宿主产品资格，旧coordinator缺口与物理/性能项继续OPEN；本步编译失败原件保留。 见[实现与实测记录](hashicorp-activation-transition-intent-20261204.md)。

2026-12-04 whole collector报告必须分开记录原两轮追赶FAIL、夹具公开rollout与secret碰撞FAIL、修复后实测和最终主门禁。只将本地认证采集与语义项闭合，coordinator/原读回/release_pending/回滚、正式性能和物理项继续OPEN。 见[实现与实测记录](hashicorp-whole-initialization-transition-20261204.md)。

2026-12-04 初始化联合采集报告保留 v1 真实 Meta/Auth 原 seed-tree 对照 FAIL，v2 精确两源修复和 1693 输入门禁。只有真实执行才能更新状态；同宿主静止 owned-Data 窗口不能写成忙集群、完整切换、性能或物理资格。 见[实现与真实验证](hashicorp-initialization-transition-capture-20261204.md)。

2026-12-04 seed-history报告须保留首轮retain1旧恢复正控FAIL；修fixture只加真实namespaceCommit建立FSM command锚，不放松guard。区分原seed之后控制验证、source前未知、configured producer非认证及whole-target未闭合。 见[实现与真实回归](hashicorp-seed-history-verification-20261204.md)。

2026-12-04 注册 cohort 报告必须保留固定policy、12cells原数值、C1首轮+12.16%、main完整门禁及源/ELF绑定；bootstrap ReadyInactive 的同进程三voter诊断不能替代 active Meta/default5s/文件性能资格，也不从WAL减去activation重试背景。 见[实现与固定A/B记录](meta-registration-cohort-20261204.md)。

2026-12-04 首启授权尝试历史记录区分 serving protocol2、origin/intent schema1、response capture/member2 与 coordinator7；保留首次真实 QA FAIL及修复，不把本地历史或 fixture proof 当全员语义验证。 见[实现与实测记录](hashicorp-serving-authorization-history-20261204.md)。

2026-12-04 成员采集报告须分别记录compile失败、普通真实两失败、漂移修复、busy两次失败及静止heartbeat正面结果；全门禁最终结果以本步JSON为准。LocalOnly三份证据不自动构成whole-target proof，opaque release proof仍是operator fixture。 见[接口与实测记录](hashicorp-member-state-capture-20261204.md)。

2026-12-04 release plan 报告区分 opaque operator proof 与实际产品恢复测试；.complete 仅表示本地全员授权发布/Sync 完成，不表示当前所有服务 ready、quorum 或掉电资格。不得把逐成员机制通过写成 v6 原 coordinator 修复或性能通过。 见[执行与验收记录](hashicorp-serving-release-plan-20261204.md)。

2026-12-04 应用效应报告保留 union fixture FAIL、主树 Auth join FAIL、独立监听器修复与最终重验；不将局部证据写成完整迁移/性能/跨机通过。 见[实测记录](hashicorp-initialization-application-effects-20261204.md)。

2026-12-04 Auth native snapshot fixture releases final parent listener copies after all runtime 3→5→6/revocation/digest assertions and before original 8s serial stop/join. Original integrated race join FAIL is retained; logs/source support a backlog path without a failure-time stack. Isolated parent plus 8 test lines normal/race/full/vet/purebuild pass on 1650 frozen inputs; production unchanged, pending effects feature excluded and needs requalification. See [record](auth-native-final-listener-release-20261204.md).

2026-12-04 Actual Meta/Auth initialization capture v1 now binds immutable product owner milestones to one complete Authority durable/native/barrier window and exposes exact authenticated admin RPC/CLI. Same-host actual product normal/race and all five main gates pass on 1,650 frozen inputs after independent Gateway fixture repair a0c828d7. Historical local observation only; transition proof for every member, initialization effect classification, durable release plan and fenced rollback and performance/physical qualifications remain OPEN. See [record](hashicorp-product-initialization-capture-20261204.md).

2026-12-04 Gateway follower test now retains its replica endpoint before Gateway/Run startup using the existing listener owner; original bind-conflict race FAIL is retained, production unchanged. Isolated parent+one-test affected normal/race/full/vet/pure build pass on1639 frozen inputs. Pending initialization capture was archived and excluded, then must be restored/requalified. See [record](metadata-replica-gateway-listener-20261204.md).

2026-12-03 Weighted Authority now preserves definite no-index preappend refusal without retiring activation; nonzero proposals and either existing unknown cause retain original ErrIndeterminate/retirement. Real old4FAIL+1positive, fixed Authority/Lease normal/race and all main gates pass on1639 frozen inputs. No API/format/Sync/quorum or throughput claim. See [record](authority-weighted-preappend-refusal-20261203.md).

2026-12-03 Weighted replication now treats a validated higher snapshot floor as a probe hint only, bounded by durable Commit/last and an owner-local search floor. Real lost-ACK old16-response loop and fixed2-response exact anchor/new two-voter quorum/full FSM/cold reopen pass normal/race; bad-hint controls retain quorum state. Main affected/race/full/vet/pure build pass, all1638 inputs frozen. ACK/Sync/format/default/API unchanged; no throughput or physical qualification. See [record](raft-snapshot-forward-floor-20261203.md).

2026-12-03 Weighted follower term-conflict scanning now stops at the first log index S+1 above committed snapshot S. Real old16HTTP fixed-loop FAIL and fixed normal/race6-response convergence/cold-reopen PASS retained, plus original fixture failures. Full affected/race/repository/vet/pure build pass; no ACK/quorum/Sync/format/API or throughput claim. Other below-snapshot forward-hint recovery and full production/physical/performance acceptance remain OPEN. See [record](raft-snapshot-conflict-floor-20261203.md).

2026-12-03 Current clean3989 SDK264 runtime diagnostic retained full reads/RF3,2complete parsed Meta/Data traces,11joined processes/14rebound ports and102artifact audit. External root preflight FAILED then shell continued: no quiet-window or overall/performance PASS, no rerun. Aggregate syscall/sched waits are diagnostic only, not ACK fractions; original Sync/quorum/RF3/fencing/Close and formats unchanged. Preserve private v1 control defects and v2 four Python controls separately from product evidence; stopped DB counts are not historical Put counts. See [record](multiwriter-runtime-trace-20261203.md).

2026-12-03 Linked File Close now retires local references under the existing topology read lock after original successful sync/opMu ownership; orphan observation stays inside that lock, and orphan fallback preserves the original write-lock recheck/reap/retry path. Actual old Create-gate timeout and predicate-outside-lock orphan negative retained; fresh affected normal/race and full test/vet/pure build all pass. No new API/format/durability or throughput qualification. New Memory fixtures prove local ordering only; preserve baseline and invalid-predicate FAILs, all old tests and cache scope. See [record](core-linked-close-topology-20261203.md).

2026-12-03 Preserve rejected fused screen, v1 fixture FAIL, corrected optimization-only old negative,71normal/race, fixed1584files and unique42DB audit. Retained KV is not overwrite history; restored main tests reuse cache. See [record](files-create-prepare-gate-screen-20261203.md).

2026-12-03 Record the real old-source skipped-read-peer timeout separately from fixed normal/race and main gates. Preserve the unchanged-term SDK216 diagnostic and stopped-only journal/native/RF3 readback; no ordinary p99/throughput gain or formal old/current qualification is established. See [record](raft-read-peer-retirement-20261203.md).

2026-12-03 Record the actual durable verifier source/ELF/log bindings, original fixture failures, malformed-name negative control, interrupted review and final validation separately. Preserve selected-chain versus older native reconstruction, compacted-clear/checkpoint and local-only boundaries; no new throughput claim. See [record](hashicorp-durable-state-verification-20261203.md).

2026-12-03 Record online native verification separately from full transition qualification. Preserve initial focused source/ELFs, real legacy and abort FAILs and exact fixed runs, interrupted main-v1, final common-source gates and actual product regression scope. No configuration/snapshot coverage, service-ready, external-proof, performance or physical claim follows from a local digest. See [online verification](hashicorp-online-native-verification-20261203.md).

2026-12-03 Document actual Meta first-start process qualification with exact committed-parent/full1617 input equality, initial native/fixture failures, v10 typed-EOF failure, minimal test-only correction and final normal/race/main gates. Separate source helper/checkpoint-copy and external ProofSet fixture scope from actual target product/RF3/lease fencing and full transition qualification. See [Meta process record](meta-hashicorp-first-start-serving-process-20261203.md).

2026-12-03 Document native cold replay with original old-source and actual Meta failures, exact-source normal/race/main gate results, real retained-cut SIGKILL and unsafe-rewind negative control. Separate legacy neutral hooks, full native content checks and bounded retained-log requirements from coordinator, physical and performance qualifications. See [cold replay record](hashicorp-native-cold-replay-20261203.md).

2026-12-03 Added [actual Auth first-start product evidence](auth-hashicorp-first-start-serving-process-20261203.md) and sanitized JSON. Keep initial fixture FAIL, corrected/actual-parent normal and race provenance distinct; full1597 main input equality and five main gates pass. State the external-proof fixture, verified checkpoint-copy/fence source assembly, graceful-stop-only failure scope and unresolved coordinator/Meta/physical/performance boundaries.

2026-12-03 HashiCorp first-start live re-election now validates and reuses its historical Complete after the original fresh activation path, rejects future-term evidence and missing Complete after this process has successfully activated, and preserves original canonical bytes/no-replace publisher semantics. Real old-source three-process same-PID term3→4 fails; final normal/race and main gates are recorded separately. All volume/marker formats and public APIs stay unchanged. Coordinator activation/readback, verified whole-target transition and actual product qualification remain OPEN. See [record](hashicorp-first-start-live-reelection-20261203.md).

2026-12-03 Added [first-start serving quarantine](hashicorp-first-start-serving-hold-20261203.md) and JSON: explicit version/legacy compatibility, trusted-operator-only authorization, product entry coverage, v6 staging/refusal/rollback boundaries and real-wire versus fixture scopes. Keep actual activation/readback, proof consumer, v2 product startup, physical and performance qualifications OPEN.

2026-12-03 Authority.ObserveHashiCorp now joins a real quorum/FSM barrier, validates same-term leader and owned immutable identity, reads one persisted application/FSM/head cut, requires every registered native watermark, and consumes Node.ObserveStore under existing lifetime/apply guards. Mandatory shared bounds, owned result/digest and zero-on-error semantics are covered by real runtime tests and full normal/race/repository/vet/pure-build gates. This is a local observation only: snapshot/native-content/authorized-transition/service-ready proof remain excluded; actual coordinator activation/readback conflict stays OPEN. See [record](authority-hashicorp-runtime-observation-20261203.md).

2026-12-03 Added [consistent local Raft observation](raftstore-consistent-observation-20261203.md)/JSON: additive owner-side Store/Node APIs, mandatory resource bounds, strict corruption/null/layout failures, owned return bytes, actual MVCC writer/cancel/lifecycle/config tests and complete main gates. Keep snapshot/quorum/serving/transition exclusions explicit; the coordinator activation bug remains OPEN and no throughput evidence is added.

2026-12-03 Added actual [activation readback FAIL](migration-rollout-real-activation-readback-20261203.md)/JSON: single pure-Go three-process mTLS/public-Step run, exact post-confirm error, real completion/active leader, same app/test-native/static cut+term and changed Raft store. Record OPEN, preserve fixture scope, normal owned cleanup and earlier native-cut attempt separately; no production repair/full migration/physical PASS.

2026-12-03 Added fixed prepared-turnover NOT_ADOPTED screen MD/JSON. Scalar timed median+2.688042% (2 positive) fails original+5% gate; all six cases/full-read/RF3/sole terminal audit pass. Keep all pair metrics, exact source/ELF/counters/960430 full-reserve model and UNKNOWN completion provenance. Candidate API/code remains isolated, not current architecture. See [record](files-prepared-turnover-screen-20261203.md).

2026-12-03 Added [native HeadHash compatibility fix](native-migration-headhash-20261203.md) and sanitized JSON. Preserve actual old weighted/public-planner FAIL and fixed full main gates. The real native file is test-owned; the earlier activation attempt never reached release, so activation/inventory conflict remains unverified. No throughput/full-rollout/physical claim.

2026-12-03 Added scalar create panic cleanup ownership record/JSON. Preserve old31b three-leaf FAIL, actual committed-range live-token evidence, final focused normal/race and independent main gates. Separate permit-only definite failures, exact unknown cleanup and successful handle ownership; do not label this a throughput or physical qualification. See [record](files-scalar-create-panic-ownership-20261203.md).

2026-12-03 Added [native/WAL suffix implementation and screen](authority-native-wal-suffix-screen-20261203.md) plus sanitized JSON: explicit weighted API, original prefix/Sync/format boundaries, genuine transaction and crash regressions, exact-source fixed three-pair whole-file screen, independent one-pass audit and pre-load page-count clarification. Scope remains same-host; formal current/old and physical qualifications stay open.

2026-12-03 Added [rejected begin/prepare parallel screen](files-begin-prepare-parallel-screen-20261203.md) and sanitized JSON: exact archived base7aa/sole candidate/shared instrumented SDK, fixed matrix and gate, real original RPC/frame/read/RF3 evidence, separate budget categories and internal-history uncertainty. Candidate NOT_ADOPTED; no current-HEAD, old/current or physical qualification.

2026-12-03 Added [per-Authority service scope](migration-rollout-authority-service-20261203.md): independent production Meta/Auth cuts cannot share one bundle. Document explicit state v5/proof v4 compatibility, pre-RPC routing guard, original real-adapter evidence and sequential opt-in reproduction. Full operator conversion/physical qualification and performance results remain separate.

2026-12-03 Added [opened-root rollback](migration-rollout-opened-root-rollback-20261203.md): the original public coordinator moved nested Raft state before rejecting its opened outer root. The completed-runtime lane now validates and quarantines whole roots; synthetic public-policy regressions and real same-host process/API preservation tests retain separate scopes. Half-open/detached recovery and full external lifecycle remain open.

2026-12-03 Added [Auth same-canonical-fence retry](auth-migration-fence-retry-20261203.md): the real Auth quiesce gate no longer blocks its own idempotent migration retry. Only exact fenced admission is tolerated in the new local migration API; ordinary gates and Authority fresh quorum/cut validation remain. Old defect and invalid Priority0 test-fixture FAILs are retained; no network or full operator qualification is inferred.

2026-12-03 Added [evidence before activation release](migration-rollout-evidence-before-release-20261203.md): three old-order failures show malformed proof digest handling was too late to prevent promotion/release; the coordinator now checks evidence before finalize and again before serving. Synthetic callback sentinels do not constitute runtime activation qualification.

2026-12-03 Added [first-start opened root finalization](migration-rollout-opened-roots-20261203.md): old-source failures reproduce wrong sidecar placement and post-Start offline-root rejection; distinct runtime static validation preserves strict fresh staging without an extra WAL scan. Full external lifecycle and proof-evidence-before-release ordering remain open.

2026-12-03 Added [MigrationRollout source-fence binding](migration-rollout-source-fence-id-20261203.md): receipt-backed state reuses the durable source fence ID and fails closed on fence/membership/native identity drift. The focused fixture does not claim weighted-WAL/native conversion or complete lifecycle qualification.

2026-12-03 Added [MigrationRollout fence ID compatibility](migration-rollout-fence-id-20261203.md): new public-Step IDs now match the real fence/hold syntax; legacy state identity is preserved. Receipt/source-fence binding and opened-root finalization remain explicitly open.

2026-12-03 Added [MigrationRollout first-start CLI inputs](migration-rollout-first-start-cli-20261203.md): bundle/seed flags are wired into the durable coordinator, and explicit per-member fresh roots may omit the legacy primary Authority paths. This remains local input/lifecycle assembly; no weighted-WAL/native, operator-fence, cross-host or power-loss qualification is inferred.

2026-12-03 Current HEAD `343948de` same-host Authority/Meta/Auth HashiCorp product gates reran after canonical root staging (1.664s/3.966s/5.237s normal); all passed, with external MigrationRollout, cross-host and power-loss boundaries unchanged.

2026-12-03 The Auth native weighted-source→HashiCorp process evidence now stages normal and negative-control runtime roots through the canonical root-set API before seed materialization; it remains same-host process evidence only.

2026-12-03 The real Linux three-member seed and first-start regressions now exercise root-set staging before HashiCorp seed materialization; this closes the manual-manifest test-path gap only and remains same-host mechanism evidence.

2026-12-03 Added [HashiCorp fresh Authority root set staging](hashicorp-authority-root-set-20261203.md): multi-member first-start roots are manifest-only, idempotent/no-replace and per-member quarantine-safe; no authority.db/WAL/conversion or rollout qualification is inferred.

2026-12-03 记录了修复后当前 ELF 三轮 aggregate batchcmp；所有 artifacts 与失败前报告保留，aggregate ratio 不得升级为单 RPC、跨机或正式 old/current 结论。

2026-12-03 The direct begin/prepare batch record now includes a real cleanup-permit saturation failure and the bounded all-busy retry repair; failed reports remain explicitly non-qualifying. See [record](files-direct-begin-prepare-batch-20261203.md).

2026-12-03 Added [Files direct begin/prepare batch](files-direct-begin-prepare-batch-20261203.md): optional K=1..8 strict control fusion, same-host mechanism tests, and explicit no-throughput/cross-host/power-loss limits.

2026-12-03 [HashiCorp replay read batching](authority-hashicorp-replay-batch-20261203.md) bounds startup journal windows at 128 entries/4 MiB and closes the bbolt read transaction before existing native apply writes. Per-entry cancellation and fail-closed checks remain; tests pass and no before/after throughput qualification is claimed.

2026-12-03 [Current HashiCorp three-process gate](meta-hashicorp-process-current-20261203.md) passes at the current product ELF: three Meta/three RF3 Data processes, mTLS relay isolation, majority rejection, replacement and restart catch-up. It remains same-host evidence and does not qualify cross-host, power-loss, operator fencing, weighted conversion or default engine cutover.

2026-12-02 [Offline Authority migration CLI](authority-migration-cli-20261202.md) is adopted at `80f47dac`: strict `prepare|rollback` arguments call the existing directory executor, reread the resulting manifest, and emit canonical manifest SHA-256 plus `wal_converted:false`. It does not create HashiCorp WAL/state, start Raft, copy native domains, or qualify production cutover, cross-host, power-loss or operator fencing.

2026-12-02 [Weighted live stale-leader gate](meta-weighted-netns-stale-leader-20261202.md) now keeps the isolated old process alive through replacement, restores its network, and rejects an authenticated stale mutation before catch-up. Main normal/race/full verification passed; this is same-host Linux evidence only and does not qualify cross-host, power-loss, operator fencing or weighted-WAL/native conversion.

2026-12-02 [Weighted Meta current veth gate](meta-weighted-netns-current-2225bbc2.md) records real product follower/majority isolation, replacement and reopen. The live old-leader stale-write window and cross-host/power-loss boundaries remain open.

2026-12-02 [HashiCorp iptables/netns current gate](meta-hashicorp-iptables-netns-current-2225bbc2.md) records current product-process majority-loss normal/race evidence. It does not close cross-host, power-loss, operator drain/fence or weighted-WAL/native conversion.

2026-12-02 The fixed NativeRange A/B diagnostic stopped at baseline case 01-A: 13 startup captures and cleanup passed, scalar stages passed, but K8 had 63 combined plus one expected cleanup-pressure fallback and no full readback. Candidate B did not run; see [stopped evidence](native-range-ab-incomplete-20261202.md).

2026-12-02 [Weighted Meta native-range wiring](meta-native-range-wiring-20261202.md) records production registration, scalar/K3/K8 original-command/native-Sync checks and old/new SIGKILL recovery. A smaller Authority Tx count is mechanism evidence; throughput and physical qualification remain separate.

2026-12-02 [Weighted pending non-campaigner recovery](raft-pending-noncampaigner-recovery-20261202.md) records an actual Files ACK/SIGKILL failure, retained cold WAL/pre-vote evidence, scalar/batch local-first correction and deterministic old/new crash gates. It does not claim automatic repair of already divergent historical WALs or physical qualification.

2026-12-02 [Authority native-domain range](authority-native-range-20261202.md) documents the explicit kernel API, full-slice qualification, two journal Tx with unchanged native durability, whole-Pending failure/scalar replay and original fallback prefix semantics. Mechanism and negative controls are separate from production wiring, cold-native crash and throughput gates.

2026-12-02 [Native batch/proof SIGKILL recovery](files-native-batch-proof-sigkill-20261202.md) records four actual owned-process kill windows, cold full Raft-range/journal/native checks, exact-root reopen, complete RF3 reads/accounting and child-race negative control. It does not turn a one-child three-voter crash into three product processes or physical-power-loss qualification.

2026-12-02 [Authority fence source/target engines](authority-fence-source-target-engine-20261202.md) fixes runtime/rollout destination disagreement and missing source-engine binding, with new all-voter cross-engine admission, source-owner/explicit-target snapshot lanes and legacy seed compatibility. It records old-code failures, mixed old-leader limitations and the separately open product/physical gates.

2026-12-02 [Native batch/proof integration](files-native-batch-proof-integration-20261202.md) records three network voters in one process, real native range callbacks/transaction IDs, exact proof versus nil fallback, full replica readback and normal/race/full-repository gates. It makes no new throughput, crash or physical qualification claim.

2026-12-02 [Three-round K8 evidence](wholefile-k8-three-round-8b1de811-20261202.md) and its sanitized JSON bind source/ELF, fixed matrix, full readback, RF3/journal checks, original validator failure and archive revalidation. Record observed counts separately from unproven cumulative history; never label this formal old/current or physical qualification.

2026-12-02 [Request-local grant membership](files-grant-members-snapshot-20261202.md) documents eliminated duplicate registry work, refreshed-request rejection tests, unchanged distributed boundaries and the explicitly fixed runtime settings for the next diagnostic.

2026-12-02 [Whole-file diagnostic harness](wholefile-batch-evidence-harness-20261202.md) records actual capability/K/matrix/readback checks, unchanged defaults, allowed roots and the predeclared small alternating experiment; it grants no performance qualification.

2026-12-02 The [batch proof record](files-wholefile-postcommit-proof-batch-20261202.md) distinguishes the initial failed full gate from the restored-K=8 rerun. The [K=16 diagnostic](files-wholefile-batch-k16-20261202.md) is deferred/withdrawn, with dirty single-run evidence preserved and no production-width or causal performance claim.

2026-12-02 Added [Files create-with-writerlease batch](files-create-writerlease-batch-20261202.md): optional K=1..8 same-parent fixed/raw `Client.CreateDataWithLeaseBatch` uses one weighted ordered Authority range for the namespace create batch at `seq` and one writerlease Acquire per item at `seq+1..seq+K`. It records pre-proposal validation, bounded session/close-ticket, cleanup, `pendingHandles`/`pendingFiles` reservations, Publish outside `s.mu`, close-ticket serialized installation, and Gate fold only with `EntryGateFold.CreateLeaseAdmission` plus two callback admissions. Strict wire/capability prevent replay after unknown/panic; only clean capacity/conflict fallback. Same-host three-voter normal/race evidence covers K=1/K=8, cleanup, panic and partial native Apply/reopen; cross-host, power-loss, throughput and online ownerless-prefix recovery remain open.
2026-12-02 Added [Files create/prepare control fusion](files-create-prepare-fusion-20261202.md): the optional `CreatePrepare` capability composes the existing create-with-lease and begin/prepare handlers behind one mutation-classified request, reducing three serial control RPCs to two. It preserves two Authority ranges, four application commands, three native Apply/Sync edges, three RF3 PUTs, Lease/Fencing/CAS and final Close. Only clean pre-mutation fallback retries old requests; post-create busy/error retains the exact handle, unexpected objects/plans fail closed, committed lost ACKs never replay, and session Close drains any acquired handle/lease. Focused normal/race and full Files tests pass; full repository gates, exact-ELF A/B, cross-host, SIGKILL/reopen and power loss remain open.
2026-12-02 Added [durable-create direct snapshot reuse](files-created-direct-snapshot-20261202.md): the first Files direct snapshot may omit its duplicate metadata Sync only for a fresh core Handle at exact durable generation zero. A review-caught namespace-publish/open race is fixed by fresh-Handle and generation+1 checks under `opMu`; concurrent write, non-durable engine, mutation, stale/consumed proof or errors keep the ordinary pre-drain. Create Authority/native Apply+Sync, Gates, RF3, Lease/Fencing/CAS and final Close remain. No volume/wire change or throughput claim.


2026-12-02 Added [whole-file final post-commit proof](files-whole-file-postcommit-proof-20261202.md): the exact weighted placement+namespace range proof may suppress only the duplicate post-Publish fresh metadata barrier/native Sync in the new-object whole-file final path. Range Apply/Sync, RF3, Lease/Fencing/CAS and quorum remain; scalar, canonical-hit, history/CDC, HashiCorp/paired, old peers, unsupported stores, stale proofs and `orphansPending` all use the original full path. Focused normal/race, full repository test/vet/pure-Go build and an Authority runtime-reopen negative pass; the proof is process-local and no throughput qualification is claimed.

2026-12-02 Exact-ELF A/B for [combined begin/prepare Gate reuse](direct-begin-prepare-gate-reuse-ab-20261202.md) is complete at `11f2ed84`: three valid c=1 smoke pairs were +1.146559%/+2.780573%/+1.481398%, median +1.481398%, hence BELOW_GATE and NOT_ADOPTED against the frozen 5% gate. All 12,000 measured files were durable-closed with zero stage failures; the earlier root remains INVALID. The official smoke-profile refusal and independent local verifier PASS are retained separately. Same-host loopback only; RF3, Raft ranges, native Sync, the approximately 20.54x gap, cross-host and power loss remain open.

2026-12-02 Added [combined begin/prepare Gate reuse](direct-begin-prepare-gate-reuse-20261202.md): a generation-bound batch issuer checks the captured Files generation and signs in one fresh Authority view, so the optional combined request omits its middle Gate. Canonical hits take a post-prepare Gate; plain or nil issuers retain the old Gate. Focused normal/race tests and full repository test/vet/build gates pass; an exact-ELF A/B remains open, and no Sync/quorum/RF3 boundary changed.

2026-12-01 Added [MigrationRollout external-command resume preflight](migration-rollout-resume-preflight-20261201.md): resumed `stopping`/`fencing` now run the same full first-start sidecar validation as `ready` before any external Stop/Fence, so a receipt, member sidecar or seed removed after the first state write fails closed instead of authorizing an outage under stale evidence.

2026-12-01 Added [first-start activation hold reuse](migration-rollout-first-start-hold-reuse-20261201.md): materialization and finalization now reuse the published per-member hold instead of rebuilding it from a stale rollout timestamp; partial hold sets are completed only with byte-identical evidence, and missing or drifted holds fail closed. Disk format is unchanged. This is local coordinator lifecycle evidence; product-ELF rollout, post-start rollback and cross-host/power-loss qualification remain open.

2026-12-01 Added [Multi-Writer write-path latency diagnosis](multiwriter-writepath-latency-diagnosis-20261201.md): current smoke c=1 write is 102.3 ops/s (9.778 s/1000). Halving weighted-Raft fdatasync changed nothing, and client-side `file.sync` skipping is barred by the shared inode handle. The dominant cost is about four serialized Meta control/consensus rounds per file; c=1 round reduction, not fsync trimming, is the next lever.

2026-12-01 Added [weighted capability barrier](weighted-capability-barrier-20261201.md): weighted Authority probes every positive-weight voter before migration-fence proposal and fails closed on old/missing/partitioned capabilities even with a healthy quorum. HashiCorp all-member capability probing, cross-host and power-loss evidence remain open.

2026-12-01 Added [Authority snapshot fence metadata](authority-snapshot-fence-v2-20261201.md): old CPFSAIM1 v1/CPFSAUS1 v2 bytes remain compatible, fenced images use CPFSAIM1 v2/CPFSAUS1 v3, and restore retains the durable fence/control marker. This does not close mixed-version capability, cross-host or power-loss qualification.
2026-12-01 Added [Authority migration-fence snapshot gate](authority-migration-fence-snapshot-gate-20261201.md): public weighted/HashiCorp snapshot calls preserve `ErrMigrationFenced` instead of exposing only inactive-leader status, while the existing payload fence gate remains. This is API/error-contract evidence only; no WAL/native, cross-host, power-loss, operator-drain or performance qualification.

2026-12-01 Added [replicated fence leader-kill evidence](authority-migration-fence-leader-kill-20261201.md): current HEAD `2f324582` real three-process netns/veth normal/race passes installation, leader SIGKILL, replacement rejection, quorum clear and post-clear commit. Scope remains same-host only.

2026-12-01 Added the public first-start seed rollback rehearsal record. It drives `MigrationRollout.Rollback` through canonical seed/bundle/receipt validation and all-member quarantine, while retaining the synthetic-evidence and local-only limits; it does not claim weighted WAL conversion, external fencing, cross-host or power-loss qualification. See [public rollback rehearsal](migration-rollout-public-first-start-rollback-20261201.md).

2026-12-01 Added the Authority applied-cut netns record. Recovery convergence now checks exact aggregate watermarks, head hash and `DomainApplied` maps; normal/race real same-host runs pass without expanding cross-host, power-loss, operator-fence or weighted WAL/native qualification. See [applied-cut evidence](authority-hashicorp-netns-applied-cut-20261201.md).

2026-12-01 Added the Files FastCDC publication envelope cache record. It binds the local exact-size cache to Lease/Session/Handle identity, keeps the final wire marshal and all durability/fencing boundaries unchanged, and records normal/race focused tests without claiming end-to-end throughput or closing the old/current gap. See [envelope cache](files-publication-batch-envelope-cache-20261201.md).

2026-12-01 Current Authority HashiCorp netns/veth evidence is bound to source behavior commit `520495a0`: both majority-loss and pre-expiry read-admission tests pass normal/race from disk4. Keep same-host Linux, cross-host, power-loss and operator-fence scopes explicit. See [evidence](authority-hashicorp-netns-current-520495a0.md).

2026-12-01 Added the MigrationRollout first-start completion-gate record: leader-only durable activation completion is required before serving, while follower marker absence remains pending and marker drift fails closed. Same-host test evidence does not qualify weighted WAL/native conversion, operator drain/fence/rollback, cross-host or power-loss. See [completion gate](migration-rollout-first-start-completion-gate-20261201.md).

2026-12-01 Added [HashiCorp first-start activation crash gate](hashicorp-first-start-activation-complete-20261201.md): versioned attempt/completion markers, sidecar identity checks, post-cut follower proof and crash-window negatives. It explicitly limits evidence to same-host lifecycle/readback and does not claim weighted WAL/native conversion, operator fencing, cross-host or power loss.

2026-12-01 Added [HashiCorp conversion cold-restart correction](hashicorp-conversion-cut-restart-20261201.md): completed target members no longer compare every later journal cut to the historical receipt; the live readback is limited to initializing first-start state and the real three-process regression covers append, reopen and failover. No WAL/native, operator, cross-host or power-loss claim.

2026-11-30 Added [HashiCorp conversion cut readback](hashicorp-conversion-cut-readback-20261130.md): first activation compares live Authority journal/native watermarks with the conversion receipt, then latches the proof so later legal writes and leader terms remain serviceable. It does not claim weighted WAL conversion, operator fencing, cross-host or power-loss qualification.

2026-11-30 Added [MigrationRollout fresh HashiCorp first-start preflight](migration-rollout-first-start-preflight-20261130.md): rollout v4 binds the disk sidecar bundle and initializing seed inventory, publishes only target manifests before Node.Start, promotes completed evidence only after all members are complete, and releases a durable per-runtime activation hold only after promotion. WAL conversion, operator drain/fence, cross-host and power-loss evidence remain open.

2026-11-30 Added [HashiCorp first-start restore sidecar](authority-hashicorp-first-start-sidecar-20261130.md): canonical no-replace offline evidence binds one initializing member to migration/target/receipt/seed state. It does not claim Node.Start restore, serving authorization, WAL/native conversion, operator rollout, cross-host or power-loss qualification.
The `migration-authority-seed sidecar --bundle` command publishes one sidecar per existing member directory and one all-member bundle; incomplete publication remains fail-closed and non-serving.
The authority bundle hashes the complete sidecar set for a future coordinator; it is not a completed target inventory or serving proof.
The disk-bound preflight loads every member sidecar and rejects missing/tampered bytes before Raft open; it does not implement finalization.

2026-11-30 新增 [HashiCorp conversion start gate](hashicorp-conversion-start-gate-20261130.md)：显式 receipt 绑定 target/inventory 并 fail closed；不宣称 WAL restore、operator rollout、跨机或掉电。
2026-11-30 新增 [weighted→HashiCorp conversion receipt](hashicorp-conversion-receipt-20261130.md)：strict versioned evidence 已测试，Node.Start restore、WAL/native conversion、operator rollout 和 physical qualification 仍 OPEN。
2026-11-30 新增 [Meta HashiCorp iptables netns 门禁](meta-hashicorp-iptables-netns-20261130.md)：真实三进程同宿主 firewall isolation、多数派丢失、旧 leader stale write 与收敛 normal/race 通过；不扩大为跨机、掉电或完整迁移资格。

2026-11-30 Added the Files FastCDC publication batch record. It documents the bounded page protocol, immutable capability, failure/no-replay rules, real normal/race and three-voter mechanism tests, and the budget-rejected CDC A/B. It does not claim formal throughput or physical-failure qualification.

2026-11-30 Placement publication batch report distinguishes private planning committer tests, real single-voter prefix/lateApply/Close recovery, and same-process authenticated3voter actualRaftTx/nativeSync evidence. Seven final QA roles pass; no automatic Files consumer or4KiB/throughput/physical qualification. See [publication batch](placement-publication-batch-20261130.md).

2026-11-30 Official CPU diagnostic records four real HTTP profiles, exact protobuf/SDK coverage and36/36 integrity checks on frozen6a020de3; it does not qualify current HEAD or explain the20× gap by CPU percentages. Carry cumulative820180, preserve raw/limits. See [CPU evidence](multiwriter-cpu-diagnostic-20261130.md).

2026-11-30 Authority adds weighted-only explicit TransactBatch: one caller/prepare, independent original domain entries, term-bound durable Raft range and ordered native Apply/Sync. No automatic Files consumer, per-file command reduction or throughput qualification. New syscall evidence carries conservative786144 including trace/identity observations. See [implementation/evidence](authority-mixed-transact-batch-20261130.md).

2026-11-30 RPC exact-JSON writer candidate NOT_ADOPTED: fixed three-pair c1 median +3.6764% <5%, c8 +2.9146%, 712/712 integrity checks; original production codec retained. Carry cumulative747284 (including prior599310) into the next diagnostic budget. See [record](rpc-frame-encoder-screen-20261130.md).

2026-11-30 No-history external single-check candidate NOT_ADOPTED: fixed three-pair c1 median +1.1052% <5%; c8 +0.6485%, 705/705 integrity checks and 12000 measured writes plus12000 fullreads pass. Candidate source/tests stay only in disk4; active code retains original Get/CAS/quota/Modify boundaries. See [screen](core-external-single-check-screen-20261130.md).

2026-11-30 Auth native snapshot report distinguishes same-generation consensus images from disaster recovery, original verification rollback from untested commit-I/O failures, and real same-host native processes from operator/cross-host qualification. See [record](auth-native-authority-snapshot-20261130.md).

2026-11-30 Record manifest-bound producer snapshots separately from sparse-WAL/native fixes. Runtime+cold-reopen uses real mTLS processes with test domains; no cross-host/physical/throughput qualification. See [record](hashicorp-snapshot-producer-binding-20261130.md).

2026-11-30 Keep snapshot-covered WAL-gap restart fix separate from producer identity/native integration. Tests model valid holes in owned stopped stores and then use real Node.Start; do not claim network installation or throughput from this fixture. See [record](hashicorp-snapshot-covered-wal-gap-20261130.md).

2026-11-30 Preserve old long-Incarnation activation failure and bounded-reason fix; local real services in one test process are not independent-node or performance qualification. See [record](meta-long-incarnation-activation-20261130.md).

2026-11-30 Record Auth first-namespace policy regression, old-code failures, atomic cursor fix and exact-record-preserving legacy header repair; no performance or complete migration claim. See [record](auth-first-namespace-policy-20261130.md).

2026-11-30 [old/current cumulative budget](old-singlewriter-cumulative-budget-20261130.md) proves 3×(1k,10k) already needs at least 1,031,097 records and records the new early refusal, real raw recount and QA. No new benchmark or performance PASS; historical qualification keeps its original scope.

2026-11-29 [Files cleanup/acquire report](files-release-acquire-screen-20261129.md) records adopted weighted wiring, raw matched c1/c8 gains, real command reduction, final empty leases, complete readback, preparation failures and source/ELF/QA bindings. This is same-host diagnostic evidence; formal old/current and physical qualifications remain open.

2026-11-29 [AcquireAfterRelease kernel](writerlease-acquire-after-release-kernel-20261129.md) records exact-token atomic cleanup/acquisition, actual weighted/paired failure tests and independent baseline-reader compatibility. The kernel step is separately tested; the subsequent weighted Files consumer now has fixed diagnostic A/B evidence.

2026-11-29 [HashiCorp local key preflight](hashicorp-local-key-preflight-20261129.md) records actual old-code negative failures and early DER/signer rejection while retaining peer trust semantics; this is startup correctness only.

2026-11-29 Current corrective Meta/Auth HashiCorp product netns/veth gates pass at `11daf32c` plus the fallback fix (Auth 4.28/4.92s; Meta 15.79/17.14s normal/race). The retained 45.57s Auth no-leader run came from an over-strict missing-manifest guard that was removed. Same-host only; see [current evidence](meta-auth-hashicorp-netns-current-11daf32c.md).

2026-11-29 Current HEAD `917ee031` Authority HashiCorp netns/veth gate passed normal/race: MajorityIsolation 1.30/1.46s and ReadAdmissionBeforeLeaseExpiry 12.52/19.86s. The live stale rejoin probe remained at the replacement cut before catch-up. This is same-host Linux evidence only; cross-host, power-loss, operator drain/fence and WAL/native conversion remain OPEN. See [current Authority gate](authority-hashicorp-netns-current-917ee031.md).

2026-11-29 HashiCorp PeerNodeID fallback compatibility is restored for ordinary multi-member runtimes: static member NodeID supplies Raft uniqueness, while a published target manifest remains authoritative when present. The over-strict missing-manifest guard reproduced an Auth product quorum regression and was removed; see [fallback compatibility fix](hashicorp-peer-node-id-fallback-regression-20261129.md).

2026-11-29 Auth HashiCorp product netns now exercises a live stale leader: after replacement commit and veth restoration, the first direct namespace mutation is rejected and the old process cannot advance beyond the replacement cut before catch-up. Normal/race opt-in passed on disk4; scope remains same-host Linux only. See [Auth live stale gate](auth-hashicorp-live-stale-netns-20261129.md).
2026-11-29 `MigrationRollout` state v3 adds a durable `start_attempted` marker so a crash after the Start intent cannot rerun `StartCommand`; validation now rejects pre-start phases carrying the marker and target/serving phases lacking it. Legacy v1/v2 target or serving states infer the historical marker before validation and upgrade on the next write. The marker only makes the resume fail-closed and does not prove operator drain/fence, WAL/native conversion, cross-host or power-loss behavior. See [start attempt marker](migration-rollout-start-attempt-marker-20261129.md).
2026-11-29 `MigrationRollout` fence evidence now validates the concrete Files/Auth quiesce proof payload, not only valid JSON. The new record documents canonical schema, source generation and Auth watermark binding, and same-host-only scope; no operator drain/fence, WAL/native, cross-host or power-loss qualification is claimed. See [quiesce proof binding](migration-rollout-quiesce-proof-binding-20261129.md).

2026-11-29 `TestMetaHashiCorpNetworkIsolationNetNS` now verifies a live stale Meta leader after veth restoration: the first direct write is rejected and the service cannot advance beyond the replacement cut before catch-up. The normal/race opt-in runs pass on disk4; scope remains same-host Linux only. See [live stale gate](meta-hashicorp-live-stale-netns-20261129.md).

2026-11-29 写路径热点审查绑定当前 `c4084307`：disk4 隔离 direct fixed/raw 微基准与 CPU profile 只作 server-side 诊断，没有安全生产旁路可合入；`direct.publish_commit` 锁外化需要完整 owner/Lease/CAS/取消重验，跨请求 ExternalVersion 缓存不安全。正式约 20× old/current 写差距继续 OPEN。见 [热点审查](multiwriter-writepath-hotpath-audit-20261129.md)。

2026-11-29 `MigrationRollout` HashiCorp target confirmation now requires proof v3 with a fresh post-start per-member inventory digest. Identity/bootstrap/snapshots stay bound to the pre-start inventory while `raft.db` may change during `Node.Start`; missing or changed readback fails closed. v2 remains valid for non-HashiCorp targets. See [target readback](migration-rollout-target-readback-20261129.md); this is same-host evidence only.

2026-11-29 Runtime preflight record now covers remote as well as local HashiCorp mTLS pin drift; it remains a local startup invariant and does not claim cross-host, power-loss or WAL/native conversion.

2026-11-29 `TestMetaHashiCorpNetworkIsolationNetNS` was rebound at current HEAD after the product fixture received per-run kernel object names; normal/race pass with Meta, RF3 Data, stale-writer fencing and restart readback. This remains same-host evidence.

2026-11-29 [netns harness unique names](netns-harness-unique-names-20261129.md) fixes PID-only kernel object collisions in the Authority and Auth product opt-in tests. Current combined normal/race runs pass; evidence remains same-host only.

2026-11-29 新增 [direct snapshot version reuse](direct-snapshot-version-reuse-20261129.md)：direct begin/legacy plan 复用 core 在同一 immutable snapshot 上计算的 `ExternalVersion`，局部基准约 7.8% 观察收益；这不是正式 old/current 性能资格，20× 写差距仍 OPEN。

2026-11-29 新增 [`migration-rollout-start-resume-fence-revalidation`](migration-rollout-start-resume-fence-revalidation-20261129.md)：durable `starting` crash-resume 在 transfer/materialize/start 前重验 source-cut Meta/Auth fence evidence，篡改时保持 phase 并 fail closed。该记录只覆盖同宿主本机边界，不扩展为 operator fence、WAL/native conversion、跨机或掉电资格。

2026-11-29 Authority netns/veth evidence rerun at current HEAD `21c41a95`: MajorityIsolation normal/race 1.15/1.56s and ReadAdmissionBeforeLeaseExpiry 16.39/14.09s. This remains same-host evidence only.

2026-11-29 The direct durable Sync/Fsync elision was withdrawn after a cross-session shared-Handle audit; the withdrawal record preserves the exact failure mode and required server-side proof for future work.

2026-11-29 新增 `authority-hashicorp-live-source-seed-process-20261129.md`：真实 weighted source planner/reopen/capture/fence 接入三成员 mTLS Node.Start/readback/failover；文档明确同宿主范围及 WAL/native、operator fence、跨机和掉电未闭合。

2026-11-29 新增 [current-head old/current qualification](old-singlewriter-qualification-5a264c05.md)：clean detached `5a264c05` 的 3×(1k,10k) 正式比较与独立 verifier 均 PASS；write 10k 为 112.066 vs 2260.045 ops/s（0.049586×），只绑定同宿主单 writer durability 证据，20×差距仍 OPEN。

2026-11-29 新增 [MigrationRollout weighted source regression](migration-rollout-weighted-source-regression-20261129.md)：真实 weighted Authority 经 planner/reopen/membership/fence 与目标执行器组成 bundle，缺失/篡改 sidecar 在首次 Step 前不写状态、不调用外部 Stop/Fence；仅同宿主 gate 证据。
2026-11-29 新增 [HashiCorp seed CLI e2e](authority-hashicorp-seed-cli-e2e-20261129.md)：真实 weighted Authority 经 planner、membership、durable fence、CPFSAIM1 与 target manifest 后执行 CLI，正向 inventory 可读，缺失 sidecar 在 destination 前拒绝；证据限同宿主，不覆盖 WAL/native conversion、operator drain/fence、跨机或掉电。

2026-11-29 新增 [Authority migration planner ownership](authority-migration-planner-source-engine-20261129.md)：planner 先校验 source engine identity，允许真实 weighted `raft/` 生成 weighted→HashiCorp manifest，同时保持 paired/HashiCorp foreign state、WAL/native conversion、operator fence、跨机和掉电边界。

2026-11-29 新增 [MigrationRollout source membership gate](migration-rollout-source-membership-20261129.md)：weighted→HashiCorp 在写 rollout 状态和外部 Stop/Fence/Start 前复核 sidecar、durable fence 与 ConfigHash；它只收紧本机 operator 输入，不提供 WAL/native 转换、跨机或掉电资格。

2026-11-29 新增 [HashiCorp seed CLI](authority-hashicorp-seed-cli-20261129.md)：operator 可通过
`migration-authority-seed prepare` 调用既有离线 fresh-seed executor，weighted source 的 membership
sidecar/fence/ConfigHash gate 在写目标前生效；命令不启动服务、不转换 WAL、不提供跨机或掉电资格。

2026-11-29 新增 [HashiCorp fresh seed 记录](authority-hashicorp-fresh-seed-20261129.md)：离线先绑定 source durable MigrationFence，再为每个静态成员生成 fresh state；初始化 marker、Linux no-replace、quarantine 和 seed inventory 边界明确；不把 CPFSAIM1 快照伪称 weighted WAL 转换或跨机/掉电资格。

2026-11-29 新增 [Meta 阶段诊断报告](multiwriter-meta-phase-diagnostic-20261129.md)：私有插桩仅记录 caller gate、Authority proposal 和 caller native Sync，v1 verifier 的 omitempty 失败与 v2 修复均留证；主树无生产插桩。

2026-11-29 piggyback 拒绝报告区分固定 screen 的 terminal 0 与 success=false、两代17QA、原 fixture/setup/VCS审计失败及 pending-only 覆盖补充；1,887项独立证据检查不授采纳。主树未引入候选，原阈值/失败/20.5397倍差距保持。 见[拒绝记录](raft-commit-piggyback-screen-20261129.md)。

2026-11-29 [写路径阶段诊断](multiwriter-writepath-phase-diagnostic-20261129.md)区分clean dc22056产品、私有SDK与主树4955；2k写/全读、38k spans全ok，c1最大RPC为publish_commit、c8每worker为begin。保留v1选择器FAIL及v2仅重验c1/首次c8，RF3仅checkpoint内容相关，预算67966；无生产变化/提速资格，本步六QA已实测全部退出0。

2026-11-29 [离线journal工具](multiwriter-offline-journal-verifier-20261129.md)记录完整应用链/水位判断、Tx.ID观察范围、真实bbolt反例及集成六QA；Hashi/compacted/envelope v2/活服务不支持，原A失败不改，无新性能资格。

2026-11-29 weighted native Applied checkpoint screen NOT_ADOPTED：固定三对 c1 中位 +2.6747598814% 未达原 5%，c8 +2.4210270531%；12k写/全读及候选17QA通过不授提速。七份生产及三份候选专用测试完整归档后撤回，当前无 RegisterDurableNative API；恢复首轮full FAIL与独立core夹具修复0e27357分开留证，最终1417/0a746538恢复六QA全部通过。历史20.5397倍差距及其余验收仍OPEN。 见[拒绝记录](authority-native-checkpoint-screen-20261129.md)。

2026-11-29 [core 创建发布夹具](core-create-publication-fixture-20261129.md)区分原full失败的静态可达性与强制Engine返回前窗口实证，保留四种拓扑原断言；只改测试、六QA完成，原screen拒绝与物理/正式资格不变。

2026-11-29 [Acquire借用规划拒绝报告](writerlease-acquire-borrow-screen-20261129.md)分别保留micro/候选17QA、原screen FAIL、24组拒绝观察与原acdf恢复full FAIL；f9独立RPC修复后新来源六QA另列，不追改历史或授性能资格。

2026-11-29 [RPC 响应退休顺序](rpc-response-retirement-20261129.md)区分原恢复 full 失败的静态因果链与本步确定性真实 RPC 负控；定向47项/36引用独立审核完成，完整17QA与独立审核已完成，不覆盖旧性能 verifier FAIL。

2026-11-29 [Files 读/删除夹具顺序报告](read-unlink-fixture-order-20261129.md)分别记录旧 race 193 PASS/7 FAIL、新 normal/race 各400 PASS、六QA及44项独立审计。生产未改，ELF无VCS字段；不能覆盖Acquire候选原完整QA FAIL或授予尚未开始的E2E资格。

2026-11-28 HashiCorp Bootstrap 改等真实 ReadBarrier/FSM future并在等待后复核ctx/poison，普通写仍VerifyLeader，原term/quorum/native Sync/格式保持。旧四失败叶由离线WAL两条不同seq1证实；五case×20 normal/race各100叶PASS、三overlay负控真实FAIL，完整17QA/四实际ELF/八normal-race网络门禁通过。1415输入110d4d38…冻结，无文件吞吐A/B，不修已有poison WAL，20.5397倍写差距与迁移/在线重建/跨机掉电继续OPEN。 见[实现与证据](authority-hashicorp-bootstrap-prefix-20261128.md)。

2026-11-28 [weighted Bootstrap fresh-zero准入](authority-bootstrap-cut-20261128.md)记录三种旧源码真实额外追加、正常activation seed、唯一production guard、四case重复normal/race及三弱化机制失败。old-v1 reopen配置错误和freeze解析首FAIL留存；完整17QA/八项网络门禁通过、四实际ELF已绑定，18项/47引用独立审计完成，资源仅按later单cut陈述。既有非空history no-op不是fresh读证明，无吞吐/API/格式/跨机掉电资格。

2026-11-28 [weighted flat Entry筛选](weighted-entry-decode-screen-20261128.md)记录NOT_ADOPTED：真实三对c1−0.2922779556%/1正未过原门槛，生产回b188、兼容tests/Fuzz保留。micro/15候选QA/6恢复QA/2499候选审计/4279恢复审计各保范围；fuzz缓存、JSON解析首FAIL、network after瞬时多link及RF3无全路径hash清单均明示，不授性能或物理资格。

2026-11-28 HashiCorp读准入报告区分“省一次重复Verify”与仍保留的新durable Barrier；1412输入6c7c7983…绑定全部QA和真实普通/race Meta/Auth。baseline首次编译、负控compile FAIL与两个机制FAIL保留，closed-native Sync非fdatasync故障，firstinstall负控非clear负控；无新吞吐资格。 见[实现与真实验证](hashicorp-read-admission-20261128.md)。

2026-11-28 clean detached8cd3639的正式old/current声明矩阵3×(1k/10k)完成，原独立verifier18检查PASS、12rawround+6current summary，wall2192.968275s。10k write107.676 vs2211.629289 ops/s（current/legacy0.04868628，仍慢20.5397倍），random_read391.996 vs71188.052931；PASS仅指证据/正确性矩阵，不是性能目标达成。 报告区分声明矩阵、18检查与12raw；旧limitations误写18raw单列说明，原件不改，额外RF3全内容hash未运行。 见[正式对比记录](old-singlewriter-qualification-8cd3639.md)。

2026-11-28 fresh Gate cohort记录772/772审计、1653/1653来源复核与三对c8中位+10.3548865741%（c1−0.2645906961%），Authority Tx两侧完全相同，不把Gate函数attempts解释为全部成功quorum或少fsync。三TCP错误共享/去join负控FAIL与初始fixture密钥FAIL保留；实际race产品netns通过但非跨机/掉电。 见[实现与实测](meta-files-gate-cohort-screen-20261128.md)。

2026-11-28 Files Acquire range screen保留QA-v1 race FAIL、仅fixture确定性修复、完整QA-v2和真实三对740项审计；4.9902600961%不能round到5%采纳。候选/new tests封存disk4，生产恢复8986159且restore checks通过。 见[筛选记录](files-acquire-range-screen-20261128.md)。

2026-11-28 WAL-only range Apply 文档区分真实应用事务合并与 Files 尚未接线：原格式/默认 Sync、Stage ownership、精确 prefix、取消/重放/本机 SIGKILL分别记录；事务数量不能替代实际吞吐/跨机/掉电资格。见[报告](authority-wal-range-apply-20261128.md)。

2026-11-28 [Meta FD采集](multiwriter-meta-fd-20261128.md)只报告strict printed-time包络内成功syscall；量化扩展不约束kernel/ptrace实际时间，不能把-T相加当wall。Authority/WAL 99,318 fdatasync及80.712% pwrite只限本轮，不授提速或物理资格。

2026-11-28 [分进程I/O诊断](multiwriter-process-io-20261128.md)区分 sampled /proc、真实物理流量和具体DB归因；本轮Meta占94%左右只定位进程角色，无A/B提速结论。保留首轮SDK构建超时与UID65534路径环境FAIL、独立sidecar核验和所有未完成项。

2026-11-28 [weighted freelist筛选](raft-freelist-screen-20261128.md)记录局部少写15.99%且2000fdatasync+1fsync保持，但真实三对c1中位−0.0615%未达门槛而完整撤回；36/889项审计PASS不授吞吐或掉电资格。

2026-11-28 [begin+prepare筛选](direct-begin-prepare-screen-20261128.md)记录14新回归、全门禁和887项受限审计PASS，但c1中位4.9929637955%未达5%而NOT_ADOPTED；所有候选源码/测试及原FAIL留disk4，不能四舍五入授采纳。

2026-11-28 format-2 RF3 read-page issuance now shares one fresh Meta view for up to three exact read-page grants through the existing batch interface; independent Auth admission and per-token scopes remain. See [read-page grant batch](read-page-grant-batch-20261128.md).

2026-11-28 [HashiCorp fresh snapshot validation](hashicorp-fresh-snapshot-validation-20261128.md) records the read-only staging validator: identity, initializing marker, bootstrap log, snapshot metadata/CRC/envelope and payload digest are checked without writable state or Node.Start. It remains staging evidence only; weighted WAL conversion, source quorum, fencing, multi-member publication, cross-host and power-loss qualification remain open.
2026-11-28 [Direct immutable snapshot proof](core-direct-snapshot-proof-20261128.md) removes one duplicate direct begin-to-commit pre-drain only after an explicit generation/version-bound snapshot proof; RF3, lease/CAS, quorum, native Sync and post-publication barriers remain, and no E2E performance qualification is claimed.

2026-11-28 [MigrationRollout fencing resume preflight](migration-rollout-fence-resume-preflight-20261128.md) rechecks the prepared bundle and HashiCorp source before retrying an external Fence after a crash; changed member state stays in `fencing` and no helper runs. This remains local fail-closed hardening, not operator, cross-host, power-loss, or WAL/native qualification.

2026-11-28 [`4e75209` old/current qualification](old-singlewriter-qualification-4e75209.md) completes 3×(1k/10k) on the current detached source and passes independent provenance/artifact verification. It quantifies the durable distributed cost without changing Sync/quorum semantics or claiming 1M, cross-host, or power-loss qualification.

2026-11-28 [`090bc4a` Multi-Writer pprof 诊断](multiwriter-pprof-diagnostic-20261128.md) 绑定 disk4 隔离 smoke 的 12/12 完整 profile：Meta 热点仍是 bbolt durable commit/fdatasync、Raft quorum、RPC/JSON 和 GC，Data 样本不足以归因；明确不授性能资格，也不以跳过 Sync/quorum 或隐式合并冒充优化。

2026-11-28 [Authority fence evidence retry](authority-fence-evidence-retry-20261128.md) records same-fence crash recovery and conflict rejection; it remains local rollout evidence hardening, not cross-host fencing or physical-failure qualification.

2026-11-28 [MigrationRollout stopping-resume preflight](migration-rollout-stop-resume-preflight-20261128.md) records the full source-directory recheck before a crash-window Stop retry; it is local fail-closed hardening, not operator fencing or physical-failure qualification.

2026-11-28 [Array repair different-key concurrency](array-repair-different-key-concurrency-20261128.md) records the RAID5/EC foreground Repair gate; it does not qualify background rebuild, reshape, physical disk failure or formal throughput.

2026-11-28 [Weighted Raft commit range read](raft-commit-range-read-20261128.md) records the single-read-transaction probe and corrupt-tail negative control; it is local overhead reduction only and does not qualify end-to-end throughput or physical failure behavior.

2026-11-28 新增 [weighted Auth netns gate](auth-weighted-netns-20261128.md)，绑定当前源码的 normal/race 实测与 owned disk4 清理；仅同宿主 Linux 网络证据，未覆盖跨机、掉电、operator fencing 或 weighted→HashiCorp WAL/native conversion。

2026-11-28 [HashiCorp target manifest path guard](hashicorp-target-manifest-path-guard-20261128.md) rejects final/ancestor symlinks before manifest publication; it closes local redirect risk only and leaves WAL/native conversion, operator fence, cross-host and power-loss evidence open.

2026-11-28 [HashiCorp target quarantine path guard](hashicorp-target-quarantine-path-guard-20261128.md) rejects final/ancestor symlinks before quarantine root creation or member rename; this closes local redirect risk only and leaves WAL/native conversion, operator fencing, cross-host and power-loss evidence open.

2026-11-28 [HashiCorp source-state preflight](migration-rollout-source-state-preflight-20261128.md) 在 rollout 首次 intent 与 stop/fence 前重验 source inventory 和全部成员目录，已知失配不再进入停机窗口；starting 后仍二次检查。只改善本机 rollout 错误边界，不提供 WAL/native conversion、operator fence、跨机或掉电资格。

2026-11-28 [Migration-fence evidence path guard](migration-fence-evidence-path-guard-20261128.md) rejects final/ancestor symlinks before standalone evidence temp creation and rename; evidence JSON, authenticated fence binding, Sync and rollout semantics remain unchanged, with no cross-host/power-loss qualification.

2026-11-28 [HashiCorp target PeerNodeID assembly](hashicorp-peer-node-id-assembly-20261128.md) makes version-1 target-manifest member identity authoritative during explicit HashiCorp assembly while preserving no-manifest legacy fallback; startup preflight, WAL/native conversion and cross-host/power boundaries remain explicit. The remaining migration blocker is the offline multi-member executor.

2026-11-28 [Raft duplicate-ACK advance gate](raft-duplicate-ack-advance-gate-20261128.md) skips repeated commit-tail scans only when accepted peer `match` and `VotingReady` are unchanged; quorum, current-term, WAL/checksum, Sync, Apply and confirmation boundaries remain unchanged, with no end-to-end throughput qualification.

2026-11-28 [HashiCorp empty-target rollback intent](migration-rollout-empty-target-intent-20261128.md) binds transfer-start and rollback-origin provenance in durable rollout state; all-missing materialized/ambiguous targets now fail closed while a proven pre-transfer source target remains a no-op. Rollout state is version 2 with version-1 read/next-write migration; service fence, native/WAL, cross-host and power-loss boundaries remain unchanged.

2026-11-28 [`direct.commit` single-object fast path](direct-commit-single-object-fastpath-20261128.md) avoids a temporary published-reference map for the common one-object window; append/multi-object validation and lease/quorum/RF3/Sync boundaries remain unchanged, with no end-to-end throughput qualification.

2026-11-28 [`direct.begin` retry timer reuse](direct-begin-retry-timer-20261128.md) reduces per-`EAGAIN` timer allocation in the bounded client retry loop; cancel/deadline and lease/quorum/RF3/Sync confirmation semantics are unchanged, and no end-to-end throughput qualification is claimed.

2026-11-28 当前门禁与迁移 rehearsal 已绑定 `b9e5a74`，inventory/authority path guards 已提交；文档中的同宿主证据不替代跨机、掉电、operator drain/fence 或 WAL/native conversion。

2026-11-28 HashiCorp SecureTransport 证书 pin 唯一性修复记录：本地 leaf fingerprint 也必须参与静态成员重复检测；测试与安全边界见[证书 pin 唯一性](hashicorp-transport-cert-pin-uniqueness-20261128.md)。

2026-11-28 [Current weighted/HashiCorp netns gates at `c347b72`](meta-auth-hashicorp-netns-current-c347b72.md)重新绑定纯 Go/race 产品：weighted 21.784/30.613s，HashiCorp 1.451/2.607s，四次均 PASS 且 netns/process 清理为空；范围限同宿主 Linux，不替代跨机、掉电或默认 engine 切换。

2026-11-28 [Current smoke after external pre-drain fix](core-create-durable-generation-current-smoke-20261128.md)绑定 clean `fc29951` 的 disk4 三 Meta/三 RF3 smoke：`write-c1/c2` 99.430/121.689 ops/s，全部 stage 0 failure；仅回归和方向性观察，不授正式性能资格。

2026-11-28 [External publication pre-drain fix](core-external-pre-drain-after-durable-create-20261128.md)在 `commitExternal` 前失效 Create 的 durable 标记，恢复 pre-drain Sync 及失败/History 边界；普通 ExternalSnapshot/Sync 的 generation 复用仍保留，确认边界不变。

2026-11-28 [HashiCorp leader status snapshot reuse](hashicorp-status-snapshot-reuse-20261128.md)删除 `VerifyLeader` 前只作预检的重复 Node.Status，并复用 VerifyLeader/ReadBarrier 后的快照做 Authority 投影；proposal expected-term、Apply、native Sync 和最终复核保持。仅本地状态读优化，不改变默认 weighted 或性能资格。

2026-11-27 [Create durable generation A/B](core-create-durable-generation-ab-20261127.md)绑定 `fb7a43e`→`243277f` 的 disk4 smoke：严格创建后的 write c1/c2 墙钟观察 -4.84%/-4.04%，但只有一对成功运行，不能授予正式性能资格；候选首跑 503 失败原件保留。确认边界、Authority quorum、Data RF3 和 native Sync 未改变。

2026-11-27 [Current netns gates at `5264885`](meta-auth-hashicorp-netns-current-5264885.md)重绑 HashiCorp Meta/Auth normal/race（19.748/28.684s、5.204/7.895s）与 weighted Meta（26.857/36.046s），产品 ELF SHA 已记录；仅同宿主 disk4 veth/netns，不替代跨机、掉电或默认 engine 切换。

2026-11-27 [HashiCorp Raft snapshot path guard](hashicorp-raft-snapshot-path-guard-20261127.md)在 adapter `Node.Start` 打开 store 前拒绝 snapshots final/ancestor symlink，防止 snapshot store 外泄；不改变 identity、FSM、quorum、fsync 或格式边界。

2026-11-27 [Authority Close/Start gate ordering](authority-close-start-gate-20261127.md)让 Close 在停止 runtime 前取得既有 Authority gate 并标记 closed，消除 Start 发布窗口的 DB-close/Raft-live 竞态；不新增锁或改变确认边界。

2026-11-27 [HashiCorp fresh state path guard](authority-hashicorp-fresh-state-path-guard-20261127.md)在 `StartHashiCorpRaft` 的空 Authority `MkdirAll` 前拒绝 state final/ancestor symlink，防止启动文件落到外部树；不改变 engine、FSM、TLS、migration 或确认边界。

2026-11-27 [Native migration path guards](native-migration-path-guards-20261127.md)在 Plan/Execute/Validate/Rollback 前拒绝 source/destination/quarantine 的 lexical overlap 和 ancestor symlink；检查先于 source lock/open，保持 manifest、fsync/rename 与外部 fence 边界不变。

2026-11-27 [Authority migration path guards](authority-migration-path-guards-20261127.md)在离线 Execute/Validate/Rollback 前拒绝 source/destination/quarantine overlap 与 ancestor symlink，避免 parent redirect 或 nested staging 改写 source；不改变 marker ownership、外部 fence/switch 或迁移格式。

2026-11-27 [Raft WAL 尾项发布优化](raft-persist-tail-fastpath-20261127.md)对连续 suffix 直接发布尾项，并把 hard-state/非连续尾项校验放入同一 Update 事务；损坏仍回滚并 fail-closed，不改变确认边界，也未宣称端到端提速。

2026-11-27 [Raft tail integrity](raft-persist-tail-integrity-20261127.md)补齐 hard-state-only bbolt Update 对尾项 key/index、entry 语义和 checksum 的校验；合法 JSON 损坏也回滚并 fail-closed，格式和确认边界不变。

2026-11-27 [ReadBarrier term lookup reuse](raft-read-term-reuse-20261127.md)只在 captured `last==Commit` 且首次校验成功时复用同一 committed term，减少一个本地 bbolt read；fresh ReadID/quorum、Sync、Apply 和 fail-closed 规则保持，未作端到端性能资格声明。

2026-11-27 [Batch durable range read](raft-batch-durable-range-read-20261127.md)把显式 batch 的本机 durable 复核合并为一个有界 bbolt read transaction，逐项 checksum/index/语义校验与失败闭合保持，未作端到端性能资格声明。

2026-11-27 尾项优化提交后 smoke/pprof 已绑定 `ca6a5ea`，12/12 profile 完整且测试返回 0；证据仍是同宿主 loopback 诊断，不作吞吐、跨机或掉电资格。

2026-11-27 [HashiCorp Meta/Auth current netns gate](meta-auth-hashicorp-netns-current-8d619a6.md)重新绑定 clean `8d619a6`：Meta normal/race 19.377s/25.318s、Auth normal/race 5.371s/7.160s，使用真实纯 Go/race product ELF；证据限同宿主 Linux，不替代跨机、掉电、native/WAL migration 或默认 engine 切换。

2026-11-27 [Weighted Meta current netns gate](meta-weighted-netns-current-8d619a6.md)重新绑定 clean `8d619a6`：normal 29.012s、race product+harness 29.897s，纯 Go/race ELF SHA 已记录；三 Meta/三 Data owned veth/netns 覆盖多数派、少数派拒写、旧 leader SIGKILL、替代选主和重启追赶。仅同宿主 Linux，不能外推跨物理机、掉电或默认 engine 切换。

2026-11-27 `1b296bf` 后 smoke/pprof 与 Auth/Meta netns normal/race 重新通过；证据见 [尾项报告](raft-persist-tail-fastpath-20261127.md) 与 [当前 netns 门禁](meta-auth-hashicorp-netns-current-1b296bf.md)，仍不扩大为吞吐、跨机、掉电或默认生产切换资格。

2026-11-27 [faf8138 HashiCorp netns current gate](meta-auth-hashicorp-netns-current-faf8138.md)在配置门禁提交后重新通过 Auth/Meta normal 与 race；证据仍只限同宿主 Linux，默认 weighted、migration rollout、跨机和掉电边界不变。

2026-11-27 [HashiCorp static voter configuration gate](hashicorp-consensus-membership-gate-20261127.md)在 cluster config.Validate 阶段拒绝零/不等权、零 priority、额外 pin、成员 ID 集合不一致及本地 Advertise 不匹配；HashiCorp Raft 地址仍与 HTTP endpoint 独立。该步只修复启动前 fail-closed 配置，不改变卷格式、wire、默认 weighted、迁移或性能资格。

2026-11-27 当前 HEAD `98b3b9a` 的 Auth/Meta HashiCorp netns/veth normal/race 门禁重新通过；证据仅限同宿主 Linux，当前生产 engine 默认和 migration rollout 未改变。见 [当前门禁](meta-auth-hashicorp-netns-current-98b3b9a.md)。

2026-11-27 [direct.prepare 读证明筛选](direct-prepare-read-proof-screen-20261127.md)记录 Q 候选完整 root/产品/审计通过但固定三对性能 NOT_MET，源码未进入主树。局部同 RPC proof 轮数变化不等于 E2E 命中或 Tx 减少；地图、格式和 cleanup/失败边界见同名 JSON 与[下一步审查](direct-prepare-read-proof-next-step-audit-20261127.md)。

2026-11-27 验收措辞澄清：709218d历史百万级与dcdfbae历史旧/新PASS保持各自原范围；OPEN仅指尚未绑定当前HEAD的复验及原未闭合项，不撤销历史证据，不为本次短screen重授资格。 见[范围澄清](writerlease-acquire-cohort-screen-20261127.md)。

2026-11-27 Acquire cohort候选未采纳：三对c1/c8中位观察−0.579312%/+0.518242%，未达预声明5%；36DB无可观察整轮事务减少/多请求合批证明，完整QA/产品/首审PASS不能称提速。候选6prod+5newtests仅留disk4，当前Authority/Acquire生产仍single。 见[未采纳筛选](writerlease-acquire-cohort-screen-20261127.md)。

2026-11-27 weighted durable batch区分真实3命令1 Tx/两负控、ordered Apply prefix与业务原子性；原single Authority产品门禁不升级为新API生产接线/吞吐/物理资格，原FAIL及schema差异保留。 见[实现](weighted-durable-batch-20261127.md)。

2026-11-27 cleanup cohort记录正确性/产品/首审PASS与性能NOT_MET的不同范围；18DB整轮单token核账，保留工具null-schema首FAIL与v2修复，不冒充timed fsync。 见[筛选](cleanup-gate-cohort-screen-20261127.md)。

2026-11-27 [multiwriter-sync-wait-diagnostic-20261127](./multiwriter-sync-wait-diagnostic-20261127.md)区分原v1 0trace/0全读FAIL、v2严格窗口/8000写读PASS、源码9f比较点与实际ELFa71dirty。实际count/并集不作设备纯延迟或全链路因果份额，不用20s calls除全8000，原31/file估计不冒充实测。

2026-11-27 [raft-samecut-ack-screen-20261127](./raft-samecut-ack-screen-20261127.md)记录 same-cut ACK 候选 NOT_ADOPTED、真实三对全样本和主树恢复；局部 exact Call 计数/完整 QA/真实产品/首审 PASS 与整体吞吐分开，不推断稳定生产回退或 skip 唯一因果。原件保留，数据仅 disk4。

2026-11-27 [hashicorp-tls-rejection-fixtures-20261127](./hashicorp-tls-rejection-fixtures-20261127.md)保存恢复全量原TLS双FAIL、两个确定性fixture负控、实际normal/race及root门禁；未知原指纹/端口owner不得补造，网络/TLS超时与真实身份拒绝分开，不称性能修复。

2026-11-27 [Raft复制交接](raft-replication-handoff-20261127.md)记录确定性旧逻辑FAIL、同源normal/race与完整门禁、真实产品及固定三对成本诊断；范围限本机调度/实际验证，不以park-run回归声称永久不可用或整体吞吐提升。

2026-11-27 [namespace native 候选筛选](namespace-native-atomic-screen-20261127.md)分开记录v1全量FAIL、独立端口修复、v2完整门禁PASS与性能NOT_MET；候选从未进入main，整轮Tx核账不能充当timed-op或syscall成本。

2026-11-27 本次eventual重启端口fix报告保留原U完整FAIL、V负控与真实root门禁；明确同宿主fixture及私有注入范围，不把旧U产品PASS、测试运行时间或父socket存活当性能/掉电资格。 见[端口所有权修复](metadata-replica-listener-ownership-20261127.md)。

2026-11-27 新增两份报告及机器摘要分别记录 R native-first 候选 NOT_ADOPTED（c8+3.80%未达5%，后发现重入故障）与 S ordinary weighted admission-cut 独立修复。原 PASS/FAIL/静态审查范围撤回保留，R405/S73直接引用及产品409/首审933嵌套集合不得相加称 unique 总数。 见[准入修复](authority-admission-cut-20261127.md)与[拒绝筛选](placement-native-atomic-screen-20261127.md)。

2026-11-27 [publish_commit拒绝筛选](direct-publish-commit-lock-screen-20261127.md)必须区分v1/v2候选门禁、首审1553/933 PASS与提速screen失败；c8三对全负仍无稳定回退结论。325引用与两409产品/933首审集合重叠，原件不重写；当前主树长锁、convoy与正式差距仍OPEN。

2026-11-27 [状态锁筛选](files-state-wakeup-screen-20261127.md)必须明确NOT_ADOPTED：候选全门禁/1553检查PASS与吞吐screen失败分开，原锁已恢复。W新4trace严格HTTP包络、6000payload独立重建与36kRF3文件补审不改写旧Q/T INCOMPLETE；累计等待不可当墙钟因果占比，保留所有原始准备/探测错误。

2026-11-27 [direct.begin锁边界](direct-begin-lock-boundary-20261127.md)保留全部fixture/hook/取消/旧断言API误用失败和两个精确负控；单位fixture是memory Data+真实HTTP/受控Lease，不冒充持久consensus。CreateData末参size，0600=384，完整Ref/hash预期须含零尾。报告区分pending资源/持久Lease、cleanup移交/Release完成、客户端未知取消/服务端已取消；性能仅凭最终预声明实跑。

2026-11-27 [RPC loop HMAC](rpc-frame-authenticator-20261127.md)保留65536B streaming allocation次数增加、c8中位观察下降、原EADDRINUSE独立526修复和根补核PASS大小写错误。Q/T profile/trace严格窗口INCOMPLETE、分配traffic/ptrace限制与正式性能差距不可写成已闭合。

2026-11-27 [listener handoff](hashicorp-listener-handoff-20261127.md)须保留原 race EADDRINUSE 与确定性原 net.Listen 负控，区分未记录的原占用者、修复后的端口所有权和父 backlog 行为；不得把此测试修复称性能提升或跨机/掉电资格。

2026-11-27 [post-commit proof](postcommit-quorum-proof-20261127.md)报告须保留 focused fixture/History 失败、原 Hashi race EOF 与独立5027580修复、AB v1/v2零计时准备和v3实际producer绑定；1024检查/624 AB artifacts不代表整体提速，c1观察回退。历史stage RF3列表缺失，不能补写perACK/mapping coverage。

2026-11-26 [Hashi dispatch生命周期修复](hashicorp-dispatch-readiness-20261126.md)必须区分原file.sync EOF、单次诊断create EOF和确定性129barriers旧负控；后采样Ready=true不冒充原瞬间gap。root完整/真实netns普通及实际race通过，proof性能功能仍待重绑。

2026-11-26 [709百万拓扑勘误](multiwriter-cap1m-topology-erratum-20261126.md)独立覆盖108输入/62检查；原20项PASS未校验weight/priority，元数据完整资格撤回，原JSON和旧MD正文不改。复算worker值不是重跑百万workload或重验旧binary/worktree；当前旧worktree与/tmp历史命令不得照抄。

2026-11-26 [WAL-only Lease Apply](writerlease-wal-atomic-apply-20261126.md)须保留v1恢复/fixture失败、两个精确负控、六local FSM SIGKILL与真实Close的范围；区分native原路径、711/713 canonical Go/root mod/sum与额外nested module元数据。fac94af两端四case无整体收益，c8有小幅观察回退，不称优化吞吐成功或正式资格。

2026-11-26 [节点注册退避](node-registration-backoff-20261126.md)区分真实单voter barrier/RPC/HEAD确定性负控、持续超期拒绝与原未观测AuthCode的backup E2E403；保留长TMPDIR引起的Unix socket门禁失败，不改测试凑通过。此步无吞吐/跨机/掉电结论。

2026-11-26 [Writer Lease 普通 Apply 幂等](writerlease-replay-idempotence-20261126.md)独立于 WAL-only 性能改动：区分真实单 voter 原 Register/Apply 注入失败、raw Pending 与新同序号 forged probe，以及独立三 Meta 产品 netns。未注入真实 I/O EIO，seq0 只是不走 shortcut，无吞吐或跨机/掉电增量。

2026-11-26 [基准权重勘误](benchmark-topology-reporting-20261126.md)覆盖三报告族 14 current raw/14 summary 与 42 Meta 配置。保留历史 PASS 原件，但撤回拓扑元数据完整资格；新 smoke 只验证报告/配置一致，不称性能提升或正式对比重验。

2026-11-26 [weighted pending atomic commit](weighted-pending-atomic-commit-20261126.md) 区分每提案单笔本地事务与多 command group commit；WAL+RAM Apply 的 SIGKILL 回归不能当 native DB/跨机/掉电保证。基准 raw 权重元数据有已确认错误，报告必须绑定实际 generated config，不得声称拓扑字段全部资格通过。

2026-11-26 [Meta Files generation](meta-files-generation-20261126.md) 必须区分本地真实 weighted 协议换代负控、生产 netns 接线路径和 generic/HTTP/background/dirty owner 仍开放的边界；不把前台 mapping guard 宣称全局 fencing 或性能结果。

2026-11-26 [direct.publish_commit](direct-publish-commit-20261126.md) 记录可选 capability、fixed/raw 路径、canonical/native admission、旧 peer 与无 replay，以及首次 race EOF、两个独立修复后门禁和预声明 A/B。保持原有应用命令/确认边界（释放保留既有合批），不能把少一次 RPC 说成一次原子持久事务。

2026-11-26 [HashiCorp native Apply readiness](hashicorp-native-apply-readiness-20261126.md) 区分正常 Pending 与失活；原 race EOF 只有触发背景，缺逐事件日志不能写成已精确归因。回归必须证明不退役与不提前确认/准入，底层 dispatch Ready 短窗口另列。

2026-11-26 [HashiCorp inventory 跨秒幂等](authority-hashicorp-inventory-idempotence-20261126.md) 记录 full-suite 暴露的 starting resume 失败、固定不同时间戳的确定性回归与原表达式负控；不得用 retry 碰过或改写首次 observation。

2026-11-26 HashiCorp同live plan native admission增量：原RPC/session/handle与已publish plan在admin Fence前后lookup仍存，原commit必须ESTALE且含ErrStale；Version/Size/Index/Ref、Authority namespace apply watermark和完整正文不变。固定5f82ad6产品真实netns普通20.443s、实际race产品+harness25.887s通过；仅跳过Engine admission负控11.713s精确失败（旧commit成功、水位39→45）。见 [报告](hashicorp-native-admission-netns-20261126.md)。只关闭该同宿主因果回归，完整生产rollout/跨机/掉电仍待验。

2026-11-26 Authority command inspection报告必须区分weighted legacy微基准与versioned中性路径，以及真实多进程小矩阵；保留首次strict inspection负控，不能将单decoder倍数写成整体吞吐或跨机资格。

2026-11-26 [dcdfbae 正式旧/current 对比](old-singlewriter-dcdfbae-qualification-20261126.md)完成预先声明的3轮×1k/10k：12份raw、22条配对聚合、896,301条工作负载记录，strict verifier/provenance/runtime均PASS且无残留。10k write中位数legacy 2250.352、current 91.898 ops/s，性能差距仍未闭合；只限共享主机loopback c=1，历史3×3 INCOMPLETE保留，不外推100k/1M对照、多Writer扩展性、跨机或掉电。 公开JSON保留每轮与scope，原始凭据日志仅隔离根。

2026-11-26 [HashiCorp paused writer netns](hashicorp-paused-writer-netns-20261126.md) 增加RF3 publish后暂停、隔离旧leader并SIGKILL、Expires前Fence/List/同范围新writer与旧state追赶的真实产品回归。普通及实际race产品+harness通过，跳过后续FenceAll的隔离负控失败；保留两次fixture失败，不把旧计划ESTALE当native Validate或跨机/掉电资格。

2026-11-26 [Raft逐字节复核decode cache](raft-entry-decode-cache-20261126.md) 记录8项/1MiB owned缓存、每次实际WAL比较、损坏/截断/快照/别名回归与完整门禁；真实小矩阵吞吐观察+14.56%/+17.68%，同时保留冷读+4%–8%成本和GC未降证据，不升级正式跨机/旧新资格。

2026-11-26 [direct.prepare锁边界](direct-prepare-lock-boundary-20261126.md) 记录短锁预占/锁外Store与签票/最终重验、独占Prepared与4096共享预算；同宿主常规A/B无吞吐收益且wall观察略增，不能升级正式性能资格。

2026-11-26 [有界 Lease cleanup](lease-cleanup-batch-20261126.md) 记录 Acquire 前 MaxPlans 预算、精确 ReleaseBatch、立即 drain/最早期限和 Close join。常规400×c1/c8两组 A/B 全为800单条释放，无可辨识收益；真实32-plan会话关闭从32条合为1条，仅作同宿主功能证据。

2026-11-26 [Server.Close Lease cleanup deadline](server-close-lease-cleanup-deadline-20261126.md) 记录状态锁外可取消等待、共享 waiter 与显式重试的资源所有权。真实 direct RPC 使用可控 WriterLeases 测试替身，旧版负控失败保留；不扩大为真实共识故障、跨机、掉电或所有底层 Close 均可中断的保证。

2026-11-26 `auth-grant-batch-20261126.md`记录bounded token.issue.batch、同一gated snapshot与逐项policy，以及3a7a1dc→candidate的真实两组交错诊断和先Auth后Meta部署顺序；只报告同宿主样本，不升级为正式性能/跨机/掉电资格。

2026-11-26 Added rollout quarantine resume (docs/migration-rollout-quarantine-resume-20261126.md): interrupted rollback_in_progress can resume after either destination was renamed into quarantine; absent Authority requires canonical engine marker/stable cut/stamp validation, native requires matching ID plus size/mode/SHA-256 reverify. No cross-directory atomicity, operator drain/fence, cross-host or power-loss evidence.

2026-11-26 Added [current `8bddbdf` Meta/Auth HashiCorp netns gate](meta-auth-hashicorp-netns-8bddbdf.md): normal/race reruns pass on disk4 with owned cleanup; scope remains same-host Linux network evidence only.

2026-11-26 `953e70b` 在 disk4 隔离 TMPDIR 复跑 rollout coordinator 外部 argv 与 Auth fence binding 回归（cmd/cluster 0.086s、cmd/server 0.012s）；证据仍限同宿主 helper/本地 HTTP，不升级为跨机、掉电或生产切换。详见 [binding rerun](migration-rollout-binding-run-20261126.md)。

2026-11-26 Added [migration-fence rollout binding](migration-fence-rollout-binding-20261126.md): fencing environment paths and migration IDs are checked before evidence publication; native drain and cross-host lifecycle remain external.

2026-11-26 Added [current Meta/Auth HashiCorp netns gate](meta-auth-hashicorp-netns-dac78fe.md): current `dac78fe` normal/race reruns pass on disk4 with owned cleanup; scope remains same-host Linux network evidence only.

2026-11-26 Added [migration-fence evidence file](migration-fence-evidence-file-20261126.md): successful Meta/Auth fence responses can be durably published with fsync/atomic rename for rollout evidence binding; native drain, cross-node, cross-host, power-loss and production-cutover proof remain external.

2026-11-26 新增 [Auth migration-fence CLI](auth-migration-fence-cli-20261126.md)：`migration-fence --service auth` 绑定 `/v1/auth/control` 与 RPC NodeID `auth`，Meta 默认行为保持不变；验证只覆盖同宿主 authenticated RPC 接线，不扩大为跨节点、跨物理机、掉电或生产切换资格。

2026-11-26 Added [Authority entry-hash hot path](authority-entry-hash-hotpath-20261126.md): serialized weighted/HashiCorp apply reuses an already validated command hash and skips one duplicate payload JSON marshal; ordinary wrappers remain fail-closed and wire/commit boundaries are unchanged. The benchmark is a same-host local bbolt microbenchmark only.

2026-11-26 Added [HashiCorp quarantine retry inventory binding](authority-hashicorp-quarantine-inventory-binding-20261126.md): partial rollback now compares existing quarantine member digests with the published inventory. Per-member publication remains non-atomic; this is local retry hardening only, not WAL/native conversion, cross-host, or power-loss evidence.

2026-11-26 Added [Data transfer scratch-buffer pool](data-transfer-buffer-pool-20261126.md): Data server, forwarder, and maintenance verification reuse a bounded process-local 64 KiB copy buffer. Protocol, persistence, receipt, quorum, fencing, and cancellation semantics are unchanged; the A/B is a same-host microbenchmark only.

2026-11-26 Re-ran [HashiCorp target-state lifecycle rehearsal](authority-hashicorp-target-rehearsal-20261126.md) after the quarantine retry fix: disk4 isolated root passed in 1.166s pure Go and 2.223s race. These are same-host mTLS lifecycle timings, not cross-host, power-loss, or production cutover qualification.

2026-11-26 Added [native source FD binding](native-source-fd-binding-20261126.md): native migration source inspection, hashing, and copy now stay on stable regular-file descriptors with Linux final-symlink rejection and portable fallback. This is local source hardening only; native/WAL conversion, operator fencing, cross-host and power-loss evidence remain open.

2026-11-26 Added [migration fence file FD binding](migration-fence-file-fd-binding-20261126.md): the server fence command now decodes a bounded descriptor-bound input, preserving strict JSON checks. This is local input hardening only; it does not create drain/fencing, cross-directory, cross-host, or power-loss evidence.

2026-11-26 Added [HashiCorp target-state map FD binding](migration-target-state-map-fd-binding-20261126.md): server rollout and target-state CLI map files now use bounded descriptor-bound reads, with Linux final-symlink rejection and portable fallback. This is local operator-input hardening only; it does not add drain/fence, cross-directory, cross-host, or power-loss evidence.

2026-11-26 Added [HashiCorp target-state lifecycle rehearsal](authority-hashicorp-target-rehearsal-20261126.md): opt-in disk2/disk4 real three-member mTLS materialize/restart/leader-kill/replacement/quarantine run. It is same-host lifecycle evidence only; cross-host, power-loss, native/WAL conversion, and production default-engine cutover remain open.
2026-11-26 Added [HashiCorp materializer stable-FD copy](authority-hashicorp-materializer-fd-binding-20261126.md): source regular files are streamed from bounded descriptor-bound bytes with post-copy size checks. This does not add WAL conversion, cross-directory atomicity, cross-host, or power-loss evidence.
2026-11-26 Added [HashiCorp bootstrap marker stable-FD binding](hashicorp-raft-bootstrap-marker-fd-binding-20261126.md): runtime marker reads now share descriptor-bound bounded bytes with identity reads while preserving missing-marker behavior. This does not add WAL conversion, cross-host, or power-loss evidence.
2026-11-26 Added [native manifest stable-FD binding](migration-native-manifest-fd-binding-20261126.md): native migration manifest decoding is bound to one bounded descriptor and retains missing-path behavior. This is local input hardening, not native/WAL conversion or production rollout evidence.
2026-11-26 Added [rollout state stable-FD binding](migration-rollout-state-fd-binding-20261126.md): durable rollout state reads now use bounded descriptor-bound bytes and preserve missing-state semantics. This is local path-race hardening, not lifecycle, cross-host, or power-loss evidence.
2026-11-26 Added [rollout source inventory digest binding](migration-rollout-source-inventory-digest-20261126.md): the source inventory is validated once and its canonical decoded bytes are hashed, avoiding a second path read. This is local input binding only, not cross-host, power-loss, or production rollout evidence.
2026-11-26 [Migration rollout evidence binding](migration-rollout-evidence-binding-20261126.md)：proof 必须绑定
三份 operator evidence 文件的实际 SHA-256；这是 fail-closed 输入校验，不是跨节点/掉电/生产切换资格。

2026-11-26 [Data inventory group commit](data-inventory-group-commit-20261126.md)：记录 MaintenancePath
目录 catalog 的本地有界 bbolt 批提交和受控 microbenchmark；不把它写成 Data/RF3 或跨机吞吐资格。

2026-11-26 [Inventory group-commit smoke](multiwriter-inventory-group-smoke-20261126.md)：`6b5fe12` 的
33-stage disk4 loopback 多进程 smoke 成功并清理干净；只作正确性/无回归诊断，不是吞吐资格。

`migration-rollout-cli-20261125.md` 已同步三条 evidence flag 和 command 环境变量；命令示例必须继续与
`cmd/server/migration_rollout.go` 的实际 schema 一致。

2026-11-26 [Current HashiCorp netns/veth gate](meta-hashicorp-netns-20261126.md)：`6b5fe12` Data catalog
变更后的 product 多数派隔离复跑通过；文件同时保留 Authority/product race harness 记录。这是同宿主 Linux
证据，不是跨物理机、掉电或生产迁移资格。

2026-11-26 [Credential verification hot path](auth-verify-alloc-hotpath-20261126.md)：减少
常见小 grant 的认证临时分配，保留 token MAC、过期、epoch、scope 和 fencing 边界；
微基准不是端到端性能资格。

2026-11-26 [Local sync smoke](multiwriter-local-sync-smoke-20261126.md)：`83d1415` 在 disk4
隔离目录完成 33 stages、0 failure、owned cleanup 清零；只绑定同宿主 loopback 的正确性/
无回归，不能当端到端性能资格。

2026-11-26 [Local directory-sync hot path](local-directory-sync-hotpath-20261126.md)：同一
进程对象目录只合并已发布代的 `SyncDir`，文件同步和持久确认边界保留；syscall A/B
不是端到端性能资格。

2026-11-26 [Request signature text hot path](request-mac-text-hotpath-20261126.md)：保持
长度前缀/HMAC 字节兼容，减少 requestMAC 的分配；微基准只绑定本机认证 CPU，不是
端到端吞吐资格。

2026-11-26 [Multi-Writer smoke](multiwriter-smoke-20261126.md)：`815dde1` 在 disk4
隔离目录完成 33 stages、`success=true`、0 failures，owned cleanup 清零；这是单宿主
loopback 的正确性/无回归样本，不是正式吞吐、跨物理机、掉电或生产资格。

2026-11-25 current `87de481` netns/veth 复跑：Authority-only 三节点 1.45s、三 Meta/三 Data product 10.03s，
均为 `CGO_ENABLED=0`、disk4 隔离根并清理 owned namespace/bridge/process。该记录只绑定同机 Linux 网络，不覆盖
target-state transfer、跨物理机、掉电或生产切换；详见 [netns 记录](meta-hashicorp-netns-20261125.md)。

2026-11-25 [HashiCorp target-state transfer CLI](authority-hashicorp-state-transfer-cli-20261125.md)：`cpfs server
migration-target-state transfer|rollback` 为已 materialized 的逐成员状态提供 canonical 输入校验、可重试的
逐目录发布与 quarantine。它是离线 operator 边界，不启动服务、不执行 fence、不复制 native/WAL/snapshot，
也不提供跨目录、跨物理机、掉电或生产迁移资格。

2026-11-25 [HashiCorp target-state transfer](authority-hashicorp-state-transfer-20261125.md)：新增显式离线
逐成员 transfer/rollback wrapper，绑定 canonical manifest/inventory，NOREPLACE 发布结果清单并保留 quarantine
证据。它不扩展 Authority executor 为跨目录事务，不导入/转换 WAL、不启动 Raft，也不提供跨机、掉电或生产
迁移资格。

2026-11-25 [HashiCorp rollout target preflight](authority-rollout-target-preflight-20261125.md)：`migration-rollout`
对 `hashicorp-raft` 目标要求 canonical target manifest、逐成员 state inventory 和目录映射；每次 resume/start/
target proof 都复核成员摘要，并把 target migration ID/digest 绑定到 durable rollout state。该门禁只读检查，
不复制或转换 WAL、不启动 Raft、不执行 fence/native 切换，也不提供跨机、掉电或生产迁移资格。

2026-11-25 current `7ae727a` full HashiCorp product netns/veth gate passed in 10.17s with three Meta/three Data
processes; majority/minority/replacement/catch-up checks and owned cleanup passed. This remains same-host Linux
evidence and does not prove cross-physical-host networking, power loss or production migration.

2026-11-25 [RPC frame-size smoke A/B](multiwriter-pprof-diagnostic-20261125.md)：`7ae727a` 在同一 disk4
smoke 完成 33 阶段、0 failure、12/12 profile；`write-c1` 66.959 ops/s（旧 66.926），`append-c1`
73.029（旧 72.346），`randomwrite-c2` 83.983（旧 84.580），只记无明显回退，不形成端到端性能资格。

2026-11-25 [RPC frame size hot path](rpc-frame-size-hotpath-20261125.md)：`fs/cluster/rpc.go` 对常见可打印 ASCII
帧用无分配精确长度计算替代重复 `json.Marshal` 预检，特殊转义字符串回退标准库且先校验 RawMessage；
最终写帧、签票、资源上限和持久/共识边界不变。该微基准不是端到端性能资格。

2026-11-25 [Migration rollout recovery](migration-rollout-controller-20261125.md)：`Step` 现在会在重启后恢复持久的
`rollback_in_progress` intent，重放幂等 rollback proof，逐目录补齐 quarantine，两个目标都完成后才发布
`rolled_back`；该修复只收紧本地 durable 状态机，不提供跨目录原子性、跨物理机或掉电保证。

2026-11-25 [Migration fence CLI](migration-fence-cli-20261125.md)：`cpfs server migration-fence fence|clear|status` 以 admin 身份调用已认证 `authority.migration.*` control RPC；默认使用身份中的 `meta_server`，可显式 `--server`/`--gw`，fence 请求文件有界且拒绝未知字段、尾随值和重复 JSON key。CLI 不拥有停机、旧 writer fence、native 复制或跨物理机/掉电生产资格。

2026-11-25 current `7830a00` netns rerun：Authority-only
`TestAuthorityHashiCorpNetNSMajorityIsolation` passed in 1.457s and the
three-Meta/three-Data `TestMetaHashiCorpNetworkIsolationNetNS` passed in
10.049s using an isolated disk4 work root. This only rebinds same-host Linux
namespace evidence after the target-manifest gate; it does not exercise
target-manifest materialization or prove cross-host, power-loss, or production
migration.

2026-11-25 [HashiCorp target state inventory](authority-hashicorp-state-inventory-20261125.md)：新增只读
逐节点 identity/configuration digest、completed bootstrap marker、非空 `raft.db`、snapshots 和有界摘要校验；
它不导入/修复/启动 Raft，不证明跨机原子传输，也不解除 2+ 成员 fresh-bootstrap 门禁。

2026-11-25 [HashiCorp Authority post-apply hot path](authority-hashicorp-postapply-hotpath-20261125.md)：FSM
返回已持久化 command 的 `HeadHash`，提议者校验同一 apply 结果后跳过重复的 Authority
`Status()`/bbolt 只读；quorum、native Apply、watermark 和确认边界不变。暂无独立端到端性能资格。

2026-11-25 [Authenticated Auth migration fence](auth-migration-admin-20261125.md) 记录 Auth control path 的 admin-only `authority.migration.*`、当前 snapshot 重新认证、Auth 本地 catalog quiesce proof、Authority quorum/native watermark 绑定及明确的跨成员/跨机/掉电边界。

2026-11-25 [Authenticated Meta migration proof](meta-migration-admin-20261125.md) 记录 admin-only `authority.migration.*` 在 Meta 端的 Files.Quiesce、Authority stable cut、native watermark 和本地 evidence 绑定；clear/status 在服务退休后仍可达。Auth、跨节点、跨物理机和掉电边界仍未闭合。

2026-11-25 [Files local quiesce proof](files-quiesce-proof-20261125.md) 记录 callback-scoped 的本地 mutation drain/flush 观察；它必须和 Authority fence/native proof 绑定，不能单独宣称迁移、跨机或掉电资格。

2026-12-02 Added [whole-file entry-gate fold](files-entry-gate-fold-20261202.md): weighted create/final requests reuse their already-required Authority range admission instead of taking separate dispatcher read Gates. Stale generation has zero proposals; old peers, non-weighted assemblies and unrelated methods retain the old Gate. The exact-ELF A/B at `4d3fec93` measured +7.890580%/+6.071698%/+6.238937%, median +6.238937%, ADOPTED, with all 12,000 writes durable-closed and RF3/cleanup PASS. It removes admission reads only; the 20.54x gap remains OPEN. See [A/B](files-entry-gate-fold-ab-20261202.md).

2026-12-02 Added [Authority batch post-commit proof](authority-batch-postcommit-proof-20261202.md): `TransactBatchWithPostCommitProof` may bind an exact applied application/Raft range; `TryViewAfterCommit` validates without an implicit fresh read while `ViewAfterCommit` keeps its fallback. No production consumer or throughput result yet.

2026-12-02 Added [bounded multi-file namespace create preparation](files-create-batch-namespace-20261202.md): Meta can prepare up to eight same-parent files as one deterministic namespace command with contiguous prospective inodes, reverse-rolled-back admission, one exact Authority sequence and all-or-nothing RAM publication. Duplicate/existing names and any local refusal release the group before exposure; mismatch or indeterminate outcome conserves admissions, skips the complete inode range into recovery, and preserves one change-journal publication boundary. Files has no batch endpoint yet; no throughput, cross-host or power-loss claim.

2026-12-02 Added [bounded core file-create batch](core-create-batch-20261202.md): one topology/quota reservation reserves 1..8 same-parent inodes, uses reverse rollback for definite Meta refusal and conservative quota conservation for sequence mismatch/unknown outcome, and publishes all Handles only after the single exact namespace sequence. Files is not wired; no throughput, cross-host or power-loss qualification.

# docs：使用说明与实测证据


2026-12-09 Added [writepath-coalescing-product-ab-20261209.md](writepath-coalescing-product-ab-20261209.md): the opt-in coalescer is now reachable from product config and measured on the real product path. Through one SDK process with N goroutines sharing one Client (the FUSE/Afero shape) against three Meta voters and three RF3 Data, 1,000 new 4 KiB files sharing one parent: c=1 76.9→70.7, c=2 110.2→97.3, c=4 122.3→126.9, c=8 129.4→162.0 files/s (1.25x). With 32 spread parents the lane never groups and c=8 regresses 126.9→111.2, because the server batch takes a single parent. Multi-process writers also do not benefit (one in-flight call per Client). Default stays off; real FUSE mount A/B, 10k, cross-host, power loss and formal performance remain OPEN.

2026-11-26 新增 [Meta RF3 grant batch](meta-rf3-grant-batch-20261126.md)：可选 BatchIssuer/Files callback 在一次 Meta fresh Authority ViewBarrier 内签发三份独立 replica token；scope/expiry/receipt/metadata admission 不变。本文记录接口、失败/取消与测试边界，未把 quorum 次数减少直接宣称为端到端性能收益；external Auth 仍逐条签发。

2026-11-26 [Migration rollout evidence fd binding](migration-rollout-evidence-fd-20261126.md)：Linux proof reader 使用 `O_NOFOLLOW` 和稳定 fd，拒绝 symlink/非 regular/超界文件并复核读取期间尺寸；这只修复本机文件竞态，不生成 quiesce、fence、跨机或掉电证据。

2026-11-26 [Migration rollout process-group cancellation](migration-rollout-process-group-20261126.md)：Linux rollout 外部命令超时会终止自有 process group，并用真实子孙进程回归；不等同于服务 drain、跨节点 fence 或跨机/掉电资格。

2026-11-26 [RPC frame MAC hot path](rpc-frame-mac-hotpath-20261126.md)：`frameMAC` 保持 `cpfs-rpc-v1` 字节协议并减少单帧分配；仅为本机受控 microbenchmark，不是端到端性能、Raft、RF3 或 fsync 资格。

2026-11-26 [Auth HashiCorp network namespace gate](auth-hashicorp-netns-20261126.md)：三个真实 Auth 子进程在自有 bridge/veth/netns 中完成多数派、少数派拒写、替代选主和旧 state 追赶；这是同宿主 Linux 证据，不是跨物理机、掉电或生产切换资格。

2026-11-26 [Placement Publish readback hot path](placement-publish-readback-hotpath-20261126.md)：Publish 在已完成 serialized mutation 后直接返回已验证 Prepared record 的副本，避免重复 bbolt View；RF3、receipt、fencing、Sync 与 authority 边界不变。A/B 仅为同机 loopback 微基准，不是正式性能资格。

2026-11-25 [HashiCorp state materialization](authority-hashicorp-state-materialization-20261125.md)
记录已 materialized per-node state 的离线 staging/copy/quarantine API。该步骤不生成或转换 WAL、
不启动节点、无跨目录原子性，也不提供跨物理机或掉电资格。

2026-11-25 [Authority durable migration fence](authority-migration-fence-20261125.md) 记录 target-side
Authority 的版本化 bbolt fence、精确 stable cut 绑定、重启/新 term fail-closed 和显式 clear 语义。
它只覆盖 Authority admission primitive 与本机回归；authenticated quiesce、native proof、跨节点生产切换
仍未闭合，不能把该文档当作迁移资格。

2026-11-25 [HashiCorp migration target bootstrap](authority-hashicorp-migration-bootstrap-20261125.md)
修复非空 Authority migration target 因缺少 `<authority>/hashicorp/raft.db` 被启动门禁拒绝的问题：只有
完整匹配 manifest/stamp、稳定 source cut 且尚未出现 HashiCorp 状态目录时才允许首次静态组 bootstrap；半成品、
任意历史和删除 Raft store 后的重开仍 fail closed。测试只证明本机目标启动/续写，不代表跨物理机或掉电资格。

2026-11-25 [Authority migration head hash](authority-migration-head-hash-20261125.md)
修复 migration manifest v1 把实际 Authority xxh3-128 的 32 位小写 `Entry.Hash` 错误要求为
64 位的问题；现在接受 32/64 位并继续把完整值纳入 source digest 和 migration id，空 cut 与非法长度仍
fail closed。该步不改变 journal、卷格式、确认边界或 fence 证据。

2026-11-25 [Authority apply snapshot reuse A/B](authority-apply-status-snapshot-reuse-ab-20261125.md)
记录 `f16b165` 与 `121d3d2` 的同参数 disk4 smoke：33 阶段、0 失败、owned 进程清零；写类差异在单轮
噪声内，只保留无回归结论，不提供正式性能资格。

2026-11-25 [Authority apply snapshot reuse](authority-apply-status-snapshot-reuse-20261125.md) 记录
serialized apply 在 journal commit 到 native Apply 间复用持久水位快照，并在修改前 clone map 修复 race；
确认边界不变，fresh disk4 A/B 只显示无回归，未形成端到端收益。

2026-11-25 [Authority journal-status hot-path A/B](authority-journal-status-hotpath-ab-20261125.md)
记录 `e46363c` 与含 `cf4c332` 的 clean current source 同参数 disk4 smoke：两侧 33 阶段、0 失败、
owned 进程清零；小写 write/randomwrite/append 差异在单轮噪声内，只确认无回归，不提供正式性能资格。

2026-11-25 [Authority journal-status hot path](authority-journal-status-hotpath-20261125.md) 记录
FSM apply 只取持久水位快照、跳过动态 Raft status lock；准入和诊断仍使用完整状态。该实现不改变确认边界，
fresh disk4 A/B 只证明无回归，未形成端到端收益。

2026-11-25 [Weighted Authority status hot-path A/B](authority-weighted-status-hotpath-ab-20261125.md)
记录 `cb592c3` 与 `e46363c` 的同参数 disk4 smoke 对照：两侧 33 阶段、0 失败、owned 进程清零，
写类端到端 wall/P50 基本不变。该结果只确认安全回归与瓶颈仍在逐操作 Authority/Raft/RF3 确认，
不提供正式性能资格或跨物理机结论。

2026-11-25 [Weighted Authority status hot path](authority-weighted-status-hotpath-20261125.md) 记录
删除 `weightedTransact` 进入串行 gate 后重复的 `Status()`，保留完整准入、proposal、Apply、native Sync
和确认边界；HashiCorp 完整性读取未跳过。fresh disk4 A/B 只确认无回归，未形成可辨识端到端收益。
2026-11-26 [Weighted Authority proposal completion proof](authority-weighted-proposal-proof-20261126.md)：加权 proposal 在 gate 内返回 leader/term/ready/applied proof，weighted adapter 不再做第二次完整 Raft `Status()`；quorum、native Apply、Sync、RF3 与旧 API 保持不变，暂无端到端吞吐资格。
2026-11-26 [Meta ApplyReplication marker 事务热路径](meta-apply-replication-update-hotpath-20261126.md)：新序列把 marker 读取和 edits/marker 写入合并到同一 bbolt Update；旧序号仍跳过坏 payload 但照常 Sync，失败重试与确认边界不变。

2026-11-25 [Migration rollout CLI](migration-rollout-cli-20261125.md) 记录
`cpfs server migration-rollout step|rollback` 对 durable coordinator 的直接组装：路径、目标
engine/version、五个 JSON argv 和 timeout 可从 CLI 或 `[cluster.migration_rollout]` TOML 提供；输出
只含状态 identity/phase/done/proof digest，不输出凭据。CLI 不拥有服务生命周期，不能把本机测试写成
跨物理机或掉电切换证据。

2026-11-25 [Durable migration rollout controller](migration-rollout-controller-20261125.md) 记录
`cmd/cluster` 的 operator-owned rollout：持久化每个外部 stop/fence/start/confirm 意图，重启复用同一
migration ID，HashiCorp 可在 starting intent 后 transfer source inventory/map，并把 source inventory SHA-256
绑定 durable state，再在 rollback proof 后 quarantine target members；target/rollback 均要求 canonical proof，并在 serving 前重新跑 bundle preflight。它不提供
跨目录原子性；测试为隔离临时目录/辅助子进程，不代表跨物理机、掉电或生产切换资格。

2026-11-25 [Old/current short matrix](old-singlewriter-short-20261125.md) 记录当前
`9694af8` 的 2×(1k,10k) 真实同机对比和原始报告 SHA。生产者结果成功，但因使用
`--allow-nondetached`，独立 formal verifier 以 current source 未 detached 拒绝；文档不得
把该短矩阵写成正式资格或跨物理机/掉电证据。

2026-11-25 [Migration bundle preflight](migration-bundle-preflight-20261125.md) 记录
`ValidateMigrationBundle` 对 Authority/native 两个已发布目标的只读绑定：重新核对 canonical
stable cut、destination stamp、source/target 清单和 SHA-256。该门禁不停止进程、不执行旧
writer fence、不提供跨目录原子切换或跨物理机/掉电证据。

2026-11-25 [Native domain migration bundle](native-domain-migration-20261125.md)
补充 `PlanNativeMigrationFromAuthority` 对 canonical Authority manifest 的 source cut、digest
和 destination engine 绑定；仅形状正确的 AuthorityDigest 不再被描述为完整证明，停机/fence/切换
仍由 operator 负责；Authority 清单由公开 `PlanAuthorityMigrationTo` 入口规划。

2026-11-25 [Meta HashiCorp product netns/veth gate](meta-hashicorp-netns-20261125.md)
记录真实 compactfs Meta/Data 产品进程在三个 Linux network namespace 中经 bridge/veth
进行 HashiCorp mTLS 选主、veth 隔离、少数派拒写、替代选主和同 state 追赶；证据只属于同机
内核网络，不能外推跨物理机、交换机/路由故障、掉电或生产迁移。
当前 `b144ea2` 复跑该产品 gate 为 12.94s；此前 clean `5cccb9d` 的 Authority-only
netns/veth gate 为 1.397s，race 为 2.516s，仍只证明同机 Linux namespace 网络隔离。

2026-11-25 [HashiCorp native domain restart recovery](authority-hashicorp-native-restart-20261125.md)
记录无 native snapshot 的同状态 Meta 重启根因、启动前按 domain watermark 重建和真实独立进程
回归；证据仍限同机 loopback，不扩展到跨物理机或掉电。

2026-11-25 [Detached old/current short-matrix attempt](old-singlewriter-short-attempt-20261125.md)
记录 clean detached `5cccb9d` 的受控尝试：1k current c=1 约 123.6s，10k 估算约 20 分钟/轮，
因此在 10k 前中止；报告明确 `status=fail`，不能升级正式资格。

2026-11-24 [Authority 写 barrier 优化实测](authority-write-barrier-20261124.md)记录
`ce7d9ed`/`335460e` 去掉 weighted/HashiCorp 写事务前重复本地 barrier 后的真实 disk4
current-only 1k 小矩阵；random_write/append/write 观察为 +8.69%/+6.85%/+9.83%，但仍是
同机诊断，不是正式 old/current、跨物理机或掉电资格。

2026-11-24 [Meta HashiCorp 命令层 gate](meta-hashicorp-command-gate-20261124.md)记录
`cmd/server` 三个真实 `MetaServer.Run` 节点的 mTLS 选主、namespace/placement 文件提交、少数派拒写和旧节点恢复；
测试由环境变量显式开启，只覆盖同机 loopback，不替代跨物理机、端口隔离、迁移或掉电资格。

2026-11-24 [Authority migration manifest](authority-migration-manifest-20261124.md)补充
`source.last/head_hash` 的互斥形状门禁：非空 cut 缺 hash 与空 cut 带 hash 均 fail closed。

2026-11-25 Authority migration stability gate：`PlanAuthorityMigration`、
`ExecuteAuthorityMigration`、目标校验和 engine gate 都要求 `Pending=false` 且
`Last==Committed==Applied`；pending tail 或规划后状态变化会 fail closed，避免把未完成
native apply 带入切换。

2026-11-25 [Native domain migration bundle](native-domain-migration-20261125.md)记录
`cmd/cluster` 的离线 operator-owned 文件 bundle、稳定 `Last==Committed==Applied` cut、源锁/SHA/普通文件门禁、原子 staging 发布和 rollback quarantine；
它不替代 Authority/FSM 逻辑快照，也不自动切换生产服务。

2026-11-25 [Meta relay control](meta-relay-control-20261125.md)记录真实进程网络回归夹具释放 backend 拨号锁的控制面优化；
它不改变产品网络或确认边界，也不扩展 loopback relay 的跨物理机证据。

2026-11-25 [HashiCorp Meta process network](meta-hashicorp-process-network-20261125.md)记录独立 Meta/Data 产品进程和
每成员 mTLS TCP relay 的多数派/无多数派 gate；HTTP 控制面保持直连，结果只属于同机 transport relay，不覆盖跨机或掉电。

2026-11-24 [Authority committed apply transaction](authority-apply-transaction-20261124.md)记录 weighted/HashiCorp FSM 把已由 Raft quorum 持久提交的 command、decision 与 Authority journal 状态合并为一次 bbolt transaction；native Apply/Applied watermark 仍单独持久，失败后 `Committed>Applied` 可重放。该步只减少一次本机 Authority fsync，不改变确认边界或性能资格。

2026-11-24 [core durable-generation 去重](core-durable-generation-20261124.md)记录 `67490fe` 的共享 Handle barrier 复用、按 inode 失效、失败重试回归和 disk4 配对 n=1000 诊断；该样本不替代正式性能资格。

Authority 迁移清单文档描述的是 `weighted-raft`/`paired-authority` 到显式
`hashicorp-raft` 目标的门禁；独立 executor 只负责 Authority destination 的
`authority.db` staging、applied stamp 与 quarantine rollback。HashiCorp runtime 已能打开
目标目录，但清单不会自动转换 weighted `raft/` 状态，也不会复制 native domain 或切换生产配置。

2026-11-24 [`/data1` 用量复核](data1-usage-audit-20261124.md)：卷内 2.05 TB 的 99.8% 是两个正在运行的工作负载（`datanext2` S3 archive simulator 1.20 TB、`tiered-vgpu` 838 GB），CompactFS 散落文件合计仅约 2 MiB 且 116 个被历史文档引用；本轮不删除不移动，回收 GB 级空间必须由对应服务所有者停服后迁移。

2026-11-24 [core create 锁序](core-create-lock-order-20261124.md)固定 `CreateFile` 先取 `topologyMu` 再取 `quotaSync`，闭合 `quotaSync → topologyMu → h.mu/state.mu → quotaSync` 死锁环；gate 测试在旧序上 3.16 s 超时失败，恢复新序后 `-count=5` 通过。这是进程内 mutex 顺序修复，不改变 namespace/quota 语义、卷格式或确认边界，也不涉及跨节点锁。

2026-11-24 [Multi-Writer 内核交付报告](multiwriter-final-report-20261124.md)汇总源码位置、本轮提交、分布式接口、共识/lease/RAID-EC/缓存/持久化等级、真实基准、未完成项与部署运维；它是索引，不是替代验收矩阵或 ISSUES 的签收书。

2026-11-24 [cap1m `709218d` 资格](multiwriter-cap1m-709218d-qualification.md)记录当前 HEAD 1M 零字节文件的 seed/lookup/stat/list（429.873 files/s、3,559.473、1,761.788 ops/s、72,250 entries/s，0 失败）与独立 auditor 20 项 PASS；[旧单 Writer 对比](old-singlewriter-comparison-709218d.md)是 1 轮 1k/10k 的真实测量，被正式 verifier 拒绝，只作瓶颈定位。

2026-11-24 [`/data1` round f](data1-cleanup-20261124f.md)以 scan→copy→verify→remove 迁移 5 个已停止旧测试根到 disk4 并发布兼容 symlink，回收 7.66 GiB、21,211 inode（26,170→4,959），活动负载与既有归档未动。

2026-11-24 [Authority FSM](authority-fsm-20261124.md)让 HashiCorp Raft 通过 `Authority.RaftFSMHooks()` 驱动既有状态机，持久 raft 水位与幂等/快照/恢复门禁有真实 bbolt+`raft.Log` 回归；生产 Meta/Auth 仍未切换。

2026-11-24 [HashiCorp Raft 认证 transport](hashicorp-raft-transport-20261124.md)给 adapter 增加可选 mutual-TLS stream layer：成员叶证书 SHA-256 钉住、hello 精确比较 cluster/group/generation/epoch、明文探测丢弃但监听继续；真实 TLS 三进程选主/leader `SIGKILL` 和同 CA 非成员入侵拒绝通过。生产 Meta/Auth 仍未切换，证书轮换/吊销、迁移 manifest 与跨主机攻击未覆盖。

2026-11-24 [Authority engine 目录门禁](authority-engine-ownership-20261124.md)新增 canonical `authority-engine.json`、显式 `weighted-raft|paired-authority` v1 选择、真实旧 bbolt 回填和所有 Authority 根写入入口的失败前置检查；HashiCorp `EnsureIdentity` 反向拒绝 Authority marker/database。Linux 真实子进程覆盖 marker crash 窗口和两引擎目录竞争。weighted 仍是生产默认，HashiCorp FSM/transport/migration manifest 尚未接线。

2026-11-24 [HashiCorp Raft static-group binding](hashicorp-raft-engine-20261124.md)把 adapter identity 升为 v2，绑定 cluster/node/peer/incarnation/epoch/group/generation 与静态 voter 摘要；配置日志写入、AppendEntries 批次、历史日志扫描、snapshot 与 bootstrap marker 都逐项校验，v1 仅诊断读取并 fail closed。它仍未接生产 Authority、未提供认证 transport/迁移 manifest，同成员集跨组流量仍需 group fence。迁移前置见[Authority migration](authority-hashicorp-migration-20261124.md)。

2026-11-24 [open 锁边界](server-open-lock-boundary-20261124.md)把真实 `OpenData` 移到 `Server.mu` 外：`pendingHandles` 短锁预算、最终 session epoch/closing 复核、取消清理和 `retiring` 空闲淘汰均有真实 Local/WebSocket 回归；retiring 目标上的 remove/rename/rename_entry/unlink 返回 `EAGAIN`，避免与锁外 `CloseLocal` 形成反向锁环。该证据是单机，不覆盖 Raft fencing、掉电或集群吞吐。

2026-11-24 [Authority engine-neutral snapshot image](authority-snapshot-image-20261124.md)记录内存 cut、独立 `CPFSAIM1` v1 codec、weighted `CPFSAUS1` v2 adapter、raw-only journal、v1 兼容和 golden/真实 capture 字节等价；重构前 golden 为 1766 B、SHA-256 `e252ee5b...d087cc4`。它不接生产 HashiCorp/RPC，不提供发布 manifest 或跨调用分叉检测；峰值仍包含完整 journal/domain/final payload。

2026-11-24 [小载荷 100k evidence 资格](multiwriter-evidence-small-100k-db20639-qualification.md)与[JSON](multiwriter-evidence-small-100k-db20639-qualification.json)绑定 clean `db20639`、三 Meta Raft voter/三 RF3 Data、256 B 数据 payload、100k 文件、326 stages/196 measured cells 和 2h26m39s producer 运行；三件套、product/client/harness/source SHA 与 325 个 raw stage 均保留，工作根约 45 GiB。独立 verifier 返回 `INCOMPLETE`、0 failure、20 项 degraded，不能把 producer `success=true` 写成性能 PASS；它也不是 1M、current HEAD、RAID/EC、崩溃/跨机或旧单 Writer 对照。

2026-11-24 [file.close* 等锁取消](server-close-wait-cancellation-20261124.md)使用真实 HTTP/WebSocket、Local backend 和持久重开覆盖三个关闭方法，证明无关 inode 可进展、取消不消费句柄且重试成功；`session.close` 持状态锁等待和 core 关闭不响应 context 仍是独立限制，不是多节点故障或性能验收。

2026-11-23 [HTTP 写代次](server-http-write-epoch-20261123.md)只覆盖单文件服务进程内 direct lease 更替；真实独立 writer 子进程、三 Local Data 和正常重开回归不等于跨 leader 持久 fencing，也不代表故障或性能验收。

2026-11-23 Array 的混合 tombstone 顺序已进一步 fail closed，并新增 RAID1/RAID5 真实子进程 SIGKILL 边界回归；它验证停写后人工选择完整 record 的离线恢复，不证明物理掉电、自动恢复或旧 Writer 互操作。详见[Array record ordering](array-record-ordering-fail-closed-20261123.md)。

2026-11-24 `/data1` 只做了顶层只读安全快照：[快照](data1-top-level-safety-snapshot-20261124.md)记录 424 个顶层项、磁盘可用空间和活动 `/proc` 引用；没有递归遍历、复制、迁移或删除，也不构成清理授权。任何后续候选仍须按 no-atime、完整校验与可恢复归档流程逐根批准。

2026-11-24 `/data1` 46 个旧 CompactFS 测试根已按 no-atime 计划、完整 SHA/metadata/xattr/硬链接校验、restore 演练后精确删除：[清理记录](data1-cleanup-20261124a-report.md)绑定 204,561 条与固定清单，归档和恢复副本都在 disk4，是可恢复迁移而非物理擦除；`/data1` used 观测减少 606,199,808 B。

2026-11-24 `/data1` 顶层 [no-atime 尺寸图](data1-size-map-20261124.md)：2,211,511,517,184 B 分配中 `datanext2`（1.20 TB）与 `tiered-vgpu`（0.84 TB）占 92.3%，其余大块为 AI/模型、FPGA/QZ、xfstests、media-gateway、jcache 等受保护数据；清理后无可直接安全删除的大块，进一步回收需业务决定或用户显式批准 xfstests 草稿。

2026-11-24 [session.close 并发边界](server-session-close-concurrency-20261124.md)：关闭先置 `closing` 撤销该会话新准入，显式关闭与 TTL 回收共享每会话票据，等待 `f.mu` 与关闭参考时不再持 `s.mu`；`CloseLocal` 失败保留句柄供重试，取锁后的 core 关闭仍不可取消，且只覆盖单机真实 RPC + Local。

2026-11-23 [Raft 上游补充核查](raft-engine-maturity-audit-20261123.md)记录官方 release/许可证、Go 版本和持久化接口：etcd Raft v3.7.0 与 HashiCorp raft-boltdb/v2 v2.4.2 均要求 Go 1.26，不能无声提高本仓库 Go 1.25 下限；纯 Go 构建、组合兼容和性能 A/B 均未验证，上游引擎仍未集成。

2026-11-23 条件同 inode rename 的零引用文件锁自锁已修复：[回归](server-rename-same-inode-20261123.md)包含旧版真实 RPC 子进程超时负控与新版本最终 CAS/PathCAS、错误版本、受控失败重试；这不等于跨节点故障验收。

2026-11-23 已按 `34ff102` 原始 report 的 measured stages 更正[历史 evidence](multiwriter-evidence-34ff102-qualification.md)覆盖：100k lookup/stat/list/open 为 c=1/32，create/delete/rename/random read 只有 c=32；1k/10k 才是全并发。该更正不改原始产物，不扩大性能资格。

2026-11-23 [Stat 生命周期](server-stat-lifecycle-20261123.md)更正旧临时引用对最后句柄关闭的误计；受控失败注入与真实 HTTP/Local 重开覆盖其范围，close 等锁不可取消和跨 leader 持久 fencing 仍是独立问题，同 inode 条件重命名自锁已另行修复；不能把该测试外推为故障验收。

2026-11-23 `5098761` evidence 因 special stage 缺 `setup_only` 必定无法构造报告，在精确核验身份后主动中断并保留原始目录；report/summary/manifest 未生成，不能当作通过。只读采样的进程与端口终态、局限和旧日志 SHA 见[中断记录](multiwriter-evidence-5098761-interrupted-20261123.md)。候选修复另以 `bac8bc9` 产品和 dirty harness 实际执行 33-stage 小规模独立进程 smoke、检查三件套 SHA；它不是 clean HEAD 正式性能或旧证据恢复。

2026-11-23 strict 远端双 FUSE 缓存一致性真实 PASS：[矩阵](multiwriter-cache-consistency-20261123.md)绑定 clean `ef98deb`/tree、产品与 harness SHA、62 operations/40 commands、49/49 required checks；覆盖旧 FD 外部写/truncate/扩展、rename/unlink/同名重建、双 writer append、不同与重叠窗口，source/binary 前后稳定、cleanup 和 `/cpfs` 不变均有原始 JSON。正 TTL、本地 cached FUSE/Afero/NBD 外部页失效、跨主机 NBD 和物理故障不在范围；不能把该矩阵写成全缓存模式签收或吞吐结果。

2026-11-23 `/data1` safe-P 的 14 个历史测试根已完成可恢复迁移：[记录](data1-safe-p-relocation-20261123.md)。10,475 entries/7,688 文件/1,064,745,886 logical bytes 先复制到 disk4 `data1-safe-p-20261123.92xlFs0V`，四次零差异 compare、restore drill、7,688/7,688 SHA、fsync 和精确 manifest 删除通过；`/data1` used 减少 3,537,907,712 B、inode 减少 10,475。归档是数据所有者，不是物理擦除；源为 relatime，atime 未被保存/恢复。

2026-11-23 多次人工 `/data1` 空间审计（含恢复上下文后误执行的递归遍历及两次 `du`）可能改变目录和符号链接的访问时间，disk4 也有 `find` 和文件读取；操作前值未记录、不可恢复，无主动文件内容写入/删除，具体范围见[记录](data1-manual-audit-atime-20261123.md)。后续扫描须明确避开这种副作用。

2026-11-23 external commit 的重复 Sync 优化候选经独立审查发现会改变原错误边界，已撤回；[记录](metadata-external-sync-boundary-20261123.md)包含真实 weighted Raft/Bolt 回归及去掉 Sync 的负控，不是性能提升或物理掉电证据。

2026-11-23 `/data1` audit-2 的 4 个 SAFE 文件已完成可恢复精确清理：[记录](data1-safe-audit2-cleanup-20261123.md)。三个 Git-backed 顶层源码快照与 fuse-coexist 证据树中唯一一个 `__pycache__/support.cpython-314.pyc` 先归档到 disk4 唯一 no-replace 根 `/srv/compactfs-xfs/disk4/data1-safe-audit2-20261123T1648Z.BkuVMCJQ`；4/4 payload SHA、元数据、xattr 清单、`sync -f` 和删前/删后恢复演练通过，随后只对 4 个文件精确 `unlink`、对确认唯一的空 `__pycache__` 精确 `rmdir`。已删除文件合计 27,659 logical bytes/32,768 B 分配块，`/data1` inode `-5`，紧邻 `df -B1` used 观测 `-65,536 B`，但 formal benchmark 同时写入，不能把该差额全部归因于本批。归档自身占 disk4 65,536 B，是可恢复迁移而非物理擦除；全部 UNKNOWN、worktree、symlink 和受保护用户/AI/FPGA/xfstests 数据未处理。

2026-11-23 `/data1` A 级 8 个精确生成物/重复件已完成可恢复清理：[记录](data1-safe-r-cleanup-20261123.md)与[精简 JSON](data1-safe-r-cleanup-20261123-summary.json)绑定 12 文件/117,682,725 logical bytes/117,706,752 B 分配块、payload 12/12、归档 checksums 27/27、恢复脚本语法和源 8/8 ABSENT。首次 runner 删完全部文件后在首个空目录因父 mtime 变化主动停止，失败原样保留；随后只对四个验证为空的目录 `rmdir`。`/data1` used 观测减少 117,772,288 B、inode -16。归档是当前数据所有者；B 级 worktree 证据及受保护用户数据未处理，不能称为全盘清理完成。

2026-11-23 `/data1` 第 n 轮 Multi-Writer 证据归档完成：三个明确批准的历史证据根
12,249 entries / 4,151 files / 1,506,696,049 logical bytes，先整根 no-replace 复制到
disk4 唯一归档并完成 4,151/4,151 SHA、文件与目录元数据、xattrs、硬链接组、
目标内 checksum、`fsync` 和 `sync -f` 复核，随后用 `renameat2(RENAME_EXCHANGE)`
把源目录与原路径绝对 symlink 原子互换，再复核最终归档后精确删除退役根。
`/data1` used 实测减少 1,506,893,824 B、inode 减少 12,245；归档是当前数据所有者，
不是物理擦除。记录见[归档记录](data1-multiwriter-evidence-archive-20261123n.md)与
[精简 JSON](data1-multiwriter-evidence-archive-20261123n-summary.json)。

2026-11-23 `/data1` 第 m 轮保守 A+B 清理已完成：[记录](data1-safe-ab-cleanup-20261123m.md)与[精简 JSON](data1-safe-ab-cleanup-20261123m-summary.json)绑定 11 个明确复核根、13 个普通文件、2 个 profile 目录和完整 SHA/元数据/引用/worktree 门禁。内容先复制到 disk4 唯一归档并同步复核，随后只用精确 `unlink`/`rmdir` 删除；`/data1` used 实测减少 192,512 B、inode 减少 15。归档是当前数据所有者，不得删除；这是可恢复迁移，不是物理擦除。剩余约 2.286 TB 主体仍属受保护用户/AI/FPGA/xfstests/Multi-Writer 证据与活动数据，扩大边界必须另行批准。

2026-11-23 `/data1` 16 个旧 FPGA/QZ 工件已完成可恢复跨盘迁移：[迁移记录](data1-relocation-20261123j.md)与[精简 JSON](data1-relocation-20261123j-summary.json)绑定精确路径、232,981 entries/226,953 文件/40,214,187,903 普通文件字节、1,466 个硬链接组、逐文件 SHA/metadata/硬链接比较、`renameat2` 原子 symlink 发布和删除后全量 226,953/226,953 SHA 复核。`/data1` used 实际减少 30,799,331,328 B、inode 减少 230,053；归档仍占 disk1 约 40.44 GB。任何清理由此产生的新候选仍需独立审计；不要删除迁移根，也不要把 symlink 根 lstat 类型变化或可恢复移动写成物理擦除。

2026-11-23 Data PUT inventory 提交候选见[候选记录](multiwriter-data-put-inventory-candidate.md)：真实 Local/bbolt 回归证明默认新对象/已存在对象各一次 inventory writable commit，短 TTL 或慢发布仍执行第二次保护提交；发布失败、取消、descriptor-only 重启扫描、GC 过期边界和 body 取消均有真实磁盘覆盖。没有三 Meta/RF3 Data、benchmark、吞吐前后对比或性能资格，`cap1m` 未参与。

2026-11-23 `/data1` 顶层散落测试工件清理：[data1-loose-cleanup-20261123i.md](data1-loose-cleanup-20261123i.md)与[精简 JSON](data1-loose-cleanup-20261123i-summary.json)记录 264 个未被 Git 引用、未被进程打开且扩展名/名称符合测试输出的顶层文件先归档到 disk4，逐文件 SHA/size/mode/mtime 零差异、`sha256sum -c` 264/264 后才删除源；逻辑 3,767,923 B，`/data1` used 净减少 6,316,032 B、inode -264。归档仍占 disk4，不是物理擦除；用户/AI/模型/FPGA/xfstests/多 Writer 证据与活动 worktree 未触碰，剩余 54 个引用或不匹配候选未处理。

2026-11-23 旧单 Writer/当前分布式 c=1 同机对比的 harness 已准备，见[对比说明](old-singlewriter-comparison.md)：旧侧固定 `f761ef6e...` 的 Native Afero/bbolt/Local 实现，当前侧保留三 Meta Raft voter、三 RF3 Data 与单个独立 SDK writer；协调器只允许干净 detached 来源、拒绝 `/data1`、默认 dry-run，并明确 suppress 不同口径的磁盘占用比率。本轮因 `cap1m`/`disk4` 重载未启动 benchmark/FUSE/RAID/集群，文档不包含性能结果。独立 verifier 固定 current/legacy commit+tree 与 Git source blob，校验 raw environment/configuration/27-stage 有序拓扑、从 raw 时间重建 pair 顺序、artifact slot/work containment；缺失 coordinator provenance、不可重哈希 client 和缺失时间字段分别明确标为 `unproven`/`not_rehashable`/`degraded`，不以报告自述或 declared pair_order 代证。`benchmark-multiwriter.py` 已将 report/summary/stage marker 改为 RFC3339 纳秒 UTC，避免同秒跨 variant 边界被量化成不可判定；profile wrapper 兼容旧整秒事件。

2026-11-23 `/data1` stale worktree registry prune 记录见[清理记录](data1-worktree-prune-20261123h.md)与[精简 JSON](data1-worktree-prune-20261123h-summary.json)：仅清除139个目标已不存在的 Git 注册，306→167，立即 dry-run 为0；没有删除、移动或改写 `/data1` 数据，`/data1` 数据空间回收为0。9个仍位于 `/data1` 的活动 worktree 与全部受保护用户/证据目录未触碰。


2026-11-23 RAID/EC 八布局真实多进程并发证据见[矩阵](multiwriter-arrays-concurrency-766eae3.md)与[精简 JSON](multiwriter-arrays-concurrency-766eae3.json)：绑定产品基线 `766eae3`、clean harness `38ea61f` 和原始 report/events SHA；覆盖不同对象 4-process 并发、同 key/同 partial-final-stripe 几何 fail closed、丢成员与 Repair 中写、repair/delete 不复活、chunk 去重/SIGKILL marker 和 EC FUSE 操作重叠。共享 partial stripe 原位更新明确 unsupported；证据只限同盘 Local 目录成员，不是物理故障、跨机或吞吐结果。

> 2026-11-23 后续实跑补充：VM hard-reset runner 当前为 28 项静态测试；干净 `ea1a7c6` 的真实三轮已 PASS，见 [VM 证据](vm-hardreset-ea1a7c6.md) 与[精简 JSON](vm-hardreset-ea1a7c6-summary.json)。下文历史条目中的“22/27 项”是增补前数量。

2026-11-23 `server meta|data` 新增显式 opt-in 的独立回环 pprof listener，默认关闭；地址必须为字面 `127.0.0.0/8` 或 `::1`，路由限定标准索引、cmdline、CPU profile、symbol、trace 和六个命名剖面。它不进入业务或 health mux，context 取消与进程退出会 Shutdown 并等待请求；端口 0 的实际地址输出到 stderr。使用和敏感信息边界见[分布式运行与维护](distributed-operations.md#显式回环-pprof-诊断)。

2026-11-23 首个 current-HEAD Multi-Writer pprof 诊断：[诊断边界](multiwriter-pprof-diagnostic-f97823c.md)、[精简 JSON](multiwriter-pprof-diagnostic-f97823c-summary.json)与[文本摘要](multiwriter-pprof-diagnostic-f97823c-pprof-summary.txt)绑定 clean `f97823c`、产品/runner/client SHA、原始 manifest/report/summary/log 和 12 个 profile SHA。smoke `success=true`、12/12 capture 完整；Meta CPU 745 样本显示 JSON 编解码、Raft read barrier/entry lock、Authority 检查、RPC frame I/O 与 GC 栈，但这是单次扰动采样。Data CPU 仅 6 样本、0.06 s，窗口在 `seed-smoke-data` 前结束；heap 是 readiness 快照，mutex/block 为 0 样本。一个 Data 样本可见 bbolt `recordInventory -> Update/Commit/write -> Fsync`，只能作为可见性，不能做 Data 热点或 fsync 成本归因。该记录不是性能资格、没有优化前后对比，也不代表 Data 路径诊断完成。

2026-11-23 pprof 采样时机改进见 [Data 阶段 CPU 触发设计](multiwriter-pprof-trigger.md)：benchmark 在显式 `--pprof` 下发出只含 key/action/data_io/UTC 的 stage-start 事件；wrapper 新增显式 `--cpu-trigger first-data-write`，在首个经过严格 schema 验证的 Data 写 marker 后释放 CPU 请求，默认 `ready` 保持原行为。heap/allocs/goroutine/mutex/block 仍在 readiness 采集；缺少 marker、触发前取消或空/失败 body 都保持非成功，no-replace、回环 URL 和 benchmark success 边界不变。该提交只有无集群静态回归，未产生真实 profile，不能据此声称 20 秒窗口完整覆盖 Data stage、Data 热点归因、优化收益或性能资格。

2026-11-23 `bd163ca` 完成当前最新独立 cap1m：[资格](multiwriter-cap1m-bd163ca-qualification.md)与[精简 JSON](multiwriter-cap1m-bd163ca-qualification.json)绑定 clean detached source/tree、纯 Go product/client/harness SHA、原始 report/summary/manifest 和 44 项独立 verification。50m59s、`success=true`、110 个 owned 进程清理干净；1M 零字节普通文件/0 目录、c=32 seed/lookup/stat 与 c=1 list 各 1M 零错误，sidecar 非零/全局唯一/严格递增。该结果只代表 namespace 基数、setup-only seed 和共享主机 loopback，不覆盖 RAID/EC、崩溃、跨机或数据吞吐；仍须在最终 HEAD/优化后复跑。

2026-11-23 `/data1` 第七轮只读审计见[审计记录](data1-audit-20261123f.md)与[精简 JSON](data1-audit-20261123f-summary.json)。实际 used 2.330 TB、avail 1.509 TB；当前规则下自动 SAFE 为 0 叶/0 B，前十大占 98.6%，主体是活动 `datanext2` 和 `tiered-vgpu`，AI/模型、FPGA 构建与 xfstests 均受保护。139 个缺失 worktree 注册的 prune 只回收根盘约 18.9 MB，对 `/data1` 为 0 B；本轮没有删除、移动或 prune。扩大 FPGA/证据边界后最大前 10 可回收 12.287 GB，但必须先获明确批准并逐叶归档校验。

2026-11-23 真实 `/dev/nbd0` 端到端 PASS：[nbd-real-device-34787775.md](nbd-real-device-34787775.md)与[精简 JSON](nbd-real-device-34787775-summary.json)绑定干净 `46781d8`、带 VCS stamp 的纯 Go 二进制、原始 report 和两阶段 server log SHA。四个独立 writer 各写 16 MiB，文件/目录 fsync、syncfs、FLUSH、fstrim 后冷重挂，`e2fsck -fn` 与全部 SHA 通过；设备最终空闲。该证据只升级单主机 Local block NBD 功能，不证明多主机块 fencing、物理掉电或吞吐。

2026-11-23 九种阵列布局真实回归：[multiwriter-arrays-nine-layout-d23299d.md](multiwriter-arrays-nine-layout-d23299d.md)与[精简 JSON](multiwriter-arrays-nine-layout-d23299d-summary.json)绑定干净 `d23299d`、二进制 SHA、原始 result/run.log SHA。single/raid0/raid1/raid5/raid6/raid10/raid50/raid60/ec 均完成健康 FUSE 写读、sync、8,668,228-byte 完整校验、按容错边界丢失成员后的降级读回、修复 6 个对象与 backend 元数据重建；raid1 负控重复 daemon mount。所有成员是同盘本机目录，只证明布局兼容和本机恢复，不证明并发 Writer、partial-stripe、物理盘、重建期间写或吞吐。

2026-11-23 当前 HEAD 的 RAID/EC 多 Writer 源码边界与真实子进程验证设计见[审计](array-multiwriter-concurrency-audit-766eae3.md)。产品没有共享 partial stripe 原位更新；Put/PutImmutable/Delete/Repair 在所选组主成员的 per-object marker 串行化，同 key 竞争 fail closed。审计明确区分返回值、主记录/tombstone 已发布、Repair/Delete 复活、丢失成员和 RAID10/50/60 非受影响组边界；设计不是并发 PASS 结果，必须另跑并保存原始 report/events/tree/SHA 与清理终态。

2026-11-23 gateway 三 codec 真实回归：[multiwriter-gateway-three-codec-d23299d.md](multiwriter-gateway-three-codec-d23299d.md)与[精简 JSON](multiwriter-gateway-three-codec-d23299d-summary.json)绑定干净 `d23299d`、纯 Go 二进制 SHA、三份外部 report/run.log SHA。raw/gzip/zstd 各一次均 `success=true`、8 checks，三 Data 的重复写去重计数不变、删除首引用后完整读回；raw 不缩小、gzip/zstd 每个 RF3 Data payload 低于 4 MiB 逻辑正文。该证据只升级三网关功能与当前 codec 去重回归，不证明大文件、吞吐、跨机或物理故障。

2026-11-23 weighted local-only 三轮真实回归：[multiwriter-weighted-cluster-98a6f1c.md](multiwriter-weighted-cluster-98a6f1c.md)与[精简 JSON](multiwriter-weighted-cluster-98a6f1c-summary.json)绑定干净 `98a6f1c`、纯 Go 二进制 SHA、三份外部 report/run.log SHA，覆盖 open-handle rename/unlink、多数派与全链路切断、恢复收敛、active Meta SIGKILL、Meta 重启、authority-only 丢失和 RF3 repair；每轮`success=true`、19 owned 进程且 `cleanup=clean`。产品修复 `44ae583` 解释旧进程退出的根因。该证据只升级同机进程故障功能矩阵，不证明物理掉电、跨物理机分区、RAID/EC 或吞吐。

2026-11-23 VM 硬复位真实 PASS：[vm-hardreset-ea1a7c6.md](vm-hardreset-ea1a7c6.md)与[精简 JSON](vm-hardreset-ea1a7c6-summary.json)绑定干净 `ea1a7c6` 的纯 Go 产品/helper ELF、外部 report、runner stdout console 和 commands SHA。一次运行完成 3/3 轮确认写、QEMU 身份复核、`SIGKILL`、同 overlay 冷启动、boot ID 改变和产品 format；每轮 18 项 round checks、helper result 13 项、wrapper 21 项及 format 4 项均 all true，完整 1 MiB SHA、inode/size/mode/kind、rename、旧名称消失和二次重开通过。`cleanup.safe=true`、六个 QEMU 代次均已确认停止、`owned_qemu_after=[]`，临时 key 与 run root 删除。该证据只证明 VM guest 进程硬复位和 Native+Local 同 overlay 冷重开，不证明物理机房掉电、宿主重启、torn write、设备/控制器缓存重排、Raft Authority/WAL 崩溃恢复或跨机；更早两次失败报告原样保留。`dm-flakey`/`drop_writes`/ACPI/QMP shutdown 不是本验证的模型。

2026-11-23 真实 NBD 端到端验收入口：[nbd-real-device-validation.md](nbd-real-device-validation.md) 记录 `verify-nbd-e2e.py` 的空闲 `/dev/nbdN` 所有权、私有 mount namespace、干净纯 Go 构建、产品 NBD + ext4、四进程写、fsync/syncfs/FLUSH/fstrim、冷重挂、`e2fsck -fn` 和完整 SHA-256 校验。服务 PID/starttime/PGID/完整 argv/kernel attachment 在每个终止边界复核，已知 benchmark/块层/VM 负载活动时拒绝设备 I/O。当前只有 16 项无设备静态测试，真实设备阶段尚待正式 evidence 和后续负载结束；单主机 ext4 可写挂载不证明多主机块设备 fencing、物理掉电或吞吐。

2026-11-23 两物理主机 Multi-Writer 已真实 PASS：[multiwriter-crosshost-validation.md](multiwriter-crosshost-validation.md) 绑定干净 clone `34ff102`、两个不同 boot ID 的主机、产品/runner SHA、外部 report/log SHA、同 inode 两窗口、两 host append、远端精确 revoke、Meta SIGKILL/FenceAll、19 个自有进程的全停止清理和恢复后四路读回。报告的人类可读 append check 写 16 offset，但 receipts 实际是 8 个 4 KiB 不重叠范围；文档以 receipts 为准并保留该文案缺陷。该结果是单次功能运行，不是吞吐基准，也不证明受控任意网络分区、跨机 direct、物理掉电或全部 leader/Data/Auth 故障组合；矩阵仅升级真正对应多节点的第 4 项，单机第 2 项不据此升级。

2026-11-23 `/data1` 第八轮可恢复归档清理：[data1-cleanup-20261123g.md](data1-cleanup-20261123g.md)与[精简 JSON](data1-cleanup-20261123g-summary.json)记录 213 个未被 Git 引用、非现有 worktree 的测试草稿；7,370,555 非目录项、6,082,472,030 源逻辑字节，逐文件源/目标 SHA 与 mode/mtime/symlink 校验 0 问题后删源。`/data1` used 净减少 9,074,425,856 B、inode 减少 7,421,777；归档仍占 disk4 7,060,733,952 B，受引用证据及 AI/FPGA/用户数据未触碰。

2026-11-23 `/data1` 第六轮 SAFE 归档清理：[data1-cleanup-20261123e.md](data1-cleanup-20261123e.md)与[精简 JSON](data1-cleanup-20261123e-summary.json)记录 51 个叶、2,529 文件和 5,307 entries 先归档到 disk4 后删除；51/51 ABSENT，逐文件 SHA/元数据/硬链接/父证据校验通过，`/data1` df 实际净释放 40,374,566,912 B、inode -5,188。必须保留 G2 inode 去重 17,537,691,648 B 与 df 8,793,772,032 B 的 8,743,919,616 B 差额，不能写成 49.118 GB 物理回收；归档仍占 disk4，`.gen/.runs`、FIO、`cpfs-multiwriter-Racp62` 仍是 `NEEDS-REVIEW`，活动 datanext2/tiered-vgpu/models/AI 等未触碰。

2026-11-23 `/data1` 第五轮可恢复清理：[data1-cleanup-20261123d.md](data1-cleanup-20261123d.md)与[精简 JSON](data1-cleanup-20261123d-summary.json)记录 8 个旧 CompactFS cache/backend 叶目录、14,088 文件和 42,567,997,235 逻辑字节移动到 disk4 归档；逐文件 SHA-256 清单与源一致，`/data1` used 减少 42,342,727,680 B、inode 减少 24,373。文档必须区分可恢复移动与物理删除，保留父目录 evidence、活动 datanext2/tiered-vgpu 和其它 `NEEDS-REVIEW` 路径，不得把归档仍占 disk4 写成全系统回收。

2026-11-23 分布式 Multi-Writer 验收总表：[multiwriter-acceptance-matrix.md](multiwriter-acceptance-matrix.md) 按任务最终24项映射源码、真实报告、旧真实/单元证据和未完成边界，静态审计基线为 `133eefe`。cap1m 绑定 `2f211af`，两物理主机功能报告绑定 `34ff102`，两者不互相回填为性能或 current-HEAD 结果。该表是交付索引，不是完成声明；正式 evidence、块层最终复跑和兼容 smoke 必须回填后才可签收。

2026-11-22 残留 owner-lock 控制面：`array lock inspect/remove` 只在 metadata writer lock、已初始化且匹配的卷/阵列身份下运行，使用 `ArrayConfig.OpenExisting` 避免初始化；inspect 只输出 32-byte marker 的 SHA-256，remove 要求精确摘要和 `--yes` 并按 opaque marker 条件删除。`array lock probe --yes` 显式写入唯一临时 marker，验证 S3 的 `If-None-Match:*`、错误 ETag 412 保留和正确 ETag 条件删除；忽略条件时返回 `ErrOwnerConditionUnsupported`，不得把 loopback 签名服务写成真实云验收。文档必须保持“先停止全部本地/分布式 writer”，不得把 probe 写成 TTL、活性探测、在线 takeover 或旧 writer fencing。

2026-11-22 Array 多 Writer 修复：[array-multiwriter-lock-validation.md](array-multiwriter-lock-validation.md) 保留真实 Local 两实例 Repair/Delete 复活失败、八种布局回归及独立子进程锁竞争；锁不改变 CPFSAO01/卷格式，crash 残留与旧二进制/Afero 边界明确 fail closed。

2026-11-23 `2f211af` cap1m 严格版资格说明：[multiwriter-cap1m-2f211af-qualification.md](multiwriter-cap1m-2f211af-qualification.md)及[精简 JSON](multiwriter-cap1m-2f211af-qualification.json)绑定当时干净 source `2f211af`、真实产品/客户端/harness SHA、外部 report/summary/manifest/qualification/sidecar SHA、50m48s、1M 普通文件/0 目录、c=32 lookup/stat 与 c=1 list 的吞吐/延迟和唯一 inode sidecar。该 run 不是后续 `133eefe`/`ae2048e`/`73a79c1`/`07a2a72` 或 current HEAD 峰值；共享主机 loopback、非隔离、多进程边界和未证明项以 Markdown/JSON 为准，原始大报告不复制进 Git。

2026-11-23 `dca050b` cap1m 资格说明：[multiwriter-cap1m-dca050b-qualification.md](multiwriter-cap1m-dca050b-qualification.md)及[精简 JSON](multiwriter-cap1m-dca050b-qualification.json)固定真实1M文件、零目录、lookup/stat/list零错误及 artifact 大小/SHA/归档路径；旧客户端 list 只证明名称/索引完整性，不检查 inode 身份或全副作用，不能当作新 sidecar 证据。该次共享主机有非隔离负载，不是干净峰值；报告不得合并进 evidence 矩阵。

2026-11-22 更新：Meta 的 pending-cut 与跨 NodeID 启动恢复已接线；运行中远端 `InstallSnapshot` 现在只在本地 `InspectLocalSnapshot` 失败而独立 `InspectSnapshotForConfig` 完整验证同一 payload、且本地 journal 可安全替换时返回精确 `ErrSnapshotRestartRequired`。weighted Meta 会在关闭 listener、Raft、native Store 和数据库后受控重开 `MetaServer.Run`，仅对 typed sentinel 做最多三次无进展重试；任一资源 close 失败则不重开并返回普通 fatal error。真实三 Meta + 三 Data 产品子进程已验证落后 follower 自动重开、restore/tail replay 和恢复 follower 当选后的读回。该路径不是活动 native hot swap，也不会自动触发 WAL compaction；显式 admin-only 的 `server raft compact-wal` 默认关闭，跨物理机、分区和掉电未验证。

README 与 performance.md 的近期基准入口按路径列出最近完整测量的日期/版本/缓存/确认边界，并链接原始 MD/JSON。本地热查询、命名修改、五盘数据及 eventual KV 分组展示；A/B配对提升与中位数之比分开。DataVolume功能去重字节不转换为吞吐，也不把旧结果改标为当前HEAD复测。

[Prepared 上传重签验证](multiwriter-renew-object-validation.md)绑定三进程 strict 组中 `direct.prepare → direct.renew_object → RF3 PUT → publish → commit` 的独立 writer 流程：持久 lease epoch 6→7、三节点/upload/attempt 不变、三张新 STS 完成 durable PUT，publish 后 commit 前 mapping 仍为旧正文。原始报告留在 `/data1`；本次只执行 proxy 路由，上传 heartbeat 和已准入慢 PUT 的跨 leader 物理 GC 仍未完成。PUT 鉴权过期后的有界自动重签已由真实 net/http 协议/单元回归覆盖，尚未在该三进程报告中注入过期。

[Weighted Raft 本机、InstallSnapshot 与受控自动重启验证](raft-snapshot-validation.md)记录 `utils/raft` applied 前缀捕获、临时文件校验/fsync/原子发布、bbolt anchor、restore 后 tail 一次重放及坏 payload/旧 generation/anchor 缺失 fail closed；同时记录有界远端 snapshot 分块、staging、durable commit/长度/校验、native restore 与 S+1 追赶、幂等/取消/重试及“快照不投票/不构成 Append ACK”的边界。Authority sentinel、Meta 全资源关闭与三次无进展上限、close 失败禁止重开、负控、真实三 Meta + 三 Data 子进程自动重开均有独立测试；WAL 前缀压缩没有自动触发。显式 admin-only `authority.raft.compact-wal`/`cpfs server raft compact-wal` 必须由 Meta 的 `--allow-raft-wal-compaction`（或 `[meta.raft] allow_wal_compaction=true`）开启，默认 not-found；snapshot 创建不调用它。

[暂停 writer 与 Fence 验证](multiwriter-delayed-writer-validation.md)绑定三进程 strict 组的独立 writer、真实 Data PUT 前 SIGSTOP、admin 精确撤销后的 ESTALE commit，以及跨多数分区和新 leader `FenceAll` 的旧窗口不发布；原始报告留在 `/data1` 隔离目录。暂停点不是已发送 commit frame；已准入的 Data PUT/publish 可以完成但 mapping 不提交，上传 heartbeat、PUT 自动重试和跨 leader 物理 GC 仍明确未完成。

[DataVolume 功能验证](data-volume-validation-20261118.md)及[JSON](data-volume-validation-20261118.json)绑定 dirty 源码清单与最终 ELF，覆盖全量检查、相关 race、真实多进程 FUSE 去重及 Auth/Meta/Gateway 重启；保留启动与路由就绪失败，物理 payload 字节不含元数据库/分配块，不外推吞吐或自动切主。

[DataVolume 与分布式去重](data-volume.md)记录稳定逻辑定位、namespace+rawhash去重、批量预探测、整卷迁移和协调备份；O(1)只指RAM卷路由，RF3确认边界不变。描述符GC仍保守保留活对象的旧实体，eventual namespace副本不自动包含placement。

[Eventual 多节点功能回归](eventual-meta-functional-validation-20261118.md)及[JSON](eventual-meta-functional-validation-20261118.json)绑定00634d8干净ELF，分开双peer native/bbolt回收门禁、两物理机Gateway恢复、真实双FUSE及错误身份/ACK回归。保留缺stamp探索轮和proxy描述纠正；完整业务KV/receipt/序列及自有进程/挂载核对，不外推副本文件服务、自动切主或跨机Data灾备。

[Eventual Meta 性能基准](eventual-meta-performance-20261118.md)及[JSON](eventual-meta-performance-20261118.json)绑定268ebfb干净测试二进制，分开Home本地持久提交、逐事件复制/积压追平、单Gateway loopback和disk-spool快照各阶段；记录默认interval加显式Sync、完整KV/游标校验、原始hash和CPU profile。保留首轮重叠排除，正式各组串行；不能把同机微基准转换成FUSE/XFS、物理网络、完整应用暂停或峰值RSS。

[远端一致性与 Home writer fence](distributed-consistency.md)维护客户端门禁和显式 Meta eventual Home/outbox 运行时、后台 ACK/回收、Gateway 固定 follower 路由、同代数离线 namespace 快照及持久精确签发/ACK 库原语及分步目标。区分客户端策略、Home 本地持久和副本 ACK；复制专用副本不提供文件服务，同代数在线快照安装 ACK/自动重建已接入，Data 异步冗余仍列为后续能力，离线 Published/Durable 与源/输出失败边界不能混淆，不声称自动切主或完整备份。

[Eventual 双 FUSE 实测](eventual-meta-fuse-validation-20261117.md)及[精简 JSON](eventual-meta-fuse-validation-20261117.json)绑定 aeb8 干净产品，覆盖真实双挂载、首次离线/副本强杀/同库重启追平、跨挂载拓扑/xattr/完整 payload 校验与正常卸载。单机 loopback、非 xfstests/性能/断电；不外推为自动切主或独立全量镜像校验，私密凭据只留隔离原始目录。

[Eventual 双机网关实测](eventual-meta-crosshost-validation-20261117.md)及[精简 JSON](eventual-meta-crosshost-validation-20261117.json)保留 SSH banner 工具解析首失败与新目录完整通过，版本和两端自有 socket/PID 归属独立绑定。完整原始 namespace KV（含非 UTF8 xattr）停机比对；RF3 Data 仍在源机，无 FUSE/快照重建/切主或吞吐结论，不能改写首失败报告。

[RENAME 属性域验证](metadata-rename-getattr-scope-validation-20261117.md)及[JSON](metadata-rename-getattr-scope-validation-20261117.json)保留原108 mixed、唯一100k确认和单目录/default-bbolt两组guard，共180个样本；不能用中位数之比替代配对门禁、忽略串行开销、拼接未同测XFS或把首次race超时改写为已证明EINTR。运行时代码与冻结候选逐字一致，真实concrete-core晚wire正负控、unit gap/fallback及另行上游回归按实际范围分别记录。

[RENAME 请求诊断](metadata-rename-request-diagnostic-20261117.md)与[JSON](metadata-rename-request-diagnostic-20261117.json)区分 Go 的目标 Lstat、内核目标重查、GETATTR 与通知 write。独立 raw/EINTR 重试 helper 四格仅作诊断，不更换正式 helper 或宣称 FS 提速；原 V1 15 个 EINTR、失败卷只读重开及原 report 均保留。该诊断没有逐 NodeID trace；后继属性域优化另有独立源码、资格和正式对照，不能回填为本诊断结论。

[RENAME 微优化筛选](metadata-rename-micro-screen-20261117.md)及[JSON](metadata-rename-micro-screen-20261117.json)保留 AVL 组合 108、独立发布 24 和唯一确认 12 个真实样本。AVL 无稳定收益；独立 RENAME 确认配对 +2.58% 未达事前 +3% 门，P95 +4.86%，两者均未采用。两轮含共同 AVL 的 RAM 组件与 no-AVL FUSE 证据分开，不能用中位数之比替代 gate 配对值、拼接 XFS 或重复求正。

[UNLINK 最终 inode 发布优化](metadata-unlink-publication-validation-20261117.md)及[JSON](metadata-unlink-publication-validation-20261117.json)记录仅省去独占 mu 内随即删除的普通文件中间 attrs/timeOrders 更新；100k/16 目录六轮真实 FUSE 对照 P1/P16 吞吐约 +1.0%/+7.7%，各 6/6 胜、P95 下降。保留最初 race 失败与独立 bbolt 修复、RAM/真实挂载区别；不拼接其他轮次的 XFS 比值或外推其他负载。

[RENAME/UNLINK 并发准入筛选](metadata-topology-admission-screen-20261117.md)与[JSON](metadata-topology-admission-screen-20261117.json)保留 108 个 16 目录 FUSE/XFS 样本及 12 个 100k UNLINK 确认样本。短窗口吞吐改善未复现且 RENAME P95 回退，运行时候选未采用；保留 V1 取消检查缺口、V2 校验范围、XFS 波动与普通重开/fsync 边界，不将组件或 profile 占比当成端到端收益。

[可选 cpfs 内核传输](metadata-fuse-cpfs-kernel-validation-20261117.md)记录独立 `cpfs.ko` 的构建、加载后与标准 `fuse` 并存、真实挂载/基本操作和粗略传输对照；默认 `/dev/fuse` 保留，数据不足以宣称性能收益。

[命名修改一次事务候选](metadata-mutation-plan-validation-20261117.md)记录关闭句柄路径的 `MutationPlan` 语义门禁及真实 baseline/candidate 对照；候选未形成稳定端到端收益，不作 XFS 达标结论。

[标准 FUSE 通知验证](metadata-fuse-standard-entry-validation-20261117.md)及[JSON](metadata-fuse-standard-entry-validation-20261117.json)保存真实 SDK strict 的原 EINVAL/FAIL、最小 noatime/atime flags 修复及普通/race 各6叶18child正负控通过。独占stage目录限定恢复归属，保留准备顺序断言首失败、V1/V2原文、parent WAL信息及baseline保守保留路径。主树仅采纳两处分支并通过全量纯Go test/vet/build及相关race；不采用实验observer，不声称私有模块、Delete/ACL或性能通过。

[普通 EntryNotify 权限回归编译](metadata-fuse-parent-entry-dac-compile-20261117.md)及[JSON](metadata-fuse-parent-entry-dac-compile-20261117.json)补齐外部专项源码：三引擎×独立正常/无通知负控，未来6叶18子进程；负控必须陈旧成功，否则无区分力并失败。关键窗口父进程只用core内容oracle，保留业务prefence、完整Snapshot和旧DAC清理。双审与唯一go test -c通过，1585文件/ELF及终态核对；未执行test/init/credentials/device/module/mount，没有权限、Delete/ACL或性能运行结论。

[普通目录项通知修正](metadata-fuse-parent-mask-entry-notify-20261117.md)及[JSON](metadata-fuse-parent-mask-entry-notify-20261117.json)记录离线父 mask V2 修复：原 full helper/reverse 恢复 vendor 原文，六个 namespace 调用使用新 helper，避免普通 INVAL_ENTRY/DELETE 误保留父权限属性。联合结构旧预期失败/新通过、独立审阅与一次 C 模块构建及 26 项 ELF 检查通过；主树运行时未采用、模块未加载，没有 DAC/ACL、真实通知、性能或 XFS 达标结论。原普通 reverse 无缓存 child 的早退和 full helper 的版本/ACL边界保持，不称新增同步保证。

[命名修改预热与路径核对](metadata-mutation-timing-audit-20261117.md)及[JSON](metadata-mutation-timing-audit-20261117.json)修正 GOGC 对照的缓存时间范围：measure 重挂后、计时前两边均完整 scandir+lstat，已有命名空间经过相同预遍历；不能把重挂瞬间冷态外推到计时开始。GOGC 正式/准备/smoke 与通知帧正式 helper 均为 cwd=entries、root=.，没有计时内的绝对祖先链差异。只读复核既有输入，不重跑负载、不改历史 JSON 或性能数值；不声称物理缓存等价、全部命中或逐 inode 因果。

[GOGC100/200 元数据对照](metadata-gogc-screen-20261117.md)及[JSON](metadata-gogc-screen-20261117.json)记录同一ELF仅daemon阈值变化的完整108样本。CREATE P1/P16配对−3.56%/−3.08%、p95+5.09%/+5.20%未过采前门，配置拒绝，保留默认100/Green Tea。19工具资格和18 smoke分开，正式全清单/fsync/576身份与独立1520复算通过；保留准备解析失败、XFS缓存限制及模块瞬时SHA缺口，不称GC CPU归因、当前安装跑分或XFS达标。

[父目录权限缓存回归编译](metadata-fuse-parent-mask-dac-compile-20261116.md)及[JSON](metadata-fuse-parent-mask-dac-compile-20261116.json)记录实际SDK/AllowOther的未来三引擎51个child阶段和12次ACL拒绝检查，完成V3源码审查与唯一go test -c。保留准备目录冲突首失败与独立继续；1584文件/ELF/资源核对通过，但未运行test/init/credentials或加载模块，不代表DAC、ACL、性能或XFS达标。

[父目录属性通知候选离线准备](metadata-fuse-parent-mask-offline-20261116.md)及[JSON](metadata-fuse-parent-mask-offline-20261116.json)记录默认关闭的私有 mask 内核与 Go 接线：一次编译及 26 项 ELF 检查、限定 normal/race/vet/build 通过。保留汇总器误拒容器 PASS 的原失败，V3 明确复用首条并仅执行其余 11 条，候选无 skip、既有控制全通过。未来三引擎 12 叶 CREATE 窗口仅编译未运行，未加载或真实挂载，没有性能、DAC/ACL 或晚回复资格结论。

[FUSE 固定通知帧正式筛选](metadata-fuse-notify-frame-screen-20261116.md)及[JSON](metadata-fuse-notify-frame-screen-20261116.json)记录修复测试夹具后的新批次资格与完整108样本：CREATE P1配对−0.2413%（3/6胜）未过采前门，P16 +4.4939%（6/6）及其余四格正结果保留，整体拒绝、运行时未采用。组件176B/5alloc→0B/0alloc为明确复用的历史证据；新QA、432manifest/28,802,160字段行、正常重开和分阶段fsync独立绑定。保留外部用户挂载新增及背景负载限制，不声称全局mountinfo不变、GC归因、冷缓存同等或XFS达标；candidate/XFS配对仍18.68%–49.21%。

[独立 FUSE 基础模块离线构建](metadata-fuse-coexist-module-build-20261116.md)及[JSON](metadata-fuse-coexist-module-build-20261116.json)记录准确 vendor 副本的一次 make/modpost/链接成功、12对象及356个 undefined 匹配；注册改名和28个 export 删除经独立静态审。没有加载、Go 挂接或优化，模块缺 BTF/签名，不能据此声称运行并存、kernel故障隔离或性能收益；源包/devel与宿主终态不变。

[父属性晚回复测试的 EINTR 重试修复](metadata-parent-wire-retry-validation-20261116.md)及[JSON](metadata-parent-wire-retry-validation-20261116.json)保留 Mkdir-v2 的正常 Pebble 信息解析拒绝及离线复核、首次 Rmdir-v3 的受控反例；修复后逐 Raw 请求检查一次前置通知与 inner bridge 归属，普通/race 各12叶和全部挂载180叶通过，72窗口保留完整晚回复检查。36个负控窗口均观察旧租约，0无区分力；只改测试，不采用通知运行时，也不据受控 EINTR 归因原 QA 异常。

[FUSE 固定通知帧资格检查](metadata-fuse-notify-frame-qualification-20261116.md)及[JSON](metadata-fuse-notify-frame-qualification-20261116.json)保存真实 socket 组件 176B/5alloc→0B/0alloc 与首次挂载父目录计数断言失败；候选未合入，没有 FUSE/XFS 性能样本。保留全部 24 行、normal/race/编译范围、173 PASS/1 FAIL、旧输入/日志及终态；不将 RawConn 错误注入当实际 syscall 中断，不把可能的标准库 EINTR 重试认作原始故障根因。

[冷创建往返与父权限属性失效核验](metadata-create-roundtrip-source-20261116.md)及[JSON](metadata-create-roundtrip-source-20261116.json)将本机 AlmaLinux 211.73.1 对应官方源码与已有 24 个 CREATE 邻接计数窗口绑定；冷 d_in_lookup 先 LOOKUP、父权限字段全失效后的 GETATTR 链有源码支持，不作逐请求归因或提速预测。保留 dentry 完成、ENOSYS、EEXIST/准备错误优先序和新 mask 协议的未解边界；该报告的并存模块当时仅方案，后继离线构建另列，仍未加载，不能把改模块名当隔离或删除 fence/权限检查。

[FUSE EAGAIN 冷回调筛选](metadata-fuse-eagain-screen-20261116.md)及[JSON](metadata-fuse-eagain-screen-20261116.json)记录组件每次少2alloc，但正式108样本CREATE配对仅+0.916%/+0.418%（6/6、4/6胜），未过采前3%/5胜门，运行时及共同测试未合入。保留48行组件、QA/skip、432manifest/普通重开、全部配对/ROM/CV/p95/fsync及输入/资源终态；candidate/XFS仍19.03%–48.71%。9.83%仅后台marker，daemon CPU不含helper CPU、采集墙钟跨helper阶段；不将小对象减少当GC或XFS收益。

[base-padded FUSE/XFS 布局筛选](metadata-fuse-layout-screen-20261116.md)及[JSON](metadata-fuse-layout-screen-20261116.json)记录 108 个正式样本、216 个挂载代和 432 份 manifest：CREATE 局部约 +4.4%–+5.2%，UNLINK/RENAME 混合，base-padded 未采用；统一 inode component 未进 FUSE。保留 API、目录 fsync、普通 close/reopen、时间戳窗口、smoke 分离、GC/Green Tea 与 XFS 冷缓存限制，原始 report/audit/build ELF SHA 由报告索引。

[Namespace 统一 inode 与锁布局筛选](metadata-inode-record-screen-20261116.md)及[JSON](metadata-inode-record-screen-20261116.json)保留外部 V1/V2/V3 和四组 Williams component 对照：统一 inode retained 约减 24.7%，但读控制仍回退，所有运行时候选及共同测试均未合入，统一 inode 未进 FUSE。14 格中位数之比、逐 block 配对、CV、GC/retained 定义、真实地址模与独立复算分开记录；不能把内存减少、query NumGC 增量零或 padding 恢复解释为 GC CPU/单一 false-sharing 因果或 XFS 收益。base-padded 的独立 FUSE/XFS 筛选另行记录，不属于本轮 component 证据。

[独立 fixture 热 stat 复现](metadata-hot1024-fresh-validation-20261116.md)及[汇总](metadata-hot1024-fresh-validation-20261116.json)记录冻结 c0af2fa、P1/P16 各六对新树/新卷、完整预热和相同相对路径的24窗：FUSE/XFS 中位比92.69%/93.48%，仍未达标。正式逐项协议计数全零；另行 software CPU-clock 采样不是 PMU cycles，FUSE profile 外围1次LOOKUP和单窗归因限制必须保留。39代普通关闭及52份精确字段manifest通过；原始race工具时间晚于整组88.9秒，逐窗排除重叠，不删样补样，不称CPU独占或把约7%全部归因hooks。

[完整预热的本地 FUSE/XFS 对照](metadata-warm-matched-xfs-validation-20261116.md)及[汇总](metadata-warm-matched-xfs-validation-20261116.json)记录同盘、CPU8–15/GOMAX8、同动作完整预热和独立动作树的120个相对路径正式样本；进入各自fixture后10万文件热stat约为XFS的99%，小热集stat仍低约7%，热目录快约16%。另保留120个绝对路径对照，FUSE多一层祖先目录，不能将两组差异当产品提速。计时逐项协议计数为零，目录仍有OPENDIR；不能归因GC/Meta服务能力或外推冷态/远端。两组各有正常重挂804096字段校验，准备运行单列；通用runner可选relative路径不自动提供正式预热/交错。

[Go 1.26 Green Tea GC 对照](metadata-greentea-validation-20261116.md)保留旧 dirty 基线归因撤回和重新冻结源码的 48 次独立进程/卷、平衡配对实测：bbolt 20k P1/P16 吞吐中位 +3.36%/+16.40%，native 100k +17.11%/+10.94%。API 与目录 fsync 分开，MemoryStats 不能代替 GC CPU profile，不外推其他负载或 XFS 达标；旧 GOGC 短窗不作部署建议，运行时默认不变。

[Native 合批窗口验证](metadata-native-batch-window-validation-20261116.md)记录 100 µs→1 ms 的 6 对交错 fresh FUSE CREATE 对照；P1/P16 吞吐中位 +3.22%/+1.51%，确认边界和异步回调所有权不变，仍不是 XFS 达标证据。

[FUSE 通知状态热路径筛选](metadata-fuse-notify-status-validation-20261116.md)记录将 go-fuse 通知状态临时 map 改为 switch 的 6 轮交错 fresh 挂载对照；20k 单线程 CREATE wall 中位约改善 2.1%，通知 fence、同步写回和一致性边界不变。请求池化候选在独立配对中回退，未采用；这不是 XFS 达标证据。

[直接 FUSE I/O 验证](metadata-fuse-direct-io-validation-20261116.md)记录 go-fuse 热请求路径使用直接 `read`/`writev` 并以原子引用保护卸载的 6 对 20k fresh CREATE 对照；P1/P16 吞吐中位 +4.08%/+0.92%，保留 RawConn 的 passthrough/splice 路径和关闭生命周期，不代表 XFS 达标。

[native 不可变 value header 筛选](metadata-native-value-header-screen-20261116.md)保留固定三对96行及四进程连续覆盖；节点缩小但多回调 CREATE、重复覆盖和 Range 时间门失败，候选未采用/未进 FUSE。单根增加8N结构字节与N对象，快照释放正常，不能把部分 B/op 下降当产品收益。

[当前 native 自然 GC 归因](metadata-native-natural-create-profile-20261116.md)保留原版P1/P16各524288次create-close和三次自然allocs快照；GC/readRequest/prepareUpdates的CPU累计比例不能相加或当wall，已发布分配可能滞后两GC，尾窗总量不变不代表proto字节相同。无A/B、XFS或新运行时采用，V1工具源码重建缺口单列。

[大读缓冲新建诊断](metadata-fuse-readpool-allocation-diagnostic-20261116.md)记录四格各50k create-close、8代原始日志与独立审计；31/86/30/37次宽窗New只能说明重复申请，申请字节与混合MemoryStats窗口不同，不能推断精确占比、GC/P迁移原因或换池收益。首次挂载与重开计数分开，未做A/B/XFS或更改主线。

[native allocator 合并筛选](metadata-native-allocator-validation-20261116.md)分开保留V1分配门失败、V2组件通过及36 FUSE/18 XFS真实结果；CREATE P1/P16配对−0.0105%/−0.6416%，固定门失败未合入。RAM每callback少8alloc与WAL缩小不能外推FUSE收益，旧物理流benchmark verifier未适配的边界明确保留。

[FUSE 请求缓冲池筛选](metadata-fuse-readpool-screen-20261116.md)记录指针池消除局部24B/1alloc后的36个FUSE和18个同盘XFS短窗；重命名方向混合，候选未合入。保留writeback=false时cpfs sync的首次503失败及正式目录fsync/原卷重开边界，不把分配下降当吞吐或XFS达标。

[回复校验的首次填充对照](metadata-fuse-reply-validation-firstfill-20261116.md)用冻结源码和统一构建重测 24 个 fresh 首遍样本；每格实际执行 PLUS，`readdir`/`readdir-stat` 配对中位 −0.24%/+0.34%，均 3/6 胜，候选不采用。保留原始汇总断言失败及独立只读审计，不将其称为完整兼容性或 XFS 达标。

[READDIRPLUS 回复级属性租约校验筛选](metadata-fuse-reply-validation-screen-20261116.md)保留一次无效筛选及更正：初批基线误用候选 ELF；正确构建的交错热测又没有 READDIRPLUS 请求，不能据此判断候选收益。原始结果保留；独立重建的首次填充结果另列。

[FUSE 元数据引擎对照](metadata-fuse-engine-ab-validation-20261116.md)记录 bbolt/native/Pebble 在同一 100k 空文件目录上的 3 轮真实 FUSE A/B；`readdir` 中位分别为 400,480/403,341/398,633 项/s，`readdir-stat` 为 395,501/394,379/395,115，未形成稳定引擎优势，主线选择与持久化边界保持不变。

[FUSE 较低后台窗口筛选](metadata-fuse-background-lower-screen-20261116.md)记录 `MaxBackground` 128→64 的 6 轮真实回归；`readdir` 中位 `+0.23%`、`readdir-stat` `−0.28%`，候选已撤回，默认窗口保持128。

[FUSE `ExternalNodeID` 筛选](metadata-fuse-external-nodeid-screen-20261116.md)记录稳定 inode 直用 FUSE NodeID 的 6 轮目录和宽集查询 A/B；目录中位 `−0.01%/−0.46%`，`stat` P1/P16 `−1.02%/−0.92%`，`lookup` P1/P16 `+1.41%/−1.62%`，源码已撤回。

[批量 inode 锁组反向解锁筛选](metadata-fuse-batch-unlock-screen-20261116.md)记录 `RegisterLookupExistingBatch` 单次排序/反向解锁候选的 6 轮真实 FUSE A/B；`readdir`/`readdir-stat` 中位 `−0.46%/−0.04%`，源码已撤回，profile 中的 FUSE syscall 与 runtime 调度边界保持现状。

[FUSE 后台请求窗口筛选](metadata-fuse-background-window-screen-20261116.md)记录 `MaxBackground` 128→1024 的四轮真实回归：并发16 `stat` 中位 `−3.64%`、P1 `readdir-stat` `+2.74%`，候选撤回，默认请求窗口保持128。

[core `Attr` 分派筛选](metadata-core-attr-dispatch-screen-20261116.md)记录闭 regular inode 跳过 `currentAttr` 的真实回归：P1/P16 中位 `−0.46%/+2.22%`，各 3/6 胜，候选已撤回，写回/句柄/属性一致性边界不变。

[FUSE `PARALLEL_DIROPS` capability筛选](metadata-fuse-parallel-dirops-screen-20261116.md)记录只在独占缓存挂载声明并行目录操作的八轮真实回归：`readdir-stat` 中位 `+4.49%`，并发16随机 `stat` 中位 `−3.78%`，候选已撤回，普通共享挂载协商能力不变。

[目录页取消探针筛选](metadata-directory-context-probe-screen-20261116.md)记录缓存 `Done` 通道替代逐项 `Context.Err` 接口调用的两版六轮 fresh 结果；只保留属性页时 `readdir`/`readdir-stat` 中位 `−0.30%/+0.50%`、各 3/6 胜，源码已撤回，逐项取消语义不变。

[FUSE 目录句柄表无锁读取筛选](metadata-fuse-directory-table-screen-20261116.md)记录不可变原子快照替代 `rawFileSystem.mu` 读锁的六轮 fresh 负结果：`readdir`/`readdir-stat` 中位 `−1.93%/−0.96%`，均仅 2/6 胜，候选已撤回，生产句柄、NodeID、lookup/FORGET 与一致性边界不变。

[FUSE 回复传输候选筛选](metadata-fuse-reply-transport-screen-20261116.md)记录 iovec scratch 与固定 arity `writev` 的短、长窗口真实回归；长窗口分别回退 `readdir -4.18%/-0.09%`、`readdir-stat +3.57%/-3.09%`，未改 vendored go-fuse 主线。局部分配微基准不得外推为 FUSE/XFS 吞吐收益。

[当前独占 FUSE 缓存热路径复测](metadata-fuse-exclusive-current-validation-20261116.md)记录当前主线完整预热后的 XFS 对照：热 `readdir` 已超过 XFS，热 `readdir-stat` 仍约低 11%；逐项热查询无 READDIRPLUS/LOOKUP/GETATTR，仍有每遍一次 OPENDIR；剩余差距不能仅凭计数全部归因 FUSE VFS。首次填充与共享挂载继续分开记录。

[READDIRPLUS 批量 miss 回退优化](metadata-fuse-batch-nobyname-validation-20261116.md)记录批量登记返回成功后跳过重复按名称 miss 探测的 6 轮 fresh 对照；未登记项仍经过 `newChildState` 和普通注册回退，整体 XFS 差距仍需单独测量。

[空一致性缓存 wrapper 快路径筛选](metadata-fuse-coherence-nil-fastpath-screen-20261116.md)记录空 `metadataCache` 直通 wrapper 的跨操作负结果；独占缓存的 fence 与失败门禁保持完整。

[READDIRPLUS 批处理 scratch 验证](metadata-fuse-batch-scratch-validation-20261116.md)记录 bridge 对有界已有 dentry 批次使用栈上指针数组后的 0 B/op、0 allocs/op 结果和六轮 FUSE 对照；这是分配成本优化，整体 XFS 目标仍未达成。

[READDIRPLUS 批窗口筛选](metadata-fuse-batch-window-screen-20261116.md)记录将现有 24 项登记窗口扩大到 48 项的六轮负结果；更长的父子锁持有和排序时间超过了减少 bridge 调用的收益，产品仍使用 24 项。

[READDIRPLUS 批页指针筛选](metadata-fuse-batch-page-pointer-screen-20261116.md)记录批登记暂存属性页指针的六轮结果；页复用生命周期约束增加而收益不足，当前仍复制稳定的 `meta.Entry` 值。

[批处理后 FUSE profile](metadata-fuse-batch-profile-20261116.md)记录 2026-11-16 的最新批处理挂载 profile、reader=2/4 和 single-reader 诊断对照；当前主要剩余开销在协议读写与 runtime 调度，未据此改变默认并发或一致性策略。

[批处理父锁筛选](metadata-fuse-batch-parent-lock-screen-20261116.md)记录父锁保持候选的混合 FUSE 对照；identity map 二次查询的局部节省不足以覆盖额外锁状态分支，主线保留简单回退路径。

[批处理重复去重清理](metadata-fuse-batch-dedup-screen-20261116.md)记录 bridge 复用 `lockNodes` 的排序去重、删除重复 O(n²) pass 后的六轮对照；hard-link alias 和 FORGET 语义不变，收益有限且不代表 XFS 达标。

[批处理全 miss 快返](metadata-fuse-batch-allmiss-validation-20261116.md)记录无已有 child 候选时提前退出 identity 锁的首遍和重复遍历对照；新 child 仍走原登记路径，整体 XFS 目标仍未达成。

[CREATE 首句柄与新 inode 登记快路径](metadata-create-open-fastpath-validation-20261116.md)记录本地 CREATE 复用已返回 Entry、bridge `O_EXCL` KnownUnique 登记的三轮 fresh FUSE 对照；create P1/P16 中位分别 +3.17%/+1.63%，其余命名修改仅作控制，整体 XFS 目标仍未达成。

[元数据修改后续候选筛选](metadata-mutation-followup-screen-20261116.md)记录 bbolt 初始 mmap、CREATE 首句柄合并、独占 EntryTimeout、reader 与 LOOKUP 缓存的最新拒绝证据；高并发 EIO、租约失效和多轮稳定性门槛均保留，主线未采用这些候选，整体 XFS 目标仍未达成。

[Create 合并 RAM 发布筛选](metadata-create-publish-validation-20261116.md)记录单次发布新 inode/dentry 的端到端负结果；主线保留原两阶段发布以避免把 RAM 微基准外推到 FUSE 吞吐。

[bbolt 已有 bucket Put 快路径筛选](metadata-bbolt-put-bucket-validation-20261116.md)记录局部减少 `CreateBucketIfNotExists` 的负结果；真实 FUSE P1/P16 均回退，主线保留原 bucket 写入路径。

[Node 非目录回复属性拷贝筛选](metadata-node-reply-copy-validation-20261116.md)记录局部回复拷贝的跨操作负结果；只有已通过独立 chmod 门槛的 SetAttr 回复优化保留。

[bbolt collector 存储复用筛选](metadata-bbolt-collector-validation-20261116.md)记录固定 256 项收集存储及异步 timer 延迟创建的三轮 fresh FUSE 对照；微基准少 1 alloc/op，但 create P1/P16 与 rename P16 回退，未进入主线，整体 XFS 目标仍未达成。

[FUSE inode 生命周期筛选](metadata-fuse-inode-lifetime-screen-20261116.md)记录 `RememberInodes` 的三轮 100k fresh 目录对照：`readdir` 中位 −0.90%、`readdir-stat` −0.16%，未改变 bridge 引用和 FORGET 语义，也没有稳定端到端收益，候选未采用。

[FUSE identity entry 指针缓存](metadata-fuse-identity-entry-cache-validation-20261116.md)记录已有 child 路径缓存 `nodeEntry` 指针的六轮 fresh FUSE 对照：`readdir` 配对中位 +4.48%（5/6 胜），`readdir-stat` +2.55%（6/6 胜）；identity 锁、引用计数、替换和 FORGET 回归保留，整体 XFS 差距仍未消除。

[FUSE parent generation 筛选](metadata-fuse-parent-generation-screen-20261116.md)记录以父 `changeCounter` 省掉第二次 child map 查找的负结果：三轮 `readdir` 中位 −9.89%，`readdir-stat` −2.90%，并发 dentry 变化使候选频繁回退，未进入主线。

[FUSE 已有 child 登记顺序筛选](metadata-fuse-existing-child-order-screen-20261116.md)记录先 `newChildState` 再 `RegisterLookupExisting` 的两组六轮对照；`readdir-stat` 中位从 +3.26% 降到 +0.53%，未形成稳定收益，未采用。

[FUSE raw bridge 类型断言提升](metadata-fuse-raw-assert-hoist-validation-20261116.md)记录将四个 raw bridge 接口断言移到目录项循环外的两组六轮复测；第二组 `readdir`/`readdir-stat` 均 6/6 胜，中位 +4.48%/+4.24%，已进入主线，登记和 FORGET 语义不变。

该筛选还包含 bridge `AttrReady` 注册 API 的三轮 fresh 对照：`readdir` 约 `-0.20%`、`readdir-stat` 约 `+0.78%`，属性、lookup 引用和 FORGET 测试通过但收益不足，候选工作树未合入。

[FUSE reader 与 LOOKUP 缓存候选筛选](metadata-fuse-reader-cache-screen-20261115.md)记录 reader=1/2 及 epoch LOOKUP 缓存的真实筛选：reader=1 仅让 `readdir` +1.845%、`readdir-stat` +0.251%，LOOKUP 缓存初测回退，均未进入主线。

[READDIRPLUS 已有 child 按名称登记](metadata-existing-child-byname-validation-20261115.md)记录 bridge 合并父目录名称探测与已有 child lookup 登记的严格 6 轮 fresh A/B：`readdir` +0.323%、`readdir-stat` +2.184%，竞态和 FORGET 回退语义不变；这是小幅优化，整体仍未达到 XFS。

[目录页取消检查筛选](metadata-directory-context-cancellation-screen-20261115.md)记录每32项检查 context 的真实3对FUSE复测；RAM收益未传递到readdir-stat，候选未采用。

[FUSE 元数据后续候选筛选](metadata-fuse-followup-screen-20261115.md)记录直接 child 登记、预格式化 `EntryOut` 和父属性 snapshot 的真实 fresh A/B 与 race 范围；所有候选均因端到端收益不稳定而拒绝，不能写成已采用优化。

[bbolt 元数据合批窗口验证](metadata-batch-window-validation-20261115.md)记录当前默认异步 collector 的 1 ms 窗口：6 轮、每格 6 对的真实 FUSE 回归中 create/unlink/rename 的 P1/P16 吞吐中位为 +3.19%/+4.28%、+3.11%/+2.79%、+2.05%/+3.68%，各格 p95 中位下降；原始报告、二进制/helper SHA 和 `compactfs sync` 队列清零检查均保留。它不改变同步提交、RAM 发布或持久化确认边界，也不代表达到 XFS。

[命名空间修改路径对照](metadata-namespace-mutation-validation-20261115.md)记录同盘 fresh FUSE/XFS 的 create、unlink、rename、lookup 及 bbolt/FUSE profile；报告中的早期 bucket cache、FillPercent 和短 batch-window 筛选保留原始负结果，后续 1 ms 窗口的采用与实测见独立报告，当前差距仍不能写成整体 XFS 达标。

[OpenDir bridge inode 复用验证](metadata-opendir-bridge-reuse-validation-20261115.md)记录标准 go-fuse bridge 已由 `Node.OpendirHandle` 完成目录属性校验后，raw wrapper 直接复用 `ParentInode` 的 `StableAttr`；自定义 raw bridge 保留 GETATTR 回退。默认 kernel cache 的 fresh open/close 仅 +0.42%，关闭缓存 +4.89%，不外推为整体 FUSE/XFS 提升。

[READDIRPLUS 属性页复用验证](metadata-readdirplus-attribute-page-validation-20261115.md)记录普通 READDIR 继续使用紧凑名字页、PLUS 直接消费完整属性页的当前实现；同一 100k 卷 6 对 fresh FUSE 回归中 `readdir` +3.94%、`readdir-stat` +4.98%，逐项 Lookup 为零，child/lookup 引用与 FORGET 语义不变，整体仍未达到 XFS。

[READDIRPLUS 单链接 inode 登记快路径](metadata-readdirplus-single-link-validation-20261115.md)及[JSON](metadata-readdirplus-single-link-validation-20261115.json)记录普通文件 `Nlink==1` 首次 identity map 登记的真实 8 对回归：`readdir` 中位 **+6.28%**，`readdir-stat` **−0.24%**；父子检查、lookup/FORGET 和硬链接回归保留，整体仍未达到 XFS。

[READDIRPLUS child 索引容量提示验证](metadata-child-index-reserve-validation-20261115.md)及[JSON](metadata-child-index-reserve-validation-20261115.json)记录首次 PLUS 请求为 go-fuse 父 inode 预留 child slice/map 的真实 8 对回归：100k `readdir` 中位约 +5.27%，`readdir-stat` 约 +1.01%；提示仅影响分配，失败回到原路径，不代表 XFS 达标。

[FUSE目录项复用验证](metadata-direntry-reuse-validation-20261115.md)记录 `directoryHandle` 的 `DirEntry` 生命周期和局部分配收益；真实吞吐未形成稳定提升，不作为 XFS 达标证据。

[Link 闭文件属性快路径](metadata-link-fastpath-validation-20261115.md)及[JSON](metadata-link-fastpath-validation-20261115.json)记录 `Namespace.Link` 属性复用：core 微基准约减少 6.1%，staging/打开句柄仍合并 pending 状态；真实 FUSE hardlink AB 无稳定收益，不能写成 FUSE/XFS 达标。

[当前 FUSE 元数据瓶颈校准](metadata-fuse-bottleneck-validation-20261115.md)及[JSON](metadata-fuse-bottleneck-validation-20261115.json)绑定 `36f34e1` 和同卷 native/FUSE 100k 目录校准，保留逐项 Node/identity/lookup 引用的 pprof 归因、bridge wire 负结果及轻量 inode 负结果；下一项协议级批量方案仍是未验证计划，不得写成已采用。

[关闭句柄命名修改路径](metadata-mutation-openmap-validation-20261115.md)及[JSON](metadata-mutation-openmap-validation-20261115.json)记录 `mutateDentry` 在零 `metadataRefs`/零 `openHandleCount` 时跳过 `openMu` 的真实挂载对照：普通 rename 中位 −4.77%，unlink+create 持平；非零句柄、目录引用和同步边界继续走原路径。
[Lookup 关闭文件内联快路径](metadata-lookup-closed-fastpath-validation-20261115.md)及[JSON](metadata-lookup-closed-fastpath-validation-20261115.json)记录 `namespace.LookupAttr` 已有完整快照且无 staging/打开句柄时的 core `Lookup` 直接返回：RAM closed-file 中位数约减少21%，保持0分配；同一100k文件卷24次 fresh FUSE 交错中 `readdir` +0.17%、`readdir-stat` +1.09%，属于噪声范围。待写和打开句柄仍走 `currentAttr`，一致性、TTL、权限及确认边界不变，不宣称达到XFS。

[ReadDirectory 闭文件属性快路径](metadata-readdir-closed-fastpath-validation-20261115.md)及[JSON](metadata-readdir-closed-fastpath-validation-20261115.json)记录本地属性页在无 staging/打开句柄时跳过逐项 `currentAttr`：10,000 项 RAM 页微基准约减少31%，活动句柄仍保留 pending 大小/时间合并；该 core 优化没有改变 FUSE identity 登记，不能外推为 FUSE/XFS 达标。

[FUSE 元数据候选筛选](metadata-fuse-candidate-screen-20261115.md)及[JSON](metadata-fuse-candidate-screen-20261115.json)记录 exclusive 缓存、完整属性页、atomic NodeID、批量 identity、页放大和 READDIRPLUS_AUTO 的同卷负结果与工作负载取舍；所有未达稳定门槛的候选均已清理。

[同 inode rename no-op](metadata-rename-noop-validation-20261115.md)及[JSON](metadata-rename-noop-validation-20261115.json)记录目标已指向同 inode 时跳过 `WriteStamp` 的小范围优化：RAM 基准约减少16%，实际 hardlink/rename 回归通过；普通 rename、NOREPLACE、EXCHANGE和整体 XFS 目标不据此外推。

[默认属性视图快路径](metadata-permissions-fastpath-validation-20261115.md)及[JSON](metadata-permissions-fastpath-validation-20261115.json)记录默认无 mask/固定 UID/GID 时 `permissions.attr` 的分支短路：同一 100k 卷 12 次交错 fresh 挂载中 `readdir`/`readdir-stat` 中位分别 +3.39%/+3.24%，配置变换和语义回归通过。该结果不改变 READDIRPLUS 粒度，也不宣称达到 XFS。

[已有 child 引用登记快路径](metadata-existing-child-registration-validation-20261115.md)及[JSON](metadata-existing-child-registration-validation-20261115.json)记录 go-fuse 在 stable child 仍挂于同一父 inode 时只增加 lookup 引用的 8 次交错实测：`readdir` 中位 +4.70%、`readdir-stat` +7.12%，正确性通过但首遍和整体 XFS 差距仍保留。

[READDIRPLUS 已解析父节点快路径](metadata-known-parent-lookup-validation-20261115.md)及[JSON](metadata-known-parent-lookup-validation-20261115.json)记录 raw 目录句柄复用已解析父 inode、bridge 保留 child/lookup/FORGET 登记的 8 次 fresh 交错回归：中位 `readdir` +2.49%、`readdir-stat` +3.05%，低于强采用门槛但语义通过。

[关闭文件属性句柄计数快路径](metadata-open-handle-count-validation-20261115.md)及[JSON](metadata-open-handle-count-validation-20261115.json)记录 core `currentAttr` 绕过空 `openHandles` map 的原子计数优化：核心微基准约提升 11%–12%，fresh FUSE ABBA 仍为噪声范围，不宣称 FUSE/XFS 达标。

[独占挂载负 dentry 缓存](metadata-negative-cache-validation-20261115.md)记录 `ExclusiveMetadataCache` 的一小时 NegativeTimeout 真实回归：同一缺失路径 32 次 stat 从 32 次 Lookup 降为 1 次，创建后可见；普通/远端挂载仍保持严格零负缓存。

[FUSE 传输与 inode 分组优化](fuse-transport-validation-20261115.md)记录受控 go-fuse v2.12.1 快照对 `fuseFD` 两个读写回调和 `sortNodes` 的真实回归：保留 poller/EAGAIN/关闭及锁顺序语义，冷随机 stat 中位数约改善 11.6%，仍未达到 XFS；依赖替换和回退条件见报告。

[OpenDir 属性查询优化](metadata-opendir-attr-validation-20261115.md)记录 wrapper 复用 bridge 属性、移除第三次 Access.GetAttr 的语义回归和真实子目录打开对照；收益约1%且不改变确认/缓存边界，冷随机 stat 的 FUSE往返瓶颈仍未解决。

[ExternalNodeID 筛选](metadata-nodeid-external-validation-20261115.md)记录将 CPFS 稳定 inode 直接作为 go-fuse NodeID 的真实挂载对照：语义回归通过，但 10k 三轮与 100k fresh 目录的 default PLUS 差异均在噪声内，未进入运行时。

[READDIRPLUS 属性页提示筛选](metadata-readdirplus-hint-validation-20261115.md)及[JSON](metadata-readdirplus-hint-validation-20261115.json)记录一个未采用候选：修正普通挂载误启用 `FOPEN_CACHE_DIR` 后，100k目录三引擎默认PLUS约11.46s，基线约11.49s，差异在噪声内；提示和页stamp锁开销抵消逐项Lookup节省。私有 go-fuse 两节点锁 fork 约有8–10% default PLUS收益，但需维护外部依赖，未进入主线。

[FUSE目录 max_write 粒度诊断](metadata-readdir-maxwrite-diagnostic-20261115.md)及[JSON](metadata-readdir-maxwrite-diagnostic-20261115.json)排除将 `max_write` 提高到4MiB扩大首次 READDIRPLUS 请求：挂载仍为 `max_read=1048576`，100k目录仍4168个4096B请求；资格样本0.514789298s→0.539186446s，未采用运行时改动。

[FUSE目录页大小与 pprof 诊断](metadata-readdir-page-size-diagnostic-20261115.md)及[JSON](metadata-readdir-page-size-diagnostic-20261115.json)记录默认256与4096页的资格对照：4168个4096B PLUS请求不变，4096页样本约慢3.70%；5秒pprof显示主要栈在逐项bridge Lookup及addNewChild身份/引用登记，未采用页放大。

[首次目录请求阶段诊断](metadata-readdir-stages-diagnostic-20261115.md)及[JSON](metadata-readdir-stages-diagnostic-20261115.json)记录客户端getdents与daemon回调/write覆盖：正式两例总耗时531.363/533.098ms，回调241–248ms，write包装约9.9ms，未覆盖区间仍混合内核/调度/拷贝，不能称纯CPU或内核等待。完整100k/fresh/资源守卫和173675项复核通过；无匹配XFS、新候选或部署，历史QA失败与前置拒绝保留。

[目录请求粒度诊断](metadata-readdir-granularity-diagnostic-20261115.md)及[JSON](metadata-readdir-granularity-diagnostic-20261115.json)保留四种直接getdents缓冲：4KiB至1MiB均4168次4096B PLUS，扩大用户缓冲不能减少本机首次填充往返。与旧4169的差异是一次空EOF，十万文件和回复体完整；新工具、暖存储/fresh VFS及采后checker边界明确。普通/race、完整字段/8普通代及58569项复核通过，无新XFS、运行时采用或部署。

[Node身份快照筛选](metadata-node-identity-validation-20261115.md)及[JSON](metadata-node-identity-validation-20261115.json)保留24个fresh样本/12配对：Node逻辑体368→224B、每100k少约18MB累计分配，但Names/Info耗时中位仅改善2.067%/2.606%，均未过5%门，运行时及公开API变更未采用。普通/race、选定真实挂载、完整字段/48普通代和1627项复算通过；未测新XFS或部署，短窗与分配范围明确。

[首次大目录填充诊断](metadata-first-directory-fill-diagnostic-20261114.md)及[JSON](metadata-first-directory-fill-diagnostic-20261114.json)分列六基线、两回复和两CPU样本：100k条目每次4169个PLUS、独立GETATTR为0；保留逐回复直方图、普通重开与采集前失败。分配/注册仅作下一候选线索，无运行时采用、新XFS对照或部署；首次VFS填充与native预加载/暖存储、profile采样边界明确。

[Native批次context复用筛选](metadata-native-context-validation-20261114.md)及[JSON](metadata-native-context-validation-20261114.json)保留AB/BA全部32行、6400万正式API及128普通代；native四格约少16B/1alloc，但耗时改善1.2%–2.8%均未过3%组件门，bbolt hotP1控制也失败，候选未采用。共同context语义回归单独提交，普通/race、完整100k/fresh、3657项复算及资源守卫通过；不把小正值或分配下降当FUSE/XFS收益，无新产品或部署。

[当前Native属性准入分片筛选](metadata-native-attribute-stripe-validation-20261114.md)及[JSON](metadata-native-attribute-stripe-validation-20261114.json)保留固定S8全部5120万次chmod：三轴耗时门失败，仅wideP1小正，未进入确认或采用。累计mutex等待不当吞吐收益；单pair、旧bbolt负结果与无新XFS分开。原Release测试时序失败、独立测试修复及TMP守卫退出1/独立恢复均保留；主线无候选运行时或生产变化。

[Native锁争用诊断](metadata-mutex-validation-20261114.md)及[JSON](metadata-mutex-validation-20261114.json)记录两例真实FUSE共1280万次chmod、资格/独立差分与race验证。全局写锁的97–98%仅为差分mutex累计delay栈归属，不能当墙钟或预计收益；只支持另立当前native分片锁筛选，保留旧bbolt负结果。临时overlay/采集工具不进入主线，生产和确认边界未变。

[WAL重复修改诊断](metadata-wal-shape-validation-20261114.md)及[JSON](metadata-wal-shape-validation-20261114.json)记录四个既有shared卷的只读扫描，完整校验2560万次chmod与输入不变。三个轴在≤768操作距离内无重复，hot-P16仅部分存在机会；仅降低相同预算连续窗口合并的优先级，不泛化否定所有CIL，也不当作吞吐、回调/时间窗口或磁盘关键路径证据。无运行时、生产或确认边界变化。

[CPU角色分配筛选](metadata-cpu-role-validation-20261114.md)及[JSON](metadata-cpu-role-validation-20261114.json)保留资格Q4和固定S8全部四对：4+4分配的四个连续Sync耗时门均失败，前三API小幅正向、wideP16回退均记录，未采用。角色掩码用taskset及实际TID快照核验；同CPU并集不代表预留或单一原因，observer开销不扣除。主线运行时与生产未变，不将单pair、旧XFS或资格样本池化成采用结论。

[当前 native/XFS 连续同步对照](metadata-chmod-through-sync-validation-20261114.md)及[JSON](metadata-chmod-through-sync-validation-20261114.json)记录32个真实挂载样本、四轴16配对与2.048亿次成功chmod。API和立即终端Sync分列，native全元数据屏障与XFS逐target fsync调用成本不同；普通fresh不代替掉电验证，六个读计数不包含SETATTR。独立复算与资源守卫绑定原件，不将当前差距诊断称为候选提速或整体XFS达标；主线运行时和生产挂载未改。

[Native覆盖暂存复用筛选](metadata-native-overwrite-scratch-validation-20261114.md)及[JSON](metadata-native-overwrite-scratch-validation-20261114.json)记录writer独占capacity256的后续候选：四primary时间门均失败，hotP16分配门也失败，十控制通过；运行时未采用。保留112行/56配对、400000128次正式API与独立64M后验CPU诊断、资格和普通fresh代数，CPU累积调用权重不当锁等待/墙钟或FUSE提速。主线仅报告与索引，无候选产品、挂载、格式/同步边界或部署变化；诊断后资源守卫与随后baseline/XFS工具准备分开。

[Native有界覆盖发布筛选](metadata-native-overwrite-validation-20261114.md)及[JSON](metadata-native-overwrite-validation-20261114.json)保留真实100k Namespace的14格/112行/56配对。四primary的5%时间和−64B分配门全失败，bbolt/heldView/cycle十控制及每对/窗口通过，运行时未采用；主线仅共同事务回归和基准。分开384000096属性API、8000016cycles/16000032API、448普通代及资格/种子；ctime/root弱oracle、ViewExit黑盒范围、旧QA1空slice表示失败与新cohort归一修正均明确，不当作FUSE/XFS、RSS或部署收益。

[Native指针批次缓冲筛选](metadata-native-batch-buffer-validation-20261114.md)及[JSON](metadata-native-batch-buffer-validation-20261114.json)记录保留原channel/descriptor、仅复用collector的独立候选：native少17–18.5B/op但四格时间门全失败，运行时未采用。保留全部64行/128调用/32配对、首次成功QA、唯一独立重算和资源守卫；编译does-not-escape、逻辑2KiB与动态分配/RSS分开。主线Go与baseline一致，本步只查文档；无产品/FUSE/XFS/部署或整体目标达成。

[Native值队列筛选](metadata-native-value-queue-validation-20261114.md)及[JSON](metadata-native-value-queue-validation-20261114.json)保留完整100k Namespace真实队列/立即Sync的64行与32配对场景。Native每格−1alloc、B/op约−65.5至−67，但三个时间门失败，wide P16约3.56%正结果及四个bbolt控制完整保留；原pointer queue仍在主线。区分预期每engine额外固定28KiB/静态逃逸与动态分配、非RSS/非FUSE。共同真实批次回归不作内部done exactlyonce证明；Unix长路径与codec取消测试两次原QA失败、短TMP/独立testfix overlay恢复、最终主线QA和首次独立重算分别绑定。无产品构建、挂载、XFS、xfstests或部署，整体目标未达。

[属性编码与真实队列筛选](metadata-attributes-queue-validation-20261114.md)及[JSON](metadata-attributes-queue-validation-20261114.json)保留完整100k Namespace、native/bbolt和立即终端Sync的64行/全部32配对场景：八格耗时门全部失败，回调内编码未采用。主线仅增加共同契约、基准与默认skip的显式离线种子工具；区分256000064次正式含probe操作/256代、种子与资格代数、墙钟摊销与请求延迟/逐次fsync。V1短窗、原QA/取消测试及checker历史schema失败分别保留，新协议基于baseline时长修订不倒称预注册；独立有理数重算、最终主树普通/race/全仓/vet和资源守卫单独绑定。无新产品构建、挂载、XFS、xfstests或部署，整体目标未达。

[Native插入比较筛选](metadata-native-put-compare-validation-20261114.md)及[JSON](metadata-native-put-compare-validation-20261114.json)保留两函数单次比较的8进程96行与全部48配对；准备及完整流水线虽有小收益，四项采前耗时门失败，运行时未采用。双方共同二进制键/冻结回归、fresh汇编和普通/race资格分别绑定；RAM无队列/WAL/fsync/FUSE，不当XFS提速。parent尾守卫补足QA completed的范围，保留小回退和大正配对，整体目标未达。

[双 FD netpoll 筛选](metadata-fuse-clone-netpoll-validation-20261114.md)及[JSON](metadata-fuse-clone-netpoll-validation-20261114.json)保留官方/双阻塞/双非阻塞三组18窗、2880万成功和全部12配对；吞吐门失败，第三轮并发小正及混合CPU取舍仍保留，未采用外部fork。区分真实FD注册、已注册请求取消与未证的early跨FD时序；两次QA、测试清理修正、首资格非200失败和后续正常资格分别绑定。RAM无持久化或同轮XFS，不把Control/Read源码差异当已测因果，整体目标未达。

[Native 属性值所有权筛选](metadata-native-owned-value-validation-20261114.md)及[JSON](metadata-native-owned-value-validation-20261114.json)保留采前 cap128 长期保留风险与紧凑编码修订，以及实际12格/72行和三个耗时门槛失败。候选未构建产品或进入挂载，主线仅共同测试/基准；候选普通资格、最终主线全仓/race、既有运行时构建复用分别记录。容量参照不是 RSS，小 Namespace 流水线不是完整100k发布或纯chmod；无新XFS或整体达标结论。

[Setattr 可选字段筛选](metadata-setattr-fields-validation-20261114.md)及[JSON](metadata-setattr-fields-validation-20261114.json)保留原分配微基准、原生 screen 与同轮 XFS 正式对照；旧候选因端到端回退而拒绝。当前所有可选字段的分支取址优化及新的真实 FUSE 对照见[SetAttr 分支分配验证](metadata-setattr-branch-allocation-validation-20261116.md)，成功回复的局部属性视图原地变换见[SetAttr 回复属性视图验证](metadata-setattr-reply-copy-validation-20261116.md)；不把 callback 或回复局部收益直接外推为整体元数据吞吐，整体 XFS 目标仍未达。

[当前 native chmod 诊断](metadata-native-chmod-profile-20261114.md)及[JSON](metadata-native-chmod-profile-20261114.json)保留默认 helper 的一次 EINTR/未完成 cohort，以及独立 helper 运行时控制后的六窗3840万成功、12普通代和完整字段重开。Go资格按源码/ELF逐字相同复用，新Python20与q875/d910分开；CPU部分builder窗、sample权重、alloc/inuse及diff_base分母分别解释。原报告中的行级时间字段候选已由[SetAttr 分支分配验证](metadata-setattr-branch-allocation-validation-20261116.md)完成验证；两者的 API 边界和 XFS 对照不能混为一组。

[GETATTR 统一时钟验证](metadata-getattr-clock-validation-20261114.md)及[JSON](metadata-getattr-clock-validation-20261114.json)维护已采用的 R5 契约：具体 core CREATE 的 GETATTR parent stripe、8B 开始 clock、generic/active/最近修改时钟校验及永久耗尽回退；Lookup/PLUS、其他修改和必要 parent prefence 保留原规则。记录同轮 shared/split CREATE/XFS、完整同步重开及独立终态复核，逐对吞吐与不同 CPU 范围分开；R4 失败不改写，不称已部署、完整 xfstests 或整体 XFS 目标达成。

[CREATE属性租约范围筛选](metadata-getattr-scope-validation-20261114.md)及[JSON](metadata-getattr-scope-validation-20261114.json)保留八窗4194304次创建、16普通代及scoped具体core的真实late-wire回归。split两对吞吐+14.57%/+15.45%、GETATTR约减半，但shared首对−4.83%越过预定3%回退门槛，候选未采用、未补采或部署。全仓资格与历史codec失败分开，本轮无XFS，不称完整xfstests或整体目标达成。

[父目录布局对照](metadata-parent-geometry-diagnostic-20261114.md)及[JSON](metadata-parent-geometry-diagnostic-20261114.json)用同一helper固定16parents/shared与split，八窗2097152次创建、8普通native代及完整19目录同步重开。保留XFS四短窗及split6.665倍波动、mount atime差异、全部CPU/请求计数，布局同时改变cardinality/失效/锁与局部性；不作单锁因果、稳定差距或运行时采用，整体目标未达。

[CREATE客户端内核等待诊断](metadata-create-client-wait-diagnostic-20261114.md)及[JSON](metadata-create-client-wait-diagnostic-20261114.json)记录原运行时四窗524288次创建、8普通代及实际helper内核栈；P16父rwsem与FUSE等待、runtime空闲栈分开。保留采样扰动、ACK邻接宽窗、线程累计/抢占/窗外及未闭合边界、独立文本复算和解析更正；不当作纯锁睡眠、API比例、XFS对照或运行时采用，整体目标未达。

[CREATE前台等待诊断](metadata-create-wall-trace-diagnostic-20261114.md)及[JSON](metadata-create-wall-trace-diagnostic-20261114.json)记录现有机器四个固定短窗、131072次创建、8普通代和两份完整trace；同父目录CREATE最大在途1，daemon父锁/准入Waiting为0，不能归因尚未采样的kernel等待。保留49%–63% trace扰动、原始全量codec取消测试失败、相关普通/race资格、工具修正历史及独立全量复算。reply区间含Logf注释、Running不是CPU、nested不相加；没有新XFS、运行时采用或部署，整体目标未达。

[CREATE 可见 WAL 帧诊断](metadata-create-visible-wal-diagnostic-20261114.md)及[JSON](metadata-create-visible-wal-diagnostic-20261114.json)只读检查六份既有 baseline 日志，逐例896000次CREATE/DELETE及四Put完整覆盖；按目标帧加权的中位均为4次CREATE。保留零bin、两种singleton分母、全部直方图和每例2条format/put未知子集；v1/v2各20叶普通/race资格与排序夹具修正历史分开。只降低“主要缺少合批”假设优先级，不把原帧当完整prepare批次、等待或新吞吐证据；无产品、默认或部署变化，整体XFS目标未达。

[Handle 延迟清单验证](metadata-handle-lazy-validation-20261114.md)及[JSON](metadata-handle-lazy-validation-20261114.json)区分七项 RAM 生命周期筛选与18组36窗真实 FUSE/XFS：CREATE P1/P16 配对中位−4.63295%/−1.16241%，未通过采用门槛，运行时未合入，只保留共同基准。完整配对、写控制多一次分配、锁/指针失效所有权、普通关闭与同步重开分别记录；主线 QA 绑定原运行时，不称生产部署、完整 xfstests 或整体 XFS 目标达成。

[原帧内WAL合并](metadata-native-wal-coalescing-validation-20261113.md)及[JSON](metadata-native-wal-coalescing-validation-20261113.json)记录实际commitUpdates的12项RAM筛选：六个多回调CREATE编码字节减14%–39%，耗时均未达门槛，停止候选不运行FUSE/XFS矩阵。区分假Write/SyncNever与持久提交、B/op与WAL字节，保留72行/36配对和独立复算；主线仅新增共同基准，100叶普通/race、vet/build及运行时/生产守卫另证，不称整体XFS或完整xfstests达标。

[多回调提前复用](metadata-native-early-owner-validation-20261113.md)及[JSON](metadata-native-early-owner-validation-20261113.json)保留12项真实CREATE回调RAM筛选与共同N911360的18组36窗：准备时间下降不等于FUSE提速，CREATE P16配对中位+0.80%及UNLINK P16单对−6.91%未过门槛，运行时候选未采用。完整配对、CPU、36普通native代、全量字段/同步重开与源/生产守卫分别绑定；主线只增加基准和冻结/失败重试契约测试，原跨回调prefix策略测试保留，不声称XFS或完整xfstests达标。

[CREATE 分配归因](metadata-create-allocation-profile-20261113.md)及[配对 JSON](metadata-create-allocation-profile-20261113.json)记录干净7bf3、P16/262144次创建的同进程heap前后差分：默认采样、边界各一次forced GC，alloc与inuse分开。树节点self26.06%与描述符扩容6.85%不是可省比例或吞吐；两代普通关闭及完整重开、790绑定、工具准备与离线源查找修正保留，不称完整xfstests或XFS达标。

[父目录请求追踪](metadata-parent-request-trace-20261113.md)及[配对 JSON](metadata-parent-request-trace-20261113.json)记录 14841fb 产品不变的 SDK Debug 小样本：按协议 NodeID、Unique 和 API 单调时钟边界归属 GETATTR，区分协议 NodeID 与持久 inode；当前四窗全部指向修改父目录，不支持以收窄全局 stamp 解释此负载的主要请求。保留首版 CREATE 日志解析缺陷与离线修正，不把发出长 TTL 当作内核采纳，也不当吞吐、XFS 或完整 xfstests 证据。

[错误转换快路径验证](metadata-errno-fast-validation-20261113.md)及[配对 JSON](metadata-errno-fast-validation-20261113.json)维护已采用的 `RequestErrno` 契约：nil 返回成功，精确 `syscall.Errno` 直接返回，健康请求的 EINTR 仍转 EIO；wrapped/join/custom error 保留原 `errors.Is`/`errors.As` 优先级。RAM 转换的 CPU/分配收益与真实 FUSE 配对结果分开，完整回归、同步重开及生产守卫分别绑定；不把微基准收益当作吞吐增幅或整体 XFS 目标达成。

`metadata-current-create-profile-20261113.md/.json` 绑定干净628运行时P1/P16的1130496次CREATE诊断：perf三控制ACK为实测5字节，首个4字节假设失败保留；45s GoHTTP仍无启动ACK，API邻接/CPU分母与吞吐分开。记录成功typed Errno0走反射的下一步候选但未实现，801+2绑定、4普通代、完整重开和离线parser更正不作XFS/完整xfstests达标。

`metadata-sparse-links-v2-validation-20261113.md/.json` 记录promoted map优先构建的独立V2：RAM四别名中位−0.05097%过门槛，alias churn约+2%完整保留；全QA及普通/race88内核叶后执行共同N565248的18例36窗。P16创建+9.20554%不能覆盖P1配对中位−1.50557%及两负对，采用失败不改产品。区分12个C/B配对与18cases、组中位之比与配对中位、mixed/native与helper-only XFS CPU，保留源/日志/生产/普通关闭与旧未执行文件名补证，不声称XFS或完整xfstests达标。

`metadata-sparse-links-validation-20261113.md/.json` 保留仅promoted inode建reverse map的独立稀疏索引RAM负结果：两实际ELF、6进程42行；单名构建B/op约降99.9%、Namespace setup B/op降31%，但四别名配对中位耗时+9.31326%超过5%门槛，停止不构建产品、不执行准备的FUSE矩阵。记录计时外合法Nlink/完整Snapshot基准调整、12/662/90重叠测试范围、逐输入/日志及生产守卫；不与旧内联V1/V2样本混合，不当作RSS、真实吞吐或XFS达标。

`metadata-inode-links-v2-validation-20261113.md/.json` 保留独立V2的RAM资格、全量/实际内核回归与18例36窗真实创建/删除。RAM四别名中位+4.69544%通过5%门槛但单对+5.75577%及B/op+28.10%不省略；真实创建P1/P16配对中位−1.23848%/+4.55667%，逐对门槛失败未采用。区分组中位之比、配对中位、mixed CPU与XFS helper-only；保留561152共同N、独立校准、36普通native代、Info字段范围及两次离线检查形状误读，不将测试/日志/哈希核对混作完整xfstests或目标达成。

`metadata-inode-links-validation-20261113.md/.json` 保留单链接内联的失败RAM资格：同bench/两ELF/6进程42行，单链接B/op下降53–56%，但四别名构造三pair耗时均回退且中位+9.99909%超过5%，不采用、不执行准备的36窗FUSE矩阵。分清构造期分配/MemoryEngine setup与真实吞吐、组中位与配对中位、普通测试叶数不可重建及最终注释换行的源绑定；创建工具仅未构建准备稿，空目录预检修正不算已测试能力。

`metadata-warm-kernel-profile-20261113.md/.json` 记录冻结194/tool78的8窗cycles诊断：两新owned十万文件集、逐窗全量字段/Info预热、145464320次stat和51570个helper样本。保留env排除、event-period分母、FUSE self与inclusive union重叠、FP未解析/深度限制及一次离线CPU字段格式失败；零协议请求仍执行内核缓存hooks，不据此宣称函数主因、性能上限或当前HEAD吞吐达标。801+2绑定、22字段校验、3普通关闭代际与生产未变分别核对，不通过改权限/失效语义提速。

`fuse-child-ownership.md/.json` 维护 Node 返回权威结果、成功后的 child/lookup/FH 统一交官方bridge登记的职责；移除四次AddChild/两次RmChild，失败Create已发布的名字保留且不预装child。旧b387三引擎实际RED、候选普通/race与真实内核回归分别绑定；区分动态FORGET引用证明、普通清理及取消用例有意强卸，构建以源码/ELF哈希绑定、不冒称clean VCS stamp。无格式/同步边界变化，少簿记不预设真实吞吐收益。

`metadata-warm-read-validation-20261113.md/.json` 保存 runtime194/tool78 的36例同盘热读对照，hot1024复用100k基集、每窗全量字段校验与Info预热。保留一次12窗校准/四短窗及共同固定N、全部18配对、9native普通代/3fresh终验和3XFS新helper；stat协议增量零仅证明VFS命中，Names超过XFS不代表完整目标达成。新helper将路径拼接移出API、按worker汇总计数，本轮关闭逐项时钟；不与历史速率直接相减，mixed wholehelper CPU/HWM范围、首次访问缺口与生产未变分别记录。

`metadata-unlink-preparation-validation-20261113.md/.json` 保存预编码unlink微筛与18例同盘XFS：准备336→240B/5→3alloc不当完整事务或FUSE提速；P1/P16配对中位+0.0081%/+3.6673%但逐轮门槛失败不合入，XFS仍快2.68176/2.12050倍。保留首轮临时socket路径失败/短TMPDIR重跑、204内核叶、四短资格、24native代/六XFS新helper、150日志及1195+2绑定，mixed/helper-only CPU与VmHWM分列，不缩小完整读写目标。

`metadata-collector-runtime-diagnostic-20261113.md/.json` 保存同源Go1.26默认/nogreen编译配置的12例360万次真实删除：P1/P16配对中位+3.21%/+1.68%，逐轮门槛失败停止、不改默认。保留306个内核叶、四短资格、24代普通关闭/重开及全部配对；collector/span布局/队列/pacer合变不作GC单函数因果，mixed CPU与代际VmHWM分列，无同轮XFS或全矩阵达标。

`metadata-current-unlink-profile-20261113.md/.json` 保存当前928干净运行时P1/P16两份CPU/cycles诊断：60万单次删除、4代普通关闭及2次无reseed完整重开校验；原准备helper与增加采样旁路的不同ELF分开绑定。100ms非采样ACK，含observer/idle/异步及pprof尾部，不当完整API窗口或吞吐对照；累计栈、两attach进程cycles与off-CPU分母分开，futex不当Namespace阻塞、enqueue不当队列满。保留helper自有session清理边界与全部终值守卫，不称ServeDone、XFS达标或完整xfstests。

`metadata-fuse-getattr-reread-diagnostic-20261113.md/.json` 分开记录一次目录bridge重读的受控内核续租资格与自然P16请求数资格：四窗区分用户态TTL和kernel原attr_version，晚wire的M2额外GETATTR不能省略。自然AB/BA四卷131072次删除全部成功但两对GETATTR均未减少，停止且不改产品；71次稳定用户态TTL不当作71次内核续租。保留首轮Popen前fixture失败、accounting断言修复、目录fsync/重开及显式Servejoin，不当吞吐、XFS或完整xfstests。

`metadata-fuse-memory-engine-diagnostic-20261113.md/.json` 保存同外部ELF的native/现有MemoryEngine十二例：360万成功删除、六配对全负，P1/P16中位−5.55%/−4.10%；12主代Wait+ServeDone+同engine核对与6native stockWait+进程wait0重开分开。不将同步map/异步queue+AVL+WAL合变算纯磁盘、Memory当持久替代或aggregate GETATTR当NodeID归因；保留首失未知exitcode/后继四资格，全部不混正式分母。

`metadata-fuse-trygetattr-diagnostic-20261113.md/.json` 保存外部显式Try契约资格及自然热窗探针：2600次forced目录stat全成功但Try增量为0，窗口前命中不混入热窗；停止候选、不跑正式性能、不改产品或reader预算。普通/race早于最终只读统计整理、真实busy-INTR仅编译未执行与socketpair覆盖分列，不当吞吐、XFS或完整依赖回归。

`metadata-kernel-cache.md` 区分存储读取中的 epoch 门控与 raw TTL 校验完成后的传输延迟；`metadata_parent_wire_linux_test.go` 的三引擎 mkdir/rmdir 负控只屏蔽 parent 通知，保留 epoch，本机 6.12 实际观察旧 Nlink 租约，未来内核独立修复可记探针无区分力；不将正确性回归当吞吐或持久化结果。

`metadata-fuse-gmax-real-validation-20261113.md/.json` 保存同928干净ELF的daemon4/8真实卷18行、540万成功删除和全部配对/CPU/XFS；P1/P16中位−5.09686%/−8.66547%，不改默认或追参。159次四字节自有child只读runtime观察在整个helper之外，maxReaders4/8仅源码配置非实测goroutine数；旧污染RAM仅加后继链接，不改JSON/数字，不混入本轮分母或泛化数据压缩性能。

`metadata-native-lastput-validation-20261113.md/.json` 分开保存V1含内部立即模式的十组准备微筛与V2总延迟Put的18例真实删除；保留单callback+48B、不同key组回退及离线格式化错误。V2六项资格通过但真实P1/P16仅−0.08520%/+0.86552%且轮次混合，未达采用门槛，不改主线；13代正常退出/777绑定、目录fsync/重开和混合CPU范围分别记录，XFS仍快约2.65798/2.17303倍，不称性能达标。

`metadata-fuse-inline-reader-validation-20261113.md/.json` 保存相同NodeFS/ramNode下删除备用reader的12行、600万成功修改及全部配对/CPU；P1+7.10%、P16−29.24%未达门槛，不引入产品。读者/handler并行/缓冲预留合变不作纯goroutine成本归因，阻塞handler不能及时读取取消或NotifyReply是独立采用障碍；正常Serve/join不冒充完整中断/payload或产品回归，无同轮XFS或上限结论。

`metadata-fuse-direct-raw-validation-20261113.md/.json` 保存固定RAM树NodeFS/directRaw的12行、670万成功修改、全部CPU/配对及25项绑定；P1/P16仅+0.09%/+2.28%配对中位，未达门槛不改产品bridge。布局/派发合变不作单锁归因；KernelSettings仅offered、AllowOther门禁非DAC、unit plain/PLUS非内核opcode逐次观测，早期编译适配错误不是运行样本。正常Serve/join不扩大到动态回收/产品/XFS/上限结论。

`metadata-fuse-netpoll-validation-20261113.md/.json` 保存官方stock与外部runtime-netpoll的12行、全部吞吐/CPU配对和NB+epoll实证；P1/P16全轮回退，拒绝fork且不引入产品。6正式+2smoke正常Serve/join不冒充payload/splice/interrupt或产品全回归；两类CPU窗口分开，不把read锁归因为实测原因，不混入前GMAX污染或XFS上限结论。

`metadata-fuse-gmax-exploration-20261113.md/.json` 保存24个RAM GMAX观察样本、全部配对/CPU和污染actor宽时间界；整组受污染探索，不从第三轮单独挑干净结果，不据此宣称稳定收益或无收益、调整产品默认或改变XFS边界。maxReaders配置2/2/4/8与实测goroutine数分开，8个smoke只证明功能，netpoll另轴不混合。

`metadata-native-prepare-validation-20261113.md/.json` 分开保存十组准备微基准的六进程结果与同盘18例真实删除；候选是冻结25be加补丁，不冒称测量时已为干净release。保留全部逐轮配对、同步单Put回退1.51%、真实FUSE近零且混合符号、XFS仍快2.70/2.32倍。目录fsync/重开与API计时、13代正常退出/780绑定分别核对，不把准备分配下降写成端到端提速或目标达成。

`metadata-native-replay-validation-20261113.md/.json` 记录同一1.58GB既有WAL的六进程暖态OpenNative对照及完整KV/WAL校验，32.71→13.81秒只指含原fsync/init的Open。绑定局部私有回放owner、13新叶、root六项检查及32项独立审查；微基准未运行、RSS为进程高水位、无CLI/FUSE/XFS/cold-cache计时，不将恢复收益算成日常修改吞吐。

`metadata-typed-unlink-performance-20261113.md/.json` 保存干净929/8fdd同盘18例及独立parent NodeID诊断。原17例后启动超时与仅续未执行第18例分列，13代exit0和1代未知wait状态不混；保留P1回退/P16收益、配对与组中位数差异、两次早期失败、helper-only asyncpreemptoff、真实目录fsync与重开边界。NodeID不当CPU归因，不称整体XFS达标；CPU/profile和启动回放对照另行绑定，不合并样本。

`metadata-typed-unlink.md` 维护单一 Access.Unlink 的 Any/NonDirectory/Directory 约束、Namespace 最终原子重验及 core/server 在 history/drain/CloseLocal 前的类型拒绝；FUSE 省一次外层 Lookup，保留服务端必要查询。files11/12、Afero Any、blk无路径删除及持久性边界分开，不以 RPC 减少预设吞吐收益。

`metadata-typed-unlink-validation-20261113.md/.json` 绑定三引擎类型/owner/history边界、真实签名WS单次RPC、两种外部断言RED及最终full/race/八组内核回归；保留首次只读Stat EINTR失败和有限重试、测试join清理修复。70通过事件含父组，不冒充70独立叶子或完整xfstests，吞吐另测。

`metadata-fuse-clone-validation-20261113.md/.json` 保存外部多FD原型32正式样本及512次内核小验证。区分官方与patched单FD控制、配对比值与组中位数比；P16四FD仅约0.8%配对收益且有反向轮次，未采用fork。额外六次SETATTR原因未知，RAM无持久化、本轮无XFS，普通卸载/进程退出不冒充Serve回调或完整中断/splice验证。

`metadata-native-ownership-validation-20261113.md/.json` 记录 native 私有节点复用的32个四轮真实 chmod 样本、713项独立审计与负面筛选。保留小事务微回退、真实批次远小于256、P1持平、P16约4%及与XFS仍差6.17/11.19倍；普通接受/目录Sync/CPU观察边界分开，额外386两版共同失败不称通过。

`metadata-fuse-poll-validation-20261113.md/.json` 记录外部稳定Go-FUSE轮询原型的24正式与10smoke；P1波动且CPU成本大增、P16回退，未进入产品。保留stock/poll0/poll20区别、RUSAGE_SELF计量边界与空闲唤醒代价，不将默认禁用smoke说成正式第五条件。

`metadata-gofuse-validation-20261113.md/.json` 保存官方依赖候选的 Err-only/显式 Done 两组各12样本；Done组P16回退，主线保留v2.12.1。不得将跨54提交的RAM变化归因单点fdCall，也不把未迁移/构建失败的产品说成完成新版回归。

`metadata-fuse-cost-validation-20261113.md/.json` 记录属性共享锁候选三轮回退并撤回，以及独立最小 RAM FUSE/XFS 的 12 个参照样本。RAM 无持久化，不能称同语义替代、数学上限或用于跨轮精确拆分引擎成本；候选检查、保留主线和待测传输方案必须分开。

`metadata-closed-setattr.md` 维护无history/staging/Size且共享Handle完全缺席时的直接属性更新、固定inode门禁与Open排序、碰撞反压及原有错误/同步边界。不能将瞬时nil或refs0视为可绕过flush的证明；不把避免448B句柄分配推算为真实FUSE吞吐收益。

`metadata-fastgate-validation-20261113.md/.json` 绑定干净6c1ecaa与741的同卷十万文件30样本、2600万API操作及四份独立新daemon profile；保留Open固定成本、held短样本回退、4次只读statx重试、off的TTL额外RPC及未达到XFS的差距。36新叶及80缓存叶不称全套xfstests，未实施的Namespace分片候选不混入实测。

`metadata-create.md` 记录创建专用事务的编码所有权、allocator 高水位、原子发布和失败边界；包内事务测试及 RAM 微基准不等同于真实 FUSE 或 XFS 性能结论。

`metadata-kernel-cache.md` 记录CLI独占本地、无history/staging/direct的内核缓存资格、修改前属性版本失效及epoch重叠回复TTL0；不把它写成跨导出或分布式协议，也不将延长TTL等同允许陈旧。性能须区分完整预热、首次填充和修改。

`metadata-kernel-cache-validation-20261113.md/.json` 绑定干净 b14a15e、132 个三轮正式样本与三引擎 84 个轻量上游 PASS；保留修改回退、短名字样本及另加长控制、首次冷态不可比和 cache-off 工作集混杂。零 RPC 的热 stat 是内核命中吞吐，不能称 daemon QPS 或整体达到 XFS；不改写外部已封报告和历史 JSON。

`metadata-setattr-validation-20261113.md/.json` 绑定干净 c4e7e5f 的具体 core 通知精简、24 个真实内核场景及同卷十万项长窗口30样本；保留off回退、1秒TTL长窗额外LOOKUP、旧工具statx EINTR失败与新只读有界重试。API接受与重开/同步分开，不能称逐文件持久吞吐，也不将较早b14的84项结果写成新源码已重跑。

`metadata-interval-validation-20261113.md/.json` 绑定同快照三轮包装层基准与独立rate1分配profile：启用区间16B/1alloc变零，disabled约+2.7ns回退保留。源码和实际内核/race/full检查分别绑定，不将mock的约42%延迟下降写成FUSE吞吐或XFS达标。

`metadata-client-cache.md` 记录实际挂载进程 RAM 缓存、共享CLI/TOML、无ACK失效和有界陈旧边界；不能写成默认强一致缓存或完整core pending事件流。[远端 FUSE 租约实测](metadata-remote-fuse-lease-validation-20261116.md)补充显式正 TTL 的真实挂载吞吐和最长旧属性窗口。`metadata-design.md`/`metadata-changes.md` 与当前网络消费者同步，历史报告保留原结论和版本。

- metadata-changes.md 与 metadata-changes-validation-20261112.json 说明 Namespace opt-in RAM journal/cursor、原子属性快照、固定记录/名字上限及 RESET。只覆盖成功 Namespace publication，journal基础与后续files网络消费者分开；完整core pending属性事件仍未实现，显式客户端缓存允许有界陈旧，默认权威查询和确认边界保持原状。保留旧 feature 基线 mmap 夹具阻塞的额外 mounted FAIL，不以普通 race 通过代替挂载验证。

- history-performance-20261105.md/.json 保存 journal 各提交、旧版隔离控制、最新版路径/时间回滚、随机数据和分配/GC。记录同一负载的首轮与去重中位数，Write 和 backend 完成分开；确认策略变化不能冒充同持久性提速，不承诺所有场景 30 倍。二进制构建戳和 runner 的源码工作树戳分别保留。

继承[根开发约定](../AGENTS.md)。目录与依赖的简要入口为 [layout.md](layout.md)。

## 架构与开发思路

- writeback-cancellation-validation-20261112.md/.json 记录 raw 准入取消后恢复可重试内存、旧同步等待者必须失败、真实后台失败仍保留 raw，以及当前请求取消/内部 EINTR 的 FUSE 区分。确定性复现和随机挂起分别描述，不当作吞吐测量。

- fuse-mmap-validation-20261112.md/.json 保存本地 DIRECT_IO 共享 mmap 的旧源码 ENODEV、两引擎读写一致性与重开证据；fuse-mmap-fixture-validation-20261112.json 追加客户端/服务分进程、重复 race 与真实阻塞页故障取消收尾的证据，保留初版夹具随机卡住的限制。内核能力协商不等于远端缓存一致性或 mmap 时间戳用例已通过。

- xfstests-scope-audit-20261112.json 记录新增 11 例 TEST_DIR 用例的源码摘要、资源与前置条件；26 例白名单是已审查运行范围，不是通过报告。缺失能力、设备策略和高负载排除项保持显式。

- fuse-lookup-performance-20261112.md/.json 记录共享 Lookup 返回 pending 属性、FUSE 去掉第二次 GetAttr，以及旧源码确定失败、真实签名 WS 请求计数和两引擎原已通过七例的重跑；减少RPC不等于已测吞吐提升，也不代表全部 xfstests 通过。
- lookup-ram-performance-20261112.md/.json 记录同一有界属性快照的复用、原有pending时间合并与stagedFiles读锁；三轮交错A/B只测closed file/directory/65536-hole的RAM查询。保留并行样本波动和0分配，不将微基准ns/op当作FUSE请求延迟、存储吞吐或文件大小相关收益。

- metadata-design.md 定义 Meta 专注命名空间与文件语义的目标及当前差距；客户端指FUSE挂载进程，Meta RAM索引与计划中的客户端副本区分，异步失效不参与写ACK。direct 默认路径、服务全局锁、完整版本 hash、去重/CDC 校验和转发职责以源码为准。计划拆锁不能删除 Gate/校验或提前确认，当前能力与待补边界分别核对，不把目标图当作已实现能力。

- openfile-metadata-performance-20261111.md/.json 记录 SDK OpenFile 去掉 manifest 复制的独立三轮纯 RAM A/B；明确 FUSE OpenData 原本不走该路径，不换算为文件系统吞吐。保留原始报告/源码/二进制摘要、别名生命周期和完整引用校验。

- metadata-reader-progress-20261111.md/.json 记录三条增量更新等待时释放 RAM 锁、ClearChunks 修改门禁及满 512 队列的读进展验证。50ms 是注入停顿，不作业务吞吐或瓶颈占比；保留回滚、取消、打洞/CAS和两引擎关闭重开证据。

- metadata-modify-progress-20261111.json 对应同一说明的后续 Modify 修复，保留旧实现真实满队列超时、独立补丁、callback/后续写者隔离及主树复验；不能把测试超时阈值当正常延迟，或声称已拆开 files.Server 全局控制锁。

- xfstests-metadata.md 与 xfstests-metadata-validation-20261111.json 记录独立 SDK plain-FUSE helper、上游测试白名单和逐例隔离；验证报告保留真实 FAIL、NOTRUN 与早期 harness 错误，不把小型兼容测试称作全套认证或性能测量。原生引擎与源码/二进制 SHA 绑定，打开删除、时间戳、点目录项等差异必须明确。

- xfstests-directory-validation-20261111.json 保留虚拟目录项修复后的两引擎原 15 例与 race 002/471；471 由 FAIL 转 PASS，剩余 035/221/236/309 仍失败。保留旧基线，不能以部分通过宣称本地语义已完整实现；点项不写入元数据，不增加 Lookup 引用。

- storage-bottleneck-diagnosis.md 与 storage-bottleneck-diagnosis-smoke-20261111.json 说明追加重放的五路径矩阵、同步/错位敏感性和已知业务差异；小验证与正式吞吐分开，profile 独立重放，不用调用时间之和当 wall 占比，不将全机 diskstats 或同进程 FUSE CPU 误归单个服务。实际同步批次未知时明确保留限制。

- metadata-update-performance-20261111.md/.json 记录默认非 raw 写路径复用单 chunk 更新、属性专用事务及三轮大 manifest 微基准；保留旧源码独立二进制与新源码覆盖 SHA、async accept + Barrier/SyncNever 的边界，不把分配/延迟变化换算成端到端吞吐。清理阶段 profile 与业务写阶段明确区分。

- xfs-spdk-final-comparison-20261111.md/.json 记录同五盘、同Go/Array的最终三轮XFS/SPDK取舍和Local部署；保留SPDK对象读优势、固定先后顺序、全部校验/失败尝试、CPU范围和tmpfs基准与持久spool生产配置的差别。原始历史JSON不改，删除前源码从本地git访问。

- 当前对象阵列通过 Local/S3/Memory 叶工作；XFS 是 Local 使用的文件系统，不增加独立 backend 类型。setup、block、storage-arrays 与当前 CLI/TOML 保持一致，不保留已移除的 SPDK 使用入口。
- storage-arrays、setup、block 和 fs/option 指导统一 StatFSMode / --statfs-mode / storage.statfs_mode（blk 为 block.storage）：默认 logical，可选 physical。区分独立 quota、无 quota 的动态逻辑总量与真实物理池；未知容量不虚报、错误传递。该显示选择不改变配额准入、NBD 几何、卷格式或同步边界，远程尚无容量 RPC。
- spdk-array-raid0-performance-20261111.md/.json 记录相同 Array 连接五个 Local/XFS 或五个独立单盘 SPDK store 的三轮对照；FUSE spool 同为 tmpfs、对象主组同为 /data1，另列敏感性。保留各盘 RPC、完整校验与正常重启、FUSE/sidecar CPU/RSS/hugetlb 以及部署恢复证据；不同构建的算法审计不称同二进制 A/B，整对象工具 CPU 不虚拆读写，不以相同 Array 推导纯 NVMe 驱动差值。
- spdk-array-optimization-20261111.md/.json 记录仅替换原生服务、固定 Go/Array/五个 store UUID 的三轮 A/B、B/A、A/B。分开单步诊断、独立 Go profile 和正式中位数；保留全部校验、逐盘 bdev 请求、故障 drain、实际 SDK/race、恢复部署与二进制摘要。组中位数比值不称配对收益，busy-poll CPU、生命周期 RSS、hugetlb 和物理命令分开；旧 Local 只作历史参照，不使用有分母错误的 recovery 辅助 CPU。

- 当前默认部署入口weighted-deployment.md：typed MetaServer/AuthServer组装独立固定成员加权Raft，未配成员加入自身；weight改变票份额，priority仅影响等待。Gateway按Consensus.Generation/Term路由、物理路径经owner转发，region只作网络标签。WAL不自动压缩，显式 admin-only 前缀回收默认关闭；在线票权变更未实现，Raft在线GC拒启。两物理机仅Gateway公开的证据在weighted-crosshost-validation-20261109.md，不以功能短测宣称峰值。

- metadata-timestamps-validation-20261112.md/.json 记录三种独立时间、noatime、运行期写票据及 schema/history/journal/复制版本变化；保留双引擎 26 例的 FAIL/NOTRUN 和首次挂载 race 失败，后继孤儿、符号链接、设备能力的结果另行绑定源码，不称全套 xfstests 或吞吐测量。
- 用户操作说明写在对应主题文档，代码导航、分层依赖与流程维护在 `codemap/`；避免复制大段地图形成不同版本。
- setup/format/metadata/history 说明 Unix 路径 socket 与 FIFO 的节点元数据支持：仅当前主机、同一挂载视图的内核 IPC，复制和恢复只保留路径/属性，不恢复监听、连接或消息；设备节点只持久类型/rdev，实际设备由挂载客户端内核处理，默认nodev、显式allow_dev放行；symlink 的跨层契约和访问根边界见 setup/format 与 Afero README。未知 kind 与带数据的特殊节点必须拒绝，不将 FUSE 支持写成 Afero 普通文件流或跨主机转发能力。
- 硬链接说明以生产 Namespace 的完整 Dentries、共享 inode 与派生 Nlink 为准；区分 FUSE ln、具体 Afero FS.Link 和共享 Access 路径操作，不将 afero.Linker 当硬链接接口。元数据备份保留链接拓扑，按路径文件历史恢复新 inode，不声称树级原子恢复或完整 unlink-open；不改写原型及历史实测报告。
- fs/stat拥有显式Unix HTTP/pprof服务，core只保留统计与有界日志；SDK用Listen/Close，本地mount/blk由storage.Export组装，FUSE Mount不隐式监听。诊断借用引擎，必须先cancel/join全部诊断请求再关存储；Access不强制诊断或FUSE计数方法。layout和structure-review维护当前API边界，验证报告由实际结果另行记录。
- core-boundaries-validation-20261110.md/.json记录诊断生命周期拆分、只读状态索引与删除配额修复；保留旧产品确定失败、最终干净二进制的FUSE/NBD读回、全量/race及源码hash，不把状态数减少换算成吞吐或RSS结论。
- 集群组件当前统一在 fs/cluster/{auth,authority,placement,files,backup,data,gateway}；父包保留基础协议且不回导子包。迁移只改公开Go路径和包名，不推导wire/持久格式或性能变化；历史JSON不改，历史MD保留原快照包名，只修live源码链接/当前复现命令。
- structure-review-20261110.md记录源码版本、实际导入问题和已落地的utils/raft、fs/replica、顶级conf和逐命令cmd子包；初始审查、提交快照与当前实现明确区分。layout.md 和 codemap 继续反映当前结构，不能提前画成目标架构；结构整理不改写历史验证证据或声称吞吐提升。
- structure-validation-20261110.md/.json记录职责拆分后的全量/race、依赖隔离与两机仅Gateway公开的实际回归；保留首次瞬态失败及测试fixture修正，绑定干净提交、源码清单和二进制hash，不将功能计时解释为吞吐提升。
- command-layout-validation-20261110.md/.json记录顶级conf、21个逐命令包、全量/race与真实进程/FUSE/两机回归；明确初次opt-in夹具失败、后继控制面测试范围和干净提交构建，不改写旧报告。
- cluster-layout-validation-20261110.md/.json记录七个分布式包归入fs/cluster后的声明/依赖审计、全量/race、旧Auth持久数据和两机故障恢复；明确Gob具体类型描述及文档注释造成的清单差异，core继续只负责文件引擎，不以包迁移声明吞吐变化。
- distributed-design.md 保存 Gateway/Auth/Meta/Data/Compress 最初多机提案；当前部署以 weighted-deployment.md 和源码为准。namespace、持久 placement、Registry 和 Data 本地位置分别描述，地址变更不改文件引用/归属。Meta/Auth 各自使用固定成员加权 Raft；独立备份区分元数据与完整灾备，离线新组恢复更新 incarnation 并确认 Data 门禁。Meta 发布布局与有界计划，Data 本机准入；身份先于去重、授权/在途读撤销、确认前缀和故障验收必须明确，规划接口必须标记未实现。
- 分布式认证使用每身份独立离线 AK/SK、WebSocket AUTH 和小型控制完整请求/响应的 HMAC-SHA256，覆盖 request ID、序号及 Watch streamID。独立Auth负责身份和STS，网关发现服务，Meta保留持久门禁与Registry；兼容部署仍可内置Auth。MetaPlan 随附每目标节点一组临时 AK/SK、SecurityToken 和期限，在有效期及计划范围内批次复用；目标节点本地验 HMAC、范围及代数并有界缓存，不逐 chunk 查询 Auth。按身份/节点/用途/代数隔离密钥，临时 SK 不具备签票权；临时凭据允许在可信内网明文分发，不引入 AEAD 或复杂公网防御，不承诺保密。认证缓存不替代版本/租约及持久性边界；恢复和撤权仍须 Data 实际确认。
- 首版分布式传输面向可信主机/可信存储内网：标准 net/http 单明文端口承载 WebSocket 控制 RPC 和原始 HTTP body，控制与数据资源有界。Gateway 转发控制 WS 和数据 body，持久化peers但不持长期客户端 SK、namespace 或签票权；Nginx 是唯一公网 TLS 入口，Meta 仅内网服务且默认开启 forward。客户端 `data-route=direct|proxy`，proxy 经接入入口 Gateway 或 Meta 中转；direct 使用同一 Data 的内网 IP:port 与 `--public-domain` 公布的完整 public URL。双入口写入前有界签名 HEAD 探测并缓存；读取只竞速同节点两入口，采用先返回合法响应头的一方、取消另一方，完整 XXH3-128 验证后交付；写入 body 不竞速或自动重放。bulk 只用现有 XXH3-128 校验原文/编码表示，不新增整份 SHA-256、逐帧 MAC、应用 TLS 或证书；HMAC 认证描述不提供 bulk 抗恶意篡改或保密。记录路由、超时/取消、连接回收及端到端持久吞吐，不把去掉 TLS 或入口竞速当作已证明加速。
- Markdown 说明测试条件、结论和复现命令，配对 JSON 保留原始测量值、路径及版本。
- 包重命名可以更新当前复现命令；不要重写历史 JSON、旧二进制版本或原始指标以迎合当前结构。
- 性能结果注明 MiB/s 或 MB/s、数据集大小/可压缩性、缓存状态、同步边界和后台是否排空。
- [performance.md](performance.md) 是元数据、数据 I/O 与编解码的汇总入口，引用对应日期报告和原始 JSON；汇总不表示当前 HEAD 全量重测，不把独立原型数字归到生产引擎。
- spdk-archive.md 保存已移除实现的本地 git 历史访问方法和七组报告索引，不假设本地 revision 已 push。历史 Markdown 保留数字、版本和命令，仅增加归档说明并修复失效链接；所有原始 JSON 逐字保留。最终 XFS/SPDK 比较必须由实际完成的独立报告给出，不能用旧结果提前判定。
- native-spdk-performance-20261110.md/.json 保存三轮对象/FUSE中位数、同配置raw读取代码对照和独立read-workers调参；保留真实设备计数、全部校验、排除的错误cache参数尝试及二进制/源码摘要。裸盘、对象API、FUSE、内存微基准必须分层，SIGKILL不等于断电，append-only不宣称已有回收。
- fuse-borrow-validation-20261111.md/.json 保存同五盘、交错各三轮的 FUSE 借用回复 A/B。只与当批基线比较；分别记录完整 CRC、设备字节和请求、FUSE CPU/GiB、进程 VmHWM、fio I/O 完成 p99、借用计费峰值、独立 profile、功能和硬件恢复。借用计费不是 RSS，profile 不混入吞吐轮次，写入对照不归因为读路径变化。
- xfs-array-raid0-performance-20261111.md/.json 保存五块独立 NVMe 各用 XFS、再由 backend.Array RAID0 聚合的实机对照。主表分 XFS 设备层、对象 API 和 FUSE；Array 是对象 key 散列、无冗余，不能称扇区条带或裸盘聚合。保留三轮 CRC/对象校验、成员/`TempDir` I/O、写读 CPU、p99、RSS、`/data1` spool 敏感性、三层归因及 SPDK 恢复身份；SPDK 基线来自同源码同日既有三轮，不能写成新 store 交错复测。
- native-spdk-validation-20261110.md/.json 记录原生对象日志、独占 AIO 边界、真实 NVMe 强杀后 ACK 前缀、三导出/备份和内核 FUSE 回归；保留失败尝试，不把进程强杀称为断电，不将无回收实验格式称为长期容量管理。
- spdk-20261105.md/.json 区分 SPDK 文件 AIO、fio 完成轮询、原生 NVMe 直通和 Local 对象持久化。文件 AIO 仍走内核 NVMe，不能称为直通性能；记录设备归属与 IOMMU/hugepage/io_uring 条件，不把未挂载设备认定为空盘。
- 已实现、仅接口支持、实验 build tag 和计划能力明确区分；不把 page cache 热读称作裸盘性能。
- 不提交二进制、profile 或大运行数据；必要证据通过小型摘要和可复现命令说明。

验证：检查 Markdown 本地链接、代码路径与命令参数，运行 `git diff --check`；文档变更无需重新刷卡或格式化设备。

- setup.md 维护新卷引导、setup/new/mkfs 别名、完整参数与 daemon 语义；storage-arrays.md 维护跨介质 RAID/EC 的配置、容错、持久化、修复与验证范围。
- setup.md 还维护 service enable/disable 的当前用户 cron @reboot、--auto-mount 的成功注册时机，以及 umount 按配置/位置路径同步卸载；记录 cron 环境和依赖排序限制，不能把执行生成命令的测试称为服务器重启验证。
- service-validation-20261105.json 保留隔离 crontab、精简环境启动、实际挂载/重挂与同步失败拒绝卸载的证据；真实 crontab 只校验语法，不安装测试卷任务。
- fuse-permissions.md 维护 mount/new 的 UID/GID、八进制掩码、default_permissions、allow_other、chmod/chown 与 SDK；明确挂载视图/持久化与 Afero/blk 边界。权限验证须使用不同实际凭据，记录非 root 初始化/挂载和双元数据引擎结果。

- storage-arrays-validation-20261104.md/.json 记录 9 布局真实 FUSE 的完整性/降级/修复/重建证据；脚本耗时不换算成吞吐，不能沿用旧单 backend 指标声称阵列性能。

- history.md 维护可选逐次 preimage、保留/备份、SDK 和离线 CLI；必须区分 backend 逐次远端确认和 journal 增量日志的 fsync 边界、checkpoint/缓存绑定及成本、目录/guest 一致性边界和物理 GC 未实现。

- history 的 --at 是各路径最新保留镜像选择，不等于精确任意时间点状态；记录递归范围、预览/预算/临时镜像文件、逐文件原子性和部分失败。--version 目录自身与 --at 子树不得混淆，递归 checkpoint 的 JSON 是逐行对象。

- history-validation-20261104.md/.json 保留严格逐操作历史的同步成本、清除重复 Sync 前后数据和实机恢复证据；明确首次编码与重复去重，不能拿微基准替换已有 fio/FPGA 表格。

- distributed-runtime.md 描述当前加权 Raft、RF3直连/代理、压缩节点和协调备份。distributed-v1-validation-20261109.md/json 与初始 distributed-validation 保留旧实现原始证据，不作为当前 Raft 自动切换的验证。Data 按 region、权重和 draining 后台 repair/rebalance；Raft runtime 拒绝在线物理 GC，单库快照不是完整集群备份。

- gateway-auth.md 维护独立Auth、对等gw join、全局-gw、公共/实例TOML优先级及peers持久化；网关发现不是Meta共识。Auth签票代数由显式配置重启推进，Auth HA领导代数独立；Meta提升/恢复同步Auth且保留最新DB。Auth严格灾备恢复永久退休全部用户AK、全新HA WAL，admin/服务后续撤销需可信对账。gateway-auth-validation报告保存三网关真实进程/FUSE证据，不套用历史吞吐指标。

- namespace-multiuser.md 描述已实现的可选多用户：空名字/root为默认空间，init生成每空间多组AK/SK，挂载读取私有凭据而不交互。独立core/缓存和同DB前缀隔离，共用namespace/placement两域WAL；STS、Data/Compute、去重及v2协调备份均绑定空间。在线namespace/key管理以Auth DB事务与atomic内存快照发布，AK revision撤销的集群边界以--wait全体持久ACK确认；Meta在线加载空间并共享资源总预算。v3单空间恢复保留其他租户当前状态及WAL，备份保护取当前与选定并集；当前命令来自源码，旧namespace-validation保留历史版本证据。

- distributed-operations.md维护在线资源、撤销、repair/rebalance、draining、GC限制、admin-only Raft WAL 前缀回收及备份保护生命周期的操作顺序。Raft WAL compaction 默认关闭，只允许 admin 在既有 snapshot/leader/watermark/proof 门禁下显式触发，启动/恢复/snapshot 创建不自动调用。cluster-maintenance-validation-20261109与read-grants-validation-20261109分别保留此前跨物理机数据故障回归和人工RTT控制计划对照，不能混称当前文件吞吐提升。

- weighted-auth.md维护默认typed AuthServer的独立Raft组、真实投票权重与priority、一次性初始hard-state及丢盘quorum恢复。初始化默认本机单成员，不承诺容错；Auth选举term、发现Consensus.Generation与STS generation分开，少数派关闭账号读写和新签票。离线raft-init整目录发布新共识材料，不隐式复制nativeDB，Auth灾备必须永久退休旧用户AK且使用新signing generation。回归注明真实HTTP与跨物理机故障的差别，不用新说明改写旧paired验证记录。
- weighted-meta-recovery.md维护协调备份→稳定新代数authority日志→server raft-init --journal→空native多副本重建的离线恢复流程。省略journal只创建空卷材料，不得声称恢复元数据；必须隔离原voters，Auth/Data签票代数对齐及持久ACK后才恢复客户端流量。

- distributed-release-validation-20261109维护最终代码检查与跨机复验的不同源码版本/二进制hash，保留原失败和性能样本，不能把功能短测重新解释为峰值吞吐。
- weighted-crosshost-validation-20261109记录真实两机3Meta、单成员Raft Auth、仅GW公开端口的HMAC WS与HTTP bulk、自动换主/空盘恢复及RF3 spare修复；原始JSON/log保留在/data1并保留各失败尝试。注明等权成员、priority、Auth单成员、SDK新会话、去重与缓存边界，不把功能计时称为吞吐或网络分区的完整证明。

- open-unlink.md 维护持久 orphan、core 文件/目录 owner、FUSE/Afero/远端会话及启动恢复；035 两引擎单例证据不覆盖完整 POSIX。raw pin 沿原屏障回收，journal 先恢复再清无主 inode，失效远端 term 不延续 FD。

- rename-flags.md 维护共享/远端/FUSE 的原子 NoReplace/Exchange、双向目录环、别名和打开 FD；Afero 标准接口仅普通 Rename，blk 无路径操作。区分真实两引擎内核回归与上游 024/025，未完成上游组合不可声称通过。

- xfstests-device-scope-audit-20261112.json 审查184/423的owned null设备I/O、20KiB statx/AF_UNIX与block仅stat边界，绑定未修改上游脚本及helper SHA。当前可选白名单27例不代表全量通过；runner/helper默认nodev，仅显式allow-dev打开客户端设备，报告核对实际mount options。

- metadata-topology-progress-20261112.md/.json 绑定拓扑/Update/ClearChunks 等待期释放 RAM 锁的产品与测试源码；区分 50ms 定位注入、真实 512 满队列、两引擎原子性回归与 MemoryEngine 并行读写微基准。保留每轮 reader/writer 完成计数和写者退让，不将读进展或 RAM 争用解释为磁盘/FUSE 吞吐。

- xfstests-metadata-validation-20261112.md/.json 绑定最终干净主树 `46d241ec` 的双引擎 27 项与默认 nodev 双控制：56 PASS、无重跑、所有 helper 正常关闭且自有挂载清空。保留历史失败与不同源码结果，列明 helper SDK/plain fuse、allow-dev 和轻量范围；不称完整 xfstests 认证、远端缓存验证或性能测量。

- xfstests-remount-harness.md 与 xfstests-remount-validation-20261112.json 维护私有 mount namespace 的 mount.fuse adapter、owned source registry、卷身份与跨代关闭屏障、逐代报告和真实 mount options。只读挂载、普通卸载重挂和原地 remount 分开；mock 测试和主任务独立真实重挂证据分别绑定。mount namespace 不隔离模块、sysctl、CPU hotplug、keyring、loop 或全局内存操作，全量用例必须另有资源审查和归属清理。 helper 预挂后的只读 Statfs 仅对 EINTR 有界重试 8 次并记录实际次数，其他错误/耗尽失败；不描述为 mount 或写操作自动重试，原失败报告保持不变。

- xfstests-runner.md 维护完整suite枚举、attempt/resume、进程/挂载归属与state-guard/ENVIRONMENT_BLOCKED/discard边界；MOUNT_OPTIONS 的 dev/nodev、nosuid、noatime 必须与 helper 真实 flags 一致，shell 展开精确保留 `-o` 与 CSV 两参数。工具模拟回归不称全集执行，外部隔离不是参数标签提供的保证。

- runner 的 `--scratch` 维护每例独立第二 FUSE 卷、真实初始卸载/关闭、第二 registry source 与上游 FUSE 清空流程。两边初挂和全部复挂证据分开；默认不启用 scratch，不将非块 source 描述为 block/scratch-pool 支持或完整 mkfs。真实 scratch 用例通过需另有执行报告，mock 只验证工具编排和失败边界。

- xfstests-xattr-capability-20261112.md/.json 记录未实现 xattr 的 SET/REMOVE 从 ENODATA 修为协议 ENOSYS/Linux EOPNOTSUPP；保留原两引擎真实失败及修后新挂载证据，不改写正在运行的完整基线，不把正确的能力拒绝描述为持久 xattr/ACL 已实现或上游用例已通过。

- xfstests-sparse-truncate-20261112.md/.json 记录短对象/隐式洞截短 panic 的最小复现、两引擎与 staging 开关、重开与真实 FUSE 边界；保留完整基线中的原始失败，修后上游结果单列。零区不物化不代表已经测得吞吐收益。

- fuse-seek.md 维护打开文件的 SEEK_DATA/SEEK_HOLE EOF 边界、保守 all-data 表示与 pending/orphan 属性；独立回调和内核回归不代替完整上游执行，不声称精确物理空洞或 extent。

- xfstests-fallocate-statfs-20261112.md/.json 记录逻辑 statfs 的 I/O 粒度与容量单位分离，保留旧 helper 的逐字节 posix_fallocate 进展证据和新 helper 的 1/16 MiB 官方 holetest 结果。并行完整套件下的小卷诊断不是吞吐基准，不重写完整基线的超时或声称整个 mmap 套件已通过。

- write-range.md 维护共享文件大小/写入范围的整数边界，以及拒绝时 quota、pending、history/journal、外部提交和 dentry 不发生变更的契约。最大合法偏移仅验证整数运算，不声称支持接近8EiB的稀疏 manifest；真实上游564复验与单元边界测试分开记录。

- fuse-create-coherence-20261112.md/.json 记录本地无 staging 的 Create 缓存标志缺口与统一 DIRECT_IO；保留受控 WRITE gate 旧版已通过的事实，以及原版官方 209 C 程序仅控制 open 顺序后两引擎旧失败。修后 standalone functional probe、内核读写/mmap/重开与 race 分开记录，不改写完整基线、不冒充整个上游 case 或吞吐测试；open-order shim 不改读写数据、时间戳或官方二进制。

- xfstests-full-generic-20261112.md/.json 发布冻结旧 helper 的完整 generic 809 项双引擎基线，区分 796 条完成记录与 13 项 ENVIRONMENT_BLOCKED；精确保留 PASS/FAIL/NOTRUN/HARNESS_ERROR、forced-detach、guard 恢复及父组内存压力，不把 NOTRUN 计为 PASS 或称整个 checkout/POSIX 已认证。原始 report、终态、差异、归因、部署与最终新版 MAP_PRIVATE 四轮失败按路径和 SHA 绑定；生产更新和修复版重点回归各有独立版本与证据，不回填旧基线。

- xfstests-fixes-validation-20261112.md/.json 记录 clean f053efa 的25项双引擎重点回归：每引擎15 PASS/2 FAIL/8 NOTRUN，521/522原百万操作与600秒预算保留；344/346的混合MAP_SHARED/pwrite失败不得以早期小规模mmap成功覆盖。后续缓存策略结果必须以新版本单列，不改写此历史记录。

- cache-policy.md 维护本地默认kernel cached/write-through、显式--direct-io/fuse.direct_io和remote始终DIRECT_IO的策略及修改路径所有权。Open/Create与子Node策略必须一致；禁止WRITEBACK_CACHE/KEEP_CACHE和direct shared-mmap，staging仅direct追加PARALLEL_DIRECT_WRITES。写ACK、core接受、msync/fsync/backend边界分开，记录真实quota/EIO拒绝、同页混写与重开；不外推到跨导出页缓存一致性或未运行的上游case。历史f053与direct-mmap文档增加后继指引，JSON原样保存。

- fuse-cache-policy-validation-20261112.md/.json 绑定clean e872f6c发布产品的29项双引擎真实上游终态、guard/helper/挂载清理、root全量与mounted race、生产Array更新和独立holetest/smoke。逐例PASS/FAIL/NOTRUN/HARNESS与旧full/f053分开；source/helper/release/documentation身份不混用，性能仍为早先policy-only短burst，未解释的staging旧收尾失败保留。宿主资源释放另存初始detach失败与独立恢复证据，完整清单校验并恢复原始绝对路径后才删除owned image，不以用例退出成功推断宿主清理成功。

- xattrs.md 维护持久扩展属性的名字/容量/权限、独立键空间、history与RPC边界；区分已支持的user/trusted/普通security与尚未支持的ACL及file capability，不能用单元测试代替上游/内核验证。

- xfstests-xattrs-validation-20261112.md/.json 绑定schema7持久属性的clean源码、14项双引擎原规模上游与真实挂载/RPC/history检查；旧809基线和capability direct失败保持原样，明确ACL/file capability未支持、生产旧卷未更新及资源原路径释放证据。

- metadata-xfs-comparison-20261112.md/.json 记录clean4ee0ee3、e8b0c9e工具与同/data1原生XFS的171个三轮API样本；绑定TTL/热缓存/8CPU、目录及xattr计数、非等价chmod持久边界与完整重开验证。保留19EEXIST、O_PATH EINTR和raw chmod EINTR三份失败，区分已证取消窗口与未逐次追踪根因，不改历史基线。

- metadata-native.md 维护可选 native 引擎的 AVL/WAL/检查点与 Sync 边界、进程锁、坏记录拒绝及 RAM/日志增长限制；私有节点复用需保留跨回调换代冻结、失败整次重做和代数耗尽回退，amd64节点大小不推及32位。启动回放在尚无读者时独立复用局部owner，完整帧校验、尾部截断和Open同步/发布顺序不变；启动构树基准不冒称普通API收益。prepare 的 callback-scoped Tx/ops 仅在单 attempt 内复用，最多保留64条暂存描述符，独立frame和值所有权及失败重试不变；准备阶段微基准与端到端另列。在线元数据不调用数据库，冷备份仍用 bbolt 交换镜像；引擎微基准、真实 FUSE 与原生 XFS 分层，不把 RAM stat 命中或不同 fsync 策略写成引擎提速。

- native-block-fsync-fault-validation-20261123.md/.json 记录干净 `6c64cc1` 的 Native checkpoint 块层六次真实 PASS：`fsync-error` 3/3 以 `error_writes` 证明 EIO 传播、Compact/Close poison 与自有 loop/dm/ext4 重建后的冷重开；`drop-writes-crash-reset` 3/3 只证明 file+目录 fsync 成功返回后，经真实 `SIGKILL` 和同一 backing 换 loop 重建，sentinel payload 未持久、路径仍存在。文档绑定相同测试 ELF、boot ID、kernel、Go、六个原始 report/`commands.jsonl` 路径与 SHA、每次 observations、失败历史和空设备终态，并说明 10 项无设备测试不替代真实报告。不得改写成 fsync 失败、目录项删除、物理掉电、torn write、缓存重排、真实重启、Raft Authority/WAL 或全仓 test/vet/build 通过；不得覆盖修复前失败报告。

- metadata-native-validation-20261112.md/.json 保留首版与批量提交版各 304 个正式样本、45 个微基准样本及干净版本 SHA。四轮位置平衡不是完整顺序效应控制，API 返回不是持久吞吐；明确多数操作尚未超过 bbolt、默认及生产挂载未变。早期工作树集成和最终源码重验分别绑定，18 个内核叶子测试不称全套 xfstests，历史结果不重写。

- metadata-ram.md 维护每目录 RAM AVL 与成功发布、Open/Load 重建的关系；分页不跨 DB/Barrier，读可见性与持久同步分开。记录每dentry额外索引节点和全量RAM限制，不把RAM微基准等同FUSE吞吐或声称已统一inode所有权。

- metadata-cache-validation-20261112.md/.json 分别绑定最终clean远端缓存、早期AUTO和最终默认PLUS矩阵；保留首轮refill/实际陈旧观测、AUTO的Info回退、历史失败与最终选例范围。RAM微基准不代替FUSE性能，无ACK缓存不声称线性一致。

[当前 generic xfstests 验证](xfstests-current-validation-20261116.md)记录当前 FUSE 在 bbolt、native、Pebble 三种元数据引擎上的维护范围各 27 项、均 27 PASS；generic/423 的首次失败是 AF_UNIX 路径超过 108 字节，generic/002 的首次阻断是残留测试 FUSE 挂载，短路径并清理环境后均通过。该结果不扩展为完整上游 suite 认证。

- metadata-fuse-counter-index-screen-20261116.md 记录 FUSE 元数据计数字符串分派的 `uint8` 候选；六轮 100k 真实 A/B 未形成稳定收益，候选已撤回，不能把该微小路径作为 FUSE/XFS 差距的解释。
- metadata-fuse-reply-epoch-screen-20261116.md 与 metadata-fuse-first-child-screen-20261116.md 分别记录独占缓存 epoch 无锁检查、READDIRPLUS 首页空 child 探测候选；真实长窗未形成稳定收益，源码均已撤回。
- metadata-fuse-kindfile-mode-screen-20261116.md 记录普通文件 mode 直返分支筛选；六轮真实目录 A/B 未形成稳定收益，源码已撤回。
- metadata-fuse-nil-reply-screen-20261116.md 记录共享挂载 READDIRPLUS nil coherence 检查筛选；与属性遍历方向不一致，源码已撤回。

[在线快照恢复验收](eventual-meta-snapshot-validation-20261117.md)与[精简JSON](eventual-meta-snapshot-validation-20261117.json)绑定da20597干净产品及双FUSE/真实两机Gateway的空盘重建、精确receipt、S+1和完整原始KV摘要；记录source本地确认/RF3边界、缓存、native实机与bbolt库回归区别。强杀预期空spool目录与活PID/socket泄漏分开，补充检查错误判据与修正均保留，不声称切主/跨代数/断电/吞吐。
2026-11-25 [Auth quiesce proof](auth-quiesce-proof-20261125.md)：Auth migration fence 在 callback 内绑定本地 catalog mutation barrier、generation/sequence evidence 与 Authority quorum/native watermark；只覆盖本进程，不宣称跨成员、跨物理机或掉电。
2026-11-25 [Data Client 单入口 GET 直通](data-client-get-fastpath-20261125.md)：`fs/cluster/data.Client.Get` 对单一已验证 endpoint 跳过候选 goroutine/channel，仍保留响应身份、长度、XXH3、取消与 body 关闭边界；本地 HTTP microbenchmark 约减少 1–2% wall 与 8–10 次分配，不是正式吞吐资格。
2026-11-25 [Placement Record 校验热路径](placement-record-validation-hotpath-20261125.md)：RF3 记录的 NodeID 重复检查改用有界前序比较；合成校验基准约快 9%，总分配不变，不是 placement/RF3 正式吞吐资格。
2026-11-25 [Placement 区域优先读路径](placement-region-read-hotpath-20261125.md)：固定 RF3 的区域优先使用稳定布尔分区替代 map/字符串排序；合成基准约 445ns 降至 150ns、5 alloc 降至 1，不是 RF3 网络吞吐资格。
2026-11-26 Added [HashiCorp state stable-FD binding](authority-hashicorp-state-fd-binding-20261126.md):
Linux target/inventory evidence readers use `O_NOFOLLOW` and descriptor-bound
size checks; HashiCorp identity markers use the same binding and snapshot digest bytes remain unchanged. It is local path-race
hardening only, not cross-host, power-loss, or production rollout evidence.
2026-11-26 Added [post-start HashiCorp rollback inventory](migration-rollout-post-start-inventory-20261126.md): rollback proof v3 binds changed opened target state to a separate inventory, while version 2 remains valid for unchanged state. This is local lifecycle binding, not cross-host or power-loss evidence.
2026-11-26 Added [rollback before HashiCorp target transfer](migration-rollout-empty-target-rollback-20261126.md): no destination state is a safe no-op, while partial state without inventory remains fail-closed. This is a local rollout-state fix only.
# 2026-11-26 rollout evidence envelope

`MigrationRollout` now decodes canonical v1 Meta/Auth fence envelopes and native drain envelopes, binding kind, phase, migration IDs, destination, quiesce/drained state and payload before comparing SHA-256. `migration-fence` keeps bare stdout; under the complete fencing environment it writes the versioned wrapper, while standalone evidence-file use remains compatible. This closes arbitrary/stale/swapped evidence replay only; native/WAL conversion, cross-host, power-loss and production cutover remain open. See [rollout evidence envelopes](migration-rollout-evidence-envelope-20261126.md).
# 2026-11-26 rollout source-cut binding

Rollout target proof now checks Meta/Auth fence source against the canonical Authority bundle cut; rollback uses the prepared Authority manifest without revalidating mutable HashiCorp target inventory. Wrong source history fails closed. This remains local evidence binding and does not qualify native/WAL conversion, cross-host, power-loss or production cutover. See [source-cut binding](migration-rollout-source-cut-binding-20261126.md).
# 2026-11-26 rollout command environment binding

Coordinator-owned `CPFS_MIGRATION_*` values are now de-duplicated against inherited environment entries before external commands run, so stale parent identities cannot shadow durable rollout state. This is process-local hygiene only; lifecycle, native/WAL, cross-host, power-loss and production cutover remain open. See [environment binding](migration-rollout-environment-binding-20261126.md).
2026-11-27 [Raft append response commit-term reuse](raft-response-committerm-reuse-20261127.md)仅复用同一 Handle 调用开始时已完整校验且未变化的 CommitTerm；commit cut 变化继续完整 WAL 读回，不改变 wire、quorum、Sync 或 Apply，也未宣称端到端提速。

2026-11-27 weighted Raft Append 在 `PrevLogIndex == Commit` 时复用同一响应构造中的 previous-term lookup；lookup 出错仍走原二次 `termAtLocked` 并 fail-closed，其他索引不复用。见 [append previous-term lookup reuse](raft-append-prev-term-reuse-20261127.md)。

2026-11-27 HashiCorp adapter `ValidateOptions` 在 Authority engine marker 发布前纯校验地址、TLS/member identity、snapshot 上限和 upstream `raft.ValidateConfig`；不创建 marker、store 或 listener。非法 bind/CommitTimeout 现在在 `Open` 阶段 fail-closed，见 [HashiCorp option validation](hashicorp-option-validation-20261127.md)。

2026-11-27 weighted Raft replication batch 对连续 durable suffix 使用单个 bbolt read transaction 读取/校验，保留 MaxBatchEntries、MaxBatchBytes、首项超大和 pending group 边界；不改变 Append wire、quorum、Sync 或 Apply。见 [replication range read](raft-replication-range-read-20261127.md)。

2026-11-27 新增 opt-in `TestMetaWeightedNetworkIsolationNetNS`：使用 product weighted-raft 三 Meta/三 Data 与 owned veth/netns，验证单 follower 隔离时多数派写入、双 follower 隔离时拒写、旧 leader SIGKILL、替代 leader 写入及旧节点重启追赶。证据只限同宿主 Linux，工作目录必须在 disk4。

2026-11-27 current HEAD `16ca70f` HashiCorp Meta/Auth netns normal evidence is bound in [current netns evidence](meta-auth-hashicorp-netns-current-16ca70f.md): Meta 15.66s, Auth 6.60s, same-host disk4 only.

2026-11-27 weighted netns 同宿主 race product 证据：`CGO_ENABLED=1 GOWORK=off go build -race` binary SHA `a720923fa7c9e8734b65868cb83155a4628a43b25c461651839c8b2af8fc3c3c`，`go test -race ./cmd/server -run '^TestMetaWeightedNetworkIsolationNetNS$'` PASS 37.51s；仍不外推跨机/掉电。

2026-11-27 current `e41a6bb` target-state lifecycle rehearsal normal/race passed (0.982s/2.125s) with three mTLS members, leader SIGKILL, replacement term, post-run inventory and quarantine; see [current rehearsal](authority-hashicorp-target-rehearsal-current-e41a6bb.md). It remains same-host copy/restart evidence and does not prove weighted→HashiCorp WAL conversion, cross-directory atomicity, operator drain/fence, cross-host networking, power loss, or default-engine cutover.
2026-11-27 新增 [HashiCorp startup restore poison](hashicorp-startup-poison-20261127.md)：启动 FSM Restore 失败后同一 Authority 进程拒绝重试，并绑定真实单成员 TLS snapshot+tail 回归；仅属本机生命周期证据，不覆盖跨机、掉电、WAL 转换或生产切换。

2026-11-27 新增 [rollout state/evidence alias guard](migration-rollout-state-evidence-alias-20261127.md)：拒绝 rollout state 与 quiesce/drain evidence 的绝对路径别名，防止阶段状态写覆盖 proof 输入；不扩大为跨目录、跨机、掉电或生产切换资格。

2026-11-27 新增 [HashiCorp inventory symlink-ancestor guard](hashicorp-state-inventory-symlink-ancestor-20261127.md)：inventory inspection 拒绝父级 symlink 逃逸，测试绑定 `ErrMigrationMismatch`；仍是本机路径安全证据。

2026-11-27 current `9161252` target-state lifecycle rehearsal normal/race passed (1.222s/2.286s); see [current rehearsal](authority-hashicorp-target-rehearsal-current-9161252.md). It remains same-host copy/restart evidence only.
2026-11-27 core create durable generation 只复用严格复制引擎成功 Update 已完成的 native Sync；普通/未知引擎与后续写入仍保留原 barrier，未把局部单测当作端到端提速资格。见[记录](core-create-durable-generation-20261127.md)。
2026-11-28 [Weighted Raft apply range prefetch](raft-apply-range-prefetch-20261128.md) 将 committed replay 的 raw WAL 按现有 batch 上限一次读取，再逐条校验与 Apply；仅减少 bbolt read transaction，不改变 quorum/Sync/Apply/WAL/snapshot 边界，也没有端到端性能资格。
2026-11-28 [Authority migration destination lock](authority-migration-destination-lock-20261128.md) 为已存在 destination 的 Execute 校验补上 engine flock；只防本机 ownership-check 竞态，不替代 offline drain/fence、跨机或掉电证据。
2026-11-28 [Current weighted/HashiCorp netns gates at `b9e5a74`](meta-auth-hashicorp-netns-current-b9e5a74.md) 重新绑定当前 source：weighted 22.874/36.336s、HashiCorp 1.306/2.300s，四次 PASS 且资源清理为空；范围仍限同宿主 Linux，不替代跨机、掉电、默认 engine 或 migration rollout。
2026-11-28 [Current HashiCorp target-state rehearsal at `b9e5a74`](authority-hashicorp-target-rehearsal-current-b9e5a74.md) normal/race 1.181/2.239s passed on disk4; materialize/restart/failover/rollback quarantine remain same-host lifecycle evidence and do not prove WAL conversion, cross-directory atomicity, external drain/fence, cross-host, power-loss, or default engine switch.
2026-11-28 [HashiCorp inventory parent-path guard](hashicorp-inventory-parent-path-guard-20261128.md) rejects final/ancestor symlinks before inventory read or publish; it only hardens local operator paths and does not replace offline stop/fence or cross-host/power-loss evidence.
2026-11-28 新增 [migration rollout path guards](migration-rollout-path-guards-20261128.md)：rollout durable state、三份 evidence 与 HashiCorp rollback inventory 在构造及每次本机读写前逐级拒绝 final/ancestor symlink，防止 parent redirect；缺失组件仍可创建。该修复不扩大为 stable openat、operator drain/fence、跨机、掉电或生产 engine 切换资格。
2026-11-28 [Authority entry-hash benchmark](authority-entry-hash-hotpath-20261126.md) now documents the explicit 64 MiB test fixture limit; the previous 64 MiB case failed under the default 8 MiB limit and was not a valid performance sample. No production default or qualification scope changes.
2026-11-28 新增 [server target-state map path guards](server-migration-target-state-path-guards-20261128.md)：`loadHashiCorpTargetStateDirectories` 在稳定 fd 读取前逐级拒绝 final/ancestor symlink，防止 canonical NodeID→state-directory map 被父目录 redirect；JSON、engine、transfer 与 fence 边界不变。
2026-11-28 新增 [当前 b461404 netns 门禁](meta-auth-hashicorp-netns-current-b461404.md)：weighted/HashiCorp normal/race 四次真实同宿主 veth 通过并清理资源；明确不覆盖跨物理机、掉电、默认 engine 或 native/WAL rollout。
2026-11-28 新增 [process command identity guard](process-command-shell-identity-20261128.md)：外部 fence/provision argv 在现有路径可解析时拒绝指向 shell/no-op 的 symlink，保留缺失程序可配置；不扩大为 exec-FD、service drain/fence、跨机或掉电资格。
2026-11-28 新增 [rollout source-transfer intent binding](migration-rollout-source-transfer-intent-20261128.md)：恢复时 durable `hashicorp_source_digest` 与 source inventory/directories 必须对称匹配，避免 transfer 被静默跳过；不扩大为 WAL/native conversion、operator drain/fence、跨机或掉电资格。
2026-11-28 新增 [48a04af target-state rehearsal](authority-hashicorp-target-rehearsal-current-48a04af.md)：normal/race 同宿主三成员 mTLS lifecycle 与 rollback quarantine 通过，明确不覆盖 operator drain/fence、native/WAL、跨机或掉电。
2026-11-28 [HashiCorp target runtime preflight](hashicorp-target-runtime-preflight-20261128.md)在启动前只读绑定 target manifest 与当前 runtime 的 cluster/group/generation/epoch、静态成员地址及本地 PeerNodeID/Advertise/incarnation；不匹配 fail closed。它不解决版本化身份契约或 WAL/native conversion，也不扩大同宿主证据。
2026-11-28 [HashiCorp ViewBarrier 状态读取优化](hashicorp-view-status-lock-20261128.md)在既有 `raftApplyMu` 下复用最终 upstream status，删除一次 `Node.Status` 与无用标量快照；VerifyLeader/ReadBarrier、FSM/native/Sync 和 quorum 边界不变，仅属局部热路径优化，无端到端性能资格。
2026-11-28 [HashiCorp Authority netns old-leader assertion](hashicorp-authority-netns-old-leader-assertion-20261128.md)在真实 veth 隔离后验证旧 leader 失活和写拒绝，再验证替代选主/追赶；范围仍限同宿主 Linux，不覆盖跨物理机、掉电或 shared-block fencing。
2026-11-28 [Current Authority HashiCorp netns gate at `c7abb36`](hashicorp-authority-netns-current-c7abb36.md) pure Go/race 1.546/2.610s 通过，包含旧 leader Active=false/拒写断言；范围仍是 disk4 同宿主 veth/namespace，不覆盖跨机、掉电、shared-block fencing 或默认 engine 切换。
2026-11-28 同一 Authority netns gate 进一步把双 follower 丢多数派段落改为先等待 `Active=false` 再断言拒写，消除单次瞬时网络错误造成假通过；仍仅同宿主 Linux 证据。
2026-11-28 [Current Authority HashiCorp netns gate at `5552c18`](hashicorp-authority-netns-current-5552c18.md) pure Go/race 1.457/2.599s 通过，含旧 leader 与 no-majority 的 Active=false/拒写断言；范围仍是 disk4 同宿主 veth/namespace。
2026-11-28 [HashiCorp RaftStatus poison snapshot](hashicorp-raft-status-poison-snapshot-20261128.md)缓存一次 poison 读取供 Ready/Error 共用，减少诊断状态锁开销；不改变准入、quorum、Apply、Sync、RF3 或性能资格。
2026-11-28 [Current HashiCorp Meta product netns gate at `05914a4`](meta-hashicorp-netns-current-05914a4.md) pure Go/race 15.878/27.421s 通过，disk4 隔离目录清理为空；范围仍限同宿主 Linux，不覆盖跨机、掉电、默认 engine 或正式性能。
2026-11-28 [Current weighted Meta product netns gate at `43d8d3b`](meta-weighted-netns-current-43d8d3b.md) pure Go/race 23.269/30.509s 通过，disk4 隔离目录清理为空；范围仍限同宿主 Linux，不覆盖跨机、掉电或正式性能。
2026-11-28 [Eventual snapshot lost-commit regression stability](eventual-snapshot-commit-test-stability-20261128.md) makes the ACK-loss test wait for durable install before the intentional timeout; receipt, sequence, cursor, and cleanup assertions remain strict, with no distributed or power-loss qualification.
2026-11-28 [PostCommit proof status snapshot reuse](postcommit-proof-status-snapshot-20261128.md) removes one duplicate weighted Raft status lock read during proof mint/consume; complete cut, fallback quorum, native Apply/Sync and fencing semantics remain unchanged, with no end-to-end performance qualification.
2026-11-28 source `1c7050e` rebuilt pure-Go product ELF and Meta HashiCorp/
weighted product netns gates all passed in normal/race (15.665/17.369s and
21.859/23.999s) with disk4 cleanup. The race harness does not make the spawned
product ELF a race binary; this remains same-host evidence, not cross-host,
power-loss, WAL/native or operator-fence qualification. See
[`meta-auth-hashicorp-product-netns-current-1c7050e.md`](meta-auth-hashicorp-product-netns-current-1c7050e.md).

2026-11-28 clean `fdfa36b` HashiCorp Authority netns/veth gate normal/race
通过（1.204s/2.479s），disk4 TMPDIR 和 test-owned state 清理完成；范围仅
同宿主多数派/少数派/旧 leader 失活/替代选主/追赶，不覆盖跨机、掉电、
WAL/native、operator drain/fence 或默认 engine。见
[`meta-hashicorp-authority-netns-current-fdfa36b.md`](meta-hashicorp-authority-netns-current-fdfa36b.md)。

2026-11-28 当前 clean `9a78c5c` 的 HashiCorp target-state rehearsal normal/race
通过（0.916s/2.067s），三成员 mTLS materialize、替代选主、状态追赶和
rollback quarantine 均有 disk4 隔离证据；该结果不覆盖 WAL/native conversion、
operator drain/fence、跨机、掉电或默认 engine switch。见
[`authority-hashicorp-target-rehearsal-current-9a78c5c.md`](authority-hashicorp-target-rehearsal-current-9a78c5c.md)。

2026-11-28 HashiCorp rollback now rejects an existing malformed, unbound, or
state-mismatched target manifest in the destination/quarantine path while
retaining compatibility for rollbacks before publication. This remains local
evidence validation; WAL/native conversion, operator drain/fence, cross-host
and power-loss evidence remain open. See
[`hashicorp-target-manifest-materialization-20261128.md`](hashicorp-target-manifest-materialization-20261128.md).

2026-11-28 HashiCorp rollout now materializes the validated target manifest at
the prepared Authority destination before start, closing the external-path to
runtime `PeerNodeID` binding gap. Canonical no-replace publication and
Authority quarantine behavior are tested; WAL/native conversion, operator
drain/fence, cross-host and power-loss evidence remain open. See
[`hashicorp-target-manifest-materialization-20261128.md`](hashicorp-target-manifest-materialization-20261128.md).
2026-11-28 [Authority apply status copy](authority-apply-status-copy-20261128.md) records the read-only `DomainApplied` snapshot optimization and its multi-domain allocation benchmark; it does not claim end-to-end throughput or alter durability/consensus boundaries.
2026-11-28 [HashiCorp fresh snapshot import](hashicorp-fresh-snapshot-import-20261128.md) records the staging-only BootstrapCluster/FileSnapshotStore primitive and its limits; it is not a multi-member WAL/native migration or production cutover qualification.
2026-11-28 [Current Auth netns gate](auth-current-netns-800a2e1.md) rebinds weighted and HashiCorp three-process veth tests to HEAD `800a2e1`; it remains same-host network evidence and does not qualify cross-host, power-loss or production migration.

# 2026-11-28 migration image cut validation

See [Authority migration image cut validation](authority-migration-image-cut-validation-20261128.md).
The helper is a local, read-only binding check and does not qualify WAL/native
conversion, fencing, cross-host transfer, power-loss recovery, or production
engine switching.

2026-11-28 [`6a04b6c` old/current qualification](old-singlewriter-qualification-6a04b6c.md) completed 3×(1k/10k) with independent report/verifier PASS. It is bound to the detached source commit/tree and records the durable distributed gap; it does not qualify later commits, cross-host, power-loss, RAID/EC, or multi-writer scaling.

2026-11-28 [Direct snapshot proof direction check](core-direct-snapshot-proof-ab-20261128.md) records one pure-Go 1k pair with zero failures and a small observed improvement; it is not formal performance qualification.
2026-11-28 `authority-snapshot-image-artifact-20261128.md` documents the versioned CPFSAIM1 payload/sidecar binding, no-replace publication and explicit non-WAL/non-quorum/non-fence scope. Keep any future fresh HashiCorp executor proof separate from this artifact and preserve the current multi-member fail-closed gate.
2026-11-28 `migration-rollout-prestart-fence-evidence-20261128.md` records the new fail-closed gate between the external Fence command and target start. It is local evidence validation only; native drain, cross-host/shared-block fencing, WAL/native conversion and power-loss qualification remain separate.
2026-11-28 `authority-prepared-image-preflight-20261128.md` records the image-aware prepared migration check. Keep it read-only and separate from future HashiCorp WAL/native staging and operator fencing evidence.
2026-11-28 `authority-snapshot-image-capture-20261128.md` documents the barrier-bound live neutral image producer. Keep its output separate from consensus WAL, quorum/membership proof and operator fencing.
2026-11-28 `multiwriter-acceptance-matrix.md` records commits `4ac8947`, `1657ad3`, `ba683b2` (CPFSAIM1 artifact/preflight/live capture) and `e64ba61` (pre-start Meta/Auth fence evidence gate); all remain read-only/local evidence and do not close WAL conversion, operator fencing, cross-host or power-loss acceptance.
2026-11-28 `migration-rollout-executable-identity-20261128.md` documents repeated executable validation and its residual check-to-exec limitation; keep this separate from operator drain/fence and physical-failure evidence.
2026-11-28 `hashicorp-fresh-snapshot-payload-digest-20261128.md` documents the pre-publication payload SHA check and its staging-only scope.
2026-11-28 Acceptance matrix records `fe86eb0` rollout executable identity recheck and `7df93fc` fresh staging payload SHA binding; both are local fail-closed boundaries and do not expand cross-host, power-loss, WAL conversion or operator-fence qualification.
2026-11-29 新增 [weighted source membership evidence](authority-weighted-source-membership-evidence-20261129.md)：独立 canonical sidecar 绑定 migration/source digest、durable fence id、成员排序/权重规则和 weighted hard-state ConfigHash；不改 v1 fence/manifest，不替代 fence fresh quorum、全体在线、operator drain、跨机或掉电证据。
2026-11-29 新增 [weighted source membership capture](authority-weighted-source-membership-capture-20261129.md)：Authority 在 fresh ViewBarrier 后从已校验 weighted runtime 采集成员/hash，绑定 manifest/fence id；capture 与 InstallMigrationFence 仍需 caller quiesce 下顺序执行，不宣称原子 fence、全体在线、跨机或掉电证据。
2026-11-29 `authority-hashicorp-netns-current-20261129.md` 绑定 HEAD `0bc996bf` 的 Authority Linux netns/veth normal+raced 多数派、无多数派拒写、旧 leader 隔离/替代选主与 fresh read/fence gate；仅同宿主网络证据，不扩展跨机、掉电或生产切换。
2026-11-29 `authority-hashicorp-seed-process-start-20261129.md` records the Linux loopback three-member fresh-seed process startup/readback/failover regression; it remains same-host evidence and does not close cross-host, power-loss, operator-fence, WAL-conversion or production-engine-switch gaps.
2026-11-29 fresh seed now requires a weighted source membership sidecar and revalidates its fence/source digest/ConfigHash before staging any target bytes; the sidecar is configuration identity only and may reside under the stopped source tree, while operator fencing, WAL conversion, cross-host and power-loss gaps remain open.
2026-11-29 新增 [MigrationRollout weighted source regression](migration-rollout-weighted-source-regression-20261129.md)：真实 weighted Authority planner/reopen/capture/fence 与 Authority/native bundle 夹具验证缺失/篡改 membership 在首次 Step 前不写 state、不执行外部 Stop/Fence，有效 sidecar 进入 prepared；证据仍限同宿主本机 gate。
2026-11-29 `authority-hashicorp-netns-current-20261129.md` 绑定 live stale leader rejoin 的当前 source-tree normal/race 结果：旧 leader 恢复 veth 后首次事务 fail-closed；文档仍明确同宿主范围及跨机、掉电、WAL/native、operator fence 未闭合。
2026-11-29 current HEAD `9c6474316bcf` netns evidence rebinding records normal/race Authority-only veth gates (1.47/1.15s majority, 17.05/16.89s read admission); retain same-host scope and unresolved cross-host, power-loss, operator-fence and WAL/native boundaries.
2026-11-30 新增 [HashiCorp seed receipt binding](authority-hashicorp-seed-conversion-receipt-20261130.md)：receipt 在每成员 fresh seed 写入前绑定证据并 fail closed；初始化状态不等同 serving，Node.Start restore、native transaction、operator rollback 与跨机/掉电仍 OPEN。
2026-11-30 新增 [conversion evidence promotion](hashicorp-conversion-evidence-promotion-20261130.md)：完整 receipt/target/inventory 预检后发布固定 Authority 证据路径，跨文件非事务但 partial bundle 仍 fail closed。
2026-11-30 新增 [MigrationRollout conversion evidence](migration-rollout-hashicorp-conversion-evidence-20261130.md)：CLI/controller 绑定 receipt digest 并在 starting 阶段调用 promotion；无 receipt 兼容路径及 WAL/native、跨机、掉电边界保持不变。
2026-11-30 新增 Authority evidence promote CLI 的记录：它只把实际完成的成员 inventory 晋级到固定 runtime 路径，不提供 Node.Start、WAL/native、跨机或掉电保证。
2026-11-30 新增 [receipt-gated process record](authority-hashicorp-receipt-process-20261130.md)：真实 weighted seed→Node.Start→逐 runtime promotion→冷重启 gate 通过，范围仍限同宿主。

2026-11-30 新增 [`MigrationRollout per-runtime evidence map`](migration-rollout-hashicorp-runtime-map-20261130.md)：receipt promotion 逐 Authority runtime 发布，成员映射显式且 fail-closed；跨目录 rollback、跨机与掉电仍 OPEN。

2026-11-30 runtime map 记录补充了 prepared 阶段全成员 Authority manifest 预检：缺失/漂移在 Stop/Fence 前 fail closed，范围仍限本机离线编排。

2026-11-30 runtime map 文档补充 per-member quarantine：多 runtime rollback 逐目录校验/rename，部分失败保留 durable rollback intent，未形成跨目录原子事务。

2026-11-30 新增 [`HashiCorp receipt native binding`](migration-rollout-hashicorp-native-binding-20261130.md)：receipt 与 native manifest 的 canonical digest/逐域字段在 rollout 初始及恢复时校验。

2026-11-30 新增 [HashiCorp target rehearsal](authority-target-rehearsal-20261130.md)：disk4 隔离目录实测 materialize/restart/failover/rollback normal+raced 通过，范围限同宿主。

2026-11-30 新增 [TransactBatch lock scope](authority-transact-batch-lock-scope-20261130.md)：只记录一次性 domain 校验微优化和其确认边界。

2026-11-30 新增 [FastCDC publication batch size preflight](files-publication-batch-size-preflight-20261130.md)：记录候选页 O(n²) marshal 优化及完整 wire marshal 保留。

2026-11-30 FastCDC preflight correction [`23b05561`](files-publication-batch-size-preflight-20261130.md): production candidate sizing uses a cumulative byte counter instead of rescanning the page; no wire or durability change.

2026-11-30 新增 [Authority current netns evidence](authority-hashicorp-netns-current-dca71fd3-20261130.md)：当前 HEAD normal/race 真实 namespace/veth 门禁通过，仍明确同宿主范围。

2026-11-30 新增 [HashiCorp fresh-seed quarantine](authority-hashicorp-seed-quarantine-20261130.md)：记录 initializing seed 的可重试、无删除 quarantine 边界。

2026-11-30 新增 [fresh-seed rollback CLI](authority-hashicorp-seed-rollback-cli-20261130.md)：记录 operator quarantine 参数和 completed inventory 拒绝边界。

2026-12-03 更新 [HashiCorp fresh Authority root set](hashicorp-authority-root-set-20261203.md)：
MigrationRollout 首启校验已接入 manifest-only 多成员 root 的 source-cut 与逐成员
身份复核；rollback fresh-root quarantine、weighted-WAL/native conversion、operator
fence、跨机和掉电仍明确保持未闭合。

2026-12-03 文档同步 fresh-root rollback：MigrationRollout 现在消费显式 per-member
quarantine map，逐成员 exactly-one 校验和 no-delete rename 可重试；跨目录原子、
weighted-WAL/native conversion、operator fence、跨机和掉电仍未闭合。

2026-12-03 新增 [HashiCorp Authority root-set CLI](hashicorp-authority-root-set-cli-20261203.md)：
严格 canonical map 的 prepare/rollback 入口输出 migration/target digest，并显式
保留 `wal_converted:false`；不启动共识或替代正式迁移资格。
2026-12-01 RPC frame-MAC screen records the existing assembled handshake microbenchmark and rejects a global pool because steady-state authentication already owns per-connection scratch. Keep the formal old/current gap and durable confirmation boundary unchanged. See [screen](rpc-frame-mac-screen-20261201.md).
2026-12-01 Added the first-start post-activation readback recheck: the initial target proof is not reused after hold release and leader completion; every member inventory digest and static identity field is checked again. See [record](migration-rollout-first-start-readback-recheck-20261201.md).
2026-12-01 首启 fresh seed 的 rollback 现在绑定 initializing seed inventory，调用现有逐成员 quarantine 校验；completed target inventory 仍使用 target-state rollback。该项只收敛本机失败恢复边界，WAL/native 转换、operator drain/fence、跨机和掉电仍保持 OPEN，见 [`first-start seed rollback`](migration-rollout-first-start-seed-rollback-20261201.md)。
2026-12-01 首启 sidecar 在 `bootstrap-state=initializing` 时重新检查本地 member inventory，并将 `SeedStateSHA256` 绑定到实际 `raft.db`/identity/bootstrap/snapshot；完成 marker 后保留静态证据路径，允许合法 post-cut journal。该项只收敛本机 pre-Start 篡改窗口，WAL/native、operator fence、跨机和掉电仍 OPEN，见 [`seed readback`](hashicorp-first-start-seed-state-readback-20261201.md)。
2026-12-01 以当前 `849b8c44` 重新绑定真实三进程首启 seed/readback normal 0.690s、CGO1 race 1.914s；该证据覆盖 fresh seed、hold/release、完成 promotion、post-cut write、重开和 failover，仅限同宿主生命周期，不扩大为跨机、掉电、operator fence、WAL/native 或性能资格。见 [`e2e record`](hashicorp-first-start-seed-readback-e2e-20261201.md)。
2026-12-01 Added the migration-fence retry quorum record. Same-fence retries now revalidate leader, consensus quorum, exact source cut and native watermarks before acknowledging; same-host regressions bind the behavior without claiming cross-host or power-loss evidence. See [migration fence retry quorum](migration-fence-retry-quorum-20261201.md).
2026-12-01 Documented HashiCorp static snapshot producer peer uniqueness: duplicate `PeerNodeID` bindings fail before identity publication, while mTLS/snapshot/quorum/WAL and format boundaries remain unchanged. See [record](hashicorp-snapshot-producer-duplicate-peer-20261201.md).
2026-12-01 Added the migration-fence CLI proof-gate record. Complete rollout fencing now fails before evidence replacement when the authenticated response lacks the source-cut quiesce proof; this does not claim external fencing or cross-host/power-loss qualification. See [record](migration-fence-cli-proof-gate-20261201.md).
2026-12-01 Added current-head Authority HashiCorp netns evidence: real same-host veth/process majority loss and read-admission normal/race reruns pass at `fa8f3065`; no cross-host, power-loss, operator-fence or weighted-WAL qualification is claimed. See [record](authority-hashicorp-netns-current-fa8f3065.md).
2026-12-01 Added [Authority replicated migration fence control](authority-migration-fence-control-20261201.md): install/clear now use an engine-specific consensus control command without advancing the application cut; fenced snapshots remain blocked until snapshot v2 carries explicit fence state. Mixed-version voters, cross-host and power-loss qualification remain open.
2026-12-01 Durable migration-fence startup now uses strict canonical decoding; duplicate fields/trailing bytes fail closed before Authority open. See `authority-migration-fence-control-20261201.md`.
2026-12-01 Added [HashiCorp authenticated capability barrier](hashicorp-capability-barrier-20261201.md): the mTLS transport carries an additive `CPFS-CAP1` probe after the unchanged `CPFS-RFT1` hello, and Authority checks every static voter before a migration fence. Old/missing/partitioned voters fail closed; ordinary Raft first bytes remain compatible. Tests are same-host transport evidence only; product ELF rollout, cross-host and power-loss qualification remain open.
2026-12-01 Added [MigrationRollout target identity binding](migration-rollout-target-identity-state-20261201.md): durable HashiCorp rollout state is compared with the currently configured manifest before rollback/status/quarantine uses target evidence; drift or absence fails closed without moving directories. Formats and non-HashiCorp behavior remain compatible. This closes a local identity gap only; operator drain/fence, WAL/native conversion, cross-host and power-loss evidence remain open.
2026-12-04 state8 初始化转换的 ConfigDigest v2 绑定恢复/回滚静态路径与 per-member maps；旧无版本 state8 在读写前 fail closed，旧 state1..7 不变。见 `hashicorp-transition-path-binding-20261204.md`。
2026-12-04 新增 [Files 批量 close 锁序复用](files-publish-close-lock-order-reuse-20261204.md)：只删除本地重复排序/复制，不报告端到端吞吐或正式性能资格。

2026-12-04 Added [HashiCorp transport incarnation binding](hashicorp-transport-incarnation-binding-20261204.md): foreign Authority generations are rejected during authenticated hello, with same-host socket/process evidence only.

2026-12-04 新增 [HashiCorp transition leader consensus gate](hashicorp-transition-leader-consensus-gate-20261204.md)，首启 proof/capture 前拒绝错误共识引擎状态。

2026-12-04 Added [HashiCorp state-transfer inventory isolation](hashicorp-state-transfer-inventory-isolation-20261204.md) for symmetric source/destination tree overlap rejection.

2026-12-04 Added [HashiCorp partial activation rollback guard](hashicorp-transition-partial-activation-rollback-20261204.md) for state8 destination/quarantine member artifacts.

2026-12-04 Recorded current HEAD `1b728f7a` HashiCorp Authority netns/veth normal/race evidence in [authority-hashicorp-netns-current-1b728f7a](authority-hashicorp-netns-current-1b728f7a.md).

2026-12-04 Recorded current HEAD product Meta HashiCorp netns/veth evidence in [meta-hashicorp-netns-product-current-1b728f7a](meta-hashicorp-netns-product-current-1b728f7a.md).
2026-12-04 新增 state8 orphan activation-attempt rollback guard 记录；仅本机 partial-artifact fail-closed，未闭合 started fenced rollback、operator drain/fence、跨机、掉电或性能。见 [记录](hashicorp-transition-orphan-activation-attempt-20261204.md)。
2026-12-04 新增 rollout current source-fence gate 记录；仅消除本机 stale evidence 双写窗口，不闭合 operator drain/fence、跨机、掉电或性能。见 [记录](migration-rollout-current-source-fence-20261204.md)。
2026-12-04 新增 weighted source fence ID 接线记录；只修 legacy rollout 身份断路，不闭合 operator drain、started rollback、跨机、掉电或性能。见 [记录](migration-rollout-source-fence-id-20261204.md)。
2026-12-04 新增 whole-transition 同一 leader initial/final SeedHistory/SeedTree 绑定记录；跨成员 LogsSHA/FSM 差异仍按既有契约允许。未扩展为 serving、跨机、掉电或性能资格。见 [记录](hashicorp-whole-leader-window-history-20261204.md)。

2026-12-04 新增 [MigrationRollout source-capture bridge](migration-rollout-source-capture-bridge-20261204.md) 及 JSON 证据，记录 v9 状态、CLI/TOML 接线、真实 weighted fixture 与明确未覆盖的 operator/跨机/掉电边界。

2026-12-04 source-capture bridge 记录补充 v10 receipt 交叉绑定边界；receipt 仍提供 native manifest/domain 证明，capture 不替代转换 receipt。

2026-12-04 新增 [Authority HashiCorp netns evidence](authority-hashicorp-netns-current-5788e80a.md) 与 JSON，绑定当前 HEAD 的真实三 namespace/veth normal/race 输出及日志 SHA；明确同宿主边界。
2026-12-04 新增 MigrationRollout source-capture 单调用复用记录：只减少同一状态操作内重复 artifact 读取/解码，跨调用仍完整重读；不扩大 operator drain、WAL/native、跨机、掉电或性能结论。见 [记录](migration-rollout-source-capture-reuse-20261204.md)。
2026-12-05 [RPC 大帧认证分配优化](rpc-frame-authenticator-large-payload-20261205.md)保留大 payload 流式 HMAC，只复用有界 metadata scratch；legacy oracle、超大 metadata retention 负控和 1000x 固定微基准通过。微基准不构成 Multi-Writer 吞吐或持久性资格。
2026-12-05 当前 `9cee1dd1` 的 Auth HashiCorp 三进程 netns/veth 产品门禁 normal 5.251s、race 4.872s 通过；绑定 disk4 工件和产品 ELF SHA，仍限同宿主，不外推跨机/掉电/迁移 executor/正式性能。见[记录](auth-hashicorp-netns-current-9cee1dd1.md)。
2026-12-05 RPC 大帧认证 follow-up 只在已超64KiB时计算 metadata 预算，避免小帧额外扫描；固定 1000x 微基准已更新，仍不构成端到端性能资格。见[记录](rpc-frame-authenticator-large-payload-20261205.md)。
2026-12-05 当前 `28d3016e` 的 Auth HashiCorp 三进程 netns/veth normal 5.834s、race 4.930s 回归通过，绑定 disk4 工件与纯 Go ELF SHA；同宿主边界保持不变。见[记录](auth-hashicorp-netns-current-28d3016e.md)。
2026-12-05 [HashiCorp quarantine preflight](hashicorp-quarantine-preflight-20261205.md) closes the partial rollback window where an early member moved before a later member failed validation; full multi-directory atomicity and production migration remain open.
2026-12-05 验收矩阵与 final report 已绑定 `7c931129` 的 HashiCorp quarantine 全员预检、`28d3016e` 的 RPC 大帧 HMAC follow-up 及 Auth netns normal/race；局部性能与同宿主网络证据不提升完整生产切换验收。见[matrix](multiwriter-acceptance-matrix.md)与[report](multiwriter-final-report-20261124.md)。
2026-12-05 当前 `c1047598` 的 Meta HashiCorp iptables/netns 三 Meta+三 RF3 Data normal 8.337s、race 9.231s 通过，绑定 disk4 根和纯 Go ELF SHA；仍限同宿主网络证据。见[记录](meta-iptables-network-isolation-c1047598-20261205.md)。
2026-12-05 `SignRequest`/`VerifyRequest` 的直接字段 MAC 优化通过 exact-byte 单测与 fs/cluster normal/race；固定 1000x 认证 micro 为约 1,200--1,275 ns/9 allocs 降至 985--998 ns/8 allocs。只减少本地 header-map 读取和重复 size 格式化，不改变 RF3/quorum/Sync/确认边界，也不构成端到端资格。见[记录](request-mac-direct-fields-20261205.md)。

2026-12-05 RPC 超大 metadata streaming 优化已通过 legacy oracle、normal/race 和固定 micro benchmark；只减少临时分配，不构成端到端性能或持久性资格。见[记录](rpc-frame-authenticator-streaming-metadata-20261205.md)。

2026-12-05 RPC 大帧认证再收紧超限 metadata 的 streaming 分配：1KiB 分块写 HMAC，保留完整字段字节序和错误边界；2.25MiB fixture 的 reuse sign/verify 为64/0 B、1/0 alloc，仍非端到端资格。见[记录](rpc-frame-authenticator-large-payload-20261205.md)。
2026-12-05 acceptance matrix/final report 增加超大 metadata streaming 候选的明确局部范围；完整性能与生产切换状态保持 OPEN。见[matrix](multiwriter-acceptance-matrix.md)与[report](multiwriter-final-report-20261124.md)。
2026-12-05 `old-singlewriter-f4a764f2-3x1-qualification-20261205.md` records a current-head bounded 3×1,000 old/current matrix with independent verifier PASS and exact disk4-only artifact hashes. It is a same-host c=1 baseline after RPC encoder reuse, not an end-to-end optimization or cross-host/power-loss qualification. See [record](old-singlewriter-f4a764f2-3x1-qualification-20261205.md).

2026-12-05 新增 [HashiCorp pre-start package executor 记录](hashicorp-prestart-package-executor-20261205.md)：immutable plan/checkpoint、exact fence/membership/source cut 绑定与未启动 seed/root quarantine；只属离线同机证据，不授 WAL/native、Node.Start、serving、跨目录原子、跨机或掉电资格。
2026-12-05 Added the MigrationRollout v11 source-capture + scoped first-start/state8 record. It documents the v3 transition digest, old v2 compatibility, fail-closed artifact drift checks and the remaining operator/WAL/native/cross-host limits. See [record](migration-rollout-source-capture-firststart-20261205.md).
2026-12-05 Added the HashiCorp pre-start source-capture v2 evidence record. It covers optional capture path/SHA binding, v1 empty compatibility, drift fail-closed behavior and offline-only limits. See [record](hashicorp-prestart-source-capture-20261205.md).
2026-12-05 MigrationRollout now persists and rechecks the exact HashiCorp pre-start plan/checkpoint before external Start. This is an evidence TOCTOU boundary only; multi-member open/readback and production conversion remain open. See [record](migration-rollout-prestart-plan-gate-20261205.md).
2026-12-05 `migration-authority-target-status` 新增逐成员 HashiCorp authenticated status readback；默认只要求 elected leader Active，followers 的 Active=false 是正常状态；记录只覆盖同宿主只读 identity/frontier 校验，不覆盖启动、转换、fence/serving、跨机或掉电。见 [记录](hashicorp-target-status-readback-20261205.md)。
2026-12-05 MigrationRollout state8 target confirmation now performs an authenticated readback from every fixed HashiCorp target member before choosing the leader for whole-transition capture. The set validator requires exact member identities, one shared term/leader, one leader role and stable Last/Committed/Applied frontiers; bounded CodeUnavailable retries are read-only. This is same-host coordinator evidence and does not close WAL/native conversion, operator fencing, started rollback, cross-host or power-loss qualification. See [record](migration-rollout-status-readback-20261205.md).
2026-12-05 Fixed state8 transition path preflight to allow the release plan and its required `.complete` sibling output. Other output aliases/parent-child overlaps remain rejected before external lifecycle commands. See [record](migration-rollout-transition-path-preflight-20261205.md).
2026-12-05 State8 transition config keeps `HashiCorpSourceCapturePath` optional for lanes that do not opt into v11 source-capture; v11 still validates and binds it when present. See [record](migration-rollout-transition-optional-capture-20261205.md).
2026-12-05 `docs/authority-migration-operation-hold-20261205.md` records the durable Authority operation token: it is consensus-replicated, persisted in the existing fence/snapshot path, guarded by an all-voter capability, and blocks explicit fence clear until the exact digest-bound token ends. Real three-process mTLS plus restart/snapshot evidence is same-host only; started rollback, operator drain, cross-host, power-loss and formal performance remain OPEN.
2026-12-05 Started rollback now has an additive nested durable intent bound to the source fence and Authority operation token/digest; legacy offline rollback and Step fail closed until a dedicated executor exists. Record the target drain/quarantine/release work as OPEN; this document reports only local state and source-binding evidence. See [record](migration-rollout-started-rollback-intent-20261205.md).
2026-12-05 Product RPC routing now exposes the exact Authority operation-hold begin/end handlers through Meta/Auth authenticated migration-admin paths; this is dispatch coverage only and does not claim started rollback, owner drain, target readback, cross-host or power-loss qualification. See [record](authority-operation-hold-product-route-20261205.md).
2026-12-05 Started rollback intent documentation now records that only Bind may set `hold_started` and ended intents cannot be rebound; post-End crash recovery is still OPEN.
2026-12-05 The started rollback record also documents the durable post-End observer: token removal plus unchanged base digest is the only accepted ACK-loss result, and closed-state/executor work remains OPEN.
2026-12-05 `migration-rollout-started-rollback-proof-20261205.md` records the strict canonical owner/target proof boundary and its real weighted-hold tests. It is evidence-input validation only; owner/target lifecycle, quarantine executor, finalizer, cross-directory, cross-host and power-loss remain OPEN.
2026-12-05 The started rollback proof record now documents bounded non-symlink file loading; file loading remains read-only evidence validation and does not execute commands or prove lifecycle completion.
2026-12-05 The started rollback proof record now documents the separate fsynced monotonic checkpoint sidecar; it records coordinator progress only and leaves owner/target execution, cross-directory atomicity, cross-host and power-loss OPEN.
2026-12-05 The proof record documents canonical member-set digest recomputation as an internal consistency guard; remote manifest and post-stop disk inventory/map verification remain OPEN.
2026-12-05 `authority-operation-response-validation-20261205.md` records the live-safe authenticated Begin/End response validators. Offline fence reads remain recovery-only; full started rollback execution and physical qualifications stay OPEN.
2026-12-05 Added [live operation response](migration-rollout-live-operation-response-20261205.md): started rollback consumes authenticated Authority Begin/End results without reopening a live source writer; offline bind/observe stay recovery-only, and no executor or distributed qualification is implied.
2026-12-05 Added [live proof response](migration-rollout-live-proof-response-20261205.md): started rollback owner/target proofs can bind to a live authenticated Begin result without offline bbolt reads; owner drain and target stop APIs remain open.
2026-12-06 Added [live checkpoint response](migration-rollout-live-checkpoint-response-20261206.md): active started-rollback sidecar stages consume authenticated Begin results without offline fence reads; End/closed and lifecycle qualification remain open.
2026-12-06 Added [live End checkpoint](migration-rollout-live-end-checkpoint-20261206.md): hold_ended/closed sidecar stages consume authenticated token-absent End responses without bbolt reopen; owner/target executor and physical qualifications remain open.
2026-12-06 Corrected a started-rollback checkpoint lifecycle gap: owner_drained and later active stages require HoldStarted, while prepared remains pre-bind. The fix does not add lifecycle or distributed qualification.
2026-12-06 当前 HEAD e0bd6eff 的 Authority HashiCorp owned netns/veth 多数派门禁 normal 1.408s、race 3.624s 通过；范围仅同宿主 Linux 网络，不覆盖跨机、掉电、operator drain/fence、production rollout 或正式性能。见[记录](authority-hashicorp-netns-e0bd6eff-20261206.md)。
2026-12-06 Current HEAD 55be213f reran Meta/Auth HashiCorp product netns/veth gates on disk4 (Meta 15.858s/17.520s, Auth 3.878s/5.181s normal/race). Scope remains same-host Linux only; cross-host, power-loss and full production rollout stay open. See [record](meta-auth-hashicorp-netns-55be213f-20261206.md).

2026-12-06 Added [started rollback executor](migration-rollout-started-rollback-executor-20261206.md): a caller-owned authenticated OwnerDrain scope encloses operation responses, live proof callbacks, outside-lock per-member quarantine, fsynced retry checkpoints, and exact End/closed finalization. Target Stop/readback, cross-directory atomicity, cross-host and power-loss qualification remain open.
2026-12-06 `7add4bd1` records sidecar bundle-parent preflight: known non-directory/unusable parent errors are rejected before member sidecar publication. The preflight is fail-closed only for the observed path and does not provide cross-directory atomicity, cross-host or power-loss evidence.
2026-12-06 Added the versioned HashiCorp materialization checkpoint marker. It records only a fully revalidated offline pre-start package; it does not claim weighted WAL conversion, Node.Start, serving authorization, cross-directory atomicity, cross-host or power-loss evidence. See [record](hashicorp-materialization-checkpoint-20261206.md).
2026-12-06 The first-start CLI can now bind its existing offline plan/checkpoint to a versioned materialization marker for prepare/inspect; rollback rejects the marker option. This remains pre-start evidence only, with WAL conversion, Node.Start, serving, cross-directory, cross-host and power-loss qualification open. See [record](hashicorp-prestart-materialization-cli-20261206.md).
2026-12-06 `MigrationRollout` now optionally binds a no-replace HashiCorp materialization checkpoint path and canonical digest into state/status. Marker-enabled scoped pre-start uses transition digest v5; old v2-v4 configs remain byte-compatible. Initial state and pre-Start inspection reject marker drift. This is offline fail-closed evidence only; WAL/native conversion, Node.Start, serving, cross-directory, cross-host, power-loss and performance remain open. See [record](migration-rollout-materialization-binding-20261206.md).
2026-12-06 The rollout target phase rechecks the bound materialization marker after StartCommand before target proof/transition readback, rejecting a changed marker as proof failure. This only closes a coordinator TOCTOU gap; target lifecycle, WAL/native conversion, serving, cross-directory, cross-host, power-loss and performance remain open. See [record](migration-rollout-materialization-readback-20261206.md).
2026-12-06 Added the authenticated Authority operation RPC adapter with per-call connection ownership and exact Begin/End token/fence-digest validation. It does not implement owner drain, target Stop/readback, quarantine or full production rollback assembly. See [record](migration-authority-operation-rpc-adapter-20261206.md).
2026-12-06 Create-with-lease batch expiry validation now uses one captured clock observation per bounded reply; the focused benchmark records a small local parser improvement only. Lease/Fencing, Sync, formats and end-to-end qualification remain unchanged. See [record](files-create-batch-expiry-clock-20261206.md).
2026-12-06 Added the versioned HashiCorp target stop-intent marker: canonical no-replace publication binds rollout/fence/target/member identity and is fsynced. It is only a durable request and read-only binding check; it does not stop processes or prove post-stop inventory. See [record](hashicorp-target-stop-intent-20261206.md).
2026-12-06 Added the authenticated HashiCorp target stop-acceptance protocol. It validates the exact durable intent and returns only `accepted`; Meta/Auth cancellation, wait and post-stop readback remain supervisor responsibilities. See [record](hashicorp-target-stop-protocol-20261206.md).
2026-12-06 Hardened the shared HashiCorp pre-start no-replace publisher: exact existing and concurrent-link-loser retries now use bounded regular-file reads and sync the parent directory before success. See [record](hashicorp-prestart-publish-retry-fsync-20261206.md).
2026-12-06 Added a strict HashiCorp target stop-completion marker for an external supervisor: exact stop-intent/member/supervisor binding, exit status and optional post-stop inventory digest with no-replace fsync. It is evidence only and does not stop/wait or authorize serving. See [record](hashicorp-target-stop-completion-20261206.md).
2026-12-06 Added `HashiCorpTargetStopSupervisor`: accepted RPC → caller-owned cancel → wait/exit status → optional inventory → durable completion, with completion-first idempotent retry. It does not end Authority holds or claim distributed drain/serving. See [record](hashicorp-target-stop-supervisor-20261206.md).
2026-12-06 `HashiCorpTargetStopSupervisor.RequireInventory` adds a strict caller-owned mode that requires a canonical post-stop inventory digest for new and persisted completions; default stop-only behavior remains compatible. This does not create a production inventory producer or close Authority End/quarantine. See [record](hashicorp-target-stop-supervisor-20261206.md).
2026-12-06 Added `HashiCorpTargetStopHandlerWithCallback` as a bounded composition hook: callback errors fail closed before Accepted, and the callback must only enqueue an external supervisor signal. Meta/Auth route and Run wiring remain OPEN. See [record](hashicorp-target-stop-callback-20261206.md).
2026-12-06 Meta/Auth migration-admin dispatch recognizes target-stop only through an explicit optional handler and fails closed when absent; Auth classifies it before the metadata-role path. No implicit Run self-cancel/Wait was added. See [record](hashicorp-target-stop-product-route-20261206.md).
2026-12-06 MetaServer/AuthServer now expose the optional `TargetStopHandler` assembly field and pass it to the target-stop route; nil remains fail-closed and Run owns no stop/wait lifecycle. See [record](hashicorp-target-stop-handler-injection-20261206.md).
2026-12-06 Meta/Auth Run assembly now accepts an optional target-stop handler injection and keeps nil routes fail-closed. This is a composition seam only; no automatic cancel/Wait/readback or serving authorization. See [record](hashicorp-target-stop-handler-injection-20261206.md).
2026-12-06 Target-stop acceptance now hashes the exact canonical intent bytes retained by strict loading, avoiding a second marshal and full validation on the authenticated request path. Marker format, authentication and lifecycle boundaries are unchanged; local microbenchmark only. See [record](hashicorp-target-stop-intent-hotpath-20261206.md).
2026-12-06 HashiCorp `release_pending` recovery now checks the materialization marker and opened target inventory digest before ResumeServing; changed target state fails closed without a serving grant. This is a local TOCTOU repair, not cross-host or power-loss evidence. See [record](migration-rollout-release-readback-gate-20261206.md).
2026-12-06 Product Meta/Auth command assembly now owns an asynchronous bounded target-stop cancellation bridge around Run. It closes only local Accepted→cancel→Run-return ordering; Authority End/quarantine, distributed readback, cross-host and power-loss remain OPEN. See [record](hashicorp-target-stop-product-lifecycle-20261206.md).
2026-12-06 Bound current commit `05516807` to fresh real Meta/Auth HashiCorp netns/veth normal+race reruns (4.880/7.085s Auth; 16.029/11.382s Meta) on disk4. This is same-host majority-loss evidence only. See [record](current-head-target-stop-netns-05516807-20261206.md).
2026-12-06 The Auth netns helper now invokes the product Run through the bounded target-stop lifecycle bridge; a later current-head rerun will bind the updated helper source and timings. The gate still does not send a target-stop RPC.
2026-12-06 Current commit `3bb94f5c` rebinds the Auth helper wrapper evidence (4.173s normal, 6.568s race); Meta timings remain the same product binary rerun. The gate still does not send a target-stop RPC. See [record](current-head-target-stop-netns-3bb94f5c-20261206.md).
2026-12-06 Current commit `fb8a9d1b` Auth HashiCorp netns/veth rerun sends an authenticated target-stop RPC, validates `accepted`, and observes target Run return (normal/race 5.594s/8.014s on disk4). This remains same-host lifecycle evidence only; completion/readback, Authority hold/quarantine, cross-host and power-loss qualification remain OPEN. See [record](current-head-target-stop-rpc-netns-fb8a9d1b-20261206.md).
2026-12-06 Current commit `671469b2` Meta HashiCorp netns/veth rerun sends an authenticated target-stop RPC, validates `accepted`, and observes target process return (normal/race 19.868s/17.264s on disk4). This remains same-host lifecycle evidence only; completion/readback, Authority hold/quarantine, cross-host and power-loss qualification remain OPEN. See [record](current-head-meta-target-stop-rpc-netns-671469b2-20261206.md).
2026-12-06 Auth netns evidence now includes an explicit subprocess-liveness check after veth isolation, so endpoint loss cannot pass solely because the process exited. Scope remains same-host Linux only. See [record](auth-netns-liveness-guard-20261206.md).
2026-12-06 Meta product netns isolation evidence now checks liveness of all isolated followers before treating leader Active loss and mutation rejection as a partition result. This is a test-correctness guard only and remains same-host; cross-host, power-loss and production lifecycle stay open. See [record](meta-netns-liveness-guard-20261206.md).
2026-12-06 Started rollback completion assembly now has a manifest-bound adapter that rejects missing/extra member maps and intent identity drift before canonical marker loading. It remains a read-only same-host evidence boundary; no live stop/readback, Authority End, cross-host or power-loss qualification is implied. See [record](migration-rollout-target-completion-manifest-adapter-20261206.md).
2026-12-06 Added records for the manifest-bound target stop/inventory set and Authority HashiCorp netns process-liveness guards. Both are same-host/caller-owned boundaries; neither qualifies production CLI lifecycle, cross-host networking or power-loss recovery.
2026-12-06 Added the typed HashiCorp executor-factory assembly record. It documents exactly-one callback/set selection and remains caller-owned same-host evidence without CLI, cross-host or power-loss qualification.
2026-12-06 Added the Authority HashiCorp netns liveness-guard record for fence leader-kill and read-admission checkpoints. It remains same-host network evidence and does not qualify cross-host or power-loss behavior.
2026-12-06 Updated the acceptance matrix, environment ledger and final report with the `6d8bb620` Authority netns liveness evidence and the `7939c4e5` typed rollback assembly boundary. These records remain same-host/caller-owned evidence and keep production lifecycle, cross-host, power-loss and formal performance rows open.
2026-12-06 Added the two-phase target-stop boundary record: a durable accepted/stopped receipt and crash-retry protocol are required before claiming all-member stop-before-inventory evidence. The incomplete in-memory experiment was discarded.
2026-12-06 Tightened the two-phase target-stop record: accepted-only recovery requires target-owned durable stopped evidence or a real same-target `RecoverAccepted` query; coordinator-only receipts cannot remove the Wait-to-publish crash window.
2026-12-06 Added the target-owned versioned HashiCorp target-stop accepted marker. It canonicalizes and fsyncs the exact intent path/SHA, member, caller and `AcceptedAt` with no-replace retries; the handler persists it before callback/Accepted and reuses the same ACK on retry. Callback rejection leaves only acceptance identity, not queue, stopped, inventory, End, cross-host or power-loss proof. See [record](hashicorp-target-stop-accepted-marker-20261206.md).
2026-12-06 Recorded the Auth product netns manifest assembly fix: the opt-in fixture now uses a real empty-cut weighted source, canonical migration/target publication, and explicit per-member Authority roots before HashiCorp engine open. Product and helper same-host gates passed; target Stop→batch inventory and full rollback lifecycle remain open. See [record](hashicorp-auth-netns-manifest-assembly-20261206.md).
2026-12-06 Recorded the real Auth product Stop→batch inventory gate: three authenticated targets stop, one explicit state-map Inspect+SHA runs after all stopped markers, and three completions reuse that digest. Scope is same-host/disk4; owner hold/quarantine/End, weighted conversion, cross-host and power loss remain open. See [record](hashicorp-auth-netns-batch-inventory-20261206.md).
2026-12-06 Recorded the Meta product netns migration/root-set assembly and three-member Stop→batch inventory: canonical manifests precede HashiCorp open, staged identities are loaded, and one explicit Inspect+SHA feeds all completions. Same-host product gate passed; full rollback lifecycle remains open. See [record](hashicorp-meta-netns-batch-inventory-20261206.md).
2026-12-06 Recorded the real Meta product Stop→batch inventory gate: three Meta targets stop over authenticated RPC, all stopped markers precede one explicit state-map inspection, and completions share its digest. Scope is same-host/disk4; full started rollback and physical qualifications remain open. See [record](hashicorp-meta-netns-batch-inventory-20261206.md).
2026-12-07 The acceptance matrix now starts with the current-head source binding for the normal/race Authority, Auth product and Meta product network evidence; keep its same-host-only scope and open production/cross-host/power-loss rows explicit. See [matrix](multiwriter-acceptance-matrix.md) and [record](current-head-netns-multiwriter-20261207.md).
2026-12-07 Added the scoped owner-drain session record for the channel-owned local barrier primitive. It explicitly leaves production Meta/Auth wiring, target lifecycle, quarantine/End, cross-host and power-loss qualification open. See [`migration-owner-drain-session-20261207.md`](migration-owner-drain-session-20261207.md).
2026-12-07 Recorded the Auth Run owner-drain operation session. It holds Auth's local mutation/apply barrier across authenticated Authority Begin/End with strict route parsing and an explicit parent shutdown boundary; target lifecycle, Meta generation retirement, quarantine, cross-host and power-loss rollout remain open. See [record](auth-owner-drain-operation-session-20261207.md).
2026-12-07 Bound the real AuthServer.Run owner-drain session regression: isolated weighted Run accepted authenticated Fence→Begin→Status→End and retained the token only between Begin and End. It remains same-host single-process evidence; complete rollout, cross-host and power-loss rows stay open. See [record](auth-owner-drain-operation-session-20261207.md).
2026-12-07 The acceptance matrix binds the real AuthServer.Run owner-drain regression to source `d33472b3` with its same-host single-process scope and open Meta/target/cross-host/power-loss rows. See [matrix](multiwriter-acceptance-matrix.md).
2026-12-07 Recorded the owner-drain local detach boundary: generation retirement may release its local Quiesce callback while preserving a retryable exact Authority End session. No Meta registry, target lifecycle, quarantine, cross-host or power-loss qualification is claimed. See [record](migration-owner-drain-detach-20261207.md).
2026-12-07 Recorded the channel-owned owner-drain generation registry. It retains exact detached operations and waits for pending Begin before local retirement; Meta production wiring, target lifecycle, quarantine, cross-host and power-loss remain open. See [record](migration-owner-drain-registry-20261207.md).
2026-12-07 Recorded Meta Run wiring for the generation registry: exact Files generations register before publication and retire before active pointer removal; parent shutdown releases local sessions without Authority End. This remains same-host assembly evidence, not complete rollback or physical qualification. See [record](meta-owner-drain-registry-20261207.md).
2026-12-07 Recorded the Begin-backed owner-drain adapter: Session/Registry Begin responses are checked against the exact operation and digest, run failures retain the hold, and End remains an explicit executor callback. See [record](migration-owner-drain-operation-adapter-20261207.md).
2026-12-07 Started-rollback endpoint validation now requires the exact `/v1/control` or `/v1/auth/control` path because `DialRPC` does not append Meta/Auth service routes. A path is caller-supplied and no service/state inference is allowed; this remains assembly hardening, not full rollback or cross-host evidence. See [record](migration-rollout-runtime-control-endpoint-20261207.md).

2026-12-07 The Auth product target-stop race gate exposed an EOF window
2026-12-07 Added the owner-proof RPC record. It documents exact operation
binding and callback-scoped Meta/Auth evidence; it must not be summarized as a
complete started-rollback or physical qualification.
2026-12-07 Added the owner-proof materializer record. It documents no-replace
evidence retention and strict envelope construction; target lifecycle and
physical qualification remain open.
2026-12-07 Started-rollback CLI owner wiring is now explicit: `operation.proof` is fetched from the configured Authority endpoint on every attempt, the returned fence source must match supplied owner identity/incarnation, callback evidence and the canonical owner envelope are retained at separate no-replace paths. No complete lifecycle or cross-host/power-loss qualification follows. See [record](migration-rollout-cli-owner-proof-live-20261207.md).
2026-12-07 Bound source commit `ce2a05ca` real disk4 network evidence to rebuilt ELF SHA-256 `98f69dfd...`: Meta veth/iptables and Auth product normal/race gates passed after the census correction. This does not qualify cross-host, power-loss, complete rollback or formal performance. See [record](current-head-netns-census-ce2a05ca-20261207.md).
2026-12-07 Started-rollback CLI required-input validation is deterministic after replacing map iteration with an ordered list; the change affects diagnostics only and leaves lifecycle/protocol boundaries unchanged. See [record](migration-rollout-cli-validation-order-20261207.md).
2026-12-07 HashiCorp state inventory now reuses one static configuration digest across member workers; normal/race authority tests pass. The change is a local inventory optimization only, not formal performance or physical qualification. See [record](hashicorp-state-inventory-static-digest-20261207.md).
2026-12-14 Local RAID0 remote export record: [local-remote-raid0-20261214.md](local-remote-raid0-20261214.md) defines the explicit one-owner `server meta --local-export` deployment. It documents the storage/GPU client cutover, static-auth and lock requirements, StatFS visibility and the unchanged local writeback confirmation boundary; no GPU throughput or cross-host qualification is claimed.

2026-12-10 Five-track review at `89430831`: [multiwriter-five-track-review-89430831-20261210.md](multiwriter-five-track-review-89430831-20261210.md) supersedes the `4a14a4f3` plan and withdraws the implicit "started-rollback → original weighted source" step. The retained weighted source is byte-stable and fenced, target post-cut writes exist, and no reverse migration/merge exists. P0 is now R0 stable target-cut audit + versioned reverse manifest, R1 offline HashiCorp→weighted genesis with same-cut native DBs, R2 CLI prepare/rollback with quarantine and two SIGKILL windows, R3 real multi-process conversion and byte readback, R4 started-rollback→reverse composition. P1 write path starts with product 10k c8 block/off-CPU; P2/P3/P4 remain as before. Production default, cross-host, power loss, 24h and formal performance remain OPEN.

2026-12-10 Reverse migration operator lifecycle: [authority-hashicorp-reverse-cli-20261210.md](authority-hashicorp-reverse-cli-20261210.md) adds `server migration-authority-reverse prepare|rollback`, complete weighted member binding, deterministic crash-visible staging, strict prepared engine/journal/cut/domain/Raft validation and one-rename quarantine. Retained cut 47 passed the product CLI; a real 16 MiB prepare SIGKILL left the destination unpublished, preserved the source, made a blind retry fail closed and completed after residue archival; rollback and repeated-rollback rejection passed (17.20s). Native replay/readback, serving, composition, cross-host and power loss remain OPEN.

2026-12-10 HashiCorp reverse genesis: [authority-hashicorp-reverse-genesis-20261210.md](authority-hashicorp-reverse-genesis-20261210.md) adds an offline primitive that inspects a stopped HashiCorp target cut, validates the complete journal/hash/domain watermarks and rejects pending/serving/foreign engine/active deletion fence or serving drain, rewrites the journal copy into a new weighted identity, provisions weighted Raft and publishes a v1 reverse manifest. Native DBs are intentionally not copied; empty natives must replay the journal. Real retained target cut 47 replayed to applied=47 with matching domain watermarks in 1.54s. Offline only; native/Data readback, CLI, serving, started-rollback composition, cross-host and power loss remain OPEN.
2026-12-10 Five-track review at HEAD `9db32616`: [multiwriter-five-track-review-9db32616-20261210.md](multiwriter-five-track-review-9db32616-20261210.md) consolidates the current scoped evidence and orders P0 clean-HEAD interleaved write-path A/B, P1 HashiCorp/started-rollback operator preflight/drain/rollback contract, P2 >4-member lifecycle, P3 bounded RAID/EC rebuild-write, P4 direct/session churn and P5 external qualification. No production default switch or new PASS; cross-host, power loss, 24h, K8s/HSM/remote audit and formal performance remain OPEN.
2026-12-10 Serving-drain target guard: [authority-serving-drain-expect-node-20261210.md](authority-serving-drain-expect-node-20261210.md) adds optional `server drain begin --expect-node` so an operator who names a follower cannot silently drain the serving leader through the existing single forward. The exact member must answer as one unique active leader endpoint and a follower target fails before mutation; follower serving drain, `>3` members, external supervisor, cross-host, power loss, 24h and formal performance remain OPEN. No Authority, wire, snapshot or drain-record change.
2026-12-10 Clean-HEAD interleaved write-path A/B: [writepath-coalescer-clean-interleaved-20261210.md](writepath-coalescer-clean-interleaved-20261210.md) reuses one ELF (`d1e888dd...`, source `c8de999e`, write-path code equal to `9db32616`) across three interleaved off/on pairs of 10,000 x 4 KiB files at c=1/2/4/8. All 24 cells report 10,000 `durable_closed`, zero failures and full readback. c=8 improves 39.6% ops/s with p99 89.9→54.8 ms, c=4 improves 17.2% with p50-16%, and c=1/c=2 stay within a small/noise band. Default remains off; RF3 per-write receipts were not verified, and cross-host, power loss, 24h and formal performance remain OPEN.
2026-12-10 Serving-drain preflight: [authority-serving-drain-preflight-20261210.md](authority-serving-drain-preflight-20261210.md) adds read-only `server drain preflight` that audits answered seeds, a unique active stable leader, one ClusterID, expected engine/member set and declared active drains, printing a canonical go/no-go before returning an error. No mutation, wire, snapshot or record change. Contact views are not quorum reads; follower drain, under-migration, `>3` members, external supervisor, cross-host and power loss remain OPEN.
2026-12-10 Authority production rollout contract: [authority-production-rollout-contract-20261210.md](authority-production-rollout-contract-20261210.md) consolidates executable preflight, leader-only rolling drain with `--expect-node`, HashiCorp target status, started-rollback, offline reverse rollback and fail-closed rules, including the explicit absence of follower exclusion and any production-default switch. External cross-host, power loss, 24h, K8s/HSM/remote-audit blockers remain OPEN.
- [Migration rollout target production-address preflight](migration-rollout-target-production-preflight-20261211.md): default-off rollout gate for every effective HashiCorp target config before source stop/fence; state v13 durably binds the policy. Same-host static checks only; cross-host/power-loss/24h/formal performance remain OPEN.
2026-12-11 Production rollout preflight chain guard: document the in-process CLI/source-quorum/target-map/Preflight boundary in `migration-rollout-source-quorum-preflight-20261211.md`; built-binary and cross-host rollout remain OPEN.
2026-12-14 Raw-first direct capability record: `writepath-raw-first-capability-20261214.md` documents the optional immutable `VolumeInfo.RawFirst` session bit, RF3+namespace foreground raw acknowledgement, and independent placement/namespace CAS compaction. Production `cmd/server` assembly and restart/performance evidence are intentionally tracked separately.
2026-12-14 Raw-first crash/restart record: `writepath-raw-first-crash-20261214.md` binds child SIGKILL after raw acknowledgement to replacement startup scanning, placement CAS, namespace CAS and readback. It is same-host Local RF3 evidence, not power-loss/cross-host/formal performance qualification.
2026-12-14 Raw-first logical-version record: `writepath-raw-first-logical-version-20261214.md` records the live-writer CAS conflict found by the disk-backed A/B and the scoped representation-insensitive direct token fix; legacy strict versions remain unchanged.
2026-12-14 Raw-first disk2 A/B record: `writepath-raw-first-disk2-ab-20261214.md` measures 64 KiB writes at 1/8/32 writers over three runs. Raw-first improves only single-writer confirmation and loses aggregate throughput at 8/32 writers because compaction repeats RF3 upload plus placement/namespace CAS. Zero failures; raw-first remains default-off and is not a 100 MB/s fix.
2026-12-14 Added [raw-first quiet-window profile](writepath-raw-first-quiet-profile-20261214.md): an 8-writer disk2 profile localized the regression to compactor overlap with RF3 Data PUT/fsync and Snapshot allocation, not mutex contention. `AsyncCompactor` now waits 100ms after the latest raw hint before background replacement; the foreground raw RF3+namespace durable boundary and placement/namespace CAS are unchanged. The post-change 40x sanity run is diagnostic only; cross-host, power loss, 100k/1M and formal performance remain OPEN.
2026-12-14 Added [direct durability isolation](writepath-direct-durability-isolation-20261214.md): a matched 4 KiB in-memory versus three-Local-Data diagnostic added about 1.63ms/op for file persistence; `perf` counted fsync/fdatasync but fixture setup is included. The result is not cross-host or formal performance. The next candidate is a crash-prefix-proven persistent-lease/batched-window protocol, not disabled Sync or async acknowledgement.
2026-12-14 Added [aligned fixed/raw begin+prepare fast path](writepath-begin-prepare-aligned-20261214.md): `direct.begin_prepare` now accepts complete chunk-aligned non-zero windows behind the additive `VolumeInfo.begin_prepare_full_window` capability. Partial/unaligned writes retain the preimage-preserving scalar path, and old peers omit the capability and continue to use `direct.begin` + `direct.prepare`. Focused normal/race tests cover readback, malformed replies and old-peer fallback. A single isolated disk2 20x screen measured sync-gzip 20.62 MB/s versus raw-first-gzip 20.99 MB/s; this is diagnostic only, not formal throughput or cross-host evidence.
2026-12-14 Added the local fixed-RAID0 remote export write-scheduling note: `ConcurrentWrites` is default-off and local-core-only, so concurrent compatibility HTTP bodies can overlap the core raw writeback queue without changing the confirmation boundary. GPU throughput still requires a real post-deployment measurement; same-host tests are not cross-host qualification. See [local RAID0 remote export](local-remote-raid0-20261214.md).
2026-12-14 Bound the post-`fa5899ca` GPU local-export diagnostic in [local-remote-raid0-20261214.md](local-remote-raid0-20261214.md): one 256 MiB direct FIO write/read measured 94.353/114.276 MB/s, SHA/readback and cleanup passed, and `df -Th` reported 14T. This is a single real-path diagnostic only; the 100 MB/s write target, cross-host qualification and formal performance remain open.
2026-12-14 The local-export GPU tuning record also covers fs/core's bounded raw quiet-window scheduler: 100ms after raw activity, 2ms polling while raw jobs are in flight, and an UnderPressure escape hatch. It is a local scheduling optimization only; the next deployment may use one same-spec diagnostic, not unrelated repository matrices.
2026-12-14 Bound the valid `98c9b2b8` local-export diagnostic in [local-remote-raid0-20261214.md](local-remote-raid0-20261214.md): write `92.183 MB/s`, read `116.914 MB/s`, SHA/cleanup/14T StatFS passed. The 30s wrapper timeout attempt is excluded; no improvement or formal qualification is claimed, and the next code step must target one identified wait.
2026-12-15 Bound the valid `1b367fa3` local-export diagnostic in [local-remote-raid0-20261214.md](local-remote-raid0-20261214.md): write `93.336 MB/s`, read `117.016 MB/s`, SHA/cleanup/14T StatFS passed after deploying the request-bound STS reuse. The write target remains open; this is one real-path diagnostic only, not formal/cross-host qualification, and no repeat is planned before another measured code change.
2026-12-15 Raw-cache profile: a single 12s write load while sampling the deployed owner/codec worker placed about 32.5% of samples in `writer.Store.publishReserved` XFS writes, with kernel page-allocation/compaction frames above it. This is attribution only (no A/B or throughput result); the targeted follow-up is `fdatasync` for raw file contents plus the unchanged post-rename directory fsync.
2026-12-15 Bound the valid `b70faaaa` local-export diagnostic in [local-remote-raid0-20261214.md](local-remote-raid0-20261214.md): write `90.780 MB/s`, read `116.660 MB/s`, SHA/cleanup/14T StatFS passed. No end-to-end improvement is claimed; the next code step targets the per-1MiB HTTP/control round trip and does not repeat this workload first.
2026-12-15 Raw-cache follow-up attempts Linux O_DIRECT for complete page-aligned mmap-backed raw chunks and falls back for partial/foreign buffers or unsupported filesystems; `fdatasync`, rename and directory fsync remain unchanged. No throughput claim exists until one post-deployment diagnostic.
2026-12-15 性能调试文档只绑定与本次源码变更直接相关的一轮真实诊断；同一候选不得
反复 A/B。普通局部实现遵循根 AGENTS 的受影响包测试范围，文档提交只核对链接、命令、
源码版本和实测原件；全仓测试、固定副本/RAID 矩阵、长测和正式性能资格不因文档更新
重复运行。单次 GPU 路径结果必须保留 SHA、清理、`df -Th` 和未完成资格说明。
2026-12-15 Added [Data local transform](data-local-transform-20261215.md): raw-first replacement may let same-RF3 Data nodes encode their local immutable raw source and return exact receipts; old/mismatched nodes retain the original PUT fallback. The document records unchanged descriptor/volume/Sync/confirmation boundaries and focused-only validation; it makes no cross-host, power-loss or formal performance claim.
2026-12-15 Raw-first local Data transform and crash-prefix evidence is recorded in `data-local-transform-20261215.md` and the acceptance matrix: same-RF3 Data-local encoding is optional and falls back to PUT; the existing SIGKILL/reopen prefixes cover pre-transform and post-placement-CAS recovery. This is same-host RF3 process-crash evidence only, not cross-host, physical power-loss, remote codec parity or formal performance. Documentation changes only require link/version/diff checks; do not rerun unrelated matrices.
2026-12-15 Added [foreground compaction scheduling and raw deployment](writepath-foreground-compaction-raw-20261215.md): a measured local-export profile found gzip worker CPU contention, so core now yields staged compaction during active foreground writes with an UnderPressure escape hatch. The live RAID0 owner uses the existing per-chunk `raw` codec to bypass that worker; old compressed refs remain readable. Validate focused core normal/race/vet/build plus one post-deploy GPU diagnostic only; do not claim JSON-RPC, cross-host or formal performance.
2026-12-15 Cleanup evidence: the stale `cpfs-remote-20261214` gzip cluster and `cpfs-fio-bench-20261214` cluster were stopped by exact command identity, with only their two `/mnt/cpfs-fio*` mounts unmounted and no data deletion. GPU's root `@reboot` mount script now targets local-export `7480` instead of `7420`; the old script is retained as `.pre-7420`. Future diagnostics use only the current `/cpfs` path. See [foreground/raw record](writepath-foreground-compaction-raw-20261215.md).
2026-12-15 Current-only evidence: after the stale benchmark routes were stopped and GPU cron was changed to `7480`, the sole active GPU `/cpfs` diagnostic measured 95.8/113 MB/s write/read with matching SHA, cleanup and 14T StatFS. No material uplift is claimed; future performance work must use only this route. See [foreground/raw record](writepath-foreground-compaction-raw-20261215.md).
2026-12-15 Raw foreground quiet-window fix: every non-empty staged foreground write refreshes the existing atomic activity timestamp, including partial 4 MiB chunks, so the asynchronous uploader cannot start in a small-write gap. The 100 ms/2 ms local scheduling bounds and pressure escape remain; no namespace/CAS/Lease/Fencing/Sync/fsync/ACK/recovery/format change. See [record](writepath-raw-quiet-window-20261215.md). Validate only affected core normal/race tests and do not repeat the current-only GPU FIO until the next source target is complete.
2026-12-15 RAID0 direct file import: the selected single RAID0 part can be published from a seekable source without `Array.spool`; same-filesystem Local uses an immutable hard link, cross-device/other backends use one direct stream, and ErrExists still performs part checksum verification. Non-RAID0 and reader paths retain spool/parity behavior. No format/Sync/confirmation boundary changed. See [record](writepath-array-import-20261215.md). Validate backend normal/race/vet/build before one current `/cpfs` diagnostic.
2026-12-15 Added [HTTP foreground transfer](writepath-http-foreground-transfer-20261215.md): the compatibility write path now keeps the optional core foreground hint across body transfer through ACK. It is scheduling-only and carries no throughput claim; validate affected core/Files tests only.
2026-12-15 Source-level GPU write fix: local-export may advertise the additive `FastLocalWrite` capability. One authenticated POST carries each bounded body and replaces the per-window `write.plan` + PUT pair; static identity MAC, session/handle/offset/hash/length checks, bounded replay IDs, Gate/admission, core WriteAt and ACK receipt preserve the existing ownership/durability boundary. Old peers retain the plan path. Validate affected Files/cmd normal+race/vet/pure build, then one current GPU diagnostic only after deployment; no old benchmarks or unrelated matrices.
2026-12-15 Local-export fast-write deployment: exact `412d8f95` ELF (`a45a8c9b...c6d453`) is live on the owner and GPU client; one current 8s direct 1MiB/iodepth16 write measured 112.561 MB/s with 0 errors and exact readback on `14T fuse.compactfs`. GPU `eno1` is 1GbE, so this is approximately 90% of link ceiling and meets the requested 100 MB/s class for one diagnostic only; no formal/cross-host/power-loss claim and no old matrices rerun. See `writepath-http-fast-local-write-20261215.md`.

- [独占本地卷后台回收](private-local-reclaim.md) 记录有界提示、并发保护、对象根约束及验证命令。不得将此本机功能用于推定集群回收、物理快照或断电保证。
