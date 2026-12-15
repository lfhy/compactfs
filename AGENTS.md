- 2026-12-15 PERF IMPLEMENTED scoped（direct Data client reuse）：同一 direct read window 和同一 RF3 object upload 复用一个短生命周期 `clusterdata.Client`，以不可变 `Transfer→Credentials` 表逐请求签名/验签；renew 后新凭据仍新建 client，slot=3、HTTP transport、RF3/Lease/Fencing/CAS/Sync 边界不变。只跑受影响 Files 定向 normal/race、包级 vet/纯 Go build；不跑 FIO、固定副本、RAID/EC 或长矩阵。见 [记录](docs/writepath-data-client-reuse-20261215.md)。

- 2026-12-15 PERF IMPLEMENTED scoped（raw-first fallback descriptor）：`direct.begin_prepare` 忙回退到 `direct.prepare` 时，canonical raw leaf 复用已知 hash 构造 `NewRawDescriptor`；压缩、representation 不一致或长度异常保留 `NewScopedDescriptor`。RF3、Lease/Fencing、mapping CAS 和确认边界不变。只跑受影响 Files 定向测试、必要 race、包级 vet/纯 Go build；不跑 FIO、固定副本、RAID/EC 或长矩阵。见 [记录](docs/writepath-raw-fallback-descriptor-20261215.md)。

- 2026-12-15 PERF IMPLEMENTED scoped（raw direct-read hash reuse）：Data transfer 已验证 canonical raw leaf 的 `EncodedHash`/长度后，Files 读路径不再对同一 raw window 二次 `DecodeVerified`/hash；压缩、CDC、缺失或 representation mismatch 仍完整解码校验。只跑受影响 Files 定向测试、必要 race、包级 vet/纯 Go build；不跑 FIO、固定副本、RAID/EC 或长矩阵。见 [记录](docs/writepath-raw-read-hash-reuse-20261215.md)。

- 2026-12-15 PERF IMPLEMENTED scoped（raw-first multi-window write pipeline）：固定 chunk 的 raw-first 已协商会话，对齐且完全位于当前 EOF 的大块 `WriteAt` 通过只读 `file.stat` 后最多 8 路执行既有窗口写入；EOF 扩展、部分/非对齐、create lease 和旧 peer 保持串行。每窗口仍独立 Lease/Fencing、RF3、mapping CAS/Sync。只跑受影响 Files 定向测试、必要 race、包级 vet/纯 Go build；不跑 FIO、固定副本、RAID/EC 或长矩阵。见 [记录](docs/writepath-raw-first-window-pipeline-20261215.md)。

- 2026-12-15 PERF IMPLEMENTED scoped（remote direct-read batch）：固定 chunk 远程顺序读可在一次 `direct.read` 控制请求取得最多 64 个连续窗口计划，客户端限 8 路 Data 读取；旧 peer 仍逐窗口兼容，RF3 grant、版本校验和确认边界不变。只跑受影响 Files 定向测试、必要 race、包级 vet/纯 Go build；不跑 FIO、固定副本、RAID/EC 或长矩阵。见 [记录](docs/writepath-direct-read-batch-20261215.md)。

- 2026-12-15 PERF IMPLEMENTED scoped（raw-first descriptor hash reuse）：`direct.begin_prepare`复用已计算的 raw hash 构造 `NewRawDescriptor`，不再对同一窗口 body 重复整块哈希；descriptor/object identity、RF3、Lease/Fencing、mapping CAS 和确认边界不变。只运行受影响 Files 定向测试、必要 race、vet 和纯 Go build，不跑 FIO、固定副本、RAID/EC 或长矩阵。见 [记录](docs/writepath-raw-first-descriptor-hash-20261215.md)。

- 2026-12-15 PERF IMPLEMENTED scoped（raw-first direct window concurrency）：固定 chunk、对齐完整窗口且无 whole-file create lease 的 raw-first `File.WriteAt` 不再被客户端 `writeMu` 串行化；服务端既有独立 window lease、RF3 receipt、Lease/Fencing 和 mapping CAS 仍是权威边界，部分/重叠/legacy 路径保留原锁。真实三 Data fixture 的同一句柄双窗口阻塞 PUT 回归证明两组 RF3 PUT 可重叠；只跑受影响 Files raw-first 定向测试、race、vet 和纯 Go build，不跑 FIO、固定副本、RAID/EC 或长矩阵。见 [记录](docs/writepath-raw-first-window-parallel-20261215.md)。

- 2026-12-11 PERF SCREEN NEGATIVE（current-HEAD group commit）：clean `615aa1fc`、同一 product/client/harness SHA 的两个 fresh 三 weighted Meta+三 RF3 Data 集群，writepath 10,000×4KiB ×8 writers。off wall 74.684548s/133.897 files/s，250us on 为 82.467143s/121.260 files/s（wall +10.421%、吞吐 -9.437%、p99 +14.870%）；两格 0 failure、全量读回、RF3 checkpoint 内容关联、16/16 进程退出。共享 `namespace`/`writerlease` domain 使 scalar create 无法安全合并，默认仍 off；仅同宿主诊断，不是 100k/1M、跨机、掉电、24h 或正式性能。见 [记录](docs/writepath-group-commit-current-head-615aa1fc-20261211.md)。

- 2026-12-11 FIX scoped（HashiCorp membership transfer 错误分类）：`server membership transfer` 不再把所有 RPC error 都当成可恢复的断流。typed `cluster.RPCError` 现在立即原样返回，不再进入 10s target-leader 观察；只有无 typed 响应且调用方 context 未结束的传输中断才恢复，并继续严格校验 successor/前驱 plan 与目标 leader。新增 classification 与真实 RPC 负例；既有 EOF 恢复正例保留。无 membership/Raft/审计/TLS/wire/卷/Sync/RF3/Lease 变化。见 [记录](docs/hashicorp-membership-transfer-error-classification-20261211.md)。

- 2026-12-11 REVIEW/PLAN（五条线，HEAD `fcb0df78`，无新增 PASS）：新增 [multiwriter-five-track-review-fcb0df78-20261211.md](docs/multiwriter-five-track-review-fcb0df78-20261211.md)。复审确认 `/root/compactfs-authority-engine2` clean、基于 `ed574fad` 的 HashiCorp engine 代码已被主线吸收，不 cherry-pick；生产默认仍 weighted。发现 transfer CLI 把所有 error 都进入 10s leader 观察、会掩盖 typed `RPCError`，列为 P0 修复；随后依次做写路径同 ELF 持久边界筛选、当前 HEAD direct/session 长时门禁和 RAID/EC 2–4h 有界稳态。跨机、物理掉电、24h、K8s/HSM/远程审计与正式性能仍 OPEN。

- 2026-12-11 RAID/EC 5m dm-error PASS scoped：exact `backend.test` `9ce2bf76...` 在 harness 上限 5m 完成 RAID10(6) 与 EC(k4,m2)，package 602.15s；RAID10 success/failure/overlap=275,380/360,915/5，EC=0/472,596/9。真实 EIO、即时成功读回、失败无记录、重建重叠、持久 failed 与同目录清障续跑至 complete/Failed=0/PendingRepairs=0 均通过；无 dm mount/loop/测试进程残留。仅同宿主内核 dm EIO，物理热插拔、torn/controller-cache 掉电、跨机、24h、2–4h 稳态和正式性能仍 OPEN。见 [记录](docs/array-rebuild-dm-error-sustained-5m-20261211.md)。

2026-12-11 The full started-rollback product lifecycle no longer uses fixed sleeps as target Cancel/Wait. Its external hooks bind each owned Meta target PID plus `/proc` start time; Cancel accepts only that exact live identity or the clean target-owned stopped marker, while Wait must observe that identity leave `/proc` and then validate the exact clean marker bytes and status before the preserved five-second pre-proof window. Evidence records hook/target identities, alive/exited state and marker SHA-256; duplicate Cancel is idempotent, already-stopped recovery does not rerun victim hooks, a nonzero Wait against a clean marker fails closed, and all helper PIDs are checked gone. Normal `-count=2`, 18/18-start systemd, reverse lifecycle and focused race all passed; the first systemd attempt exposed and fixed two fixture restart sites still using the in-package helper. Test-only and same-host; product RPC, Authority/FSM/checkpoint formats, lease/fence/CAS, Sync, RF3 and volume formats are unchanged. Cross-host, physical power loss, external operator/Kubernetes, 24h and formal performance remain OPEN. See [record](docs/started-rollback-external-target-hooks-20261211.md).

2026-12-11 Canonical RPC-frame encoding now has a same-host mixed c32 old/new ELF A/B. Clean `364770c0` and `9748bac5` each ran twice in `old/new/new/old` order on fresh three-weighted-Meta plus three-RF3-Data clusters at 10,000 x 4 KiB with 24 SDK and eight FUSE writers. Every cell had zero failures, full readback, 7,500/7,500 direct `combined`+`durable_closed`, 2,500/2,500 FUSE readback, lane overlap, 20,000-path RF3 content correlation and 41/41 owned processes gone. Paired medians moved wall -2.568%, effective -2.681%, stage throughput +2.755%, direct p50/p95/p99 -2.595%/-2.528%/-2.182% and FUSE -2.730%/-0.666%/-1.161%; the fast path is retained. Two cells per arm on one ordered host run are diagnostic, not randomized repeats, formal performance, cross-host, power-loss, torn-write or 24h evidence. See [record](docs/writepath-rpc-fastpath-ab-9748bac5-20261211.md).

2026-12-11 The mixed auto all-target profile at clean `cb022d93`/ELF `f7cdcd4b...` completed 10,000 files with 24 direct plus 8 FUSE writers, zero failures, full readback, 7,500/7,500 direct `durable_closed`, 2,500/2,500 FUSE readback, 20,000-path RF3 content correlation, 42/42 non-empty profiles and clean teardown. Leader Meta CPU/allocs remain concentrated in Raft apply, bbolt commit/fdatasync, native WAL and RPC JSON/read allocations; cumulative block totals overlap across callers and are not a lock diagnosis. Sampling perturbs latency, so this is diagnostic only, not an A/B, optimization result, cross-host, power-loss or formal-performance qualification. See [record](docs/writepath-auto-all-target-profile-cb022d93-20261211.md).

2026-12-11 The exact-ELF direct/session 3000-round soak completed at source `1f76fdbb` with product ELF `e85036ae...`: 3000/3000 PASS, 0 FAIL, 0 panic/race report, package 7678.222s (2 h 7 min 58 s), immutable SHA file matched, no owned process/mount/temp residue. It is bound to that exact ELF, not later HEAD; 24h, cross-host, physical power loss and formal performance remain OPEN. See [record](docs/direct-session-3000-soak-exact-elf-1f76fdbb-20261211.md).

2026-12-11 Current-HEAD HashiCorp production-switch and six-member started-rollback regressions were rebound to exact binaries at `3679f31d`: product ELF `0ccc1f6e...`, `server.test` `b3e5b8e8...`. `TestMetaHashiCorpThreeVoterSupervisorRealProcess` passed in 9.49s with three supervised voters plus RF3 Data, leader-child SIGKILL, survivor term 3, same-supervisor follower rejoin applied 12, readback/new write and released ports. `TestMetaMigratedHashiCorpSixMemberStartedRollbackProcesses` with reverse passed in 19.28s through three authenticated AddVoters, six-member cold restart, fence/begin cut 47, two coordinator SIGKILL windows, six stop proofs/control copies, control-only term 5, quarantine, exact End `closed`, post-closed cut 51 read/write, fenced source cut 6, control cut 57 epoch 9 and reverse weighted serving cut 71 epoch 10 after leader SIGKILL. Production preflight positives/negatives passed in 0.038s. The production default remains weighted; cross-host, physical power loss, 24h, K8s/operator, HSM/KMS, remote audit and formal performance remain OPEN. See [record](docs/hashicorp-started-rollback-current-head-3679f31d-20261211.md).

2026-12-11 RAID/EC sustained online writes now have a bounded two-layout kernel-fault gate. `TestArrayRebuildDMErrorSustainedOnlineWrites` pauses a real rebuild, switches its loop/dm/ext4 replacement to the `error` target, runs selected/independent writers for `5s..5m`, requires immediate byte readback for every success and real-EIO `ErrArrayUnavailable` with no record for every failure, then restores/fsck/remounts and resumes the same state directory to `complete/Failed=0`. Exact `backend.test` `9ce2bf76...` passed 30s in 61.01s (RAID10 27,232 success/35,573 failure/4 overlap; EC 0/46,322/9); focused race, full backend, repository test/vet/pure build passed. Test-only same-host loop/dm evidence; physical hot swap, torn/controller-cache power loss, cross-host, 24h, formal performance and a 2–4h steady window remain OPEN. See [record](docs/array-rebuild-dm-error-sustained-20261211.md).

2026-12-11 Serving-drain preflight now requires a quorum-confirmed leader view before an operator can begin a drain or engine cutover. `authority.serving_drain.status_quorum` is an admin-only, strict-empty request that runs the existing `Authority.ViewBarrier`, reads the applied drain set inside that barrier, and returns the same record shape as the local status method. `server drain preflight` keeps probing every endpoint, requires exactly one candidate leader endpoint, binds NodeID/ClusterID/incarnation/epoch/engine/term to the second call, requires Ready/Active and `Last==Committed==Applied`, and accepts only a non-regressing cut. RPC failure, an old member without the method, ambiguity or identity drift is `no-go`; there is no local-status fallback. This adds no serving/migration mutation, volume/wire-format change, Sync/RF3/Lease/Fencing/CAS change or engine-default change. HashiCorp barriers may append internal Raft log entries, and cross-host, physical power loss, 24h, K8s/operator, HSM/KMS, remote audit and formal performance remain OPEN. See [record](docs/serving-drain-quorum-preflight-20261211.md).
2026-12-11 HashiCorp production address preflight is now an explicit command/TOML opt-in: `--consensus-production-preflight` / `[meta.consensus].production_preflight`. After the existing identity and plan-bootstrap checks, it rejects loopback, unspecified, link-local/multicast, zone-scoped, malformed, or ambiguous service/listener/member addresses, including voters added by the effective membership plan. A built product `server meta` negative run exited before creating/opening metadata, placement, Authority or the HTTP listener. The default remains off and the production engine remains weighted; this is a read-only configuration gate, not cross-host, power-loss, Kubernetes/operator, HSM/KMS, remote-audit or formal-performance evidence. See [record](docs/hashicorp-production-preflight-20261211.md).
2026-12-11 The opt-in adaptive publish-close coalescer now has a same-HEAD write-path A/B. One runner-built ELF at `b2e5b1f6` ran off/auto/auto/off across fresh three-weighted-Meta plus three-RF3-Data clusters at 10k x 4 KiB and c=1/8/32. All 12 cells succeeded with zero failures, 10,000/10,000 combined + durable-closed writes, full readback and no cleanup residue. Paired descriptive medians moved wall time -4.21% at c1, -20.78% at c8 and -25.63% at c32; stage throughput rose 4.41%, 26.17% and 34.75%. Auto remains default-off because automatic-mode crash-prefix, cross-Client/FUSE, cross-host, physical power loss, 24 h and formal performance are still OPEN. See [record](docs/writepath-publish-close-auto-ab-20261211.md).
2026-12-11 Started-rollback `/v1/control` now remains reachable while an active Files generation retires. A retained six-member run at `a3d32ab6` failed one iteration after `owner_drained` with `dial Authority operation RPC ... frame header: EOF`; the router still sent the new control request to the Files RPC server that `closeServices` was closing. `MetaServer.Run` now keeps a `controlBootstrap` atomic flag, set at retirement start and cleared before publishing a new generation, and routes only `/v1/control` to the stable bootstrap handler while retiring. Other paths keep Files routing; authentication, serving admission, the applied migration fence, leases, CAS, Sync and close semantics are unchanged. The fixed ELF `a351d20a...` passed three consecutive six-member started-rollback runs (package 49.764s) plus a fresh 17.02s run, with the full AddVoter/cold-restart/fence+begin/SIGKILL/stop-proof/control-copy/control-only/quarantine/End/post-closed readback and byte-identical fenced source. Whole-repository test, vet and pure build pass. Same-host loopback only; cross-host, physical power loss, 24h, formal performance and the weighted production default remain OPEN. See [record](docs/started-rollback-control-retirement-fallback-20261211.md).
2026-12-11 The opt-in scalar publish-close coalescer now has a native SIGKILL prefix matrix: three independently authenticated clients prepare and simultaneously issue scalar `direct.publish_commit_close`, the server must assemble one K=3 group, and a real child process is killed before native apply, after native Sync, after proof confirmation and after all three `durable_closed` replies. Non-fused and fused native ranges both cold-reopen, verify Authority/Raft/native cuts, RF3 payloads, mappings, watermarks and lease cleanup, then complete a new write/readback. The focused normal matrix passes 9.465s and the prior combined batch/new `-count=2` pass is 49.141s; focused race is 12.593s. This is same-host SIGKILL evidence, not physical power loss, cross-host, torn-write or formal performance; default remains 0. See [record](docs/writepath-publish-close-coalesced-crash-prefix-20261211.md).
2026-12-11 Server publish-close coalescing now skips repeated collection windows for isolated callers: `fs/cluster/files/publish_close_coalescer.go` keeps a local atomic `peerWait` hint, clears it after a singleton interval, and re-enables it when another request is already queued. Clean `83724ac0` alternating pairs at 10k×4KiB kept c1 flat (129.587→127.910 s paired median) and moved c8 wall 78.408→62.561 s (-20.2%), with all cells successful/full-readback and a 40k-object RF3 content spot check. Ownership, cancellation outcomes, per-item lease/fence/CAS/receipts/Sync/close, wire and volume format are unchanged. Crash-prefix, cross-host, power loss and formal performance remain OPEN; default stays 0. See [record](docs/writepath-publish-close-adaptive-peer-wait-20261211.md).
2026-12-10 Migration rollout preflight is now a state-read-only operator query: `MigrationRollout.Preflight` takes the existing rollout ownership lock, revalidates the bundle/source/phase evidence, serializes the canonical status, and reports `step`, `rollback` or `none` without running lifecycle commands or writing rollout/evidence state. `server migration-rollout preflight` is exercised before every step of the real product state8 lifecycle; `-count=2` PASS 8.77s/9.33s on ELF `92f7d50b...`, with rollback allowed before start and forbidden once `target_confirming` is durable. Same-host loopback only; production default, cross-host, power loss, supervisor drain, 24h and formal performance remain OPEN. See [record](docs/migration-rollout-preflight-20261210.md).
2026-12-10 Interrupted offline Authority migration staging now has an explicit product recovery action instead of requiring an ad-hoc operator rename. `authority.QuarantineIncompleteAuthorityMigrationStaging` holds the stopped source lock, revalidates the published cut/engine, requires the destination and explicit archive path absent, accepts a deterministic staging directory only when it is incomplete or fails exact destination validation, and preserves it with one rename plus syncs of both changed parents. `server migration-authority recover-staging --staging-quarantine ...` exposes it without publishing the destination or deleting residue; valid complete staging, an existing archive, overlap and symlinked paths fail closed. The real product SIGKILL gate then reruns the same prepare, validates the destination and exercises rollback/repeated rollback. Retained PASS 1.61s, `-count=3` PASS 4.627s, ELF `c0d032b4...`. No wire, volume, Sync/RF3/Lease/Fencing/CAS or default-engine change. Multi-member orchestration interruption, the single migration→HashiCorp→started-rollback→weighted composition, production default, cross-host, power loss, 24h and formal performance remain OPEN. See [record](docs/migration-authority-prepare-interrupt-20261210.md).
2026-12-10 HashiCorp consensus override now performs a read-only bootstrap preflight before any listener or Authority marker: `join_existing` requires a plan, plan use requires the explicit static bootstrap set, and `ValidateMembershipPlanForBootstrap` binds cluster/group, bootstrap digest, local advertise and join mode to the canonical plan. Valid bootstrap and join-plan cases remain accepted; absent bootstrap, absent/missing plan and plan/bootstrap drift fail closed. Focused `cmd/cluster` 0.024s and `utils/hashicorpraft` 0.419s, package regression 46.950s/14.645s. No wire, volume, Sync/RF3/Lease/Fencing/CAS or default-engine change; cross-host, power loss, K8s/operator, HSM/KMS, remote audit, 24h and formal performance remain OPEN. See [record](docs/authority-hashicorp-bootstrap-preflight-20261210.md).
2026-12-09 A migrated three-member HashiCorp target with an online AddVoter of meta-4 now completes the full four-member started-rollback lifecycle on the same host: fence/prepare/begin, real target stop+proof with two coordinator SIGKILL windows, four whole-root control copies, four control-only processes, quarantine, End to `closed`, then full Meta restart from the control roots, exact fence clear, pre-cut readback, new write and ended-token absence. A real product bug was found and fixed: control-only startup rejected a fence-install command whose source was the plan-added `meta-4` because it validated only the immutable three-member target. The immutable `hashicorp-target.json` remains three members; a version-2 derived rollback target and byte-exact live membership plan carry the four effective members. Normal PASS 10.70s/11.23s, race PASS 52.29s with real product ELF. Same-host loopback only; cross-host, power loss, 24h, production K8s/operator and formal performance remain OPEN. See [record](docs/migrated-started-rollback-four-member-20261209.md).

2026-12-09 RAID/EC two-device EIO now covers raid10, raid50(6,group3), raid60(8,group4) and ec(k4,m2): two independent real loop+dm+ext4 members fail after the replacement is already rebuilding. RAID10's fully failed pair and RAID50's two-of-three group fail reads closed; RAID60 reconstructs from its two parity shards; EC(k4,m2) reads from the remaining four. Writes to each failed group (and every EC write) fail closed with no record, while intact groups still commit. Restoring both members converges the same sidecar to `complete` (28/28 raid10/raid50/raid60, 24/24 EC) with byte-identical readback and commit records. `-count=3` 9.250s, race 4.998s. Same-host loop+dm kernel EIO only; physical hot-swap, short/torn writes, power loss, cross-host and formal performance remain OPEN. See [record](docs/array-rebuild-dm-second-fault-20261209.md).

2026-12-09 HashiCorp Raft mTLS certificate hot rotation kernel: membership plan v2 adds `peer_certificate_sets` (non-empty sorted per-member pin sets, digest-bound; v1 bytes/semantics unchanged), the transport swaps one atomic leaf+hello snapshot across server TLS `GetCertificate`, client TLS `GetClientCertificate` and `CertFingerprint`, and `Node.InstallLocalCertificate` requires an already-installed dual-pin v2 plan containing both the running and new leaf. Real same-host loopback mTLS: in-process three-Node old plan → dual-pin plan on all three → concurrent leaf rotation with 20 commits → old cert accepted during window → in-process leader hard-stop, plus a three-child-process extension that rotates all leaves, verifies the new server leaf, SIGKILLs the leader, elects a replacement that commits, and finally a new-only plan rejects an old client-certificate dial while a new cert commits. Focused `-count=3` 7.422s, race 3.485s, `utils/hashicorpraft` 14.749s. Not cross-host, physical power loss, 24h or formal performance; runtime admin RPC/CLI rotation remains the next step. See [record](docs/hashicorp-certificate-rotation-20261209.md).

2026-12-09 K=8 whole-file placement prepare amortization: the old attribution `placement-tx/file≈1.004` was a fixture missing production's `RegisterNativeBatch("placement", ...)`; corrected K=8 steady is about 0.16 placement-tx/file and 1.06 authority-tx/file. `Store.PrimePrepareVolumes` now commits all cold-slot volume seal/create mutations for one K≤8 begin/prepare batch in one ordered placement range, while every file still owns its scalar Prepare reservation/upload/attempt IDs, lease/fence/epoch/CAS, RF3 receipts and `durable_closed`. Matched single-writer K=8 cold 64-slot A/B: 201.7→212.7 files/s median (+5.45%), placement-tx 0.371→0.191, authority-tx 1.488→1.129; warm 256x and 8-writer lanes show structural Tx reduction only, no throughput claim. No wire/volume format change. Same-host fixture only; product multi-process, cross-host, power loss, 24h and formal performance remain OPEN. See [record](docs/writepath-placement-prepare-prime-20261209.md).

2026-12-09 RAID/EC rebuild now passes a same-host real two-device EIO gate: raid10 and ec(k4,m2) start with an empty replacement while member 0 is already rebuilding, then member 0 and member 1 are switched from dm `linear` to `error`. The first failure persists `failed` with a resumable cursor/processed; the second leaves the sidecar unchanged; RAID10 reads on the fully failed mirror pair and every EC write fail closed, intact RAID10 writes still commit, and after restoring both members the same sidecar converges to `complete` with byte-identical readback and commit records. The test also found and fixed a fail-open rebuild inventory: a whole stripe group with no enumerable member now persists `failed` instead of shrinking `Total` and publishing `complete`. See [record](docs/array-rebuild-dm-second-fault-20261209.md).

2026-12-09 Migrated three-member HashiCorp target now passes an online `authority.membership.add` of meta-4 followed by a clean four-process cold restart: the empty-root voter first receives the authoritative `InstallSnapshot`, the startup path installs and verifies all three native domains, committed membership is four, and a post-restart write/read succeeds. This is same-host loopback process evidence only; started-rollback, cross-host, power-loss, 24h retention and formal performance remain OPEN. See [record](docs/meta-migrated-addvoter-four-member-cold-restart-20261209.md).

2026-12-09 Direct/session pending publish range across a real Meta leader change: a real product ELF with three weighted Meta and three RF3 Data holds a direct writer after `direct.begin`→`prepare`→three verified RF3 receipts but before the combined `direct.publish_commit` range commits. Test-owned follower relays drop the exact append binding the chunk raw hash, then the leader is SIGKILLed. The replacement discards the uncommitted placement+namespace+release range, rejects the old session/handle with `EBADF`, clears the old lease, keeps the committed baseline readable, and accepts a fresh writer before lease expiry. Focused PASS 3.49s, `-count=3` 3.29/3.47/3.37s, race 3.70s; cmd/server 52.163s. Test-only; no wire/volume/Sync/RF3/Lease change. Same-host loopback; cross-host, power loss, 24h retention and formal performance remain OPEN. See [record](docs/direct-publish-commit-pending-leader-change-20261209.md).

2026-12-07 Source behavior `372a263f` rebuilt to ELF `3e6cec5e...` and reran Meta veth/iptables plus Auth product netns normal/race on disk4; all six same-host product gates passed. Cross-host, power-loss, complete target-process rollback and formal performance remain OPEN. See [record](docs/current-head-netns-372a263f-20261207.md).

2026-12-07 Started-rollback target-proof retry now detects an existing canonical proof, reloads manifest-bound completions, verifies every inventory digest against durable intent and the rebuilt proof digest, then advances `target_stopped` without rerunning target Stop/Wait. See [record](docs/migration-rollout-target-proof-retained-resume-20261207.md).

2026-12-07 Started-rollback End checkpoint loading now precedes Authority observation; a validated `closed` checkpoint is terminal and idempotent without a live End result, while missing or mismatched local evidence still fails closed. See [record](docs/migration-rollout-end-hold-retry-20261207.md).

2026-12-07 Started-rollback End finalization now resumes a retained `hold_ended` checkpoint and advances it to `closed` after exact token-absent Authority validation; it does not repeat End, reopen a token, or rerun target/quarantine work. See [record](docs/migration-rollout-end-hold-retry-20261207.md).

2026-12-07 `server migration-rollout started-rollback-end` now finalizes only a complete quarantine_partial checkpoint inside the exact owner barrier, recovers a lost End response from token-absent status, and advances hold_ended→closed without reopening a token. See [record](docs/migration-rollout-started-rollback-end-20261207.md).

2026-12-07 `server migration-rollout started-rollback-quarantine` now consumes target_stop proof under the active exact-token hold, retries the manifest/inventory-bound whole-root quarantine for pending members, and persists sorted `quarantine_partial` without calling End. See [record](docs/migration-rollout-started-rollback-quarantine-20261207.md).

2026-12-07 `server migration-rollout started-rollback-target-proof` now runs the explicit manifest-bound target Stop/Wait/stopped-marker/inventory boundary after owner_drained, binds completion inventory digests to durable intent, retains a no-replace target proof and persists target_stopped without quarantine or End. See [record](docs/migration-rollout-started-rollback-target-proof-20261207.md).

2026-12-07 `server migration-rollout started-rollback-owner-proof` now provides a staged authenticated owner-proof action: Status→exact-token Begin re-entry, Proof, no-replace evidence/envelope retention, and durable prepared→owner_drained checkpointing. It does not End, stop targets, quarantine roots, or qualify full rollback/cross-host/power-loss/performance. See [record](docs/migration-rollout-started-rollback-owner-proof-20261207.md).

2026-12-07 Current HEAD `2ee1c541` product Meta HashiCorp veth/iptables and Auth product netns normal/race gates passed with binary SHA `d96a9c83...`; evidence is same-host only and leaves full started rollback, cross-host, power-loss and formal performance open. See [record](docs/current-head-netns-2ee1c541-20261207.md).

2026-12-07 `server migration-rollout started-rollback-prepare` now performs product-owned live preparation: authenticated fence read, manifest-bound rollback inventory digest, canonical operation token publication/reload and Begin→durable HoldStarted binding. Target stop/proof/quarantine/End remain explicit later stages. See [record](docs/migration-rollout-started-rollback-prepare-20261207.md).

2026-12-07 Started-rollback owner-drain RPC re-entry now restores the service-local Meta/Auth barrier after coordinator restart by validating live status and replaying the exact durable Begin token; absent/ended and malformed status paths fail or defer conservatively. See [record](docs/migration-authority-owner-reentry-20261207.md).

2026-12-07 Test-only network evidence hardening adds Meta/Auth leader census over reachable `/replicaz` members; multiple active-ready leaders or Term/LeaderID disagreement fail closed, excluded/unreachable members are retained. Focused normal/race tests pass with real netns gates disabled; no production protocol, cross-host, power-loss or performance qualification. See docs/netns-leader-census-20261207.md.

2026-12-04 Auth离线checkpoint须从原完整Authority image保留四表原字节/原payload hash及精确签票身份；Auth signing generation与Authority共识代数分开。新0600同父文件Sync/Close后no-replace Link，发布后错误保留final，不授fence/serving。数据仅disk2/disk4；每独立性能矩阵≤100万，历史账本保留。 见[实现与实测](docs/auth-authority-source-checkpoint-20261204.md)。

2026-12-04 native-held迁移callback不得等待Authority反序gate/Apply所有权；public InstallMigrationFence与weighted source capture在本地争用时明确ErrNotReady，退出native窗口后由独立请求重试。原quorum、exact cut、水位、Sync与普通/FSM/Clear保持；本地TryLock不是分布式一致性。 本会话测试/基准数据仅写disk2/disk4隔离目录，不写/data1；100万上限按每个独立基准矩阵计，历史累计账本不改。 见[修复与实测](docs/authority-migration-quiesce-lock-order-20261204.md)。

2026-12-04 显式 weighted source capture 在产品本地 quiesce 和单次 fresh Authority window 中联合捕获原镜像/manifest/成员；membership v2 必须绑定实际 RaftGroupID，保留 v1 字节。CLI 敏感原件只发布新0600文件，输出摘要；不授 fence/serving，后续必须验证原 exact cut。本轮数据仅 disk2/disk4，/data1 活负载不得触碰；基准上限按每个独立矩阵100万，不重写历史账本。 见[实现与实测](docs/weighted-source-capture-20261204.md)。

2026-12-04 Files.QuiesceProof 不得重入 Quiesce 已持有的 namespace RLock：排队 AddNamespace/Close 写锁会使内层读锁死锁。proof 只消费本次实际 callback 的固定 service scope，保留原 mutation/flush/错误优先级；defer 撤销范围，v1 与确认边界不变。见[修复与实测](docs/files-quiesce-proof-writer-lock-20261204.md)。

2026-12-04 state8真实产品测试的每次Step使用独立owned coordinator OS进程；仅在Step/Status返回并核磁盘状态后SIGKILL pending及首次serving，精确Wait+原件恢复。不能称Step内/Sync中/grant中途或掉电；生产默认/协议不变。 见[进程恢复与验证](docs/hashicorp-coordinator-process-recovery-20261204.md)。

2026-12-04 显式 state8/proof5 将原 activation intent、认证 whole collector 与固定 serving plan 接入公开 Step；release_pending 持久化后下一次 Step 才发授权。旧1..7不自动升级，启动后拒绝旧离线rollback；原始工件/时间不能刷新。 见[实现与验证范围](docs/hashicorp-rollout-initialization-transition-20261204.md)。

2026-12-04 显式activation transition v1固定首次completed inventory的原字节、raw/semantic SHA与原hold时间；Prepare仅持久intent，Resume先补齐全员evidence再release，精确重试重建file/parent Sync。已有intent不重扫live Raft且允许合法业务后恢复；不是source认证或serving权限，coordinator/state8/fenced rollback仍OPEN。 见[实现与实测记录](docs/hashicorp-activation-transition-intent-20261204.md)。

2026-12-04 新增显式 authenticated whole-target 初始化 collector/ProofSet；固定首leader原字节锚→全员LocalOnly→同leader末次复验。成员Unavailable只在原请求上有界重试，不能整轮追加barrier制造追赶循环；离线codec不是认证/serving许可。旧状态/默认/Sync不变，coordinator与完整切换仍OPEN。 见[实现与实测记录](docs/hashicorp-whole-initialization-transition-20261204.md)。

2026-12-04 显式初始化联合采集必须在原窗口同时验证 native effects、完整 retained seed history 与 protocol2 未授权历史；member 保持 LocalOnly，不能将 self SHA 或拼接旧 DTO 当认证/serving 许可。原接口/确认/默认引擎保持，完整切换仍 OPEN。 见[实现与真实验证](docs/hashicorp-initialization-transition-capture-20261204.md)。

2026-12-04 HashiCorp 新增显式本地 VerifyHashiCorpSeedHistory：同原 fresh quorum/native/durable窗口要求保留index1 seed及完整后续日志，post-seed任何迁移控制均拒绝；旧恢复 verifier不变，不授serving或整体迁移资格。 见[实现与真实回归](docs/hashicorp-seed-history-verification-20261204.md)。

2026-12-04 HashiCorp Meta 的 node.register/heartbeat 复用既有有界 cohort 调度，只共享本轮新 LeaderBarrier，迟到下一轮；原 quorum/native Sync、身份及租约确认保留。固定 bootstrap RPC A/B 的并发3/16改善，C1首轮慢12.16%；不授文件/active/default5s正式性能资格。 见[实现与固定A/B记录](docs/meta-registration-cohort-20261204.md)。

2026-12-04 首启 serving history 采用显式 protocol2，保存原 origin，并在任何受支持 grant 发布前持久 intent；coordinator state7 与新 CLI/TOML 只固定策略，旧状态不自动升级。新 capture/member 响应有显式 v2，旧 v1 校验不放宽。整体转换、性能与物理验收仍 OPEN。 见[实现与实测记录](docs/hashicorp-serving-authorization-history-20261204.md)。

2026-12-04 新增HashiCorp member-local采集API/精确admin RPC/CLI，固定原leader cut与八份静态记录，不产生quorum/owner/Complete/serving权限。完整迁移、busy可用性、性能与物理资格仍OPEN。 见[接口与实测记录](docs/hashicorp-member-state-capture-20261204.md)。

2026-12-04 首启 serving release 使用独立 v1 不可变全员计划和 completion sidecar；Prepare 先持久化 intent，Resume 只发布原授权字节并重建 file/parent Sync。外部 proof 仍由可信操作者验证，原 v6 coordinator、全员转换与性能/物理验收仍 OPEN。 见[执行与验收记录](docs/hashicorp-serving-release-plan-20261204.md)。

2026-12-04 新增初始化应用效应管理入口已通过完整普通/race/全仓库/vet/pure build；全员转换、release_pending、原 coordinator 读回和性能/物理验收仍 OPEN。 见[实测记录](docs/hashicorp-initialization-application-effects-20261204.md)。

2026-12-04 Auth native snapshot fixture releases final parent listener copies after all runtime 3→5→6/revocation/digest assertions and before original 8s serial stop/join. Original integrated race join FAIL is retained; logs/source support a backlog path without a failure-time stack. Isolated parent plus 8 test lines normal/race/full/vet/purebuild pass on 1650 frozen inputs; production unchanged, pending effects feature excluded and needs requalification. See [record](docs/auth-native-final-listener-release-20261204.md).

2026-12-04 Actual Meta/Auth initialization capture v1 now binds immutable product owner milestones to one complete Authority durable/native/barrier window and exposes exact authenticated admin RPC/CLI. Same-host actual product normal/race and all five main gates pass on 1,650 frozen inputs after independent Gateway fixture repair a0c828d7. Historical local observation only; transition proof for every member, initialization effect classification, durable release plan and fenced rollback and performance/physical qualifications remain OPEN. See [record](docs/hashicorp-product-initialization-capture-20261204.md).

2026-12-04 Gateway follower test now retains its replica endpoint before Gateway/Run startup using the existing listener owner; original bind-conflict race FAIL is retained, production unchanged. Isolated parent+one-test affected normal/race/full/vet/pure build pass on1639 frozen inputs. Pending initialization capture was archived and excluded, then must be restored/requalified. See [record](docs/metadata-replica-gateway-listener-20261204.md).

2026-12-03 Weighted Authority now preserves definite no-index preappend refusal without retiring activation; nonzero proposals and either existing unknown cause retain original ErrIndeterminate/retirement. Real old4FAIL+1positive, fixed Authority/Lease normal/race and all main gates pass on1639 frozen inputs. No API/format/Sync/quorum or throughput claim. See [record](docs/authority-weighted-preappend-refusal-20261203.md).

2026-12-03 Weighted replication now treats a validated higher snapshot floor as a probe hint only, bounded by durable Commit/last and an owner-local search floor. Real lost-ACK old16-response loop and fixed2-response exact anchor/new two-voter quorum/full FSM/cold reopen pass normal/race; bad-hint controls retain quorum state. Main affected/race/full/vet/pure build pass, all1638 inputs frozen. ACK/Sync/format/default/API unchanged; no throughput or physical qualification. See [record](docs/raft-snapshot-forward-floor-20261203.md).

2026-12-03 Weighted follower term-conflict scanning now stops at the first log index S+1 above committed snapshot S. Real old16HTTP fixed-loop FAIL and fixed normal/race6-response convergence/cold-reopen PASS retained, plus original fixture failures. Full affected/race/repository/vet/pure build pass; no ACK/quorum/Sync/format/API or throughput claim. Other below-snapshot forward-hint recovery and full production/physical/performance acceptance remain OPEN. See [record](docs/raft-snapshot-conflict-floor-20261203.md).

2026-12-03 Current clean3989 SDK264 runtime diagnostic retained full reads/RF3,2complete parsed Meta/Data traces,11joined processes/14rebound ports and102artifact audit. External root preflight FAILED then shell continued: no quiet-window or overall/performance PASS, no rerun. Aggregate syscall/sched waits are diagnostic only, not ACK fractions; original Sync/quorum/RF3/fencing/Close and formats unchanged. See [record](docs/multiwriter-runtime-trace-20261203.md).

2026-12-03 Linked File Close now retires local references under the existing topology read lock after original successful sync/opMu ownership; orphan observation stays inside that lock, and orphan fallback preserves the original write-lock recheck/reap/retry path. Actual old Create-gate timeout and predicate-outside-lock orphan negative retained; fresh affected normal/race and full test/vet/pure build all pass. No new API/format/durability or throughput qualification. See [record](docs/core-linked-close-topology-20261203.md).

2026-12-03 Fused create/prepare entry Gate fold NOT_ADOPTED: fixed3pair median+2.985007% below original5%. Candidate/failures archived, original Gate and all existing tests restored. No performance qualification. See [record](docs/files-create-prepare-gate-screen-20261203.md).

2026-12-03 Weighted read retry must atomically inspect only slots skipped by that round and capture the release notification. Retired slots allow a NEW nonce/quorum round; ordinary failures keep backoff. This is local RPC lifecycle repair, not cached consensus or a throughput qualification. See [record](docs/raft-read-peer-retirement-20261203.md).

2026-12-03 HashiCorp durable verification adds an owned bounded snapshot inventory and one same-barrier/apply-window recovery-chain consumer. Strictly reject malformed UTF-8 names before JSON hashing; validate every published snapshot native image but require a continuous Raft suffix only for the upstream-selected recovery base. This is local integrity evidence, never product readiness or serving authorization. Preserve all original formats/Sync/defaults. See [record](docs/hashicorp-durable-state-verification-20261203.md). Also reject snapshot/FSM/control term regressions even when their individual Raft log anchors were compacted; the actual valid-CRC counterexample and minimal fix are retained.

2026-12-03 Online HashiCorp native verification must use the actual owner barrier and complete persisted journal, then independent per-domain full reconstruction; explicit replay DTOs never confer startup or serving permission. Keep zero-delta full-content checks, mandatory predecode budgets, exact legacy/abort command compatibility, callback ownership and zero-on-error results. No distributed protocol, volume format or acknowledgement change. See [online verification](docs/hashicorp-online-native-verification-20261203.md).

2026-12-03 Actual Meta first-start product qualification now exercises3 MetaServer.Run and3 RF3 Data on committed core28adcad7, retaining v2 business hold through Complete and real FenceAll/Bind/services initialization, then explicit fixture-proof operator grants. Keep the original native-ahead and later minority cleanup EOF failures: only the typed cleanup EOF classification changes, with process liveness and all subsequent recovery assertions preserved. No production API, format, acknowledgement or throughput change. See [Meta process record](docs/meta-hashicorp-first-start-serving-process-20261203.md).

2026-12-03 Production HashiCorp cold snapshot replay must validate the retained Raft/application history and independently reconstruct every native participant before retaining the durable Authority cut. Never rewind only Authority under ahead native state. Callback lifetime observations supply no distributed agreement; control replay and capture-frontier checks retain their strict boundaries. See [cold replay record](docs/hashicorp-native-cold-replay-20261203.md).

2026-12-03 Actual AuthServer.Run first-start serving qualification now passes same-host three-process normal/race: real weighted/native checkpoint and fence, v2 holds, actual Complete while business remains held, explicit fixture-digest operator grants, original-generation token verification/revocation, failover, minority refusal and cold recovery. This test-only step adds no production API/format/default or throughput claim. External whole-transition proof consumer, actual v2 Meta startup and original coordinator readback repair remain OPEN. See [record](docs/auth-hashicorp-first-start-serving-process-20261203.md).

2026-12-03 HashiCorp first-start live re-election now validates and reuses its historical Complete after the original fresh activation path, rejects future-term evidence and missing Complete after this process has successfully activated, and preserves original canonical bytes/no-replace publisher semantics. Real old-source three-process same-PID term3→4 fails; final normal/race and main gates are recorded separately. All volume/marker formats and public APIs stay unchanged. Coordinator activation/readback, verified whole-target transition and actual product qualification remain OPEN. See [record](docs/hashicorp-first-start-live-reelection-20261203.md).

2026-12-03 Explicit HashiCorp first-start serving quarantine is implemented across Authority, Meta/Auth and Files: v2 activation anchor + per-member hold/authorization, opt-in rollout state v6, original quorum/generation/lease gates retained. Legacy v1 canonical bytes/defaults and all volume formats stay unchanged. The trusted operator API does not verify external transition-proof contents; v6 cannot claim serving via a legacy target proof and started v6 rollback rejects before external commands. Full activation/readback repair and actual v2 product startup qualification remain OPEN. See [record](docs/hashicorp-first-start-serving-hold-20261203.md).

2026-12-03 The real Auth weighted-source to three-member HashiCorp process regression now stages both positive and negative-control runtime roots through `PrepareHashiCorpAuthorityRootSet` before creating child seed state; hand-copied top-level manifests were removed. Same-host process evidence only.

2026-12-03 The real Linux three-member HashiCorp seed and first-start process regressions now publish each fresh root through `PrepareHashiCorpAuthorityRootSet` before `PrepareHashiCorpAuthoritySeed`; manual per-member migration/target writes were removed. This binds root staging to a stable weighted source database and remains same-host mechanism evidence only.

2026-12-03 HashiCorp first-start now has `PrepareHashiCorpAuthorityRootSet` for per-member fresh roots: it publishes only canonical migration/target manifests, rejects identity/path/source drift and quarantines partial publication; it never copies authority.db or fabricates HashiCorp WAL. Rollout integration remains a separate open step. See [root-set record](docs/hashicorp-authority-root-set-20261203.md).

2026-12-03 修复后的三轮 batchcmp（scalar-first/batch-first/scalar-first）均完整读回、RF3 SHA 对齐、0 failures；aggregate timed median 1.727895x、exec median 1.410456x，仅覆盖 whole-file batch，未单独归因 `direct.begin_prepare_batch`，不构成正式 old/current 资格。

2026-12-03 Files batch control-path maintenance: `48f6cbe2` retries only complete explicit pre-Acquire `busy` replies from `direct.begin_prepare_batch`; cleanup permit pressure remains bounded backpressure, and mixed/unknown replies remain fail-closed. See `docs/files-direct-begin-prepare-batch-20261203.md`.

2026-12-03 Files `direct.begin_prepare_batch` is an optional K=1..8 fixed/raw whole-file control fusion. It must remain immutable across reconnect, strict and non-replayable after send; all scalar durability, RF3, lease/fencing, native Sync and Close boundaries remain. See `docs/files-direct-begin-prepare-batch-20261203.md`.

2026-12-03 HashiCorp Authority restart reconciliation now batches bounded contiguous journal reads (128 entries/4 MiB), closes bbolt before unchanged per-entry native replay, and keeps per-entry cancellation/sequence checks. This is an I/O overhead optimization with no format, quorum, Sync or confirmation-boundary change and no throughput qualification. See [record](docs/authority-hashicorp-replay-batch-20261203.md).

2026-12-02 Optional Files `create_data_with_lease_batch` / SDK `Client.CreateDataWithLeaseBatch` accepts K=1..8 same-parent fixed/raw items and commits their namespace create batch at one weighted Authority `seq`, followed by one writerlease Acquire at `seq+1..seq+K`. Grant-format/item/eligibility checks and bounded session/close-ticket, `pendingHandles`, `pendingFiles` and cleanup reservations finish before the range; only clean capacity/conflict fallback, while unexpected planner errors fail closed. Publish runs after `s.mu` is released; the close ticket serially covers local installation. Gate fold requires configured `EntryGateFold.CreateLeaseAdmission` and all prerequisites, admitting before preparation and again in the range callback. Request/reply parsing and capability are strict/immutable; unknown/panic never replay. Same-host three-voter normal/race tests cover K=1/K=8, Gate/close ownership, panic, and a namespace-prefix plus malformed-first-lease partial native Apply/reopen. Cross-host, power-loss, throughput and online rollback of an ownerless durable prefix remain OPEN. See [record](docs/files-create-writerlease-batch-20261202.md).
2026-12-02 whole-file fixed/raw writes have an optional create/prepare control fusion: `direct.create_data_with_lease_begin_prepare` composes the existing create-with-lease and begin/prepare handlers and removes one client round trip while retaining two Authority ranges, four application commands, three native Apply/Sync edges, three RF3 PUTs, Lease/Fencing/CAS and the original final Close. The method is classified as mutating for role, recovery and metadata-cache admission. `CreatePrepare` is immutable across reconnect; only a clean pre-mutation fallback is replayable. Busy/fallback must carry no object, malformed post-create replies fail closed with the durable handle, and a committed response lost to the client is never replayed; session Close drains its handle and lease. See [record](docs/files-create-prepare-fusion-20261202.md).
2026-12-02 Core can reuse the exact replicated empty-file create barrier for the first Files direct snapshot. `ExternalSnapshotForDirectCreatedWithVersion` requires a fresh-only Handle, durable generation zero, an unconsumed generation+1 proof and a repeated generation/Sync check under `opMu`; concurrent open/write, non-durable/local engines, mutation, stale/consumed proofs, cancellation-before-consume and metadata errors take the ordinary pre-drain. This removes only a duplicate first `direct.begin_prepare` metadata Sync; create Authority range/native Apply+Sync, Gates, RF3, Lease/Fencing/CAS, final publication/Close and formats remain. See [record](docs/files-created-direct-snapshot-20261202.md).


2026-12-02 The whole-file new-object final path now has an independent exact-range proof lane: after the same placement+namespace range has natively applied and synced, a one-use Authority proof may suppress only core's duplicate post-Publish fresh metadata barrier and native metadata Sync. Scalar/direct.publish_commit, canonical-hit, history/CDC, HashiCorp/paired, old peers, stale proofs and `orphansPending` retain the original full path. Range-internal Apply/Sync, RF3, Lease/Fencing/CAS, quorum and formats are unchanged. Focused race, full-repository test/vet/pure-Go build and Authority runtime-reopen negative pass; proof is process-local, and no throughput qualification is claimed. See [record](docs/files-whole-file-postcommit-proof-20261202.md).

2026-12-02 The measured Multi-Writer `write` action now calls `Client.CreateDataWriteClose` inside the existing single `opBytes` operation and records actual `Path`/outcome counts, so combined execution is no longer inferred from capability. Baseline servers fall back observably through the same client; the Python producer and evidence verifier reject unknown or incomplete path evidence. This closes harness selection/accounting only; exact-ELF A/B, SIGKILL/reopen, cross-host, power-loss and throughput remain OPEN. See [record](docs/whole-file-benchmark-path-20261202.md).

2026-12-02 Optional Files `Client.CreateDataWriteClose` now joins a new fixed/raw first file's create lease, prepared first window and final placement+namespace publication, then performs the original core fresh Sync/Close in `direct.publish_commit_close`. Only `durable_closed` means mapping and close both succeeded; definite refusals are `rejected`, canonical-hit post-publication and unknown ACKs never replay, while committed-mapping/close-pending retains the handle for ordinary Close. Capability fallback on the current server distinguishes a synced mapping whose ordinary Close failed or lost its ACK; exact bounded close tombstones make the same principal/session/handle retry idempotent. `WholeFileCloseResult.Path` reports the actual combined/ordinary/create-lease-fallback branch, not negotiated capability. Capability is immutable across reconnect, wire additions are optional and volume format is unchanged. This is same-host three-voter/three-Data mechanism evidence only; full-repository gates, cross-host, SIGKILL/reopen, power-loss and throughput remain OPEN. See [record](docs/files-whole-file-close-20261202.md).

2026-12-02 Optional Files `create_data_with_lease` / SDK `CreateDataWithLease` now commits the original namespace create and first writerlease Acquire in one weighted ordered Authority range at `seq`/`seq+1`. The exact fixed/raw first window adopts the durable create lease; mismatch falls back after synchronous Release, while old protocols and non-eligible paths remain scalar. Indeterminate outcomes install a process-sticky namespace/server mutation poison and require restart; no online rollback or cross-domain atomicity is claimed. See [record](docs/files-create-writerlease-range-20261202.md).

2026-12-01 Authority source behavior commit `520495a0` Authority HashiCorp netns/veth normal/race gates pass on disk4: MajorityIsolation 1.280/2.498s and ReadAdmissionBeforeLeaseExpiry 15.610/14.588s. This is same-host Linux evidence only; do not treat it as cross-host, power-loss, operator-fence or weighted WAL/native conversion qualification. See [current gate](docs/authority-hashicorp-netns-current-520495a0.md).

2026-12-01 `MigrationRollout` HashiCorp first-start target confirmation now waits for at least one leader-only durable activation-completion marker after releasing holds; every existing marker is checked for drift, missing markers time out fail-closed, and `serving` is never persisted without completion. Followers may remain pending. This remains local rollout evidence only; weighted WAL/native conversion, operator drain/fence/rollback, cross-host and power-loss remain OPEN. See docs/migration-rollout-first-start-completion-gate-20261201.md.

2026-12-01 HashiCorp first-start activation now has durable versioned attempt and completion markers. A release or completed bootstrap without post-callback completion remains held across restart; per-member sidecar identity/seed bindings and available receipt digests are checked fail-closed. Initial/follower post-cut rejoin uses a complete applied-prefix proof, while unfinished local attempts require live receipt-cut readback. Real three-process first-start/reopen/failover and negative marker tests pass; weighted WAL/native conversion, operator fence, cross-host and power-loss remain OPEN. See docs/hashicorp-first-start-activation-complete-20261201.md.

2026-12-01 修复 conversion receipt 冷重启回归：HashiCorp target manifest 预检仅在带 first-start sidecar 的 `bootstrap-state=initializing` 阶段比较 live cut；完成首次激活后只校验静态 receipt/inventory，因此后续合法 journal 与重选主可重新加入。三进程 seed/failover/reopen 回归通过；仍不代表 weighted WAL/native conversion、operator fence、跨机或掉电资格。见 docs/hashicorp-conversion-cut-restart-20261201.md。

2026-11-30 HashiCorp conversion startup now performs a one-time live cut readback: the opened Authority journal and native watermarks must equal the receipt's CPFSAIM1 source cut before the first activation. After that activation succeeds, later terms validate static receipt/inventory only so legitimate writes and re-election remain possible. This still does not convert weighted WAL or qualify operator/cross-host/power-loss rollout; see docs/hashicorp-conversion-cut-readback-20261130.md.

2026-11-30 `MigrationRollout` state v4 now has an opt-in fresh HashiCorp first-start path: sidecar bundle + initializing seed are bound before lifecycle commands, only target manifests are published before Node.Start, completed conversion evidence is promoted after all members complete, and a durable per-runtime activation release is published afterward. Weighted WAL/native conversion, operator drain/fence, cross-host and power-loss remain open; see docs/migration-rollout-first-start-preflight-20261130.md.

2026-11-30 HashiCorp first-start restore sidecar now binds an initializing member to canonical migration/target/receipt/seed/member digests with no-replace publication and strict load validation. It is offline evidence only: no Node.Start restore, completed marker, serving authorization, WAL conversion, cross-host or power-loss claim. See docs/authority-hashicorp-first-start-sidecar-20261130.md.
2026-11-30 `server migration-authority-seed sidecar --bundle` now publishes that evidence for each existing target member directory and a complete all-member bundle; missing or symlinked destinations fail closed and partial publication remains non-serving. It does not add a restore executor or activation promotion.
2026-11-30 `HashiCorpFirstStartRestoreBundle` hashes the complete per-member sidecar set and rejects missing/extra/drifted members. It is an all-member offline preflight record only; no activation or serving token is created.
2026-11-30 `LoadAndValidateHashiCorpFirstStartRestoreBundle` adds the disk-bound pre-Start check: every existing regular member directory must contain the sidecar whose canonical bytes match the bundle and current seed/receipt evidence. Missing or tampered files fail closed before Raft open.

2026-11-30 HashiCorp runtime 对显式 conversion receipt 接入 fail-closed target/inventory gate；普通无 receipt 的已物化实例保持兼容，gate 不解释 weighted WAL、不执行 restore。见 docs/hashicorp-conversion-start-gate-20261130.md。
2026-11-30 新增独立 `AuthorityConversionReceipt` 严格绑定 weighted source fence/cut、CPFSAIM1、native domains 和完整 HashiCorp target；当前只做离线证据读写/校验，不接 Node.Start/WAL，不宣称生产切换。见 docs/hashicorp-conversion-receipt-20261130.md。
2026-11-30 Meta HashiCorp 独立 Raft 端口 iptables 门禁已加入：仅在自有 netns token chain 上 DROP HashiCorp mTLS 端口，HTTP 仍可读；普通/race 实际产品通过，范围只限同宿主，不替代跨机、掉电或 weighted WAL/native rollout。见 docs/meta-hashicorp-iptables-netns-20261130.md。

2026-11-30 Files FastCDC publication batch is now wired to placement.PublishBatch. It only batches missing multi-leaf CDC publications after all RF3 PUTs join; fixed/raw, single-leaf, old peers and paired/Hashi capability=false remain scalar. The final direct.commit still owns Lease/Fence/expiry/CAS/native admission. See docs/files-cdc-publication-batch-20261130.md; no throughput qualification yet.

2026-11-30 Placement now has explicit weighted PublishBatch consuming original TransactBatch; at most64 items, sorted unique numeric stripes, virtual canonical/CAS/capacity, owned reservations and original per-entry native Sync. True3voter test: three commands leaderRaftTx1, eachnativeTx/Sync3 andAuthorityTx6. Seven final QA roles pass; no automatic Files consumer/4KiB reduction/throughput claim. See [publication batch](docs/placement-publication-batch-20261130.md).

2026-11-30 CPU diagnostic completed on frozen6a020de3 ELF: 36/36 checks, Meta c1/c8 65/63 CPU sample events and Data1 only7 each; windows include setup/idle/cleanup, no causal ACK-wall or throughput claim. New conservative cumulative820180 must carry forward; current mixed-batch kernel still has no automatic Files consumer. See [CPU evidence](docs/multiwriter-cpu-diagnostic-20261130.md).

2026-11-30 Authority adds weighted-only explicit TransactBatch: one caller/prepare, independent original domain entries, term-bound durable Raft range and ordered native Apply/Sync. No automatic Files consumer, per-file command reduction or throughput qualification. New syscall evidence carries conservative786144 including trace/identity observations. See [implementation/evidence](docs/authority-mixed-transact-batch-20261130.md).

2026-11-30 RPC exact-JSON writer candidate NOT_ADOPTED: fixed three-pair c1 median +3.6764% <5%, c8 +2.9146%, 712/712 integrity checks; original production codec retained. Carry cumulative747284 (including prior599310) into the next diagnostic budget. See [record](docs/rpc-frame-encoder-screen-20261130.md).

2026-11-30 No-history external single-check candidate NOT_ADOPTED: fixed three-pair c1 median +1.1052% <5%; c8 +0.6485%, 705/705 integrity checks and 12000 measured writes plus12000 fullreads pass. Candidate source/tests stay only in disk4; active code retains original Get/CAS/quota/Modify boundaries. See [screen](docs/core-external-single-check-screen-20261130.md).

2026-11-30 Auth registers a native Authority SnapshotParticipant with bounded versioned raw-record capture and transactional restore; same-generation replay preserves original hashes/retirements, separate disaster restore remains unchanged. See [record](docs/auth-native-authority-snapshot-20261130.md).

2026-11-30 HashiCorp target snapshots bind producer NodeID/PeerNodeID through the fully validated static manifest. Group identities and local markers stay exact; actual three-process install/cold-reopen passes. See [record](docs/hashicorp-snapshot-producer-binding-20261130.md).

2026-11-30 HashiCorp startup accepts WAL holes only beneath the first fully validated usable snapshot cut. Actual-record VisitLogs still validates historical configuration and rejects uncovered/corrupt records; see [fix/evidence](docs/hashicorp-snapshot-covered-wal-gap-20261130.md).

2026-11-30 Meta activation audit reason uses bounded term/Activation while preserving the full opaque Incarnation in Authority identity/journal. Long valid generations must reach Files readiness; see [regression and evidence](docs/meta-long-incarnation-activation-20261130.md).

2026-11-30 Auth first named namespace switches MultiUser policy in the original native Apply transaction using its cursor, not persisted-page Stats. Open repairs legacy false headers without changing any non-header record; see [fix and evidence](docs/auth-first-namespace-policy-20261130.md).

2026-11-30 old/current execution rejects a declared matrix whose mandatory cumulative file/record floor already exceeds 1M, before run-directory/build/workload creation. Defaults and historical verifier stay unchanged; a lower floor is not a complete budget. See [budget](docs/old-singlewriter-cumulative-budget-20261130.md).

2026-11-29 weighted Files now hands completed exact cleanup tokens to the next AcquireAfterRelease through the existing bounded worker. Fixed three-pair raw4KiB/backend-Sync A/B passed: c1 +10.7448%, c8 +14.0008%; original quorum/Sync/fencing remain. See [implementation and evidence](docs/files-release-acquire-screen-20261129.md).

2026-11-29 writerlease adds bounded AcquireAfterRelease: exact completed tokens and one new lease share one existing v1 acquire/Remove decision, with no separate release on definite failure. The independent weighted Files ownership wiring and fixed A/B now pass; see [kernel](docs/writerlease-acquire-after-release-kernel-20261129.md).

2026-11-29 HashiCorp local TLS preflight now rejects malformed certificate DER and missing/mismatched signer keys before publishing an engine marker; peer trust and dialing ServerName semantics remain unchanged. See [record](docs/hashicorp-local-key-preflight-20261129.md).

2026-11-29 HashiCorp multi-member identity correction: ordinary materialized runtimes retain shared `raft:<GroupID>` PeerNodeID because static member NodeID supplies Raft uniqueness; target manifests remain authoritative when present. Auth/Meta product netns normal/race gates pass at `11daf32c` plus the fallback fix; the retained 45.57s Auth no-leader run was the over-strict guard regression. See `docs/hashicorp-peer-node-id-fallback-regression-20261129.md`.

2026-11-29 阶段诊断后的热点审查没有安全可合入的旁路：不得以 Gate cache/TTL/跨请求 proof 替代 fresh quorum/fencing；微秒级重复校验不作为独立功能。

2026-11-29 私有 Meta 阶段诊断已完成：T 副本只做 server-side bounded spans，固定 small/large 两组共 10,000 测量写入与完整读回；主树无 Go 变更，无正式性能资格。结果见 [阶段诊断](docs/multiwriter-meta-phase-diagnostic-20261129.md)。

2026-11-29 weighted scalar commit piggyback 固定筛选 NOT_ADOPTED：c1 三对中位 +4.778374048790468%（2 正）未达原 5%，c8 +4.2541902863052705%；12k 写/全读、两代候选17QA与独立审计通过不授提速。候选五生产/六测试始终只在隔离树，主树仍原 notify/read LeaderCommit/bool wanted，无 cap API；失败与源码完整保留，20.5397倍差距及正式/物理资格仍OPEN。 见[拒绝记录](docs/raft-commit-piggyback-screen-20261129.md)。

2026-11-29 私有写路径阶段诊断完成固定c1/c8各1000写与完整读回，38k spans全ok；实际RPC区间占c1根并集87.122%、c8各worker97.184–97.416%，不跨进程求wall份额。clean dc22056产品/私有SDK分别绑定，主树4955生产未改；原v1 verifier FAIL保留、v2不重跑c1。仅诊断，20.5397倍差距OPEN，本步主树六QA已实测全部退出0，见[报告](docs/multiwriter-writepath-phase-diagnostic-20261129.md)。

2026-11-29 新增 build-ignore 离线 journal 开发工具：以完整 Authority/Raft 链、DomainApplied及namespace/placement marker验证已停止的三Meta weighted留存，Tx.ID只观察。显式两文件normal/race及完整六QA通过；不改生产/旧A原FAIL或授提速资格，见[使用与范围](docs/multiwriter-offline-journal-verifier-20261129.md)。

2026-11-29 weighted native Applied checkpoint screen NOT_ADOPTED：固定三对 c1 中位 +2.6747598814% 未达原 5%，c8 +2.4210270531%；12k写/全读及候选17QA通过不授提速。七份生产及三份候选专用测试完整归档后撤回，当前无 RegisterDurableNative API；恢复首轮full FAIL与独立core夹具修复0e27357分开留证，最终1417/0a746538恢复六QA全部通过。历史20.5397倍差距及其余验收仍OPEN。 见[拒绝记录](docs/authority-native-checkpoint-screen-20261129.md)。

2026-11-29 CreateFile 拓扑夹具改等 Namespace RAM 发布后再 Lookup，全部原断言保留；强制旧窗口失败、修复重复及隔离六QA通过，730生产输入与dc22056相同。原恢复 full FAIL 与性能 screen 拒绝原件不改，无新资格，见[报告](docs/core-create-publication-fixture-20261129.md)。

2026-11-29 scalar Acquire借用规划筛选NOT_ADOPTED：原screen最终FAIL，c1三对中位−0.5002864706287635%且仅1正，生产恢复scalar clone，仅保留330行测试。原acdf恢复fullFAIL留存，独立RPC修复f9合入后1417/fde430六QA通过；无新API/格式或提速资格，20.5397倍差距仍OPEN，见[报告](docs/writerlease-acquire-borrow-screen-20261129.md)。

2026-11-29 RPC 终端响应现于真正写帧前退休 active；入队反压、执行中限流、取消与 Close 所有权保持。旧 observer-only 两例真实失败、新三例 normal/race 各150 PASS及 Eventual 集成各20次通过；完整17QA与独立审核已完成，无性能或新分布式资格。见[报告](docs/rpc-response-retirement-20261129.md)。

2026-11-29 Files getattr/unlink 仅修测试顺序：删除后仍须 ENOENT，新增未提交 unlink 重叠读可成功正例；旧 race 193 PASS/7 FAIL、新 normal/race 各400 PASS及六QA独立留证。无生产变化，Acquire候选原完整QA仍FAIL、E2E未开始，须修复提交后新干净基线重绑；历史20.5397倍差距与原验收OPEN。见[报告](docs/read-unlink-fixture-order-20261129.md)。

2026-11-28 HashiCorp Bootstrap 改等真实 ReadBarrier/FSM future并在等待后复核ctx/poison，普通写仍VerifyLeader，原term/quorum/native Sync/格式保持。旧四失败叶由离线WAL两条不同seq1证实；五case×20 normal/race各100叶PASS、三overlay负控真实FAIL，完整17QA/四实际ELF/八normal-race网络门禁通过。1415输入110d4d38…冻结，无文件吞吐A/B，不修已有poison WAL，20.5397倍写差距与迁移/在线重建/跨机掉电继续OPEN。 见[实现与证据](docs/authority-hashicorp-bootstrap-prefix-20261128.md)。

2026-11-28 weighted Bootstrap fresh-zero准入已修复：prepare前重验七项journal cut，并拒绝真实Raft committed Apply gap/未提交tail，保留activation内Active=false seed与已有历史no-op。旧源码三真实反例、四case×20 normal/race各80PASS及三机制弱化负控已过；完整17QA/八项真实网络门禁通过，18项/47引用独立审计完成，资源仅按later单cut陈述。无新API/格式/吞吐资格，20.5397倍差距仍OPEN。 见[实现与证据](docs/authority-bootstrap-cut-20261128.md)。

2026-11-28 weighted flat Entry decoder筛选NOT_ADOPTED：raw CPU micro虽+71.691988%/+87.955108%，真实三对c1中位−0.2922779556%且仅1/3正，未达原≥5%及2正；生产回b1887d4，五兼容测试+Fuzz保留，候选15QA/恢复6QA及独立审计分开绑定。原格式/Sync/quorum/RF3不变，20.5397倍写差距仍OPEN。 见[未采纳记录](docs/weighted-entry-decode-screen-20261128.md)。

2026-11-28 HashiCorp 三条读准入仅移除实际 ReadBarrier 前的重复 VerifyLeader；新的 durable LogBarrier、多数派、FSM future 和 View 同 term/Active 复核保持。完整normal/race/full/vet/pure build、真实 Meta/Auth netns 与两负控已过；没有 weighted 提速或端到端 A/B 结论，20.5397倍单Writer差距仍OPEN。 见[实现与真实验证](docs/hashicorp-read-admission-20261128.md)。

2026-11-28 clean detached8cd3639的正式old/current声明矩阵3×(1k/10k)完成，原独立verifier18检查PASS、12rawround+6current summary，wall2192.968275s。10k write107.676 vs2211.629289 ops/s（current/legacy0.04868628，仍慢20.5397倍），random_read391.996 vs71188.052931；PASS仅指证据/正确性矩阵，不是性能目标达成。 保留backend Sync、quorum、RF3和完整错误口径；本步仅记录证据/纠正文档拓扑，无新Go接口或格式，历史不同时间结果不作为受控提速。 见[正式对比记录](docs/old-singlewriter-qualification-8cd3639.md)。

2026-11-28 weighted Meta Files新增sealed-cohort fresh Gate：仅调用新ViewBarrier前已入队成员共享，后来者必须下一轮，无TTL/证明缓存。3对c8中位+10.3548865741%、c1−0.2645906961%，12k写/全读零失败；全QA与实际race产品netns通过。正式当前资格/历史单Writer差距仍OPEN。 见[实现与实测](docs/meta-files-gate-cohort-screen-20261128.md)。

2026-11-28 Files Acquire range collector 筛选未采纳：真实合批/少2,994 Authority Tx，但三对c8中位4.9902600961%严格未达预声明5%；候选源码及新测试已封存disk4，生产回到8986159、Files仍scalar。原格式/Sync/quorum保持，写性能差距继续OPEN。 见[筛选记录](docs/files-acquire-range-screen-20261128.md)。

2026-11-28 weighted WAL-only 显式 range Apply 已实现：原 Entry/Lease 格式、quorum/Sync/Apply 保持；生产仅 writerlease 注册，Files 自动收集尚未接入，不声明端到端提速。见 [实现与验证](docs/authority-wal-range-apply-20261128.md)。

2026-11-28 AdminMigrationHandlerWithQuiesce 对已 durable 的同一 canonical fence 支持 evidence crash-resume：重新 Quiesce、幂等 Install、返回原 StableCut；不同 fence 仍 conflict。首次 active/stable/quorum/watermark 校验未放宽。只修本机 evidence 窗口，不是 operator drain/WAL conversion/跨机/掉电资格。见 docs/authority-fence-evidence-retry-20261128.md。

2026-11-28 MigrationRollout 的 HashiCorp `stopping` crash-resume 现在在重试 Stop 前重验全部 source member 目录；inventory 未变但 raft.db/snapshot 失配会 fail-closed 且不重复 Stop。该步只收敛本机 rollout 窗口，不提供 operator fence、WAL/native conversion、跨机或掉电资格。见 docs/migration-rollout-stop-resume-preflight-20261128.md。

2026-11-28 RAID5/EC foreground Repair 的不同对象并发写门禁已补齐；只证明 per-object Repair 与另一个 key 的写入/读回并行，不提供后台全量重建、reshape、物理盘故障或正式性能资格。见 docs/array-repair-different-key-concurrency-20261128.md。

2026-11-28 weighted Raft commit 推进把下降的 current-term/quorum WAL probe 放在一次 bbolt read transaction 中，逐项 raw/index/term/checksum 校验仍保持；减少本地 read transaction setup，不改变 quorum、Sync、Apply 或确认边界，也没有端到端吞吐资格。见 docs/raft-commit-range-read-20261128.md。

2026-11-28 新增 weighted AuthServer 三进程真实 netns/veth 多数派门禁：normal 2.861s、race 3.862s，覆盖 follower 隔离多数派提交、双 follower 丢多数拒写、替代选主、旧节点重启追赶；仅同宿主 Linux 证据，不覆盖跨机/掉电/HashiCorp 转换。见 docs/auth-weighted-netns-20261128.md。

2026-11-28 `PublishHashiCorpTargetManifest` now rejects final/ancestor symlinks before temporary publication or `MkdirAll`, preventing a target manifest from being redirected outside its configured tree. This is local path hardening only; WAL/native conversion, operator fencing, cross-directory atomicity, cross-host and power-loss evidence remain open. See `docs/hashicorp-target-manifest-path-guard-20261128.md`.

2026-11-28 HashiCorp target-state rollback now rejects final/ancestor symlinks in the quarantine root before MkdirAll or member rename; the outside tree cannot receive prepared state through a parent redirect. This is local path hardening only and does not add WAL/native conversion, cross-directory atomicity, operator fence, cross-host or power-loss evidence. See `docs/hashicorp-target-quarantine-path-guard-20261128.md`.

2026-11-28 HashiCorp source-transfer rollout 现在在首次 intent 和 stop/fence 前全量重验 source inventory/member state，已知失配不进入停机窗口；fence 后仍复核 live race。该步不改变 WAL/native、operator fence、跨机或掉电边界，见 `docs/migration-rollout-source-state-preflight-20261128.md`。

2026-11-27 direct.prepare 同 RPC 读证明候选筛选未采纳：主树保持原 fresh Gate/fresh RF3 与1384/e5a，私有候选仅留disk4；局部轮数变化不作吞吐、事务或生产API结论。见报告 `docs/direct-prepare-read-proof-screen-20261127.md`。

2026-11-27 验收措辞澄清：709218d历史百万级与dcdfbae历史旧/新PASS保持各自原范围；OPEN仅指尚未绑定当前HEAD的复验及原未闭合项，不撤销历史证据，不为本次短screen重授资格。 见[范围澄清](docs/writerlease-acquire-cohort-screen-20261127.md)。

2026-11-27 Acquire cohort候选未采纳：三对c1/c8中位观察−0.579312%/+0.518242%，未达预声明5%；36DB无可观察整轮事务减少/多请求合批证明，完整QA/产品/首审PASS不能称提速。候选6prod+5newtests仅留disk4，当前Authority/Acquire生产仍single。 见[未采纳筛选](docs/writerlease-acquire-cohort-screen-20261127.md)。

2026-11-27 新增weighted Node.ProposeBatchInTerm显式有界opaque组，whole-tail exact durable ACK+本机同步Tx后发布、成功等有序Apply；3命令Tx.ID+1、逐条/partial ACK负控真实FAIL并恢复。Authority仍single，不能称文件吞吐改善。 见[实现](docs/weighted-durable-batch-20261127.md)。

2026-11-27 cleanup gate内cohort候选三对c8仅+1.944%、未过预声明5%，从未合入；18DB实际均单token release，局部负控/完整门禁PASS不能称提速。 见[筛选](docs/cleanup-gate-cohort-screen-20261127.md)。

2026-11-27 [同步调用诊断](docs/multiwriter-sync-wait-diagnostic-20261127.md)以原SDK8000写/8000完整读回和三Meta+Data1严格20s窗口测实际syscall；-T含探针/调度且各目标区间不能相加当wall，未定位全部差距或关闭性能验收。v1触发FAIL与v2两行修复原件保留，不跳过Sync。

2026-11-27 Raft same-cut ACK 去重候选三对 c1/c8 中位观察 −2.580%/−7.097%，未采纳；主树保留 H 有界复制交接，候选源码/新旧测试/负控与实测全部留 disk4。局部 Call 减少和正确性 PASS 不等于吞吐收益，见[拒绝记录](docs/raft-samecut-ack-screen-20261127.md)。

2026-11-27 HashiCorp TLS拒绝测试以必变指纹、live survivor目标和真实Accept后sentinel绑定结果；timeout/错误TLS/错误目标不作拒绝PASS，owned连接与acceptloop显式关闭并等待。生产认证/共识/持久边界不变，见[修复](docs/hashicorp-tls-rejection-fixtures-20261127.md)。

2026-11-27 weighted Raft 对忙peer收到的复制请求保留一位有界wanted，在请求捕获或旧owner退出时消费/交接；仅本peer接班，不新增全局wake/changed，原exact ACK/quorum/Sync/Apply不变。修复真实退出交错丢kick，周期heartbeat原本仍可兜底；不将确定性回归称吞吐提升，见[修复记录](docs/raft-replication-handoff-20261127.md)。

2026-11-27 namespace native 单 Authority Tx 候选未合入：整轮每副本事务8399→5866已实核，但三对c1/c8中位仅+0.130%/−0.043%，未过预声明筛选；生产继续原namespace两事务。Sync/quorum/RF3及卷格式不变，见[未采纳记录](docs/namespace-native-atomic-screen-20261127.md)。

2026-11-27 eventual replica-only 仅新增私有listener factory，nil保持原net.Listen和原生命周期；重启fixture保留父socket、逐次FD交真实服务，离线无应用ACK但TCP可排队。不得用其他产品PASS覆盖全量FAIL；V修复已完成独立全门禁，U namespace优化仍须新基线重绑。 见[端口所有权修复](docs/metadata-replica-listener-ownership-20261127.md)。

2026-11-27 普通 weighted Transact 在 prepare 前复核 journal 标量 cut 与 Activation/activeTerm，变化即 ErrNotReady、0prepare/0append，不自动重放；原 quorum/Sync 保持。取消后同任期重新激活拼接旧 cut 已在 clean17c 真实复现并修复。R placement 单 Authority Tx 候选 c1+2.95%/c8+3.80% 未达原5%筛选且暴露该交错，已撤回；当前生产无 RegisterDurableNative。 见[准入修复](docs/authority-admission-cut-20261127.md)与[拒绝筛选](docs/placement-native-atomic-screen-20261127.md)。

2026-11-27 direct.publish_commit 长状态锁候选经三对提速筛选 NOT_ADOPTED，已撤回；c1/c8 中位观察−0.317%/−4.550%，c8 0/3正向，正确性/真实产品PASS不等于提速。当前长锁与namespace convoy仍OPEN，五份生产源码只留disk4候选；不写/data1，详见[拒绝筛选](docs/direct-publish-commit-lock-screen-20261127.md)。下一 native Authority 事务优化仅选点审查，snapshot/恢复不得ahead旁路。

2026-11-27 Files状态锁通知唤醒候选经真实3对A/B未满足预声明采纳条件，已完整撤回；主树仍sync.Mutex+1ms可取消轮询。候选正确性/产品资格PASS不称提速，c1/c8中位观察−2.16%/−1.12%，详见[未采纳筛选](docs/files-state-wakeup-screen-20261127.md)。本次Multi-Writer数据只在disk2/disk4隔离目录，不写/data1；继续独立拆publish_commit长状态锁，不能直接Unlock借用可被drop的Prepared。

2026-11-27 [direct.begin锁边界](docs/direct-begin-lock-boundary-20261127.md)：pending只拥有本机in-flight资源，真实Lease/CAS/Sync/quorum/RF3保持；snapshot仅持文件锁，Acquire/签票锁外，最终按state→file TryLock重验。旧direct/未执行HTTP等待pending时放开state；成功安装才推进writeEpoch，取消结果须以服务端观察为准。

2026-11-27 [RPC loop HMAC](docs/rpc-frame-authenticator-20261127.md)按连接方向独占复用有界state，完整输入≤64KiB scratch、大输入streaming；每帧MAC/身份/seq/expiry及quorum/Sync/RF3保持。真实三对诊断c1 +2.10%、c8 −1.71%，只有分配下降证据，不称整体吞吐改善；后续direct.begin状态锁拆分须保留in-flight所有权和持久Lease。

2026-11-27 HashiCorp 进程测试通过 retained listener/继承 FD 消除端口预选 close→bind 空窗；新增可选本地 SecureTransport.Listen，nil 保持 net.Listen，完整 mTLS/共识/持久边界不变。父 socket 跨 SIGKILL 可排队连接但不 Accept/ACK，不能宣称 TCP endpoint 同时消失。见[修复与证据](docs/hashicorp-listener-handoff-20261127.md)。

2026-11-27 [同 RPC post-commit quorum proof](docs/postcommit-quorum-proof-20261127.md)仅在 weighted external mapping 的同一 Update→Sync exact cut 内省至多一次读 quorum，native Sync/错误与 proposal quorum/RF3 保留；History/Hashi/changed cut 原路。真实门禁/独立审计通过但四 case 无整体收益（c1 −1.85%、c8 +3.78%）；主要性能差距仍待 profile/修复。

2026-11-26 HashiCorp Authority仅对已激活同term/self leader的真实commit→FSM dispatch backlog保留生命周期Ready；底层Node进度、初始激活、VerifyLeader/ReadBarrier/native prefix/Sync不变。禁止把生命周期Status当quorum或持久化证明，见[回归与真实产品门禁](docs/hashicorp-dispatch-readiness-20261126.md)。

2026-11-26 历史基准拓扑勘误采用独立sidecar：原raw/summary/worker/审计JSON保持字节，旧MD只前置警示；区分原PASS检查范围、配置路径绑定与exec内容签证，不因数值复算重授源码/掉电资格。见 [1M补审](docs/multiwriter-cap1m-topology-erratum-20261126.md)。

2026-11-26 Authority.RegisterWALOnly只允许完整journal/snapshot重建的纯RAM域显式选择，Stage借出锁与有界delta，默认同步Tx后Publish、失败Discard；native域继续原路径，原Apply对已验证旧seq须幂等。Writer Lease接线与边界见 [WAL-only Apply](docs/writerlease-wal-atomic-apply-20261126.md)。

2026-11-26 Data/Compute 注册仅重试幂等 node.register/node.heartbeat；完整失败扫描退避为 min(heartbeat,1s)，默认仍1s。只有合法 ACK 推进本地节点 lease expiry，短暂备份 barrier 与超期拒绝必须分别验证。见 [注册退避](docs/node-registration-backoff-20261126.md)。

2026-12-02 Meta now has bounded multi-file namespace create preparation: up to 8 files under one parent share one mutation/directory reservation, sequential prospective inodes, per-file admission and one exact native command. Duplicate/existing names and any pre-proposal refusal roll back completed admissions and release the whole group; Publish is all-or-nothing and a sequence mismatch conserves admissions and skips the full inode range into sticky recovery. The native command has one exact sequence; the change journal emits one publication for two members and resets conservatively for wider groups. Files has not yet adopted a batch endpoint and no throughput claim follows. See [record](docs/files-create-batch-namespace-20261202.md).

2026-12-02 Core now exposes `PrepareCreateFileBatch` for 1..8 same-parent sparse files. It holds topology/quota barriers once, reserves every prospective inode, routes reverse rollback and conservative conservation through Meta's admission interface, publishes no Handle before the single exact namespace sequence, and commits quota plus opens every Handle only on success. Fail-closed is terminal. Files has not adopted it yet; no request/Sync reduction, RF3, lease or throughput boundary changed. See [record](docs/core-create-batch-20261202.md).

# compactfs 开发与维护约定

2026-12-15 写路径性能修复：`fs/core` 的 staged compaction 只在 raw admission/submission 期间让出前台写入，History 后续同步 flush 不计入该提示，避免前台写等待自己阻塞的 compactor；`UnderPressure` 仍绕过让出。真实 local-export profile 约 99% 样本在 gzip worker，因此本机 RAID0 部署可选择既有 `raw` per-chunk codec；旧压缩引用继续按 registry 解码。该步不改变 namespace/CAS、Lease/Fencing、Sync/fsync/ACK、卷格式或远程确认边界；HTTP→JSON-RPC 与隐式客户端 WriteAt 合并未被性能证据支持。

2026-12-15 测试范围再次收紧：远程 FUSE MaxWrite/Files 握手这类传输提示变更只运行协商、CLI 默认、重连漂移的受影响定向测试和必要 race，再做受影响包 vet 与纯 Go build；不因客户端小改动重跑完整 Files/Meta/Authority、固定副本/RAID/EC、长测或 GPU FIO。全仓 `go test ./...`/`go vet ./...` 只在用户明确要求、发布/验收节点或公共格式/依赖方向确实变化时执行；任何未运行门禁都必须如实记录。

适用于整个仓库；子目录的 `AGENTS.md` 在本文件基础上补充职责与验证方式。
先读本文件，再读所改目录及其父目录的指南。以下命令均从仓库根目录执行。

## 项目边界


- 模块名为 `github.com/lfhy/compactfs`，独立 Go 项目，最低 Go 版本以 `go.mod` 为准。
- 根目录 `main.go` 只负责进程入口，命令与组件组装放 `cmd/`。
- `cmd/` 按顶层子命令分包，各包拥有实际参数与执行逻辑，根包只注册。共享组装放有实际实现的组件包，不让命令包互相导入，不用转发包凑目录。
- `conf/` 提供配置路径、参数解析与持久发布，生产代码不反向依赖 `cmd/`。
- `fs/` 维护共享存储能力，`export/` 实现 FUSE/NBD 与应用内 afero 导出，`codec/` 管理算法与独立 worker，`utils/` 提供通用工具。
- 使用公开 Go 包，不使用 `internal`，不为目录分组增加转发包或重复封装。
- 集群能力统一在 `fs/cluster` 目录族，父包只拥有实际 RPC/身份/STS/Registry/持久门禁，不导入业务子包；应用WAL归 `cluster/authority`，本地meta、复制适配、通用Raft与算法职责保持独立。
- `RegisterNativeBatch` 只合并已由 Raft quorum 提交的同一域连续命令；逐条 journal/DomainApplied、原 command/wire/snapshot/卷格式和 `Apply` 兼容路径保留。native 范围必须完整写入并显式 Sync 后才推进 Applied，失败保留精确 committed/Pending 前缀供 scalar 重放，不能用来绕过确认边界。
- 产品和常规测试保持 `CGO_ENABLED=0`；race 工具使用 `CGO_ENABLED=1`。
- 使用 `GOWORK=off`；不创建上级 `go.work`，不修改全局 Go 配置或现有 `GOPROXY`。
- 默认配置为 `~/.compactfs/config.toml`，配置文件与参数统一通过 `github.com/lfhy/flag` 解析。
- README 的 CLI 示例统一使用 `cpfs`，安装说明解释它指向 `compactfs` 的符号链接；构建产物、模块名及配置路径使用各自真实名称。

## 一步一 commit

1. 先明确本步目标、受影响分层和验证方式；一次只完成一个可独立理解的逻辑变更。
2. 完成本步实现、相关测试和文档后再提交；同一功能涉及多个目录时放在同一自洽提交中。
3. 提交前检查 `git status --short`、`git diff --check` 和暂存差异，只暂存本步文件，不覆盖其他人的未提交工作。
4. 每完成一步立即 `git commit`，之后再开始下一步；提交说明写清具体行为，例如 `fix: preserve dirty chunks after upload failure`。
5. 不把半成品、未核实的性能结论或无关格式化混入提交；仅在用户要求时 push。

`bin/`、`*.test`、profile、临时 modfile 和运行数据是构建/测试产物，不提交。
公开源码使用 MIT 许可；私有 FPGA RTL、bitstream 和设备凭据不作为本仓库的 Go 实现提交。

## 架构与正确性

- `export/fuse`、`export/blk`、`export/afero` 复用 `fs/core`；核心存储不导入 go-fuse、afero 或具体导出协议。
- `fs/stat` 拥有 Unix socket/HTTP 诊断服务并借用 core 的统计、日志与同步接口；core 不反向导入诊断服务。导出适配器只执行协议操作，诊断的启动与关闭由 CLI 组装方或 SDK 调用方显式管理，先停止并等待诊断请求再关闭存储。`utils/pprofserver` 只提供供不拥有 `fs/stat` 的进程显式装配的 loopback Go runtime profile listener；它不改变存储或共识语义。
- 通用存储配置和 `With*` 选项统一放 `fs/option`，在 core 创建前应用。新增能力时必须检查 FUSE、Afero、blk 三种导出的可达性，以及 CLI/TOML、默认值、同步边界和示例；同一步更新对应 AGENTS 与 codemap。协议专属参数留在各自导出包，不在多个适配器重复实现存储选项。
- 本地 raw 缓存落盘和后台压缩上传是两个阶段；保持有界内存、独立队列和容量反压。
- 脏 raw chunk 必须保留到 backend 提交、元数据引用替换并持久化之后，之后才允许解除 pin。
- `fsync local` 保证本地可恢复；`fsync backend` 和有写回缓存时的 `compactfs sync` 等待后台提交。不要混淆确认边界。
- 编码后不更小时存 raw；FPGA 失败可回退对应 CPU 算法；读取按 `chunk.Ref.Codec` 选择解码器。
- 卷结构由 `fs/format` 版本化标记固定；压缩格式逐 chunk 记录，未知 codec、未知版本或旧卷缺少标记时必须显式拒绝。
- 修改文件、FD、mmap、缓冲池或取消流程时，说明所有权与释放时机；不能为吞吐跳过完整性检查。
- Go 实现与 FPGA 固件分开维护；不在算法库中改宿主 `GOMAXPROCS`，进程级调度仅由 worker 命令管理。

## 验证与性能记录

2026-12-15 验证范围修正：性能相关改动只运行受影响包的现有测试与必要 race/vet/build，
不为同一候选反复跑 FIO 或固定副本/RAID/EC/长测矩阵。用户要求停止重复基准后，
每个源码目标只保留一轮同规格真实路径诊断（且仅在需要确认部署时）；未改动层不测试。
完整 `go test ./...` 仅在提交涉及共享存储语义且用户未限定范围时执行；本记录优先于
下方的通用验证命令。

先跑受影响目录的现有测试；跨层或存储语义变更再完成：

```bash
CGO_ENABLED=0 GOWORK=off go test ./...
CGO_ENABLED=0 GOWORK=off go vet ./...
CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/compactfs .
```

涉及并发、生命周期或取消时，对相关包追加 `CGO_ENABLED=1 GOWORK=off go test -race ...`。
文档变更检查本地链接、目录覆盖、命令与源码的一致性及 `git diff --check`，无需为此运行硬件基准。
不要为简单移动、重命名新增仅复述实现的测试；新行为和修复应覆盖真实边界与失败场景。

性能变更记录数据集、chunk/codec、CPU/FPGA、缓存状态、同步边界、并发、二进制版本及校验结果。
本机大文件基准使用 `/data1` 的隔离目录，区分 fio 写入返回、本地 fsync 和后台排空时间。2026-11-23 迁移的 16 个旧 FPGA/QZ 路径现为指向 `/srv/compactfs-xfs/disk1/data1-relocate-20261123j.OcyNDj/data1/` 的 symlink；该迁移根是数据所有者，不得作为临时目录清理。新增 `/data1` 清理前必须复核进程/worktree/mount、整组与硬链接、逐文件 SHA/元数据和删除前后全量读回。
设备初始化仅针对本次创建且确认归属的测试资源；保留用户现有挂载和块设备。

正式依赖以 `go.mod` 为准。验证本地新版 FPGA SDK 时使用临时 modfile：

```bash
bash scripts/build-fpga-worker.sh /path/to/fpga-gzip /path/to/compactfs-fpga-worker
```

## 持续维护地图

- `codemap/` 记录当前目录、依赖架构、数据流程和技术选型；以源码与 `go.mod` 为事实依据。
- 新增、移动或删除分层目录时，同步维护该目录的 `AGENTS.md`、`codemap/` 和必要的 README/导入示例。
- 修改依赖方向、数据格式、确认边界、算法协议或关键依赖时，在同一步 commit 更新对应地图。
- 每个受维护目录，包括分组目录、代码包、`docs/`、`scripts/` 和 `codemap/`，都要有自己的 `AGENTS.md`；生成目录除外。
- 地图描述当前实现；计划能力明确标注。历史基准 JSON 保留原始结果，不为重命名改写证据。

维护入口见[项目地图](codemap/README.md)，目录迁移记录见[目录与包依赖](docs/layout.md)，使用入口见 [README](README.md)。

- Makefile 的 build/test/install 使用 GOWORK=off、纯 Go；install 同时安装 compactfs 并创建相对 cpfs 符号链接，支持 PREFIX/DESTDIR。setup/new/mkfs 创建新卷，拒绝覆盖配置及元数据；mount 保留全部参数。

- WithHistory 默认关闭；Mode 默认 backend，逐次远端确认；显式 journal 配合持久 Staging 追加有界增量日志，Write 与 fsync/backend sync 边界分明。未处理 epoch 绑定原缓存，禁止绕过恢复；后台上传前不得丢日志。关闭不影响默认异步路径，恢复须停止所有导出和句柄。

- 分布式 Multi-Writer 工作先读 [.agents/note/CURRENT.md](.agents/note/CURRENT.md)、[NEXT](.agents/note/NEXT.md)、[ISSUES](.agents/note/ISSUES.md)、最近提交、[验收总表](docs/multiwriter-acceptance-matrix.md)和[实际验证环境](docs/multiwriter-environment.md)。每个独立提交更新交接笔记；测试凭据、原始带身份的日志和本地 `.env` 留在隔离目录。
- Started-rollback 配额后的控制面领导故障必须从 `quarantine_partial` 实测到五-voter 接替、同根重启、全成员 applied-cut 收敛和 End `closed`；三轮回合与 focused race 分别留日志/记录 SHA。该门禁仍是同宿主 loopback/SIGKILL 证据，不替代跨机、掉电、外部 operator 或 24h。[记录](docs/started-rollback-control-leader-failover-20261211.md)。
- 写路径 mixed direct+FUSE c32 只接受同一 clean ELF 的 `off/auto/auto/off`、两 lane 重叠、全量读回、direct `durable_closed` 和 RF3 内容关联。当前 `b1faa1e3` 的 auto paired median 为 wall `-16.411%`、stage `+19.634%`，但默认仍 off；同宿主两格对两格不构成正式性能或跨机/掉电资格。[记录](docs/writepath-mixed-c32-current-head-b1faa1e3-20261211.md)。

2026-12-03 MigrationRollout 首启 HashiCorp 路径在显式多成员 fresh-root map
下使用 source-only Authority cut 校验，并逐成员复核 manifest-only root；旧
single prepared Authority 目录路径保持兼容。该接线不等于 rollback、WAL/native
转换、operator fence、跨机或掉电资格，见
[`docs/hashicorp-authority-root-set-20261203.md`](docs/hashicorp-authority-root-set-20261203.md)。

2026-12-03 fresh-root rollback 已接入 MigrationRollout：按 target NodeID
使用显式 destination/quarantine map，所有成员先验证 exactly-one 目录、manifest
身份、source/跨成员路径不重叠，再逐目录 rename+fsync；部分完成可重试且不删除
sidecar。它不宣称跨目录原子性、WAL/native 转换、operator fence、跨机或掉电资格。

2026-12-03 `server migration-authority-root-set prepare|rollback` 是 fresh-root
的严格 CLI 入口；map 文件必须是 bounded canonical JSON，结果明确
`wal_converted:false`。CLI 只做离线 manifest/root staging 与 quarantine，不启动
共识、不做 WAL/native 转换或跨机/掉电证明。
2026-11-30 HashiCorp fresh seed 增加可选 conversion receipt 前置校验：写目标成员前绑定 migration/target/fence/membership/CPFSAIM1 image，漂移 fail closed；seed 仍是 initializing，不绕过 completed inventory 启动门禁。见 docs/authority-hashicorp-seed-conversion-receipt-20261130.md。
2026-11-30 Authority 新增 conversion evidence promotion helper：仅把已绑定的 target/receipt/completed inventory no-replace 发布到固定目录；初始化 inventory、漂移和 symlink fail closed，跨文件崩溃仍由启动门禁拒绝。见 docs/hashicorp-conversion-evidence-promotion-20261130.md。
2026-11-30 MigrationRollout 可选接入 HashiCorp conversion receipt：首次 state 绑定 canonical digest，恢复时拒绝省略/漂移；starting 使用 receipt→completed inventory→target 的 promotion 顺序，无 receipt 保持兼容。见 docs/migration-rollout-hashicorp-conversion-evidence-20261130.md。
2026-11-30 新增 `server migration-authority-evidence promote`：只对真实 Node.Start 后的 completed member state 做 inventory，再调用 receipt→inventory→target promotion；initializing/partial state 不会发布 serving 证据。
2026-11-30 真实三成员 weighted seed 测试已接入 conversion receipt：Node.Start 完成后逐 runtime promotion，冷重启再过 receipt gate；证据限同宿主 loopback/mTLS，不外推跨机或掉电。

2026-11-30 MigrationRollout receipt 路径现在要求多成员 target 提供显式 NodeID→Authority runtime 根目录 canonical map，逐成员发布 bound receipt/completed inventory/target；不从 state-dir 猜路径，跨目录非原子，旧单成员路径兼容。见 docs/migration-rollout-hashicorp-runtime-map-20261130.md。

2026-11-30 MigrationRollout 多 runtime receipt 映射在首次状态写入及 Stop/Fence 前预检每个 Authority manifest，减少错误配置造成的停机窗口；仍不提供跨目录原子性。

2026-11-30 多 runtime HashiCorp receipt rollout 同时要求显式 NodeID→quarantine 根目录；durable state 绑定两张 map digest，rollback 逐目录可重试，跨目录原子性仍不宣称。

2026-11-30 HashiCorp conversion receipt 在 MigrationRollout 中绑定 canonical native manifest digest 与逐域元数据，避免测试 fixture digest 冒充生产 native 证据；不改变 WAL、Sync、fence 或跨机边界。

2026-11-30 在 `/srv/compactfs-xfs/disk4` 隔离目录实测 HashiCorp target materialize/restart/failover/rollback normal+raced 通过；仅同宿主 target-state rehearsal，不宣称 WAL/native、operator fence、跨机或掉电。

2026-11-30 Authority TransactBatch 采用整批一次 domain registry 读锁后无锁编码，减少本地 RWMutex 操作；不旁路 Sync/quorum/Lease/Fencing/RF3，也不宣称修复历史 20× 性能差距。

2026-11-30 Files FastCDC publication batch preflight 从整页重复 JSON marshal 改为单 leaf 编码 + envelope 精确计数，flush wire marshal 不变；这是局部 O(n) 优化，不宣称修复历史 20× gap。

2026-11-30 Follow-up `23b05561` corrected the FastCDC preflight residual scan: `uploadBatchLeaves` now carries cumulative encoded publication bytes and computes each candidate size in O(1); canonical flush wire encoding remains unchanged.

2026-11-30 current HEAD `dca71fd3` 重新验证 Authority HashiCorp 真实 netns/veth 多数派丢失和读 admission；normal/race 通过，证据只限 disk4 同宿主 Linux 网络，不替代跨机、掉电、operator drain/fence 或 WAL/native conversion。

2026-11-30 HashiCorp fresh seed 失败回收新增显式 quarantine API：校验 initializing inventory/marker/identity 后逐成员 rename，支持部分失败重试且不删除数据；不放宽 completed receipt gate 或启动语义。

2026-11-30 `server migration-authority-seed rollback` 已暴露 fresh seed 的安全回收路径；它只处理 initializing inventory，逐成员 rename 到 quarantine，不删除数据、不放宽 Node.Start/receipt gate。
2026-12-01 The RPC frame-MAC screen confirms the existing assembled handshake path is already faster than the retained streaming oracle (1.165–1.174µs vs 1.965–1.998µs, 832 vs 864 B/op). A global scratch pool was rejected by the cluster-layer no-global-pool rule and would not affect steady-state `frameAuthenticator`; durable bbolt/Raft and RPC JSON/syscall costs remain the real optimization boundary. See [screen](docs/rpc-frame-mac-screen-20261201.md).
2026-12-01 HashiCorp first-start rollout now rechecks every target member's post-release inventory before writing `serving`; leader/replay `raft.db` or snapshot drift fails closed through the existing readback validator. See [readback recheck](docs/migration-rollout-first-start-readback-recheck-20261201.md).
2026-12-01 当前 rollout 修复已把首启 initializing seed 的 rollback 路由到 seed inventory 校验和逐成员 quarantine；不要把它描述为 completed target rollback、WAL/native 转换或跨机/掉电资格。相关实现与证据见 `cmd/cluster/migration_rollout.go` 和 `docs/migration-rollout-first-start-seed-rollback-20261201.md`。
2026-12-01 首启 sidecar 现在在 initializing 阶段重新绑定本地 seed member digest；completed 状态继续走静态 receipt/inventory 校验，不拒绝合法后续 journal。不要把此本机 pre-Start gate 描述成 WAL/native 转换或跨机/掉电资格，见 `docs/hashicorp-first-start-seed-state-readback-20261201.md`。
2026-12-01 当前 HEAD `849b8c44` 的三进程首启 seed/readback normal/race 已重新实测通过；该结果只绑定同宿主生命周期和 readback，不能替代跨机、掉电、operator fence、WAL/native 或正式性能证据，见 `docs/hashicorp-first-start-seed-readback-e2e-20261201.md`。

2026-12-05 HashiCorp pre-start package plan/checkpoint 只验证既有 root/seed/bundle，并提供 exact source fence/membership digest 复核和未启动 rollback quarantine；生产 WAL/native、Node.Start、operator fence、跨机与掉电仍 OPEN。见 [记录](docs/hashicorp-prestart-package-executor-20261205.md)。
2026-12-05 Authority migration operation hold is now a durable consensus control: a digest-bound token survives restart/snapshot, Clear rejects while held, and begin/end require fresh quorum/watermarks plus all-voter capability `compactfs.authority.migration-operation-hold/v1`. This closes only the Authority protection primitive; started rollback, owner drain, cross-host, power-loss and formal performance remain open. See [record](docs/authority-migration-operation-hold-20261205.md).
2026-12-05 `MigrationRollout` now persists a nested started-rollback intent and binds it to the durable source fence plus the Authority operation token/digest; `Step` and legacy offline rollback reject the intent until a dedicated executor is connected. This is a checkpoint and source-binding primitive only; target drain/quarantine, operation release, cross-host, power-loss and formal performance remain open. See [record](docs/migration-rollout-started-rollback-intent-20261205.md).
2026-12-05 Product Meta/Auth dispatch now routes the exact Authority operation-hold begin/end RPCs through the authenticated migration-admin paths. Quorum/watermark/capability checks remain Authority-owned; started rollback execution, owner drain, target readback, cross-host and power-loss remain open. See [record](docs/authority-operation-hold-product-route-20261205.md).
2026-12-05 Started rollback prepare now rejects caller-claimed hold flags, and Bind refuses an already-ended intent; only the exact durable operation response can advance `hold_started`. See [record](docs/migration-rollout-started-rollback-intent-20261205.md).
2026-12-05 The started rollback checkpoint now has a durable End observer: missing End responses are accepted only after source fence token removal with unchanged immutable digest; missing/replaced fences fail closed and state remains rollback-in-progress until a future executor closes it.
2026-12-05 `MigrationStartedRollbackProof` is a separate canonical owner/target evidence input. Its validator rechecks the active source fence and exact intent token/base digest; it does not provide drain, stop/readback, quarantine, End or cross-host/power-loss qualification. See `docs/migration-rollout-started-rollback-proof-20261205.md`.
2026-12-05 The proof codec rejects split source/operation fence digests. Offline source-fence reads are not valid against an open Authority writer; future executors must use authenticated status or a documented close boundary.
2026-12-05 Proof files use the bounded regular non-symlink reader and canonical decoder; no command stdout or exit status is accepted as lifecycle evidence.
2026-12-05 Started rollback progress is kept in a separate canonical checkpoint sidecar with monotonic stages and fsynced replacement; it remains a local coordinator record, not cross-directory atomicity or a production lifecycle executor.
2026-12-05 Target proof member-set SHA is recomputed from sorted IDs; this internal consistency check does not authenticate a remote target manifest or disk inventory.
2026-12-05 Authenticated Authority Begin/End responses now have exact token/base-fence validators so production executors need not reopen a live source bbolt writer; offline fence reads remain recovery-only.
2026-12-05 `MigrationRollout` now consumes authenticated live Authority Begin/End results through `BindStartedRollbackOperationResult` and `ObserveStartedRollbackOperationResult`; these paths validate exact token/base-fence responses without reopening a live source bbolt writer. Offline bind/observe remain recovery-only. The test boundary does not claim durable End or closed checkpoint; owner drain, target readback/quarantine, cross-directory, cross-host and power-loss qualification remain OPEN. See [record](docs/migration-rollout-live-operation-response-20261205.md).
2026-12-05 MigrationRollout.ValidateStartedRollbackProofResult now binds owner/target started-rollback proof input to an authenticated live Authority Begin response without reopening source bbolt; the prior validator remains the closed-writer recovery path. This does not create owner drain/target stop APIs or lifecycle evidence. See [record](docs/migration-rollout-live-proof-response-20261205.md).
2026-12-06 Started rollback active checkpoint stages can consume an authenticated live Begin response through AdvanceStartedRollbackCheckpointResult without reopening source bbolt; hold_ended/closed still require real End and recovery observation. This is not an owner/target executor or cross-directory/distributed qualification. See [record](docs/migration-rollout-live-checkpoint-response-20261206.md).
2026-12-06 Started rollback hold_ended/closed checkpoint stages now consume authenticated live End responses with empty-token and unchanged-base-digest checks; active Begin and ended End paths stay separate, and offline recovery remains. No lifecycle executor or distributed qualification is implied. See [record](docs/migration-rollout-live-end-checkpoint-20261206.md).
2026-12-06 Fixed started rollback checkpoint binding so owner_drained/target_stopped/quarantine_partial require HoldStarted; prepared remains the only pre-bind stage and ended/closed still require End. See the regression in the checkpoint tests.
2026-12-06 Current HEAD e0bd6eff reran the owned Authority HashiCorp netns/veth majority gate normal 1.408s and race 3.624s. This is same-host Linux network evidence only; cross-host, power-loss, operator drain/fence, full production rollout and formal performance remain open. See docs/authority-hashicorp-netns-e0bd6eff-20261206.md.
2026-12-06 Current HEAD 55be213f reran Meta/Auth HashiCorp product netns/veth gates on disk4: Meta 15.858s/17.520s normal/race, Auth 3.878s/5.181s. Same-host Linux only; cross-host, power-loss, operator drain/fence, full rollout and formal performance remain open. See docs/meta-auth-hashicorp-netns-55be213f-20261206.md.

2026-12-06 `StartedRollbackExecutor` now requires an authenticated `OwnerDrain` scope around Begin/status, live owner/target proof validation, per-member quarantine callbacks, exact End, and fsynced retry checkpoints. Callbacks run outside the rollout flock; a failed member leaves durable partial progress for retry. Target Stop/readback and cross-directory atomicity, cross-host and power-loss qualification remain open. See [record](docs/migration-rollout-started-rollback-executor-20261206.md).
2026-12-07 Started-rollback CLI owner proof wiring now consumes authenticated Authority `operation.proof` per attempt, requires explicit service/evidence/identity/incarnation, binds fence source identity and retains evidence plus canonical owner envelope with exact-byte no-replace retries. This does not qualify complete lifecycle, cross-host or power-loss behavior. See [record](docs/migration-rollout-cli-owner-proof-live-20261207.md).
2026-12-07 Source commit `ce2a05ca` real disk4 same-host network gates were rerun with product ELF SHA-256 `98f69dfd...`: Meta HashiCorp veth/iptables and Auth HashiCorp product normal/race all passed after leader-census fixes. The run does not qualify cross-host, power-loss, complete rollback lifecycle or formal performance. See [evidence](docs/current-head-netns-census-ce2a05ca-20261207.md).
2026-12-07 Started-rollback CLI required-input validation now reports missing values in explicit order instead of Go map order; this is diagnostics-only hardening and does not qualify the lifecycle or physical gates. See docs/migration-rollout-cli-validation-order-20261207.md.
2026-12-07 HashiCorp target inventory reuses one validated static member configuration digest across read-only member scans, removing repeated O(M) configuration hashing without changing Sync/quorum/fence/serving boundaries. This is local optimization evidence only; no formal performance or cross-host claim. See [record](docs/hashicorp-state-inventory-static-digest-20261207.md).
2026-12-10 Started-rollback operator snapshots now run before prepare/fence/begin in the real migrated HashiCorp lanes. The old order passed 8/10 six-member cases and lost two snapshot RPCs to expected service-generation retirement at `owner_drained`; the new order passed 10/10 in 165.720s on pure-Go ELF `2af61300...`, including six target stops/proofs/control copies, quarantine, End `closed`, post-closed fence clear/readback/new write and byte-identical fenced source. Three focused race attempts retained one PASS and two unrelated fixture failures, so no race PASS is claimed. Test-only; cross-host, power-loss, external operator, 24h and formal performance remain OPEN. See [record](docs/started-rollback-operator-snapshot-order-20261210.md).
2026-12-10 The six-member started-rollback fixture now waits for every cold member to converge on the same quiescent applied/head/domain cut before stopping processes and opening native databases. After End it also requires the restarted full-Meta set to cover the control-only End applied cut, report no active operation and retain the immutable fence before clearing it. The two previously retained race failures are gone: focused `CGO_ENABLED=1 -race -count=3` passed 51.63/50.42/50.85s (package 153.956s) and normal passed in 17.04s on ELF `2af61300...`. External product children are not race-instrumented; same-host loopback only, with cross-host, power loss, external operator, 24h and formal performance still OPEN. See [record](docs/started-rollback-quiescent-cuts-20261210.md).

- 2026-12-14 测试范围修正：普通实现提交只运行本步受影响包的定向测试、必要的受影响包 race、go vet 的受影响包/依赖闭包和纯 Go build；不得因为改动一个局部包就重复无关的长生命周期、固定副本、跨故障或历史性能矩阵。go test ./...、go vet ./... 全仓门禁只在用户明确要求、发布/验收节点或依赖方向/公共格式/跨包语义确实变化时执行；若硬门禁被要求，仍必须如实记录耗时和失败，不能伪造 PASS。每步仍需 gofmt、git diff --check、一步一 commit，并更新受影响目录的 AGENTS/codemap/.agents 笔记。
- 2026-12-15 部署证据：`532c6513` 纯 Go ELF（SHA-256 `1e824bf5…65397`）已替换 local-export owner、storage `/cpfs` 和 `gpu-t1` `/cpfs` 客户端；GPU 保留 `/usr/local/bin/compactfs.pre-532c6513`，独立 `/mnt/cpfs-fio` 未触碰。raw 配置后的唯一 256 MiB FIO 为写/读 `95.9/117 MB/s`，两端 `df -Th` 为 `14T fuse.compactfs`，写目标仍 OPEN。见 `docs/writepath-foreground-compaction-raw-20261215.md`。
- 2026-12-15 旧基准清理：按精确命令停止 `cpfs-remote-20261214`（含 gzip compute）和 `cpfs-fio-bench-20261214`，卸载两个 `/mnt/cpfs-fio*`，不删除基准目录或数据；GPU `@reboot` 脚本从旧 `7420` 改到现有 local-export `7480`，后续只测当前 `/cpfs`。详见 `docs/writepath-foreground-compaction-raw-20261215.md`。
- 2026-12-15 当前路径实测：旧 `7420/7450` 基准已停且 GPU cron 已改到 `7480`；唯一现有 GPU `/cpfs` FIO 样本写/读 `95.8/113 MB/s`，SHA、清理、14T 挂载通过，未观察到材料提升。后续只测当前路径，不重启旧环境或重复无目标矩阵。
