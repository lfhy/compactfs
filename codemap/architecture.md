2026-12-11 HashiCorp production TLS preflight: the existing default-off production address gate now also loads the local CA, certificate and key and proves chain, server-name SAN, server/client EKU and exact leaf-pin identity before opening any listener or Authority. Plan pins are authoritative. This is local-material validation only; peer chains, DNS resolution, reachability, KMS/HSM and rotation remain external. See [record](../docs/hashicorp-production-tls-preflight-20261211.md).
2026-12-11 External service-manager recovery: a real transient systemd unit can own the `supervise-hashicorp` MainPID with `Restart=on-failure`; the supervisor still owns exactly one parent-death-bound Meta child. Killing the supervisor causes systemd to start a new invocation, after which the new supervisor starts a new child with the same identity. The product does not restart itself, vote, transfer leadership, change membership or fence writers. Same-host systemd only; Kubernetes/operator, cross-host and power loss remain OPEN. See [record](../docs/hashicorp-supervisor-systemd-restart-20261211.md).

2026-12-11 Three-voter production supervision: every HashiCorp Meta voter in the real process gate now runs under `server supervise-hashicorp`, each with one owned parent-death-bound child. A leader-child SIGKILL is followed by a two-survivor election while the configured backoff holds the old member down; the same supervisor restarts the same `meta-N` identity, which rejoins as a caught-up follower before the pre-kill bytes and a new file are read back. Stopping the supervisors releases their HTTP and Raft ports. Same-host loopback only; not cross-host, power loss, an external service manager or formal performance. See [record](../docs/hashicorp-three-voter-supervisor-20261211.md).

`cmd/server` now has a production process-liveness wrapper for a HashiCorp Meta member. `server supervise-hashicorp` validates the child's assembled `hashicorp-raft` identity, owns exactly one `server meta` child and restarts it after exit with bounded exponential backoff; Linux parent-death semantics prevent orphan adoption. It does not become part of Authority, voting, leadership transfer, voter membership, serving admission or Sync, and it does not replace a host service manager or external operator. See [record](../docs/hashicorp-meta-supervisor-20261211.md).

HashiCorp command assembly can additionally run an explicit production address preflight after bootstrap validation and before opening a listener or Authority. It rejects loopback, unspecified, link-local/multicast, zoned, malformed, or non-concrete addresses across Meta services, weighted consensus endpoints, bind/advertise, static bootstrap and effective plan voters. DNS remains deliberately unresolved, so the gate is a fail-closed configuration check rather than cross-host or rollout proof. See [record](../docs/hashicorp-production-preflight-20261211.md).

HashiCorp command assembly now resolves membership-plan bootstrap context before opening a listener or Authority. The plan authorizes the full voter set, but its digest is bound to the explicit static bootstrap members; join mode requires a local member present in the plan and absent from that bootstrap set. This only moves an existing runtime rejection earlier and leaves the Raft configuration log as membership truth. See [record](../docs/authority-hashicorp-bootstrap-preflight-20261210.md).

Whole-file coalescing has a run-owned singleton streak and an exact two-caller fallback. After two all-singleton collection windows, a lone dequeued call may skip the 25 µs timer when a two-yield probe sees no queued peer. Separately, after two successful pair windows, the second exact in-flight caller uses the existing scalar fused lane; a third caller clears the pair evidence and retains K≤8 batching. In-flight reservation is released by defer across coalesced, scalar and panic paths; one successful pair batch advances evidence once, and definite pre-mutation batch refusal does not accumulate it. These paths execute the existing scalar or batch create/prepare/upload/publish lanes, so client identity, RF3 receipts, leases, cancellation handoff and `durable_closed` are unchanged. Final same dirty ELF `529b117b...` 10k × 4 KiB product off/on measured c=1 129.463/133.945s, c=2 92.313/93.111s, c=4 84.952/72.380s and c=8 79.500/58.558s; all cells had zero failures and full readback. Sparse c=2 arrivals, interleaved repeats, 32+ tails, cross-Client/FUSE, cross-host, power loss, 24h and formal performance remain OPEN. See [record](../docs/writepath-coalescer-pair-scalar-20261210.md).

Whole-file coalescing now has a run-owned singleton streak. After two all-singleton collection windows, a lone dequeued call may skip the 25 µs timer when a two-yield probe sees no queued peer; a multi-call window resets the streak. The fast path executes the existing scalar create/prepare/upload/publish lane, so client identity, RF3 receipts, leases, cancellation handoff and `durable_closed` are unchanged. Clean `af7999c4` same-host 10k on/off A/B measured c=1 130.323/129.216s, c=2 99.667/91.159s, c=4 74.084/82.145s and c=8 58.870/78.592s; c=2 remains slower than off and is still OPEN. See [record](../docs/writepath-coalescer-singleton-fastpath-20261210.md).

HashiCorp live-leader decommission is a two-stage operator protocol: authenticated `authority.membership.transfer` calls `Node.TransferLeadership` after live-plan validation, then survivors install the successor plan and the elected successor commits `RemoveServer`. The transfer waits for observed ownership state and never treats a transport error as success by itself; membership truth stays in the Raft configuration log. See [record](../docs/hashicorp-live-leader-transfer-20261210.md).
2026-12-09 Meta admin audit: `cmd/server/meta_audit.go` wraps the Meta RPC dispatcher with a per-process append-only JSONL sink for high-risk admin methods. `begin` intent is fsynced before the handler, `end` result after; failed intent blocks the mutation and failed result reports an unproven outcome. Raw requests are never logged; membership-certificate private keys are excluded by design. Linux opens with `O_NOFOLLOW`. See [record](../docs/meta-admin-audit-20261209.md).

2026-12-09 Files K=8 begin/prepare now defers replica credential signing until every item is prepared: `fs/cluster/files/direct_deferred_grants.go` collects `buildGrants` outputs and calls `issueBatch` once, so the production generation-bound issuer takes one Authority `ViewBarrier` per 8-file batch instead of one per file. `cmd/server/data_auth.go` splits raw Auth signing at 16 grants inside that same view. Scalar begin/prepare remains immediate; plan/descriptor/upload/attempt/lease/fence/CAS/RF3/native Sync/`durable_closed` are unchanged, and an issuer failure drops all prepared plans. Same-host disk4 A/B median 304.7→323.2 files/s (+6.05%), p50 19.61→14.39 ms, p99 45.97→48.34 ms (no tail claim); `issuer-calls/op` 8.000→1.000. See [record](../docs/writepath-deferred-generation-grants-20261209.md).

2026-12-08 Rebuild and degraded reads now overlap on real Local trees: raid5 and ec(k=4,m=2) keep serving full reads while a replaced member is partially repaired (1,152 reads/layout, zero failures; p50 ~4.3ms/~6.6ms, p99 up to ~21.6ms/~18.4ms), then the rebuild completes and `Stat`/readback/reopen recover. A second missing EC member still stops the rebuild at the unreadable member path even though reads can reconstruct; the durable cursor resumes after restore. No production repair policy, degraded write, Sync or format change. See [record](../docs/array-rebuild-degraded-reads-20261208.md).

2026-12-08 The concurrent whole-file matrix reuses the scalar/K=8 fixture with 1/8/32 writers. K=8 amortization persists (8-writer median 203.7 files/s, 4.909 ms/file, 0.633 commits and 0.758 syncs per file) but concurrent batches no longer share a single ordered range, so mapping commits rise from 0.250 to ~0.633/file. Production `MaxPlans=64` is exactly saturated by 8 writers × K=8; a partial-busy prepare fails the batch closed. 32 writers × K=8 exceeds the fixture's per-request budget and has no throughput claim. See [record](../docs/writepath-whole-file-concurrency-matrix-20261208.md).

2026-12-08 Placement RF3 upload and maintenance re-upload share `putReplica`, which retries only a Data server's definite pre-admission capacity refusal (`503` with the exact `ErrBusy` message). The server emits it after authorization but before body read, object lock or staging write, so the same immutable transfer can be re-sent with unchanged upload/attempt identity. Ten attempts use 10ms→250ms exponential backoff with jitter and ctx cancellation; other 503s (including authority-gate unavailability) and unknown results remain single-shot. RF3, Sync, receipts, lease/fence, CAS and volume format are unchanged. See [record](../docs/writepath-capacity-busy-retry-20261208.md).

2026-12-08 `BoltEngine.Sync` now coalesces the bbolt file sync across boundaries that committed nothing: `commitSeq` advances per successful transaction, `syncedSeq` advances only after a real file sync, and the first boundary is forced. bbolt still writes pages during a NoSync commit, so the durability boundary is unchanged; a failed sync keeps the sequence unsynced and a racing commit is covered by the next boundary. Paired A/B: `meta.db` fdatasync 63–64 → 36–37 per 25 direct writes; no latency claim on this host. See [record](../docs/writepath-redundant-meta-fsync-20261208.md).

2026-12-08 Direct immutable commit now proves the whole-inode version from the owned snapshot image instead of re-encoding the entry in both the preflight and the in-transaction check: `Namespace.Get` already returns a deep copy, structural equality implies an equal `ExternalVersion`, and any difference falls back to the canonical hash, so the accepted set is unchanged. The image travels with the in-flight plan and is cleared from the `File`; window CAS keeps its own size/chunk predicate behind an explicit `versionMatch` selector. Fallback-lane matched A/B median −8.49%; batch-lane A/B, cross-host and power loss remain OPEN. See [record](../docs/writepath-external-version-image-20261208.md).

2026-12-05 Auth weighted and HashiCorp product Raft continue to use real same-host veth/netns majority boundaries; lost-majority writes fail closed and replacement/recovery preserve the observed cut. This does not change the consensus architecture or qualify physical-host failure.

2026-12-05 Serving release uses a caller-owned per-member source-fence check before each grant. This detects durable fence drift between grants while retaining prior durable bytes for explicit recovery; it does not supply a distributed operation token or cross-directory atomicity.

2026-12-05 Authority whole-transition collector retries only an explicit unavailable response on the same authenticated leader request, then compares the two leader windows with immutable application/seed fields and a barrier-only Raft suffix rule. This is a read-side recovery boundary; it does not authorize serving or alter the consensus engine.

2026-12-05 Authority pre-start rollback first observes each root and nested seed at its exact destination/quarantine boundary, then invokes existing seed→root per-directory quarantine helpers. This makes crash/Sync retries idempotent without a process mutex or cross-directory transaction; serving/Node.Start/WAL conversion remain separate. See [record](../docs/hashicorp-prestart-rollback-retry-20261205.md).

2026-12-05 `cmd/server migration-authority-first-start` only assembles the offline `fs/cluster/authority` pre-start plan/checkpoint/rollback API. Source fence and membership digests, target/receipt/seed/bundle/root maps and quarantine ordering remain authority-owned; command execution cannot start Raft, convert WAL/native state or authorize serving. See [record](../docs/hashicorp-prestart-package-cli-20261205.md).

2026-12-04 cmd/auth离线checkpoint→fs/cluster/auth.MaterializeAuthorityCheckpoint→原Authority image/native校验；Auth签票header与Authority共识身份分别验证。无反向cluster/authority→Auth导入；本地no-replace/Sync不代替分布式fence。 见[实现与实测](../docs/auth-authority-source-checkpoint-20261204.md)。

2026-12-04 Auth quiesce保持native applyMu到callback结束；迁移fence/source capture通过try现有Authority gate/Apply拒绝反序争用。Authority不反向依赖Auth/Files；原分布式准入/持久化与普通/FSM/Clear路径保持。 见[修复与实测](../docs/authority-migration-quiesce-lock-order-20261204.md)。

2026-12-04 Source capture复用Authority原gate→fresh quorum→raftApplyMu→native participant，产品持本地quiesce并精确路由；Authority无Files/Auth反向依赖。RaftGroupID是实际runtime配置身份，独立于产品ClusterID；观察不给fence或serving授权。 见[实现与实测](../docs/weighted-source-capture-20261204.md)。

2026-12-04 Files owns namespace RLock across Quiesce, then publishes immutable callback scope under existing Server.mu; proof reads the scope instead of recursively locking namespaceMu. No new distributed gate/API. See [record](../docs/files-quiesce-proof-writer-lock-20261204.md).

2026-12-04 Test ownership: parent test → owned per-Step coordinator → external lifecycle request → parent-owned product startup. FD checkpoint follows public Step/Status; only then may coordinator PID receive expected SIGKILL. Product lifetimes remain parent-owned. 见[record](../docs/hashicorp-coordinator-process-recovery-20261204.md)。

2026-12-04 cmd/cluster owns versioned initialization transition coordinator; authority owns original intent, authenticated collector and exact release plan. RPC credentials are runtime-only, source/native/fence binding persists, no reverse command imports. 见[record](../docs/hashicorp-rollout-initialization-transition-20261204.md)。

2026-12-04 authority提供独立v1 activation intent与call-owned IO失败缝；没有进程内锁/TTL充当分布式协议。Prepare仅在无intent时读mutable Raft，后续strict静态/source链验证和原字节重放允许合法term/业务推进；旧coordinator及whole-proof serving消费者仍未接线。 见[实现与实测记录](../docs/hashicorp-activation-transition-intent-20261204.md)。

2026-12-04 fs/cluster/authority新增CollectHashiCorpInitializationTransition和strict ProofSet codec：依赖父cluster的现有认证RPC，按service control identity访问产品origin，并用原target exact identity逐员绑定。Meta/Auth测试只调用该库，不相互导入；目录映射不等于实际root认证。 见[实现与实测记录](../docs/hashicorp-whole-initialization-transition-20261204.md)。

2026-12-04 新 leader 联合 capture 沿实际 fresh quorum+Apply window，member 只沿本地稳定完整 frontier；同窗消费 owned snapshot trees、seed history 与各 native 分类后输出严格 DTO。产品 owner/身份归 cmd，语义归 authority，底层 observer 不依赖 fs。 见[实现与真实验证](../docs/hashicorp-initialization-transition-capture-20261204.md)。

2026-12-04 Authority.VerifyHashiCorpSeedHistory→原gate/ReadBarrier/raftApplyMu/native+durable→可选同owned observation seedHistory hook→原final frontier；旧native/durable/capture路径私有指针nil，v1 DTO不变。 见[实现与真实回归](../docs/hashicorp-seed-history-verification-20261204.md)。

2026-12-04 仅 HashiCorp Meta Run 的 node.register/heartbeat使用独立局部 cohort→原 Authority.LeaderBarrier；weighted仍direct，Files generation worker独立。队列锁只定本轮caller集合，分布式准入/native完成仍由真实共识提供；原Data持久gate ACK/Registry身份及Expires边界不变。 见[实现与固定A/B记录](../docs/meta-registration-cohort-20261204.md)。

2026-12-04 Authority 拥有 protocol2 origin/intent 和 supported-publisher 先 intent 后 grant 的持久顺序；capture/member response2 绑定 typed history，旧 request/Owner/native/durable 仍1。cmd/cluster state7 仅 staging，尚无 whole-transition semantic consumer。 见[实现与实测记录](../docs/hashicorp-serving-authorization-history-20261204.md)。

2026-12-04 成员采集架构为原认证→exact admin→固定外部leader anchor→本地lifetime gate/Apply window→完整journal/native/owned durable/snapshot重建→双读八份canonical链→LocalOnly摘要。没有ReadBarrier、owner/Complete/serving权限；旧leader路径不变。 见[接口与实测记录](../docs/hashicorp-member-state-capture-20261204.md)。

2026-12-04 authority 拥有 HashiCorp 首启 release plan/complete 独立 v1 和逐成员文件执行器，cmd/server 只组装本地 CLI。它消费可信操作者已验证声明，不是新共识、跨服务事务或自动 v6 serving 决策；原业务 quorum/租约继续执行。 见[执行与验收记录](../docs/hashicorp-serving-release-plan-20261204.md)。

2026-12-04 Authority 先完成原 quorum/FSM/native/durable 校验，再在两次产品 owner 观察之间消费各域 owned 输入；namespace 与 placement 独立身份 SHA 必须相等，观察不等于授权。 见[实测记录](../docs/hashicorp-initialization-application-effects-20261204.md)。

2026-12-04 Auth native snapshot fixture releases final parent listener copies after all runtime 3→5→6/revocation/digest assertions and before original 8s serial stop/join. Original integrated race join FAIL is retained; logs/source support a backlog path without a failure-time stack. Isolated parent plus 8 test lines normal/race/full/vet/purebuild pass on 1650 frozen inputs; production unchanged, pending effects feature excluded and needs requalification. See [record](../docs/auth-native-final-listener-release-20261204.md).

2026-12-04 Owner chain: real Meta active.Files publication/Auth successful Bootstrap → immutable, revocable owner → shared exact adminhandler → original Authority barrier/durable/native window → twice pure owner snapshot; Auth also reauthenticates current admin in native snapshot. Capture is optional management evidence, not service authorization. See [record](../docs/hashicorp-product-initialization-capture-20261204.md).

2026-12-03 Weighted Authority now preserves definite no-index preappend refusal without retiring activation; nonzero proposals and either existing unknown cause retain original ErrIndeterminate/retirement. Real old4FAIL+1positive, fixed Authority/Lease normal/race and all main gates pass on1639 frozen inputs. No API/format/Sync/quorum or throughput claim. See [record](../docs/authority-weighted-preappend-refusal-20261203.md).

2026-12-03 Weighted ReadBarrier retains its proposal gate, complete captured prefix and fresh ReadID weighted quorum. Local per-peer readInflight retirement is observed under Node.mu together with changed capture; only a slot actually skipped and now free starts an immediate new round. Existing Apply wait and backoff for ordinary failures remain. See [record](../docs/raft-read-peer-retirement-20261203.md).

2026-12-03 Node.ObserveDurableState owns actual store/root handles; Authority.VerifyHashiCorpDurableState owns acquire→real quorum barrier→Apply window→strict persisted/native validation→Raft/snapshot recovery proof→same-endpoint admission. Ownership locks confer no distributed agreement. Both are local APIs; the complete operator transition consumer remains absent. See [record](../docs/hashicorp-durable-state-verification-20261203.md).

2026-12-03 Authority.VerifyHashiCorpNativeState owns acquire→actual ReadBarrier→raftApplyMu→charged strict complete journal/FSM/native validation→same-term final check. Native owners implement optional SnapshotParticipant.Verify with independent source+committed-tail copies and private reconstruction. No Restore/startup capability is injected; a digest binds observations only. Full transition/serving evidence requires additional product-ready, Raft coverage and immutable authorization/release-intent consumers. See [record](../docs/hashicorp-online-native-verification-20261203.md).

2026-12-03 Actual Meta first-start product evidence separates durable Authority Complete from subsequent writerlease.FenceAll, placement.BindAuthorityIdentity and namespace services publication. Product traffic remains held until explicit fixed operator grants, then still needs the original fresh quorum/generation/lease gates. The test composes real target Meta/Data and a weighted three-domain source helper; it does not supply a verified external whole-target ProofSet consumer. See [record](../docs/meta-hashicorp-first-start-serving-process-20261203.md).

2026-12-03 HashiCorp cold Restore now has an owner-only chain: Start-owned raftstore interval → complete Authority journal/FSM/control validation → revocable image-bound SnapshotStartupReplay → private namespace/placement/Auth native and writerlease RAM reconstruction → complete current-content equality → preserve the already-durable application/FSM cut. Exact historical control identities exist only through catch-up; capture uses completed callback progress. No dependency, persisted format, wire protocol, Sync/quorum/lease or serving authorization change. Final verification and resource/compatibility limits are in the [record](../docs/hashicorp-native-cold-replay-20261203.md).

2026-12-03 Auth product first-start wiring is exercised through actual AuthServer.Run and its owned native participant, activation, pinned mTLS and Gate. Separate Authority initialization completion and operator serving authorization remain required, followed by original fresh quorum checks. Target physical replica keys stay separate from restored ordinary credentials/signing generation. The source is an actual weighted Authority/native helper with immutable checkpoint + verified fence-runtime copy. Test-only addition; external transition proof remains a fixture. See [record](../docs/auth-hashicorp-first-start-serving-process-20261203.md).

2026-12-03 First-start Complete is immutable historical migration evidence, not a per-term lease. Authority reuses one strictly validated hold/release-bound record only after the current term's original VerifyLeader/barrier/callback/barrier path; future-term records and same-live-process post-activation deletion reject. A final ctx/role/term/Ready/fence/poison/suspension check follows filesystem work. Public APIs/record formats remain unchanged; no new consensus lock or service grant. See [record](../docs/hashicorp-first-start-live-reelection-20261203.md).

2026-12-03 Authority owns v2 serving-required activation anchor→per-member full-sidecar-bound leaf→explicit operator authorization. Meta/Auth install the gate alongside original fresh quorum/generation admission; Files exposes early protocol RequestAdmission, with no core/export reverse dependency. Coordinator v6 stages all member leaves before startup but cannot use legacy proof to serve or offline-rollback a started target. External transition-proof verification remains absent. See [record](../docs/hashicorp-first-start-serving-hold-20261203.md).

2026-12-03 Authority.ObserveHashiCorp now joins a real quorum/FSM barrier, validates same-term leader and owned immutable identity, reads one persisted application/FSM/head cut, requires every registered native watermark, and consumes Node.ObserveStore under existing lifetime/apply guards. Mandatory shared bounds, owned result/digest and zero-on-error semantics are covered by real runtime tests and full normal/race/repository/vet/pure-build gates. This is a local observation only: snapshot/native-content/authorized-transition/service-ready proof remain excluded; actual coordinator activation/readback conflict stays OPEN. See [record](../docs/authority-hashicorp-runtime-observation-20261203.md).

2026-12-03 raftstore.Store.Observe owns one bounded read-Tx snapshot of its exact3v1 buckets and returns independently owned records/canonical logical digest. hashicorpraft.Node.ObserveStore adds immutable identity and historical static-config validation under existing handle lifecycle ownership. Snapshot/FSM/commit/quorum/signature/serving are excluded; no new storage writes/formats/protocols or Authority/coordinator consumer. See [record](../docs/raftstore-consistent-observation-20261203.md).

2026-12-03 Actual OPEN first-start seam: cmd/cluster binds the full target inventory before activation, but real Authority activation appends original same-term Raft barriers and then coordinator compares the earlier full digest. Public Step rejects despite unchanged app/test-domain/static cut. No check is relaxed; owner-side consistent logical observation and versioned transition are still planned/isolated. See [counterexample](../docs/migration-rollout-real-activation-readback-20261203.md).

2026-12-03 Main scalar create-with-lease retains its original PrepareAcquire plus existing asynchronous exact-token cleanup ownership. The isolated PrepareAcquireAfterRelease/borrowed-turnover candidate passed correctness but failed fixed scalar throughput gate (median+2.688042%<5%) and is not adopted. No new distributed interface, format or Sync/ACK boundary enters main. See [record](../docs/files-prepared-turnover-screen-20261203.md).

2026-12-03 Authority owns its XXH3-128 journal head (32 lowercase hex), while canonical migration manifests also retain legacy64. Cmd/cluster native cut validation now matches those existing widths; AuthorityDigest and native file SHA256 stay exactly64 and full source cut/digest comparison remains. No new format/API/confirmation boundary. See [record](../docs/native-migration-headhash-20261203.md).

2026-12-03 Files scalar create owns its cleanup permit and possibly committed planned lease from before the ordered callback until f.createLease installation. An early unified guard transfers token+permit once to the original worker on unknown/panic, refunds only unused permit on definite no-proposal, and never waits for Authority while the namespace reservation is held. Original distributed validation/Sync and batch path are unchanged. See [ownership fix](../docs/files-scalar-create-panic-ownership-20261203.md).

2026-12-03 Authority `RegisterNativeWALSuffix` owns a weighted/pre-consensus complete fresh native+one-WAL-domain registration. Cmd Meta wires namespace→writerlease after the real manager registration. The native command keeps committed/Pending journal durability and original Apply/Sync; one completion transaction then persists namespace Applied plus original staged lease entries/state before publishing RAM. New registration does not widen NativeRange or make native domains WAL-only. Entry/journal/volume/snapshot/wire formats and quorum/ACK gates stay unchanged; transaction grouping is per local FSM, not cross-database atomicity. See [record](../docs/authority-native-wal-suffix-screen-20261203.md).

2026-12-03 The bounded server begin/prepare parallel candidate remains isolated after a fixed three-pair NOT_ADOPTED screen (median K8 gain -0.93936%, 1/3 positive). Main `direct.begin_prepare_batch` retains scalar per-item scheduling; no new product interface or confirmation boundary is adopted. Real full-read/RF3 checks passed but do not satisfy the throughput gate. See [record](../docs/files-begin-prepare-parallel-screen-20261203.md).

2026-12-03 Generated Meta and Auth runtimes own different Authority identities/groups and cuts. `MigrationRolloutConfig.AuthorityService` scopes one bundle to `meta` or `auth`: durable state v5/proof v4 bind that scope, require selected service/native evidence and forbid unused paths/digests. Unscoped state v1-v4/proof v2-v3 retain both service fences. CLI/TOML wires the role; lifecycle subprocesses receive coordinator-owned `CPFS_MIGRATION_AUTHORITY_SERVICE`, and migration-fence checks the exact route before dial/RPC. This is one-group coordination, not an atomic Meta/Auth transaction. See [record](../docs/migration-rollout-authority-service-20261203.md).

2026-12-03 Authority owns the completed-runtime root-set inspect/quarantine boundary; cmd/cluster owns canonical rollback proof, v2/v3 inventory binding and durable inventory publication before that boundary. It composes per-directory isolation without cross-directory atomicity. Offline fresh staging remains a distinct strict gate. See [record](../docs/migration-rollout-opened-root-rollback-20261203.md).

2026-12-03 Auth's production migration admin adapter calls the explicit local `Server.QuiesceForAuthorityMigration` API. It shares ordinary barrier ownership and lock order, but can proceed past only exact `authority.ErrMigrationFenced`; wrapped/joined/custom/not-leader/closed/canceled errors still reject. The admin callback binds the existing canonical fence and reruns Authority InstallMigrationFence quorum/cut/native checks. There is no shared bypass flag, new wire state or ordinary read/write admission. See [record](../docs/auth-migration-fence-retry-20261203.md).

2026-12-03 `MigrationRollout.Step` checks target proof Meta/Auth/native evidence files against the source cut and proof digests before first-start finalize. This precedes completed inventory/receipt promotion and activation release; the original check still runs before durable serving state to detect later drift. No extra check is added to nonfirst-start paths, and no wire/disk/Sync/quorum boundary changes. See [record](../docs/migration-rollout-evidence-before-release-20261203.md).

2026-12-03 First-start coordination now splits immutable receipt/native/seed/bundle evidence from phase-specific root checks. Fresh roots keep manifest-only DB/marker rules; after Node.Start, `ValidateHashiCorpAuthorityRuntimeRootSet` checks canonical manifests, HashiCorp engine ownership, regular nonempty Authority DB and completed nested static member identity. It does not open the live DB or hash WAL/snapshots, so existing complete readback does not acquire a second mutable-file scan. Fresh sidecars belong at runtime roots and state maps must equal root/hashicorp; legacy nonfresh sidecar mapping is retained. See [record](../docs/migration-rollout-opened-roots-20261203.md).

2026-12-03 Receipt-backed MigrationRollout state uses the source fence ID as its forward lifecycle identity after canonical fence, membership, native manifest, destination and cut checks. Existing state IDs are never rewritten; Status/Rollback remain compatibility lanes. This binds operator identity locally and does not convert weighted WAL/native data.

2026-12-03 New `MigrationRollout` state IDs are 128-bit random lowercase hex values accepted by existing Authority migration fences and first-start activation holds. The versioned state reader keeps old nonempty IDs unchanged; receipt-backed states reuse the validated source-fence ID through the separate binding gate. See [record](../docs/migration-rollout-fence-id-20261203.md).

2026-12-03 `server migration-rollout` now wires first-start restore bundle/seed evidence into `MigrationRollout`. A fresh manifest-only Authority root set is selected only with complete per-member destination and quarantine maps; otherwise the legacy primary root remains mandatory. This changes no volume format or confirmation boundary and does not implement weighted-WAL/native conversion or cross-host cutover.

2026-12-03 The Auth weighted-source→three-HashiCorp native snapshot process gate now publishes and validates positive and wrong-native-generation top-level runtime roots through `PrepareHashiCorpAuthorityRootSet` before creating each child seed directory. This binds the real Auth subprocess path to canonical root staging; it remains same-host evidence and does not add operator fencing, weighted-WAL/native conversion, cross-host or power-loss qualification.

2026-12-03 HashiCorp first-start staging has a target-aware manifest-only Authority root set. Each member root keeps identity creation and CPFSAIM1/HashiCorp seed restoration in the target process; source-cut/path checks and per-directory quarantine fail closed. It does not provide cross-directory atomicity or weighted-WAL/native conversion. See [root-set record](../docs/hashicorp-authority-root-set-20261203.md).

2026-12-03 修复后 `batchcmp` 三轮 scalar-first/batch-first/scalar-first 均完成 1000 文件、完整读回和 RF3 SHA correlation；aggregate median 1.727895x（计时）/1.410456x（含 setup），未单独统计 `direct.begin_prepare_batch`，不作正式资格。
2026-12-03 Files `direct.begin_prepare_batch` retries only a complete explicit pre-Acquire busy reply caused by bounded cleanup permit pressure (2-minute/2ms bound); it never replays transport, malformed, partial or mixed outcomes. Per-item leases, RF3, native Sync, final Close, Authority ranges and volume format remain unchanged. See [record](../docs/files-direct-begin-prepare-batch-20261203.md).
2026-12-03 Files' optional `direct.begin_prepare_batch` is a bounded K=1..8 control fusion for fixed/raw whole-file first windows. `VolumeInfo.BeginPrepareBatch` is immutable across reconnect; strict method JSON carries each Handle, descriptor and reference. The server prevalidates all items, then invokes the existing per-item begin/prepare admission and drops earlier plans on a later error or mixed fallback. The client only uses clean all-item fallback to return to scalar calls; unknown/malformed/partial results never replay. This changes no Authority range, RF3, native Sync, Lease/Fencing/CAS or volume format and has no throughput qualification. See [record](../docs/files-direct-begin-prepare-batch-20261203.md).

2026-12-03 HashiCorp restart reconciliation batches contiguous Authority journal reads into bounded 128-entry/4 MiB windows, closing each read transaction before replay writes. Entry order, decision/hash/watermark validation, per-entry cancellation, native Apply/Sync and all persistence boundaries remain unchanged; see [record](../docs/authority-hashicorp-replay-batch-20261203.md).

2026-12-02 The post-fix NativeRange A/B plan was frozen but stopped at baseline K8 because one file used the existing bounded cleanup fallback. This preserves the declared all-combined gate and gives no throughput conclusion; see [stopped evidence](../docs/native-range-ab-incomplete-20261202.md).

2026-12-02 Weighted Meta registers the complete placement->namespace NativeRange after both native snapshot participants and before writerlease/consensus. Final mixed-native publication shares committed/Pending and Applied journal Tx while every original native Apply/Sync and Raft command remains. Only opted-in whole ranges have all-Pending failure semantics; original fallback prefixes and paired/HashiCorp stay unchanged. Old/new Files gates and actual MetaServer.Run evidence are in [record](../docs/meta-native-range-wiring-20261202.md).

2026-12-02 Weighted Raft defers the local append only when every positive-weight voter can campaign or the local voter has strict-majority weight. Otherwise scalar/bounded-batch entry persistence precedes replication and hard Commit has its own synchronous transaction. This prevents an uncommitted follower-only tail from blocking every eligible candidate; native/Authority/quorum/Sync and formats remain. Existing divergent cold WAL sets are not automatically repaired. See [record](../docs/raft-pending-noncampaigner-recovery-20261202.md).

2026-12-02 Authority RegisterNativeRange owns a unique ordered non-WAL-native domain-run pattern before consensus starts. The weighted adapter only coalesces an entire fresh bounded exact-match ApplyBatch slice: original committed Entries/Pending in one synchronous journal Tx, original per-group native Apply/Sync with a private frontier map, then all DomainApplied/Applied in a second Tx. Failure publishes zero Authority prefix and stays fully Pending for scalar replay; all ineligible/unregistered slices use the original loop. It is not atomic cross-domain native visibility and does not replace quorum/read gates. Production Meta registration remains planned. See [record](../docs/authority-native-range-20261202.md).

2026-12-02 Files native-range/proof crash coverage runs the production placement ApplyBatch and replica namespace engine in three authenticated network voters inside one owned child. Before reopen the parent verifies cold Authority/native state plus the full original committed weighted Raft range, including the namespace tail not yet journaled by Authority. Fresh instances reuse those exact databases, and full RF3 bytes, canonical/accounting, all domain cuts, original journal chain and a new writer must pass. SDK-return kill has no extra product Sync/cleanup drain; race-child reports cannot be hidden by SIGKILL. See [record](../docs/files-native-batch-proof-sigkill-20261202.md).

2026-12-02 Migration fence Source engine/version is bound to the runtime; Destination names the target. New all-voter required-subset APIs preserve original exact APIs and fresh probes. Same-engine new leaders accept base advertisements, cross-engine installation requires migration-fence-cross-engine/v1 everywhere, and old exact-gate leaders may refuse mixed advertisements. Snapshot control belongs to source or legacy target; local restore accepts that owner or the explicit target before native work. These checks preserve fencing and do not authorize conversion/serving; legacy source-Destination seed normalization remains. See [record](../docs/authority-fence-source-target-engine-20261202.md).

2026-12-02 Files advertises an optional `CreatePrepare` capability for fixed/raw volumes with both create-with-lease and begin/prepare enabled. The fused `direct.create_data_with_lease_begin_prepare` method participates in mutation role/recovery/cache admission and calls the existing handlers in order, so the create namespace+lease range and first-window prepare admission remain exact and independently durable. Its response carries the installed Handle/Entry, original create lease and prepared upload grant; only a clean pre-mutation fallback omits all ownership and permits the old two-request flow. Once create exists, busy/error retains that handle, unexpected object/plan data fails closed, and transport/malformed ambiguity never replays or renames; response loss leaves ownership for session Close. RF3, native Sync, final publication and Close are unchanged. See [record](../docs/files-create-prepare-fusion-20261202.md).
2026-12-02 Core exposes an optional generation-bound durable-create snapshot proof to Files. Only a newly allocated Handle at dirty generation zero records generation+1 after the replicated create Apply/Sync; consumption holds `opMu`, checks cancellation/durability, swaps the proof once and rechecks the generation. Namespace publication before Handle registration can race a concurrent open/write, so non-fresh or mutated Handles cannot inherit the barrier. Local/eventual engines, mutation and errors fall back to the ordinary direct snapshot; no format, RF3, Lease/Fencing, publication or Close boundary changes.


2026-12-02 The whole-file new-object final range has an optional exact post-commit consumer. Weighted Authority mints a one-use proof only after placement and namespace commands both applied and natively synced; `placement.PublishBatchWithProof` hands it to the dependent namespace publisher after the complete range succeeds. The scoped replica engine verifies the proof's namespace-tail sequence and full live Authority cut under the common gate and Apply lock, allowing core to mark the exact dirty generation durable without repeating the fresh metadata barrier/native Sync. The range's own Apply/Sync, RF3 receipts, Lease/Fencing/CAS and quorum remain. Absent/stale/foreign/revoked/scalar proofs, unsupported engines, error/cancellation and `orphansPending` retain the original full path; the proof is process-local and is never persisted. See [record](../docs/files-whole-file-postcommit-proof-20261202.md).

2026-12-02 Exact-ELF smoke A/B bound to `11f2ed84` measured the begin/prepare middle-Gate removal at a +1.481398% paired median (three positive c=1 pairs), below the frozen 5% gate. The mechanism remains, but it removes only one fresh read admission; two Raft write ranges, four domain application payloads, three RF3 PUTs and native Apply/Sync remain. Same-host loopback evidence only. See [record](../docs/direct-begin-prepare-gate-reuse-ab-20261202.md).

2026-12-02 Optional Files `create_data_with_lease` plans one namespace create and one writerlease Acquire under the caller's existing topology/quota/namespace ownership, binds them at `seq`/`seq+1`, and commits the original payloads through one weighted `TransactBatch`. The first exact fixed/raw full-window write adopts the persisted lease; mismatch releases it before scalar Acquire, while old/non-weighted/CDC/history/ineligible paths retain create+begin. RF3 receipts, placement/mapping, CAS, Lease/Fence, native Sync and quorum remain unchanged. Three-voter in-process mechanism tests pass; no cross-host, power-loss or performance qualification. See [record](../docs/files-create-writerlease-range-20261202.md).

2026-12-01 `direct.publish_commit` may combine the placement command and the dependent namespace mapping into one weighted `TransactBatch` range (`placement` then `namespace`). The namespace payload is prepared under `mutationMu` before the Authority gate and bound to the exact following sequence; RF3 receipts, lease admission, CAS, per-domain native Apply/Sync and the post-range RAM publication are unchanged. Unsupported engines keep the scalar path.

2026-12-01 Weighted Raft capability negotiation is now an explicit all-voter barrier: `AllVoterCapabilityBarrier` probes every positive-weight member and checks exact versioned capability sets, identity/config hash, expected term and readiness before `InstallMigrationFence` retires the source activation term. It does not change quorum, WAL, snapshot or confirmation semantics; HashiCorp all-member probing and physical qualification remain open. See [weighted capability barrier](../docs/weighted-capability-barrier-20261201.md).

2026-12-01 Authority snapshots now carry a versioned durable migration fence when captured after consensus fencing: CPFSAIM1 v1 and CPFSAUS1 v2 remain the no-fence compatibility forms, while CPFSAIM1 v2/CPFSAUS1 v3 bind the exact source cut, fence digest and control Raft marker. HashiCorp restore persists cut, FSM watermark and fence marker atomically; weighted restore retains the fence after native participant restore. The engine still requires leader/ready and quorum barriers; HashiCorp mixed-version capability, cross-host and power-loss evidence remain open. See [snapshot fence v2](../docs/authority-snapshot-fence-v2-20261201.md).

2026-12-01 Authority snapshot entry points preserve the durable migration-fence error before runtime leadership checks; `captureAppliedImage` still rejects fenced images because CPFSAIM1/weighted envelopes lack fence metadata. This is an error-contract gate, not a snapshot-v2 or WAL conversion implementation. See [record](../docs/authority-migration-fence-snapshot-gate-20261201.md).

2026-12-01 The replicated migration fence is now exercised through leader SIGKILL and replacement election in the real three-process HashiCorp netns/veth fixture. The control record survives on the two remaining voters; Clear is quorum-bound and application cut remains unchanged. This does not qualify cross-host or physical power loss.

2026-12-01 MigrationRollout public rollback accepts an initializing first-start seed only through bound durable receipt/bundle/state evidence, then uses the seed quarantine validator before closing the rollout. This is coordinator-local evidence; it does not implement weighted WAL/native conversion or external fencing. See [record](../docs/migration-rollout-public-first-start-rollback-20261201.md).

2026-12-01 Authority netns recovery evidence requires equal `DomainApplied` maps across every converged subset member in addition to exact aggregate watermarks and head hash. The product protocol is unchanged; the evidence remains same-host only. See [record](../docs/authority-hashicorp-netns-applied-cut-20261201.md).

2026-12-01 FastCDC publication page sizing reuses the exact fixed Lease/Session/Handle envelope length within one `uploadBatchLeaves` window and rechecks identity on every estimate. The complete request marshal remains at flush; no publication, mapping, Lease/Fencing, CAS, RF3 or Sync/quorum boundary changes. See [record](../docs/files-publication-batch-envelope-cache-20261201.md).

2026-12-01 Current Authority HashiCorp transport evidence uses real same-host Linux netns/veth and mTLS ports; majority loss and read admission fail closed before replacement and converge after rejoin. Cross-host and power-loss semantics remain unverified. See [evidence](../docs/authority-hashicorp-netns-current-520495a0.md).

2026-12-01 Rollout coordinator publishes per-member first-start release markers, then polls canonical completion markers. A leader writes completion only after the activation callback's final ReadBarrier; any existing drift fails closed, while follower marker absence is allowed until timeout. The coordinator persists `serving` only after one valid completion.


2026-12-01 HashiCorp first-start activation adds local durable attempt/completion markers around the callback. Preflight uses a strict receipt cut for an unfinished attempt; a follower beyond the cut must prove the cut entry and native watermarks before static evidence rejoin. Sidecar NodeID/hold seed and available receipt digest checks are startup bindings, not WAL conversion or serving tokens. See [record](../docs/hashicorp-first-start-activation-complete-20261201.md).

2026-12-01 The conversion gate is phase-aware: `hashicorpSnapshotPeersIfPresent` compares `Last/Committed/Applied/HeadHash/DomainApplied` with the receipt only while first-start state is initializing and sidecar-marked; completed runtimes retain static evidence and tolerate post-cut advancement. See [record](../docs/hashicorp-conversion-cut-restart-20261201.md).

2026-11-30 HashiCorp conversion receipt startup has two layers: a first-activation live cut readback against the opened Authority status, followed by static receipt/inventory validation for subsequent terms. The latch avoids rejecting valid post-cut writes during re-election; it does not reinterpret weighted WAL. See [record](../docs/hashicorp-conversion-cut-readback-20261130.md).

2026-11-30 `MigrationRollout` state v4 has an opt-in fresh HashiCorp path: the canonical first-start bundle and initializing seed inventory are checked against every member directory before lifecycle commands; only target manifests are materialized before `Node.Start`, and completed inventory plus conversion evidence are promoted before per-runtime activation-release markers. `StartHashiCorpRaft` keeps sidecar-marked initializing members inactive until the matching release and evidence are present. This is a local durable gate, not weighted WAL conversion or cross-host/power-loss qualification. See [first-start preflight](../docs/migration-rollout-first-start-preflight-20261130.md).

2026-11-30 The Files direct path adds an optional `VolumeInfo.PublishBatch` edge to placement.Store.PublishBatch for already-uploaded multi-leaf CDC objects. It does not merge placement with namespace mapping: direct.commit remains the Lease/Fence/expiry/CAS/native durability boundary.

2026-11-30 Placement exposes Publication/BatchCommitFunc/PublishBatch/SupportsPublishBatch; callback lives in shared storeState and Meta installs it only for Open-validated weighted engine. Local operation→sorted numeric stripes→allocation owns planning; original Authority term/quorum and native per-entry Sync own consistency. No default Files consumer or4KiB proposal reduction. See [publication batch](../docs/placement-publication-batch-20261130.md).

2026-11-30 Performance evidence: actual official CPU profiles of one weighted leader and Data1 on frozen6a020de3 cover the complete SDK write windows but also setup/idle/cleanup. Raft/Apply/bbolt/RPC stacks remain investigation leads; no causal ACK-wall share, no altered consensus/Sync architecture. Cumulative820180. See [CPU evidence](../docs/multiwriter-cpu-diagnostic-20261130.md).

2026-11-30 Authority adds weighted-only explicit TransactBatch: one caller/prepare, independent original domain entries, term-bound durable Raft range and ordered native Apply/Sync. No automatic Files consumer, per-file command reduction or throughput qualification. New syscall evidence carries conservative786144 including trace/identity observations. See [implementation/evidence](../docs/authority-mixed-transact-batch-20261130.md).

2026-11-30 RPC exact-JSON writer candidate NOT_ADOPTED: fixed three-pair c1 median +3.6764% <5%, c8 +2.9146%, 712/712 integrity checks; original production codec retained. Carry cumulative747284 (including prior599310) into the next diagnostic budget. See [record](../docs/rpc-frame-encoder-screen-20261130.md).

2026-11-30 No-history external single-check candidate NOT_ADOPTED: fixed three-pair c1 median +1.1052% <5%; c8 +0.6485%, 705/705 integrity checks and 12000 measured writes plus12000 fullreads pass. Candidate source/tests stay only in disk4; active code retains original Get/CAS/quota/Modify boundaries. See [screen](../docs/core-external-single-check-screen-20261130.md).

2026-11-29 weighted Meta → immutable namespaceAuthorityScope → Files.ServerConfig.AcquireAfterRelease → writerlease.Manager：原单 cleanup worker 借出至多64个已完成 token，保留原 MaxPlans permit/WG 和5秒期限，下一 direct.begin 在同一 v1 acquire Remove 中清理并授权。确定失败交回 worker；unknown/panic 不重放；Close 先RPC join再seal，Quiesce等mutation pin。原 Authority quorum/Sync/native admission不变。三对同宿主 c1/c8 +10.7448%/+14.0008%，正式20×及物理资格仍OPEN；见[报告](../docs/files-release-acquire-screen-20261129.md)。

2026-11-29 Writerlease 新增显式 `AcquireAfterRelease` 内核：≤64 caller-owned exact cleanup token 只在同一私有 planning state 中移除，随后与新租约编码为一条旧 v1 acquire Remove；原 quorum/Sync/Stage 后发布与错误边界保持。只有 ErrIndeterminate 返回可能提交 token，失败不独立 release 或自动重试。weighted Files consumer 已通过独立固定 A/B；正式和物理资格仍 OPEN；见[实现与 baseline reader](../docs/writerlease-acquire-after-release-kernel-20261129.md)。

2026-11-29 Multi-Writer 写路径 profile 只作诊断：`direct.publish_commit` 仍在 Server/inode gate 下完成 Publish 与 commit，锁外化需要完整 prepared owner/Lease/CAS/取消重验；没有安全生产旁路，正式 20× 差距继续 OPEN。见 [热点审查](../docs/multiwriter-writepath-hotpath-audit-20261129.md)。

2026-11-29 core direct snapshot proof 返回 exact `ExternalVersion`，Files 的 direct.begin 与 legacy direct plan 复用它；generic external path 与所有 distributed durability/CAS 边界保持。局部收益不授正式性能资格，见 [记录](../docs/direct-snapshot-version-reuse-20261129.md)。

2026-11-29 `MigrationRollout` 的 durable `starting` resume 在 transfer、target materialize 和 `Start` 前重新验证 source-cut 绑定的 Meta/Auth fence evidence；被替换或漂移时保持 `starting` 且不发出目标启动命令。该 gate 只收敛本机 crash-resume fail-open 窗口，不增加 operator drain/fence、WAL/native conversion、跨机或掉电资格。见 [`migration-rollout-start-resume-fence-revalidation`](../docs/migration-rollout-start-resume-fence-revalidation-20261129.md)。

2026-11-29 A client-local direct durable Sync/Fsync proof was withdrawn: `core.Handle` durability is shared by inode across sessions, so another writer's dirty generation cannot be safely observed by a local File. The active path keeps server Sync/Fsync; see the [withdrawal record](../docs/direct-durable-sync-elision-withdrawn-20261129.md).

2026-11-29 Current HEAD `21c41a95` rebinds the Authority-only Linux netns/veth gate: normal/race MajorityIsolation 1.15/1.56s and ReadAdmissionBeforeLeaseExpiry 16.39/14.09s. This remains same-host evidence only; it does not qualify cross-host, power-loss, operator fencing or WAL/native conversion.

2026-11-29 The live weighted source seed process gate now joins real
source-side planner/reopen/membership/fence evidence to three mTLS HashiCorp
child starts. Per-member identity, completed bootstrap, domain restore and
post-failover append are checked. It remains same-host evidence and does not
convert weighted WAL/native state or qualify operator fencing, cross-host
networking or power loss. See
[`authority-hashicorp-live-source-seed-process-20261129.md`](../docs/authority-hashicorp-live-source-seed-process-20261129.md).

2026-11-29 Authority HashiCorp veth/netns MajorityIsolation now keeps the old
leader process alive through replacement, restores its interface, and probes a
write before catch-up; a stale reconnect must return an admission error with no
result and no sequence beyond the replacement cut. Normal/race runs passed on
the disk4-owned topology. This remains same-host evidence and does not qualify
cross-host, power-loss, operator fencing, or WAL/native conversion. See
[`authority-hashicorp-netns-current-20261129.md`](../docs/authority-hashicorp-netns-current-20261129.md).

2026-11-29 current `5a264c05` old/current formal run 绑定 clean legacy/current tree、三 Meta/三 Data RF3 与一 writer；独立 verifier PASS，但 10k write current/legacy=0.049586，durable Raft/bbolt/RPC 成本与安全优化边界仍 OPEN。见 [qualification](../docs/old-singlewriter-qualification-5a264c05.md)。

2026-11-29 `MigrationRollout` 真实 weighted source regression 用公开 planner、重开 runtime、membership sidecar、durable fence、Authority/native executor 组成离线 bundle；missing/tampered sidecar 在首次 Step 前 fail closed，valid sidecar 进入 prepared。生产 gate/确认边界未改。见 [rollout regression](../docs/migration-rollout-weighted-source-regression-20261129.md)。
2026-11-29 seed CLI e2e 走公开 weighted source planner、重开 runtime、membership sidecar、durable fence、CPFSAIM1 artifact 和 target manifest；正向 fresh member/inventory 成功，缺 sidecar 在 destination 前拒绝。仅验证本机组合边界，不改变 runtime API、卷格式或跨机资格。见 [seed CLI e2e](../docs/authority-hashicorp-seed-cli-e2e-20261129.md)。

2026-11-29 `PlanAuthorityMigrationTo` 在读取 source identity 后执行迁移专用 ownership 检查，允许真实 weighted source 的 `raft/` 参与 weighted→HashiCorp manifest 规划，同时继续拒绝 paired source 或 HashiCorp state；Authority 正常 open/start 的严格 ownership gate、WAL/native conversion 与 serving 边界不变。见 [planner ownership](../docs/authority-migration-planner-source-engine-20261129.md)。

2026-11-29 `MigrationRollout` 接受 `HashiCorpSourceMembershipEvidencePath`，对 weighted→HashiCorp 在首次状态写入及 stop/fence/start 恢复前复读 sidecar、source durable fence 与 weighted ConfigHash；paired/HashiCorp source 兼容旧流程，live fence/WAL conversion/跨机边界不变。

2026-11-29 `cmd/server/migration_authority_seed.go` 暴露离线 `PrepareHashiCorpAuthoritySeed`：canonical source/target manifest 与成员目录 map 由 CLI 读取，source fence、weighted membership sidecar、CPFSAIM1 image、quarantine 和 seed inventory 原样交给 Authority executor；不启动 Raft、不改变 serving、WAL/native conversion 或跨机边界。

2026-11-29 T 后续代码审查确认主树不引入 Gate cache/TTL 或跨请求 proof；fresh ViewBarrier 仍是每次文件同步的线性化边界，publish 仅保留原确认顺序。下一工程项转 HashiCorp Authority production wiring。

2026-11-29 T 隔离副本对 CreateData→direct.begin/prepare/publish_commit→File.Sync/Close 记录 caller-rooted spans，proposal 含 quorum/persist/local Apply，caller native Sync 保持原 ctx；主树未接线。见 [诊断报告](../docs/multiwriter-meta-phase-diagnostic-20261129.md)。

2026-11-29 当前weighted Raft在pending publish/普通commit推进后通知复制，ReadID带原LeaderCommit，忙peer以bool wanted交接。显式cap+owner demand的piggyback候选仅在隔离树验证并因c1原门槛拒绝；无新主树API/依赖/协议/格式或吞吐结论。 见[拒绝记录](../docs/raft-commit-piggyback-screen-20261129.md)。

2026-11-29 写路径私有诊断沿既有CreateData→WriteAt→Sync(true)→Close观察logical/physical RPC及三PUT，只在disk4 SDK副本加本地context/span，clean dc22056产品与主树4955原生产路径保持。38k全ok；RPC区间占c1 87.122%、c8每worker97.184–97.416%，不能拆成服务器Sync/锁/网络占比或跨进程相加。无新生产接口/依赖/格式，见[报告](../docs/multiwriter-writepath-phase-diagnostic-20261129.md)。

2026-11-29 [verify-multiwriter-journal.go](../scripts/verify-multiwriter-journal.go)独立读取三Meta Authority/weighted Raft/namespace/placement共12库；完整commit/abort归一链、DomainApplied与native marker精确比较，Tx.ID仅输出观察。无生产包依赖、API或格式变更，单库ReadOnly锁与producer cleanup不能形成跨库快照或未来writer fence，见[使用范围](../docs/multiwriter-offline-journal-verifier-20261129.md)。

2026-11-29 weighted native域保持原 Register、先同步journal/decision、native edits+marker/Sync、再同步Applied checkpoint。未采纳候选只曾把第二笔header延后，现已完全撤回；无新公共API/协议/格式，snapshot/Export/Quiesce/Close仍原路径。预声明c1性能门槛失败，真实较少事务不等于端到端提速。 见[拒绝记录](../docs/authority-native-checkpoint-screen-20261129.md)。

2026-11-29 core `CreateFile` 仍持 topologyMu 读锁覆盖 Namespace create 到首个 Handle 注册。Engine.Update 完成早于 Namespace RAM 索引发布，普通 Lookup 可读旧态；拓扑测试经既有 ViewPublished join 后才观察名字，未改变生产锁序或普通读契约，见[报告](../docs/core-create-publication-fixture-20261129.md)。

2026-11-29 Acquire生产保持Authority gate内复制committed lease state后规划，未采纳借用RLock候选；无新API/依赖/格式。既有ApplyBatch可在follower backlog合并连续scalar WAL-only事件，不能从最终Tx.ID反推出实际分组或归因优化，见[报告](../docs/writerlease-acquire-borrow-screen-20261129.md)。

2026-11-29 RPC active 的完成所有权由私有 rpcOutbound.beforeWrite 显式移交：未入队归 handler，已入队归 writer，连接退出归原 cancel/join 生命周期。writeFrame 前退休，旧 handler 晚退出不删复用 ID；wire、鉴权、共识和持久边界保持，见[报告](../docs/rpc-response-retirement-20261129.md)。

2026-11-29 Files 生产结构不变：retiring/移除缓存后的 getattr 可读 namespace，core unlink 前的重叠成功合法；新夹具明确区分该窗口与删除后 ENOENT。无新API、依赖或持久格式，见[报告](../docs/read-unlink-fixture-order-20261129.md)。

2026-11-28 HashiCorp Bootstrap 改等真实 ReadBarrier/FSM future并在等待后复核ctx/poison，普通写仍VerifyLeader，原term/quorum/native Sync/格式保持。旧四失败叶由离线WAL两条不同seq1证实；五case×20 normal/race各100叶PASS、三overlay负控真实FAIL，完整17QA/四实际ELF/八normal-race网络门禁通过。1415输入110d4d38…冻结，无文件吞吐A/B，不修已有poison WAL，20.5397倍写差距与迁移/在线重建/跨机掉电继续OPEN。 见[实现与证据](../docs/authority-hashicorp-bootstrap-prefix-20261128.md)。

2026-11-28 weighted Bootstrap仅fresh-zero准备路径增加本地fail-closed检查：同份engine Status用于decorate/tail，新旧七项journal cut相同且两层完整才prepare；最终仍需原expected-term quorum提案/Apply/Sync。activation内可Active=false seed，Last>0 no-op保持且不作读屏障；不修复已有冲突WAL。focused/三负控完成，完整17QA及八项真实normal/race网络门禁通过。 见[记录](../docs/authority-bootstrap-cut-20261128.md)。

2026-11-28 Authority生产继续b188的inspect→严格legacy/envelope decode；flat Entry单遍候选真实c1筛选失败已撤回，只保留独立冻结oracle兼容测试/Fuzz。weighted encodeLegacyCommand、应用hash/seq/native marker、quorum/Apply/Sync/RF3路径不变，无新分布式接口或格式；Bootstrap风险目前仅静态三case计划，不是已复现/修复。 见[记录](../docs/weighted-entry-decode-screen-20261128.md)。

2026-11-28 HashiCorp Check/View、内部LeaderBarrier和migration fence helper采用保留的新durable LogBarrier同时提供多数派与FIFO完成，只省重复VerifyLeader；原Authority gate/apply锁管理本机所有权，不代替共识。write/activation/snapshot Verify不改，migration clear不经fenced View，无新API/格式。 见[实现与真实验证](../docs/hashicorp-read-admission-20261128.md)。

2026-11-28 8cd3639正式对比继续三等权weighted Meta（priority100/80/60）/三RF3 Local Data/独立Auth与Gateway/单SDK，对照pre-distributed f761ef6 native Afero单进程；18检查PASS并不等价于相同架构或确认成本，10k写current/legacy仅0.04868628。无新分布式接口/格式。 见[正式对比记录](../docs/old-singlewriter-qualification-8cd3639.md)。

2026-11-28 weighted Meta每代显式拥有metaFileGate，只给Files default/child共享：bounded queue→seal成员→原generation.Gate/ViewBarrier→各caller结果。晚到者下一轮，无proof缓存/TTL；health保留独立Gate，Lease/native/签票/Engine.Sync不改。Close先cancel/seal/join再释放Files/runtime，失败留owner阻止新代；统计只在全部join后打印。 见[实现与实测](../docs/meta-files-gate-cohort-screen-20261128.md)。

2026-11-28 当前Files仍scalar Acquire。候选锁外MaxPlans/64/1ms collector虽形成真实组并少2,994 Authority Tx，三对c8中位4.9902600961%未达原5%而完整撤回；无新生产Files callback/stats/RPC，原Entry/Lease/WAL/卷格式与Sync/quorum保持。 见[筛选记录](../docs/files-acquire-range-screen-20261128.md)。

2026-11-28 weighted `Config.ApplyBatch` → Authority same-domain WAL-only stager → Writerlease private state 是本地 FSM 调用链。每条仍为原独立命令/hash chain；一笔默认同步 Authority Tx 保存全部原 Entry 与最终水位后一次 Publish，错误精确 prefix/fail closed，native/旧 prefix/abort 保持 scalar。`TransactWALOnlyBatch`/`AcquireBatch` 显式调用不自动收集，Files 尚未使用。见[报告](../docs/authority-wal-range-apply-20261128.md)。

2026-11-28 weighted Raft仍使用原bbolt freelist同步选项；NoFreelistSync候选通过兼容/回放和Sync syscall检查，但三对真实写未达原5%门槛而撤回。无新API或卷格式，见[记录](../docs/raft-freelist-screen-20261128.md)。

2026-11-28 写架构仍使用独立direct.begin与direct.prepare。组合RPC候选虽保留双Gate/持久Lease/RF3/Sync并通过回归，三对c1中位4.9929637955%未达5%而完整撤回，未新增生产接口。见[筛选](../docs/direct-begin-prepare-screen-20261128.md)。

2026-11-28 format-2 RF3 read-page issuance now shares one fresh Meta view for up to three exact read-page grants through the existing batch interface; independent Auth admission and per-token scopes remain. See [read-page grant batch](../docs/read-page-grant-batch-20261128.md).

2026-11-28 HashiCorp fresh staging validation reads fixed bbolt buckets and upstream snapshot files directly, checking term/index baseline, static membership digest, CRC64 and adapter v2 envelope without constructing the mutating snapshot store. The marker remains initializing; this does not authorize serving or migration. See [`../docs/hashicorp-fresh-snapshot-validation-20261128.md`](../docs/hashicorp-fresh-snapshot-validation-20261128.md).
2026-11-28 Authority migration fencing tolerates a crash after durable fence publication but before evidence return: the exact fence can be retried under a fresh quiesce barrier, while a different identity conflicts. The first-install stable/quorum/watermark path is unchanged. See `../docs/authority-fence-evidence-retry-20261128.md`.

2026-11-28 MigrationRollout now rechecks the full HashiCorp source member state before retrying an idempotent Stop from a persisted `stopping` intent. Inventory and directory drift fail closed without another Stop; lifecycle, fencing and durable format boundaries are unchanged. See `../docs/migration-rollout-stop-resume-preflight-20261128.md`.

2026-11-28 Array repair coverage now includes a paused per-object RAID5/EC Repair with a different-key write/readback completing on a distinct mutation stripe. This is concurrency evidence for the existing foreground API only; no background rebuild or physical-failure semantics were added. See `../docs/array-repair-different-key-concurrency-20261128.md`.

2026-11-28 Weighted Raft commit advancement reads its descending candidate range under one bbolt read transaction while retaining per-entry integrity validation and the original synchronous hard-state publication. Quorum, Apply, Sync, wire and volume boundaries are unchanged; no end-to-end qualification follows. See `../docs/raft-commit-range-read-20261128.md`.

2026-11-28 Weighted AuthServer now has an opt-in three-process Linux netns/veth gate covering majority loss, minority rejection, replacement election and restart catch-up. The gate is evidence for same-host networking only; it does not change consensus, durability, WAL/native conversion or cross-host/power-loss qualification. See `../docs/auth-weighted-netns-20261128.md`.

2026-11-28 HashiCorp target manifest publication rejects final/ancestor symlinks before no-replace temp/link publication, so the operator identity cannot be redirected by a missing parent path. This remains local path hardening without WAL/native conversion, operator fencing, cross-directory atomicity or physical-failure proof. See `../docs/hashicorp-target-manifest-path-guard-20261128.md`.

2026-11-28 `QuarantineHashiCorpTargetState` validates every quarantine-root ancestor before `MkdirAll` and per-member rename, preventing path redirects while retaining idempotent member quarantine. It remains a local guard without cross-directory atomicity, WAL/native conversion, operator fence, cross-host or power-loss proof. See `../docs/hashicorp-target-quarantine-path-guard-20261128.md`.

2026-11-28 `MigrationRollout` 对启用 source transfer 的 HashiCorp 目标在首次 durable intent 及 `prepared`→`stopping` 前执行 source inventory/member 全量只读重验；停服/fence 后的 materializer 仍再次检查 source cut。该路径只收敛已知失配的停机窗口，未引入 WAL/native conversion、跨目录事务或跨机/掉电证明。见 `../docs/migration-rollout-source-state-preflight-20261128.md`。

2026-11-28 当前 `b9e5a74` weighted/HashiCorp 真实 veth/netns 门禁以纯 Go/race 产品重新通过；范围仍是同宿主多数派/少数派与追赶，默认 engine、跨机、掉电和 shared-block fencing 未闭合。见[当前门禁](../docs/meta-auth-hashicorp-netns-current-b9e5a74.md)。

2026-11-28 `fc29951` 的 disk4 smoke 重新验证 Create generation 复用与 external pre-drain 修复：三 Meta/三 RF3、CAS/snapshot/cleanup 全成功；结果限同宿主方向性观察，bbolt/fsync、RPC JSON 和串行 durable command 仍是主成本。见[当前 smoke](../docs/core-create-durable-generation-current-smoke-20261128.md)。

2026-11-28 外部 immutable mapping 发布在 pre-drain 前显式使 handle durable 标记失效，再执行原 metadata/native Sync；严格 Create 的普通快照复用不再压过这个独立边界，失败后仍保持 dirty/retry。无卷格式、quorum、Apply、Sync 或 RF3 变化。见[记录](../docs/core-external-pre-drain-after-durable-create-20261128.md)。

2026-11-28 HashiCorp write/read admission 在 `VerifyLeader`/`ReadBarrier` 完成后复用同一 upstream status snapshot，避免仅用于预检的额外 `Node.Status` 锁读；`ProposeInTerm` expected term、FSM/native durability 和最终 `Authority.Status` 复核仍独立执行。该点不改变默认 weighted 或共识确认边界。见[记录](../docs/hashicorp-status-snapshot-reuse-20261128.md)。

2026-11-27 `CreateFile` 在 `DurableReplicatedCommitter` 明确报告成功 replicated Update/native Sync 时，把新 handle 的当前 generation 直接记为 backend durable；ExternalSnapshot/Sync 因而不会重复元数据 Sync，第一次写入仍使 generation dirty。capability 只在 strict replicated 路径开放，不能替代 quorum、Apply、Data RF3 或 native Sync。见 [A/B](../docs/core-create-durable-generation-ab-20261127.md)。

2026-11-27 `faf8138` 后 Auth/Meta HashiCorp netns/veth normal/race 重新通过；配置门禁未破坏有效三成员启动。证据仍是同宿主网络，不扩大为跨机、掉电或默认生产切换。见[当前门禁](../docs/meta-auth-hashicorp-netns-current-faf8138.md)。

2026-11-27 显式 HashiCorp 共识配置在 cluster.Validate 先做静态 voter 门禁：成员 ID/pin 集合精确匹配、Weight 全正且相等、Priority 正且有界、本节点 Advertise 必须命中 HashiCorp static address；Raft address 与 HTTP endpoint 保持不同协议字段。该 gate 只防止无效拓扑在 marker/open 前启动，不改变默认 weighted、迁移或 wire/卷格式。见[配置门禁](../docs/hashicorp-consensus-membership-gate-20261127.md)。

2026-11-28 Rollback/quarantine validates an existing
`hashicorp-target.json` against the Authority migration and durable rollout
target ID/digest before accepting the directory as evidence. Missing files are
allowed only for pre-publication compatibility; this does not add WAL/native
conversion or physical failure qualification.

2026-11-28 HashiCorp rollout identity path: the external target manifest is
revalidated against the prepared Authority cut and atomically published as
`<authority-destination>/hashicorp-target.json` immediately before the start
command. `cmd/cluster` then selects the exact local member identity from that
reserved file; retries are idempotent and conflicting manifests fail closed.
The destination directory quarantine carries the file. This path binds
identity only and still does not convert WAL/native state or qualify
cross-host/power-loss rollout.

2026-11-28 HashiCorp target startup adds a read-only runtime preflight: the
published target manifest must match cluster/group/generation/epoch, the full
static member NodeID/address set, and the local Advertise/PeerNodeID/incarnation
(and local certificate pin when available). Command assembly selects the same
exact member identity before Authority open, and a mismatch fails before Raft
opens. This does not provide WAL/native conversion. See [runtime
preflight](../docs/hashicorp-target-runtime-preflight-20261128.md) and [target
identity assembly](../docs/hashicorp-peer-node-id-assembly-20261128.md).

2026-11-28 HashiCorp ViewBarrier reuses the final upstream status captured under
the existing FSM apply lock to build the complete Authority view, eliminating a
duplicate `Node.Status` read and scalar admission snapshot. The new
quorum-committed ReadBarrier and callback-before term check, dispatch-backlog
handling, native Apply and Sync boundaries remain intact. See [view status
hotpath](../docs/hashicorp-view-status-lock-20261128.md).

2026-11-28 The opt-in HashiCorp Authority veth/netns test now requires an
isolated old leader to report `Active=false` and reject an authenticated
transaction before the remaining voters elect and commit. It remains
same-host Linux evidence and does not replace cross-host, power-loss or
shared-block fencing qualification. See [old-leader assertion](../docs/hashicorp-authority-netns-old-leader-assertion-20261128.md).

2026-11-28 The Authority-only veth/netns gate is rebound to `c7abb36` with
pure-Go/race PASS and no owned namespace/helper residue. Its scope remains
same-host Linux and does not qualify cross-host, power-loss or default-engine
cutover behavior. See [current evidence](../docs/hashicorp-authority-netns-current-c7abb36.md).

2026-11-28 The no-majority branch also waits for the isolated leader to become
inactive before asserting a rejected transaction; this is a test-evidence
strengthening only and remains same-host Linux scope.

2026-11-28 Authority-only netns evidence for that deterministic no-majority
check is bound to `5552c18` (pure-Go/race PASS, clean owned-resource teardown);
the scope remains same-host Linux. See [current run](../docs/hashicorp-authority-netns-current-5552c18.md).

2026-11-28 HashiCorp diagnostic `RaftStatus` captures process-local poison once
for a consistent Ready/Error projection; this is a local status hotpath change
and does not alter any distributed admission or durability boundary. See
[status snapshot](../docs/hashicorp-raft-status-poison-snapshot-20261128.md).

2026-11-28 The real HashiCorp Meta product namespace gate is rebound to
`05914a4` with pure-Go/race product PASS and RF3/paused-writer/restart coverage;
its scope remains same-host Linux and not formal performance or cross-host
qualification. See [current gate](../docs/meta-hashicorp-netns-current-05914a4.md).

2026-11-28 The default weighted Meta product namespace gate is rebound to
`43d8d3b` with pure-Go/race product PASS, majority-loss and restart catch-up;
its scope remains same-host Linux and is not a cross-host or formal performance
qualification. See [weighted current gate](../docs/meta-weighted-netns-current-43d8d3b.md).

2026-11-27 当前 HEAD 已重新绑定 HashiCorp 同宿主 netns/veth 多数派证据；生产默认 engine、FSM、migration marker 和 rollout 接线未改变，跨机/掉电仍未证。见[当前门禁](../docs/meta-auth-hashicorp-netns-current-98b3b9a.md)。

2026-11-27 cluster RPC 在本地 Marshal payload 上保留私有来源标记，避免重复 Valid/compact 预检；wire 解码仍完整验证，最终 JSON/HMAC/大小边界保持原路径。该步没有正式性能资格。见[记录](../docs/rpc-payload-validation-fastpath-20261127.md)。

2026-11-27 direct.prepare proof 候选已撤回。当前架构仍每次沿原 generation Gate、Authority fresh quorum、native Sync 与独立 RF3；候选的 opaque full-cut ReadProof 未进入生产接口。下一步只能先补真实 queue/取消所有权证据，不能从局部轮数推导性能。见[报告](../docs/direct-prepare-read-proof-screen-20261127.md)。

2026-11-27 Acquire cohort候选未采纳：三对c1/c8中位观察−0.579312%/+0.518242%，未达预声明5%；36DB无可观察整轮事务减少/多请求合批证明，完整QA/产品/首审PASS不能称提速。候选6prod+5newtests仅留disk4，当前Authority/Acquire生产仍single。 见[未采纳筛选](../docs/writerlease-acquire-cohort-screen-20261127.md)。

2026-11-27 weighted Node.ProposeBatchInTerm在既有proposal owner内持有bounded owned组，整组exact ACK+潜在self权重够票后同步写entries+hardCommit再publish/apply；Authority未接线，FSM仅有序prefix不提供业务rollback，Hashi原路径保持。 见[实现](../docs/weighted-durable-batch-20261127.md)。

2026-11-27 cleanup候选NOT_ADOPTED，主树没有ReleaseBatchFunc/新wire或格式。现有Entries数组/批存储事务不能代替有界multi-entry owner、虚拟prepare/StageBatch与跨域fencing。 见[筛选](../docs/cleanup-gate-cohort-screen-20261127.md)。

2026-11-27 weighted Raft 仍采用 H 的固定 peer wanted 交接。成功 same-cut ACK 省重复 Append 的候选只保留在 disk4：真实三对 c1/c8 −2.580%/−7.097%，没有合入生产；旧 ACK 不作为新 ReadID/quorum 证明，见[记录](../docs/raft-samecut-ack-screen-20261127.md)。

2026-11-27 weighted Raft `broadcastLocked` 对已有inflight peer只保留一位wanted；worker在同mu内构造最新请求时消费，退出先归还旧owner、按当前有效leader任期启动同peer接班。接班不发global wake/changed，不因错误自行造kick；exact durable ACK、commit、Apply和native Sync仍原路径。wanted不是分布式lease/quorum证明，见[验证范围](../docs/raft-replication-handoff-20261127.md)。

2026-11-27 namespace native-first合并Authority journal事务的私有候选未被采纳；当前普通NewEngine/Register及原确认、恢复、snapshot顺序保持。实际事务减少未带来整体吞吐改善，见[筛选记录](../docs/namespace-native-atomic-screen-20261127.md)。

2026-11-27 Command借用启动前固定的私有replica listener factory，返回listener按net.Listen所有权归Run；nil使用原实现。仅真实listen点接线，原meta/RPC/native关闭链不变，无公共分布式接口。 见[端口所有权修复](../docs/metadata-replica-listener-ownership-20261127.md)。

2026-11-27 当前 ordinary weighted Transact：Authority gate→scalar snapshot→Raft decorate准入→重采cut/核Activation与activeTerm→原prepare→term-bound quorum proposal→原journal/native Apply+Sync/Applied提交。cut变化在prepare前ErrNotReady，禁止隐式重跑；Bootstrap/HashiCorp/paired原路。R durable-native API仅在拒绝候选中，不属当前架构。 见[准入修复](../docs/authority-admission-cut-20261127.md)与[拒绝筛选](../docs/placement-native-atomic-screen-20261127.md)。

2026-11-27 current Files publish_commit 仍在原Server.mu和file.mu内完成placement Publish及native mapping两事务；有界publisher owner候选因c8−4.550%/0正向未采纳，见[筛选](../docs/direct-publish-commit-lock-screen-20261127.md)。后续native Authority事务合并仅审查，snapshot安装/恢复不能ahead跳过原序。

2026-11-27 current Files Server状态表仍由原sync.Mutex保护，lockContext取消等待仍1ms轮询；通知式替换在三对真实A/B未达预声明采纳门，完整撤回。[筛选证据](../docs/files-state-wakeup-screen-20261127.md)的local token不是共识/持久Lease；后续publish owner必须保护资源到原提交/清理结束，尚未合入。

2026-11-27 `files.handleDirectBegin`以短state/file准入预占pending owner、MaxPlans、cleanup permit和mutation；snapshot仅持file锁，捕获immutable entry/Inode后Acquire与签票不持两锁。最终state→file TryLock复核完整原session/handle/cache/owner/writeEpoch/ctx/expiry，成功安装才换writeEpoch。pending是本机不超时回收的资源保护，不能替代真实WriterLease、native admission及CAS；refs仍只计真实handle。失败record移交原best-effort cleanup后mutation结束，Close的RPC join→封队→Wait不改。其余legacy direct/未执行HTTP锁外等pending（append冲突仍EAGAIN），HTTP重跑Gate并保留503/旧ACK单次WriteAt语义；其他direct长路径仍保留。见[源码与验证](../docs/direct-begin-lock-boundary-20261127.md)。

2026-11-27 `frameAuthenticator`由RPCServer reader、runWriter、RPCClient reader分别独占，同连接双向不共享HMAC；每帧Reset，沿原15个length-framed字段，完整输入≤64KiB才保留scratch，大输入streaming，签名字符串独立。握手和原frameMAC helpers字节保持，identity/seq/expiry/deadline/资源与quorum/native Sync/RF3无变化，无public API/配置/卷格式。真实3对c1 +2.10%、c8 −1.71%不证明整体收益，见[报告](../docs/rpc-frame-authenticator-20261127.md)。

2026-11-27 `SecureTransport.Listen` 是本地可选 listener 工厂（nil→net.Listen），成功返回后 transport 拥有、构造失败关闭；原 mTLS/hello/pins/静态身份路径不变。Authority Linux fixture 的父 listener→ExtraFiles→child net.FileListener 在每次重启传递 FD，父 socket 仅预留端口不 Accept/ACK，NetNS 禁用继承 host listener；这不是 RPC/共识/卷格式变化，见[证据](../docs/hashicorp-listener-handoff-20261127.md)。

2026-11-27 external mapping 的本地可选 `meta.PostCommitSyncer.BeginPostCommitSync` 经 namespace Scope 转发到 replica Engine；core在无自动History的mapping Modify前开始并立即defer finish。Engine用`TransactWithPostCommitProof`取得成功weighted proposal+Apply的opaque proof，后续Sync由`ViewAfterCommit`绑定同Authority/runtime/完整app与Raft cut后仍调用base.Sync；不符走原ViewBarrier，inactive/fenced/closed拒绝。one-use/revoke在gate+apply锁内重验，finish覆盖已取proof等待gate；本地scope锁仅管理所有权，不能代表一致性。普通Update/Sync、Hashi/paired、History和三种export配置保持，wire/格式不变。见[契约与限制](../docs/postcommit-quorum-proof-20261127.md)。

2026-11-26 Hashi Authority.decorate对Started/self leader/同非零active term和activation、非suspend-poison且Commit>dispatch的窗口保留生命周期Ready；底层Node.Ready仍报告进度，所有操作仍走原VerifyLeader、ReadBarrier或native-prefix检查。见[生命周期边界](../docs/hashicorp-dispatch-readiness-20261126.md)。

2026-11-26 Authority.RegisterWALOnly把原幂等Apply与Stage原子登记，weighted/Hashi fresh稳定commit共用tryApplyWALOnly。WriterLease.Stage持mu只验证/构造delta→默认同步bbolt写entry+domain/applied+FSM hook→恰一次Publish RAM/unlock→Authority RAM发布；失败Discard或保留committed Pending重放。native Register不选择此路径，事件/快照/卷/Sync/quorum/RF3未改；Acquire prepare仍clone，Stage仍扫描。见 [实现/证据](../docs/writerlease-wal-atomic-apply-20261126.md)。

2026-11-26 Data/Compute registerNode 只循环两个幂等节点租约RPC，新连接先register；整轮失败等待min(heartbeat,1s)，默认heartbeat5s仍等1s。Meta仍在LeaderBarrier后发ACK，Data本地expiry仅由合法ACK更新，ViewBarrier持续跨expiry仍403/unavailable。见 [因果回归](../docs/node-registration-backoff-20261126.md)。

Writer Lease 的普通 Apply 对 Authority 已验证、非零且不大于 RAM applied 的旧序号幂等；fresh manager 仍完整重建。hash/decision 身份证明来自共享 Authority journal，不由局部 RAM marker 代替。见[Hashi 重放恢复修复](../docs/writerlease-replay-idempotence-20261126.md)。

2026-11-26 weighted strict ProposeInTermProof 在VotingReady且last==Commit==applied时持有一条MaxEntryBytes内的owned pending；现有Append复制先获得远端durable ACK，本机entry+hardCommit同步原子写成功后才发布self match/Commit并等待Apply。pending不属WAL/cache，取消先持久普通尾部，term/same-term follower/Close/fatal丢弃；格式与Authority/native/RF3边界不变。见 [实现/负控/观察值及元数据限制](../docs/weighted-pending-atomic-commit-20261126.md)。

2026-11-26 Meta runtime 从打开前的同一 Authority Status 固定 ClusterID/NodeID/Incarnation/Epoch/Term/Activation，default/dynamic children 共用 bound Gate、native direct callback 和固定 metadata cache epoch。原子发布 Files/gate bundle；health 在 fresh 同代 ViewBarrier、Store.Ready 后复核 bundle。direct callback 在 strict Transact.prepare 中只读 Status，再执行原 lease Validate；旧服务不能借新 Active 提交该 mapping。generic/HTTP/background、dirty owner Close/孤儿回收仍开放，见 [报告](../docs/meta-files-generation-20261126.md)。

2026-11-26 files.VolumeInfo.PublishCommit 是 additive optional 协商，child namespace 请求先切换对应 Server receiver，因此按各自 Format 通告。fixed/raw 非 append 的 window PUT 全部 join 后按原阈值续租，用 direct.publish_commit 在原 gate/lease/inode 保护下校验 RF3 signed receipts→Store.Publish→准备 descriptor hash/size 与完整 canonical winner Ref→原 commitDirect/native admission。两原 Authority transaction 不合并，成功才 drop 本地 plan 并排异步最佳努力释放；失败/丢 ACK 不重放。旧 peer/压缩/CDC/append 保持原路径，重连 capability 必须一致。见 [报告](../docs/direct-publish-commit-20261126.md)。

2026-11-26 HashiCorp decorate 的生命周期 Ready 不再依赖 Authority Pending/Applied；native Apply 正常落后于 durable Committed 时，Meta 仍保留当前 Files。新请求仍经共用 gate、VerifyLeader/ReadBarrier 与 raftApplyMu，Transact 显式稳定 prefix、激活及 snapshot 完整 cut 校验不变。底层 node Ready 仍有 commit 至 FSM dispatch 的短暂变化，本步未改 Files health 的代际绑定。见 [修复](../docs/hashicorp-native-apply-readiness-20261126.md)。

2026-11-26 离线 HashiCorp target inventory 发布将 CreatedAt 与 state 身份分开：同一完整目标/member state 的重试不受观察时间影响，原 canonical 字节不覆盖，Execute 返回实际已发布记录；不同成员内容/身份仍拒绝。逐目录 materialization、NOREPLACE 与 WAL/native/跨目录边界不变。见 [修复](../docs/authority-hashicorp-inventory-idempotence-20261126.md)。

2026-11-26 HashiCorp同live plan native admission增量：原RPC/session/handle与已publish plan在admin Fence前后lookup仍存，原commit必须ESTALE且含ErrStale；Version/Size/Index/Ref、Authority namespace apply watermark和完整正文不变。固定5f82ad6产品真实netns普通20.443s、实际race产品+harness25.887s通过；仅跳过Engine admission负控11.713s精确失败（旧commit成功、水位39→45）。见 [报告](../docs/hashicorp-native-admission-netns-20261126.md)。只关闭该同宿主因果回归，完整生产rollout/跨机/掉电仍待验。

2026-11-26 weighted raw command分类后复用同一输入首次严格JSON检查得到的fields，只省重复Token遍历；standalone legacy与versioned内层仍自行inspect，未知/大小写/所有层重复/trailing/limit/hash校验保留，Payload独立拥有。见 [实现与测量](../docs/authority-command-inspection-20261126.md)。无格式/接口/确认边界变化。

Weighted `raft.Node.entryOptionalLocked` 每次仍在bbolt View里Get实际key；仅index及整份raw与owned已完整验证快照相同才返回独立Data副本，否则原Unmarshal/Index/checksum校验。Node私有FIFO最多8项、raw+Data最多1MiB，oversize不缓存，原mu保护；没有新write/ACK/Apply/格式或跨节点门禁。冷miss需保存副本，微基准增加约4%–8%，不能用热cache倍数外推端到端。HashiCorp engine未改，详见 [Raft解码cache](../docs/raft-entry-decode-cache-20261126.md)。

`files.handleDirectPrepare` 只在短 Server.mu 中准入并预占 pendingObjects/mutationOps，锁外执行 Store.Prepare/精确签票，不取 f.mu；短锁重验 session epoch、handle/file、lease/durable token/期限后安装。未安装Prepared由当前调用在状态锁外释放，安装后归lease；len(objects)+pending上限4096且lookup共用预算。Quiesce等待已准入安装/清理后归还mutation，Close由RPC join排空。最终commit durable Validate及RF3/Sync保留；取消后预算归还仍需状态锁。详见 [prepare锁边界](../docs/direct-prepare-lock-boundary-20261126.md)。

`writerlease.Manager.ReleaseBatch` 在一次 Authority prepare 内匹配完整当前 token，匹配后去重；单目标沿用 v1 release，多个沿用 v2 revoke，空/全 stale 不写事件。files 的可选 batch surface 在 Acquire 前预留 MaxPlans permit，活动/排队/in-flight 共用预算，满时 EAGAIN；单 worker 立即 drain 最多64条，沿用 enqueue+5s 最早期限，无固定 linger。Close 最终 drop 后封队并锁外 join，失败不证明 lease 撤销。普通写诊断仍800条释放，真实32-plan session.close从32条合为1条；范围见 [cleanup batch](../docs/lease-cleanup-batch-20261126.md)。

2026-11-26 `953e70b` rollout binding 在 disk4 以真实外部 argv helper 和本地 Auth HTTP 回归；它只确认 phase/identity/path 绑定顺序，不改变 native drain、服务生命周期或跨机边界。

2026-11-26 `cmd/server migration-fence` consumes coordinator fencing environment variables to select the service-specific evidence path and reject migration identity/path mismatches before authenticated response publication. Native drain and lifecycle ownership remain external.

2026-11-26 current `dac78fe` 的 Auth/Meta 产品层 HashiCorp netns/veth 复跑验证了三节点多数派丢失、替代选主和 state 追赶；这是同宿主 Linux 网络运行证据，不改变 native/WAL、operator lifecycle、跨物理机或掉电边界。

2026-11-26 `cmd/server migration-fence fence` can publish the exact authenticated response through a bounded 0600/fsync/atomic-rename evidence writer. This binds local Meta/Auth response bytes only; rollout still requires external native drain and cross-node lifecycle evidence.

2026-11-26 operator 控制路径：`cmd/server migration-fence` 通过 `cmd/cluster.AuthControlEndpoint` 选择 Auth `/v1/auth/control`，并覆盖 RPC NodeID 为 `auth`；Meta 路径保持 `/v1/control`/MetaNodeID。该接线不改变 Authority FSM、服务 drain 或 native/WAL rollout 边界。

The opt-in Linux target-state rehearsal (`COMPACTFS_AUTHORITY_TARGET_REHEARSAL_ROOT`) uses the real three-member mTLS Authority helper on an owned disk2/disk4 path to exercise materialize, restart, leader SIGKILL, higher-term replacement, and inventory-bound quarantine rollback. It is same-host lifecycle evidence only. HashiCorp target `incarnation` is the shared Authority application generation; member uniqueness remains NodeID/address/PeerNodeID.
`copyHashiCorpStateTree` uses the Authority bounded stable-FD opener for every source regular file, then verifies the opened size against bytes copied and the aggregate 16 GiB limit before syncing staging. It remains per-directory staging with no cross-directory atomicity or WAL conversion.
`utils/hashicorpraft.loadBootstrapMarker` reads `bootstrap-state.json` through the same bounded stable descriptor path as identity, retaining the absent-marker decision and rejecting final symlink replacement on Linux. It does not change Raft WAL/bootstrap semantics or add cross-host/power guarantees.
`readNativeMigrationManifest` uses the bounded stable-FD reader with its 256 KiB limit, so canonical decode and validation consume one final inode; missing-path error semantics remain unchanged. This is local input binding only and does not convert native/WAL state.
`readMigrationRolloutState` uses the bounded stable-FD reader used by rollout evidence, preserving `exists=false` for a missing state while binding successful decode to one regular final inode. Linux uses `O_NOFOLLOW|O_NONBLOCK`; this is local durable-state hardening only.
`MigrationRollout.hashiCorpTargetSourceDigest` validates the HashiCorp source inventory once and hashes `json.Marshal` of that validated canonical object; it avoids a second `os.ReadFile` path lookup and preserves the source digest bytes. This closes the local validation/digest replacement window only; lifecycle, cross-host, and power-loss guarantees remain external.
2026-12-02 Meta prepared creates gain a bounded group form. `CreatePreparer.PrepareSizedBatch` keeps one mutation/directory reservation, validates and admits the complete same-parent set with reverse rollback, assigns a contiguous inode range and emits one deterministic namespace command. `PreparedCreateBatch` binds that one command to one exact sequence and publishes all inode/dentry/parent RAM only on a match. A mismatch or indeterminate outcome cannot identify a durable prefix, so the complete prospective range is skipped, admissions are conserved and the namespace enters its existing sticky recovery barrier. The change journal preserves one logical publication boundary. Files/core do not yet consume the primitive. See [record](../docs/files-create-batch-namespace-20261202.md).

2026-12-02 Core extends the prepared-create path with a bounded file batch. `PrepareCreateFileBatch` holds topology and quota barriers once, reserves each prospective inode through `quota.BeginCreate`, and delegates the whole Meta namespace command to the batch plan. Definite pre-command failure uses reverse quota rollback; mismatch or unknown outcome conservatively commits quota. Successful exact-sequence Publish commits quota and registers every Handle under the existing topology read barrier. Files has no consumer yet. See [record](../docs/core-create-batch-20261202.md).

# 架构与依赖

`files.Server.Close` 在 RPC/reaper join 和最终 dropLease 后建立唯一 `releaseDone`；
waiter只等待任务并关闭channel。调用方锁外按ctx等待，再可取消重拿状态锁执行存储清理；
超时保留文件/句柄/会话/引用所有权，重试不创建额外waiter。底层ReleasePrepared、
reference.Close、CloseLocal仍可能不响应ctx，见 [cleanup deadline](../docs/server-close-lease-cleanup-deadline-20261126.md)。

Raft Meta 的 direct RF3 grants 通过可选 `cluster.BatchIssuer` /
`files.ServerConfig.IssueBatch` 在一个 fresh `Authority.ViewBarrier` 内签发；
每副本仍是独立精确 scope，先检查写入 RF3 完整，再交付有序完整票据。nil 保留逐票
issuer，错误/取消/错数量拒绝整批且不重试。组装必须使用 raw signer，不能递归拿
Authority gate。第一阶段external Auth仍有三次独立RPC；同机两组交错诊断仅观察到约
1.27%/3.31% wall 缩短，不是正式性能资格，见
[RF3 batch issuer](../docs/meta-rf3-grant-batch-20261126.md)。

后续 `auth.Client/Server.IssueBatch` 把这三次RPC合为一次 `token.issue.batch`：
1–16项、同一fresh Auth gate后snapshot同时重验Meta caller和逐项origin/policy/expiry/v3，
Meta独立ViewBarrier仍保留。失败整批nil，不重试/不降级；旧Meta→新Auth继续scalar，
新Raft Meta要求先升级Auth。relative 3a7a1dc同机两组交错wall观察缩短3.87%/5.46%，
仍5个application command且无正式性能资格，见 [Auth batch](../docs/auth-grant-batch-20261126.md)。

`cmd/server` 的 HashiCorp target-state NodeID→directory map loader 通过平台稳定读取器绑定最终文件：Linux 使用
`O_NOFOLLOW|O_NONBLOCK` 和同一 fd 的 bounded size 复核，非 Linux 保留最终 symlink 前置拒绝。canonical JSON、
duplicate key 和 trailing data 校验仍在 fd 读取的字节上执行。该边界只保护本机 operator 输入，不扩大为服务 drain/fence、
跨目录事务、跨物理机网络或掉电恢复；详见 [map FD binding](../docs/migration-target-state-map-fd-binding-20261126.md)。

`cmd/server migration-fence fence` 使用同一稳定读取器绑定 `--fence-file` 的最终文件，再执行严格 JSON、重复 key、
未知字段和尾随值检查。它只保护发送前的本机输入，不改变 Authority fence RPC 或生命周期，也不提供跨节点 drain/fence、
跨目录、跨物理机或掉电证据；详见 [fence file FD binding](../docs/migration-fence-file-fd-binding-20261126.md)。

`cmd/cluster/native_migration.go` 的 source inspection、SHA-256 与 copy 通过稳定 regular-file fd 绑定同一最终组件；
Linux 使用 `O_NOFOLLOW|O_NONBLOCK`，非 Linux 保留 `Lstat` fallback，hash/copy 后复核尺寸。它只收紧本机 source
输入，不转换 native/WAL、不提供 operator drain/fence、跨目录事务、跨物理机或掉电证据；详见
[native source FD binding](../docs/native-source-fd-binding-20261126.md)。

HashiCorp rollback wrapper 在 partial quarantine retry 时把 destination inventory 记录传给内部 quarantine helper，
对已存在 quarantine 成员做完整 record 比较后才接受幂等重试；无 inventory 的公开 quarantine API 保留 identity-only
检查。该边界只防止已观察 quarantine 在重试前被替换，逐成员 rename 仍无跨目录原子性；详见
[quarantine inventory binding](../docs/authority-hashicorp-quarantine-inventory-binding-20261126.md)。

`cmd/server migration-target-state transfer|rollback` 是 Authority target-state wrapper 的离线 operator
入口。它要求 canonical manifest/inventory 与 bounded canonical NodeID→state-directory maps，逐成员调用
materialize 或 quarantine 并发布/保留 inventory；CLI 不拥有服务生命周期，不执行 writer fence、native/WAL
迁移，也不把逐目录 rename 当作跨目录事务。详见 [target-state transfer CLI](../docs/authority-hashicorp-state-transfer-cli-20261125.md)。

`cmd/cluster.MigrationRollout` 可将 source inventory/map 绑定到同一 durable rollout：stop/fence 后持久化
`starting` intent，调用 target-state transfer 并重新校验 destination inventory，之后才执行 start；rollback
proof 通过后先 quarantine HashiCorp target members，再处理 Authority/native quarantine。source inventory SHA-256
绑定 durable state，重启复用同一 starting/rollback intent 并拒绝 source 替换；API 仍是逐目录、无跨目录原子性，也
不转换 WAL 或 native domain。详见 [rollout controller](../docs/migration-rollout-controller-20261125.md)。

Linux 上 rollout 的五类外部命令在启动前各自建立 process group，context 取消会终止该 group，防止命令派生进程越过 lifecycle 超时；非 Linux 走 `os/exec` 默认取消。这只收紧本机命令生命周期，不生成 Meta/Auth/native drain、跨物理机或掉电证据，详见 [process-group cancellation](../docs/migration-rollout-process-group-20261126.md)。

Rollout proof reader 在 Linux 以 `O_NOFOLLOW` 固定 evidence 文件 fd，再在有界读取前后复核 regular 类型和尺寸，避免 path replacement 将未绑定文件内容带入 proof；非 Linux 仅保留 lstat 前置拒绝。它仍只绑定文件字节，不证明文件内容语义或生产 drain/fence，详见 [evidence fd binding](../docs/migration-rollout-evidence-fd-20261126.md)。

Rollout 的 target/rollback proof 还必须绑定 operator 写出的 Meta quiesce、Auth quiesce
和 native drain 三个独立 bounded evidence 文件；协调器重新计算 SHA-256，缺失、替换或
不匹配即 fail closed。该绑定不生成证据、不执行 native/WAL 转换，也不提供跨物理机或
掉电证明。见 [evidence binding](../docs/migration-rollout-evidence-binding-20261126.md)。

启用 `MaintenancePath` 的 Data catalog 通过有界进程内队列把并发
`recordInventory` 更新合并到一次 bbolt transaction；调用者等待该 transaction 完成后
才继续 payload receipt。它只合并本机 catalog syscall，文件 fsync、目录同步、RF3 receipt、
Meta quorum 和 fencing 均保留。见 [inventory group commit](../docs/data-inventory-group-commit-20261126.md)。

单条队列 update 不等待合并窗口；已有第二条时仍用原窗口，调用者仍等待
transaction 完成后才允许 receipt；端到端 A/B 无收益，见
[singleton fast path](../docs/data-inventory-singleton-fastpath-20261126.md)。

`6b5fe12` 已用该实现完成 disk4 隔离目录的 33-stage Gateway/Auth/Meta/Data 多进程 smoke，
报告成功且 owned 进程清理为空；这是同宿主 loopback 正确性/无回归样本，不是端到端吞吐或跨物理机资格。

RPC `frameMAC` 对小 payload 的 `cpfs-rpc-v1` 混合字符串/数字/RawMessage 字段使用一次长度前缀输入 buffer，保持与原 `macFields` 字节完全一致并降低每帧分配；超过 64 KiB 的 payload 走流式旧路径避免复制。仅优化 HMAC CPU 热路径，不改变认证、资源上限、Raft 或确认/持久化边界。受控 microbenchmark 见 [RPC frame MAC hot path](../docs/rpc-frame-mac-hotpath-20261126.md)，不能外推为端到端资格。

Placement `Publish` 在 serialized mutation 成功后直接返回已验证 `Prepared.Record` 的受保护副本，避免为相同 canonical 值重复读取本地 bbolt；该路径不改变 RF3 receipt、fencing、Sync、authority 提交或后续 Apply 语义。详见 [Publish readback hot path](../docs/placement-publish-readback-hotpath-20261126.md)。

Placement 活动库与活动快照重开统一以 `NoSync: true` 打开 bbolt，只保留原有的显式 `Store.syncIndex`/`db.Sync()` 持久屏障，避免每个事务后再叠加一次同步。该改动只影响本机索引内部 syscall，不改 schema、RF3、Authority 或确认边界；100 次 256 B A/B 没有可辨识的端到端收益，不能宣称吞吐优化。详见 [Placement 单屏障](../docs/placement-index-single-barrier-20261126.md)。

该 Data 变更后的 product HashiCorp netns/veth gate 也在 `6b5fe12` 复跑通过 13.766s；它只证明
同宿主 Linux 多数派和恢复路径，不能替代跨物理机网络、掉电或生产 rollout。

当前 `48992ca` 另有显式 opt-in 的 Authority/product Linux netns/veth 多数派 gate：三真实
Meta/三 RF3 Data 进程覆盖 follower 隔离、双 follower 少数派拒写、旧 leader 替代和重开
追赶；它只证明同宿主内核网络，不能替代跨物理机、掉电或 native/WAL 生产 rollout。

RPC 控制帧的 `fitsFrame` 对常见可打印 ASCII 字段只计算与 `encoding/json`
一致的精确长度，避免请求/响应入队前的重复 marshal；包含转义字符或非法
RawMessage 时回退标准库。最终 writer 仍重新 marshal、签名和写入，协议字段、
资源上限与认证边界不变。该优化只有微基准证据，没有端到端资格结论。

Auth migration fence 在 `cmd/auth` 通过 `Server.Quiesce` 持有本地 catalog mutation barrier，并把版本化 Auth generation/sequence proof 交给 `AdminMigrationHandlerWithQuiesce`；Authority 仍执行 quorum barrier 和 registered native watermark 校验。Auth proof 只描述当前进程，不扩大为完整 Meta/Auth、跨物理机或掉电切换证据，clear/status 在 Auth 退休后仍可达。

`Server.Quiesce` 在 Gate 复核后按 `mutationMu → applyMu` 排空并持有 Apply barrier 到 callback 返回；`Apply` 与 `Close` 使用同一锁序，避免正在持久化的记录推进 callback 内的 `QuiesceProof.Sequence`。拿到 apply barrier 后再次检查取消，proof 仍不扩大为跨节点或掉电证据。

HashiCorp Authority 的 `RaftApplyResult` 携带 serialized FSM apply 已验证并持久化的 `HeadHash`；
`hashicorpTransact` 校验 sequence/index/term/hash 后复用该证明，跳过每次 proposal 后重复的
`Status()` 与 authority.db read transaction。该快路径不跳过 quorum、native Apply 或 FSM watermark，
也没有独立端到端性能资格；见 [post-apply hot path](../docs/authority-hashicorp-postapply-hotpath-20261125.md)。

Authority 的 weighted/HashiCorp FSM 在共识 command 已由 quorum 持久提交后，用一次 bbolt transaction 写入 journal entry、decision 与 `Last/Committed/Pending`，native Apply 成功后再以第二次 transaction 推进 Applied/domain（及 HashiCorp FSM watermark）。apply/replay 的水位检查使用不读取动态 Raft status lock 的 `journalStatus` 快照，并在 serialized apply 中从 journal commit 传递到 native Apply，修改 `DomainApplied` 前重新 clone；Apply 失败保持 `Committed>Applied`，重放按相同 hash/decision 重试。这只减少本机状态锁/装饰和重复 map copy，不改变 Raft WAL 或确认边界。详见 [Authority committed apply transaction](../docs/authority-apply-transaction-20261124.md)、[journal status hot path](../docs/authority-journal-status-hotpath-20261125.md) 与 [apply snapshot reuse](../docs/authority-apply-status-snapshot-reuse-20261125.md)。

`weightedTransact` 在同一 serialized gate 内只读取一次完整 `Status` 来做 role/ready/active/pending
准入，proposal 返回后直接核对 engine leader/ready/error、原 term 与 `activeTerm`，避免再次复制
`DomainApplied` 和读取完整 Authority 状态；proposal、Apply、native Sync 与确认边界保持不变。
HashiCorp 路径的 post-proposal 校验改为复用 FSM 返回的 `HeadHash` proof，只有 FSM 内部 replay 为
验证已存在 journal entry 仍读取 bbolt。写准入前再用 `transactStatus` 只复制标量水位，由 live engine
补齐 role/term/ready/active，避免复制 `DomainApplied`；完整 map 仍用于 apply、view、snapshot 和诊断。
该步是源码热点优化，没有独立 benchmark 数字。

HashiCorp `StartHashiCorpRaft` 在上游 Raft 打开前按 committed journal 和各 native domain watermark
重建缺失的进程内状态；fresh writerlease 因而不会因持久 FSM 水位跳过旧 fence。无 pending tail 且 head/
各 native watermark 已对齐时只做一次 head 读取，避免逐条 bbolt 扫描；`Committed>Applied` tail 仍通过
`applyEntryTx` 修复并重新校验全部 domain watermark。真实同状态 Meta 重启回归见
[HashiCorp native restart](../docs/authority-hashicorp-native-restart-20261125.md)。

Authority 目录的共识引擎切换由 canonical `authority-migration.json` 门禁：清单绑定源 marker、稳定 cut（含 head hash）、cut digest 与目的 engine，数据库还必须带 `authority-migration-v1/applied` stamp；没有清单返回 `ErrMigrationRequired`，数据库未转换返回 `ErrMigrationPending`，cut/stamp 不符返回 `ErrMigrationMismatch`，满足后才原子替换 `authority-engine.json`。Plan/Execute、目标校验和 engine gate 均拒绝 `Pending` 或 `Last!=Committed!=Applied` 的不稳定 cut。HashiCorp runtime 可作为目的 engine 打开独立 `hashicorp/` 状态；`ExecuteAuthorityMigration` 以独立 destination staging 生成 authority DB/stamp，fresh bootstrap 仅允许 singleton static group，2+ 成员必须先有逐成员 durable target state；`RollbackAuthorityMigration` 保留原目录并 quarantine destination，但两者不自动复制 native domain 或 weighted `raft/` journal，回归测试固定 sibling native files 原样保留。Linux 下另有显式 opt-in 的 netns/veth 多数派测试，默认不启用且只证明同机隔离。见[迁移清单](../docs/authority-migration-manifest-20261124.md)。

HashiCorp target-member manifest 是与 Authority migration ID 绑定的版本化静态成员/身份描述，包含 cluster/group/generation/epoch、
NodeID/地址/PeerNodeID/incarnation 和 TLS leaf fingerprint，并以 canonical digest 固定成员集合；它是 operator materialization
的输入，不能替代每节点 durable Raft WAL、bootstrap marker、snapshot 或应用历史。见 [target manifest](../docs/authority-hashicorp-target-manifest-20261125.md)。

`InspectHashiCorpTargetState`/`ValidateHashiCorpTargetState` 在 Authority 侧对已 materialized 的每个目标成员做只读 identity、静态 voter digest、completed bootstrap marker、`raft.db`、snapshot tree 和有界 SHA-256 inventory 校验；它不导入、修复或启动 HashiCorp Raft，2+ fresh bootstrap 仍由启动门禁拒绝。见 [target state inventory](../docs/authority-hashicorp-state-inventory-20261125.md)。

`MaterializeHashiCorpTargetState` 可把已通过 inventory 的 per-node HashiCorp 状态复制到新的目标目录：逐成员 staging、文件/目录 fsync、源摘要复核和独立 rename；`QuarantineHashiCorpTargetState` 可在部分发布后逐成员校验并隔离。两者不生成/转换 WAL、不启动节点，也不宣称跨目录原子性或跨主机迁移资格。见 [state materialization](../docs/authority-hashicorp-state-materialization-20261125.md)。

`ExecuteHashiCorpTargetStateMigration` 是更高层但仍离线的显式 transfer wrapper：重新加载 canonical target manifest/source inventory，复核源目录后调用 materializer，逐成员复核目标并以 NOREPLACE atomic link 发布 destination inventory；`RollbackHashiCorpTargetStateMigration` 按该 inventory 校验仍存在的成员并调用 quarantine，缺失成员可重试补齐。它保留 inventory 证据，不把逐目录 rename 冒充跨目录事务，也不修改 `ExecuteAuthorityMigration`、复制 native 或导入/转换 WAL。见 [state transfer](../docs/authority-hashicorp-state-transfer-20261125.md)。

公开 `PlanAuthorityMigrationTo(directory, EngineID, now)` 固定当前 engine version 后复用同一
stable-cut、engine marker 和 canonical manifest 规划门禁，内部 consensus 类型不暴露给 operator。

MigrationCut 的 `Last/Committed/Applied` 与 `head_hash` 绑定严格互相约束：空 cut 不带 hash，非空 cut 必须带完整 64 位小写 hash；迁移 ID 和 source digest 在此门禁后才可接受，避免只绑定水位而遗漏 journal 前缀。

`cmd/cluster/native_migration.go` 是独立的 operator-owned 停机层：它只复制调用方指定的普通 native 文件，要求 `Last==Committed==Applied` 的稳定 Authority cut，按源 owner lock、canonical manifest、SHA-256/size/mode、fresh sibling staging 和 quarantine phase 提供可审计证据。`PlanNativeMigrationFromAuthority` 还通过 `authority.LoadAuthorityMigrationManifest` 逐字段绑定 source cut、SourceDigest 与 destination engine；只提供十六进制形状的 digest 不能绕过该入口。它不依赖 namespace/placement/writerlease 业务包，不能把文件摘要当作 Authority/FSM 逻辑快照或生产切换授权。

`ValidateMigrationBundle` 是切换前只读 preflight：重新检查 Authority source/destination 的 marker、stable cut、stamp 和目标文件，以及 native source/target 清单、phase 和 SHA-256，要求两套目标绑定同一 canonical cut。HashiCorp rollout 通过 `ValidateMigrationBundleWithHashiCorpTarget` 额外加载 canonical target manifest/inventory，逐成员重算 identity、bootstrap marker、raft.db、snapshots 与 SHA-256，并把 target migration ID/digest 绑定到 durable rollout state；CLI 的目录 map 也要求 canonical JSON。它不执行 stop/fence、配置切换、WAL 导入或跨目录原子发布；生产 target-before-write 与旧 writer 隔离仍由外部 operator 证明。详见 [rollout target preflight](../docs/authority-rollout-target-preflight-20261125.md)。

`cmd/cluster/migration_rollout.go` 在该 preflight 之上提供 operator-owned durable rollout：状态文件通过
`utils.LockState` 和 temp/fsync/rename/dir-sync 持久化 `prepared`、`stopping`、`fencing`、`starting`、
`target_confirming`、`serving` 与 rollback 阶段，外部 argv 命令按同一 rollout ID 重试。target confirm 必须
返回 canonical proof（Authority/native migration ID、目标 engine/version、target identity、
`accepted_writes=0`），通过后再次 preflight 才进入 serving；rollback 也必须返回目标未 serving且零写入的
canonical proof，并逐目录核对 manifest ID；`rollback_in_progress` 在进程重启后的 `Step` 中会重放 proof
并补齐尚未完成的 quarantine，只有两个目录都完成才写入 `rolled_back`。它不使用进程内 mutex，不宣称跨目录
原子回滚、跨物理机网络或掉电保证。

compactfs 提供 FUSE、NBD 与应用内 afero 三种导出，共用同一个文件内容引擎；编码算法可以放入独立
worker。目录导航见[代码索引](directories.md)，运行顺序见[核心流程](flows.md)。

`fs/cluster/files` 的全局 `sync` 与 `Quiesce` 共用短锁 mutation barrier：排空已准入写入后，在不持 `Server.mu` 的逐文件与 FS Sync 期间拒绝新 mutation；取消或失败撤销 barrier，只读查询继续。见[全局同步边界](../docs/server-global-sync-barrier-20261124.md)。

`setxattr`/`removexattr` 同样使用短锁准入：会话、活动 direct lease 探测和 mutation pin 完成后，属性事务在 `Server.mu` 外由 namespace 的 `mutationMu` 原子提交。见[xattr 锁边界](../docs/server-xattr-lock-boundary-20261124.md)。

`block.geometry` 的几何校验与首记录提交也在短锁准入（可写请求带 mutation pin）后于 `Server.mu` 外执行，末尾 `SyncMetadata` 的 orphan 收割和 bbolt fsync 不再串行阻塞同 namespace 准入；只读请求保留既有 barrier 豁免。记录按 inode 生成固定字节，提交后同步失败的重试幂等。见[block.geometry 锁边界](../docs/server-block-geometry-lock-boundary-20261124.md)。

`link` 同样使用短锁准入：会话、活动 direct lease 探测和 mutation pin 完成后，dentry、Nlink 与 inode/目录时间戳由 `meta.Namespace.Link` 的 `mutationMu` 在 `Server.mu` 外原子提交，Quiesce/全局同步排空已准入 link。见[link 锁边界](../docs/server-link-lock-boundary-20261124.md)。

`open` 使用 `pendingHandles` 短锁预算准入，真实 `OpenData` 在 `Server.mu` 外执行，发布前复核 session epoch/closing；空闲缓存关闭以 `retiring` 标记并在锁外 `CloseLocal`，namespace mutation 对 retiring 目标返回 `EAGAIN`，避免与文件锁形成反向等待。见[open 锁边界](../docs/server-open-lock-boundary-20261124.md)。

Authority 另有 engine-neutral、版本化命令 envelope：reader 严格接受新版和既有 raw Entry JSON，weighted writer 继续输出完全相同的 legacy 命令字节。快照 journal 仍只认 raw Entry，不能混用命令 envelope。见[命令 codec](../docs/authority-command-codec-20261124.md)。

Authority 的快照核心现在先构造无 consensus metadata 的内存 `AuthoritySnapshotImage`，并有独立 `CPFSAIM1` v1 codec；weighted flat `CPFSAUS1` v2 只是注入 Raft generation/index/term/commit/applied 与 source 身份的适配器，不嵌入 neutral envelope。capture 单次扫描 journal 同时保留 raw entries 和 framed stream，neutral/weighted 分层校验 domain 与 watermark，v1 CPFSAUS1 保留独立读取路径。完整字节 golden、restore/base-install 语义和内存/迁移边界见[快照 image](../docs/authority-snapshot-image-20261124.md)。

Authority 根目录另有 canonical `authority-engine.json`，把 `authority.db` 绑定到显式 `weighted-raft/v1`、`paired-authority/v1` 或 opt-in 的 `hashicorp-raft/v1`。Open、snapshot base、offline restore 与 replica restore 在创建/替换数据库前统一校验 marker、旧 bbolt persisted engine、目录所有者及普通文件边界；HashiCorp `EnsureIdentity` 反向拒绝 Authority 状态。HashiCorp Authority 通过 `StartHashiCorpRaft` 接入同一 FSM、静态成员和 mTLS transport；Meta/Auth 的 cluster JSON 与显式 TOML/CLI override 都先完整校验并加载 TLS pin，再选择对应启动路径，默认仍 weighted。native domain copy 和生产 rollout 尚未接线；独立 migration executor/rollback 仅生成并 quarantine Authority destination，不替代这些步骤。完整兼容、子进程 crash/竞争和未完成边界见[HashiCorp 运行时](../docs/authority-hashicorp-engine-20261124.md)。

`cmd/auth` 的 Linux opt-in `TestAuthHashiCorpStartupFailover` 进一步从真实 `AuthServer.Run` 验证该组装：三个节点使用真实 TCP/mTLS HashiCorp transport，首条 seed 与 namespace 管理提交经过 native Auth，停止 leader 后重选，失去多数派时 health/RPC 拒绝，旧节点恢复后读取同一 catalog。该 gate 仍是同机证据，不能替代跨物理机网络分区或掉电测试。

`cmd/server` 的 Linux opt-in `TestMetaHashiCorpStartupFailover` 复用真实 Gateway/Auth/Data 组装和三份 `MetaServer.Run`，用独立 TCP/mTLS HashiCorp 成员验证 namespace/placement 文件提交、leader 停止后的重选、失去多数派时 mutation 在会话或提交前拒绝，以及旧节点重启后的读回。它只覆盖同机 loopback 命令层接线；生产切换仍要求 operator-owned native domain migration、真实端口/跨物理机隔离和掉电演练。

`cmd/server` 的真实进程网络回归夹具 `metaPartitionRelay` 在 backend 拨号期间不持有其控制锁，阻断/关闭可立即打断新连接并在拨号返回后复核状态；回归见 `meta_partition_relay_test.go`。这是测试夹具的控制面优化，不把 loopback relay 扩展为跨机或内核网络分区证据。

`cmd/auth` 的 opt-in `TestAuthHashiCorpNetworkIsolationNetNS` 通过三个真实 AuthServer 子进程和自有 bridge/veth 验证 follower 隔离、多数派提交、无多数派拒写、替代选主和旧 state 的精确 Authority watermark 追赶；它只属于同宿主 Linux 网络证据，详见 [Auth netns gate](../docs/auth-hashicorp-netns-20261126.md)。

`cmd/server/hashicorp_network_netns_linux_test.go` 提供显式 opt-in 的产品层 Linux
network namespace gate：三份真实 Meta 进程各在独立 veth/bridge namespace 中运行，三份 Data
进程通过 bridge 地址向 Meta 回连，测试实际拉低 veth 验证 HashiCorp mTLS 的多数派提交、追赶、
无多数派拒写、替代选主与同 state 重开。该gate还暂停已经RF3 publish、尚未commit mapping的writer，
隔离旧leader并SIGKILL，在replacement真正Files health后取一次fresh durable List：旧Expires前
Fence/Epoch前进、旧record消失、同inode/range新writer立即提交读回，再重开旧state追赶。
Authority.Active可以早于activation FenceAll/Files publication，不能把它当Files就绪。
旧token在replacement handle上的ESTALE不单独证明native Validate；正常纯Go和实际race产品+harness通过，
跳过后续activation FenceAll的隔离负控失败。它是同机内核网络证据，不能代替跨物理机网络或掉电验证；
详见 [暂停writer回归](../docs/hashicorp-paused-writer-netns-20261126.md)。

`TestMetaHashiCorpNetworkIsolationRealProcess` 把每个 Meta 的 HashiCorp mTLS static member address 指向独立的
owned relay，Meta HTTP endpoint 保持直连作为控制面。独立产品进程覆盖单 follower Raft relay 隔离、多数派提交、
追赶、双 peer relay 丢失后的 active/mutation 门禁、旧 leader 终止后的替代选主，以及同 state/relay 重开旧 Meta
后的 native domain 重建与 tail 追赶；它只证明同机 transport relay，
不覆盖 Meta/Auth native domain 停机迁移、跨物理机网络或掉电。

Authority 另有 `RaftFSMHooks()`，把同一应用日志接到 `utils/hashicorpraft` 的 Apply/Capture/Restore：命令复用 canonical codec 与 weighted 相同的 epoch/hash 校验，`authority.db` 的 `authority-raft-fsm-v1` 水位与 applied-prefix 同事务推进，同 index 同内容幂等、换内容 fail closed；Capture 输出 `CPFSAIM1`，Restore 先恢复 native participant 再单事务替换 cut 并要求 index 不回退。该适配已由显式 `StartHashiCorpRaft` API 接线，并由 Meta/Auth 的 cluster JSON/TOML/CLI 组装调用；默认启动仍 weighted，native domain copy 和生产 rollout 尚未完成。设计、测试与缺口见[Authority FSM](../docs/authority-fsm-20261124.md)及[HashiCorp 运行时](../docs/authority-hashicorp-engine-20261124.md)。

## 主要 Go 包依赖

下图的箭头表示生产代码的导入方向，命令只画主要入口，省略部分命令和辅助依赖。worker 与 core 的运行时
交互经注入的 codec 接口完成，不等于 core 导入 worker。

```mermaid
flowchart TD
    MAIN[main.go] --> CMD[cmd]
    CMD --> STORAGE[cmd/storage]
    CMD --> CONF[conf]
    CMD --> MOUNT[cmd/mount]
    CMD --> SETUP[cmd/setup]
    CMD --> BLOCKCMD[cmd/blk]
    CMD --> SERVER[cmd/server]
    CMD --> AUTH[cmd/auth]
    CMD --> GW[cmd/gw]
    MOUNT --> STORAGE
    SETUP --> STORAGE
    BLOCKCMD --> STORAGE
    SERVER --> STORAGE
    MOUNT --> AUTOMOUNT[cmd/automount]
    SETUP --> AUTOMOUNT
    SERVICE[cmd/service] --> AUTOMOUNT
    SERVER --> CLUSTERCLI[cmd/cluster]
    AUTH --> CLUSTERCLI
    GW --> CLUSTERCLI
    CLUSTERCLI --> CONF
    STORAGE --> CONF
    CONF --> UTILS
    STORAGE --> FUSE[export/fuse]
    BLOCKCMD --> BLK[export/blk]
    STORAGE --> OPTION[fs/option]
    STORAGE --> STAT[fs/stat]
    CONTROL[cmd/control] --> STAT
    STAT --> CORE
    STORAGE --> WORKER[codec/worker]
    STORAGE --> FILES[fs/cluster/files]
    SERVER --> PLACEMENT[fs/cluster/placement]
    AUTH --> AUTHSTATE[fs/cluster/auth]
    GW --> GATEWAY[fs/cluster/gateway]
    CLUSTERCLI --> GATEWAY[fs/cluster/gateway]
    SERVER --> AUTHORITY[fs/cluster/authority]
    SERVER --> REPLICA[fs/replica]
    REPLICA --> META
    REPLICA --> AUTHORITY
    SERVER --> BACKUP[fs/cluster/backup]
    AUTHSTATE --> CLUSTER
    AUTHSTATE --> NAMESPACE[fs/namespace]
    CLUSTER --> NAMESPACE
    GATEWAY --> UTILS
    AUTHORITY --> CLUSTER
    AUTHORITY --> RAFT[utils/raft]
    CLUSTERCLI --> RAFT
    RAFT --> UTILS
    BACKUP --> META
    BACKUP --> AUTHORITY
    BACKUP --> REPLICA
    BACKUP --> NAMESPACE
    BACKUP --> PLACEMENT
    FILES --> CORE
    FILES --> CLUSTER[fs/cluster]
    PLACEMENT --> DATA[fs/cluster/data]
    DATA --> BACKEND
    DATA --> CHUNK
    FUSE --> CORE[fs/core]
    BLK --> CORE
    AFERO[export/afero] --> CORE
    AFERO --> META[fs/meta]
    CORE --> META[fs/meta]
    CORE --> OPTION
    OPTION --> META
    OPTION --> CHUNK[fs/chunk]
    OPTION --> CACHE[fs/cache]
    OPTION --> WRITER[fs/cache/writer]
    CORE --> FORMAT[fs/format]
    CORE --> QUOTA[fs/quota]
    CORE --> CHUNK[fs/chunk]
    CORE --> READER[fs/cache/reader]
    CORE --> WRITER[fs/cache/writer]
    QUOTA --> META
    QUOTA --> CHUNK
    META --> CHUNK
    META --> BACKEND
    META --> FORMAT
    META --> NAMESPACE
    READER --> CHUNK
    WRITER --> CHUNK
    CHUNK --> CACHE[fs/cache]
    CHUNK --> BACKEND[fs/backend]
    BACKEND --> CACHE
    CHUNK --> CODEC[codec]
    WORKER --> CODEC
    CODEC --> ENCODER[codec/encoder]
    CODEC --> DECODER[codec/decoder]
    BACKEND --> UTILS[utils]
    META --> UTILS
    WRITER --> UTILS
    CORE --> UTILS
    subgraph DISTRIBUTED["fs/cluster：基础包与独立业务子包"]
        CLUSTER
        AUTHSTATE
        AUTHORITY
        PLACEMENT
        FILES
        BACKUP
        DATA
        GATEWAY
    end
```

- `fs/cluster` 父包直接实现身份、RPC、STS、Registry和持久门禁；各业务子包导入这些基础原语，父包不导入子包。`authority`是Meta/Auth共同应用日志与准入的适配层，`placement`是命名空间内容索引和DataVolume RF3路由表，`files`是远程文件语义入口；`meta`、`replica`、`utils/raft`和`codec/cluster`继续各自独立。
- 根`cmd`只做全局解析与真实命令注册。每个顶层命令有自己的包和实际Init/Run，别名复用原命令；命令包之间不互相导入。`cmd/server`拥有Meta/Data/Compute及维护生命周期，`cmd/auth`拥有账号服务与管理，`cmd/gw`拥有对等网关；其他命令见[目录索引](directories.md)。
- 顶级`conf`拥有路径、URL、全局参数与分层配置，生产代码不依赖cmd。`cmd/config`只实现CLI的config命令，与公共配置实现分开。
- `cmd/storage`只提供共享Profile、backend、本地bbolt/Pebble/native、缓存和codec构造；`cmd/cluster`只提供共享HTTP/WS生命周期、发现注册和Raft材料组装。`cmd/automount`实现跨mount/setup/service复用的crontab管理，`cmd/control`实现挂载控制接口客户端。这些组件包不注册命令，也不依赖具体命令包。
- `fs/stat` 实现 Unix socket/HTTP/pprof 服务，通过 Source 借用 core 的统计、日志和同步；依赖单向为 stat→core，core 不导入诊断服务或 HTTP。CLI 的本地 Export 显式启动并拥有服务，SDK 自行 Listen/Close；FUSE Mount 只挂载，NBD/Afero 不隐式监听。`cmd/server` 另外拥有完全独立的显式回环进程 pprof listener；它只服务 Go runtime 剖面，不读取 core，也不进入 `/healthz`、Gateway 或角色业务 mux。
- 嵌入应用自行组装 core，再注入 `export/afero`；无需通过 cmd、挂载或启动 daemon，适配器不拥有传入的引擎。
- `fs/option` 定义 Config/ReadConfig/MetadataBackupConfig 和公共 With*，不依赖 core 或导出包；core 保留配置类型别名，New 按顺序应用选项后统一校验。CLI mount/blk 同样使用这些选项，应用切换导出时复用存储配置。
- `fs/core.Access` / `DataFile` 是三种 export 共用的文件语义边界，不要求启动诊断或实现 FUSE 专属计数；本地 `*FileSystem` / `*File` 实现它。FUSE 构造时发现并保存可选 RecordFuseMetadata 观察器，远程 Client 无须空方法。命名空间、块几何与同步操作都通过文件入口，不向导出泄漏 Engine 事务。`ReadResult` 明确持有缓冲/FD 直到 Done；core 不引入 go-fuse 或 NBD。
- `core.StatFSProvider` 是独立于 Access 的可选容量接口。共享 Config.StatFSMode / WithStatFSMode 和 --statfs-mode（storage / block.storage 的 statfs_mode）默认 logical：有 quota 显示独立额度，否则总量为逻辑用量加物理空闲，容量未知则只报已知用量/零可用；单位 1 字节、inode 容量未知。physical 不受 quota 遮盖，以 4096 字节单位显示物理池。Linux 与 macOS 的 Local 按各自分配单位采样，Prefix 转发，RAID0 按文件系统 ID 去重；物理空间包含其他使用者，不承诺压缩后的可写量，真实错误传递。FUSE 映射 Statfs：Bsize 为 4096 的首选 I/O 粒度，Frsize 为 core 的容量统计单位，Blocks/free 依 Frsize 计数；避免 glibc posix_fallocate 因 logical Bsize=1 逐字节模拟。Afero SDK 查询 core，远程尚无容量 RPC；NBD 仍使用持久卷几何。显示模式不改变格式、准入或确认边界。
- `fs/meta` 管理 inode/目录/chunk 引用；`fs/quota` 不反向依赖 core。
- Meta 服务的常规客户端优先 direct，仍组装完整 core 并保留数据 body/转发及对象校验路径；不能将包级元数据隔离等同于运行时 metadata-only。服务锁、完整版本计算和一致性往返的当前限制及后续分步边界见[高性能元数据设计](../docs/metadata-design.md)。
- FUSE 客户端是挂载进程：应用 → Linux VFS/FUSE → export/fuse → core.Access；本地 Access 为 core.FileSystem，集群 Access 为 files.Client。Linux 默认通过 `/dev/fuse` 挂载；显式 `--fuse-kernel=cpfs` 才选择外部兼容模块的 `/dev/cpfs` 与 `cpfs` 类型，标准 FUSE 设备和语义保持可用。远端默认严格查询、内核TTL=0；显式 option.RemoteConfig.MetadataCache 在files.Client内保存有界属性/Lookup/目录页并消费认证失效，随导出cancel/join关闭，允许TTL内陈旧。Meta的Namespace索引仍是权威状态，本地FUSE直接查询它及有序RAM目录；默认PLUS逐emit取得新属性，AUTO仅显式开启。见[客户端缓存](../docs/metadata-client-cache.md)。
- 本地CLI持writer锁且无history/staging/direct时，默认kernel_metadata_cache启用独占内核元数据缓存；SDK须显式保证唯一修改入口。修改前属性专用通知推进内核版本，epoch重叠属性回复TTL0，不等待DB/磁盘或远端ACK；协议7.28起缓存目录页，由mtime/i_version失效。其他组合保留原TTL，不提供跨导出/分布式内核失效。见[本地缓存](../docs/metadata-kernel-cache.md)。
- 硬链接由完整 Dentries 表多对一指向共享 inode，Nlink 由索引派生，Parent/Name 只保留 canonical 名称；数据与属性发布不重写目录拓扑。Access.Link/Unlink/RenameEntry、FUSE ln、具体 Afero FS.Link 和 files 控制 RPC 共用事务边界，禁止目录或跨卷链接。逻辑 quota 按唯一 inode 计量，最后链接消失后有 owner 时保留持久 orphan 到最后关闭，没有 owner 才退休数据；备份/迁移保留链接表，文件历史按路径恢复新 inode。可选 `core.VersionedAccess` 另外以实际 dentry 的完整 accepted image+Nlink 计算 opaque token，在同一 namespace 事务中比较源和目标后条件替换/删除；`VersionedPathAccess` 再把 Afero 实际采样的 root-to-parent `DentryVersion` 一并核对，并通过 files 的可选 `entry_path_versioning` 能力提交。FUSE/NBD 不伪造 CAS。该 token 不增加持久 schema 字段、不是单调 revision，也不替代正文 backend sync 或 metadata fsync，见[条件命名发布](../docs/entry-version-cas.md)。
- socket/FIFO 由 meta.KindSocket / KindFIFO 保存零数据的节点元数据，经共享 Access 和既有 files 控制 RPC 创建/查询/管理，复制、历史与恢复保留相同约束。FUSE Mknod 只连接 Linux 内核的当前主机、同挂载视图 IPC；流量不进入 DataFile/chunk/HTTP 数据路径，元数据持久不等于恢复活端点。Afero 识别类型但拒绝数据打开，NBD 仍导出普通稀疏镜像；字符/块设备只保存类型/rdev，设备I/O由客户端内核处理；symlink的target由meta内联保存，不进入数据流。
- `replica.Engine` 适配 `meta.Engine` 与 `authority.Authority`，注册状态机并负责提交/屏障；`meta` 仅保留确定 edits、原子 Apply 和 native watermark，不依赖集群或共识。名称/opaque ID 的纯规则由 `fs/namespace` 直接共享。本地 core/option/export 不再传递引入 cluster、authority 或 Raft；迁移记录见[结构评审](../docs/structure-review-20261110.md)。
- `fs/meta/eventual.go` 提供显式 eventual 复制的 durable `MutationEvent` outbox、XXH3 摘要、按副本 ACK 游标和顺序/幂等 Apply；它通过 `PutMutationEvent` 允许调用方把事件和 namespace edits 放入同一 Engine 事务，不改变 strict/Raft `replica.Engine`。HomeWriter 已提供本地持久身份/事务/outbox/256 MiB 反压，`replica.EventualSender/Receiver` 提供独立 HMAC WS RPC 投递与持久 ACK。cmd/server 显式 eventual 模式拥有共享 namespace DB 的 Home、后台完整 peer 集合回收、可见序列采样和 /replicationz；typed MetadataReplicaServer 只接收复制，向 Gateway 注册固定 follower 服务。`eventual_snapshot.go` 提供整个 namespace DB 的同代数离线捕获/新目标安装，HomeEngine 包装单次准入，发布与持久完成分开返回；镜像不含 placement/Auth/Data；在线同代数恢复经持久offer、有界HMAC WS分块、稳定ReplicaStore安装与精确receipt ACK推进源游标。cmd单份spool owner仅在捕获时quiesce全部core，网络不持Home锁；ReplicaStore在稳定writer锁内恢复intent再Open，单次EXCHANGE保留旧库。follower RAM 文件服务和 Data manifest fanout仍分步接入，不能当成自动切主或完整 AP。
- `fs/replica.HomeEngine` 将 HomeWriter 适配为 Namespace Engine，本地 Sync 后才返回 Update，所有读写、Position、Snapshot 与 Close 共用准入；失败停止准入。构造成功才接管 base，Base 借给后台 outbox，先停止借用者再关引擎。Position 不是 Namespace RAM 发布证明。
- `fs/format` 只定义版本化卷结构；core 在创建时确保标记，meta 负责持久化和核对。
- 三类 cache 是独立包；父 `fs/cache` 不导入 reader/writer，因此图中没有缓存依赖环。
- `codec`、encoder、decoder、worker 的生产代码不依赖 `fs/`。算法库不拥有文件系统状态。
- 父包 `utils` 仅依赖标准库，不作为业务包反向导入入口。独立子包 `utils/raft` 以 bbolt/XXH3 实现通用加权协议和WAL，不导入 fs、codec、cmd；Authority 通过 opaque Apply/Call 适配。独立 `utils/raftstore` 与 `utils/hashicorpraft` 提供版本化 HashiCorp Raft 持久原语/静态成员适配器，同样不导入业务层；HashiCorp identity/snapshot 绑定 group/generation 与静态 voter 摘要，`SecureTransport` 用 mutual TLS 加成员证书钉住并在 hello 中比较 cluster/group/generation/epoch，Meta/Auth 的显式 cluster JSON 分支在启动前强制加载它，默认 engine 仍 weighted。

## 跨层契约

| 边界 | 契约 |
| --- | --- |
| 协议 → core | 将调用和状态码转换为共享文件语义，属性 TTL、splice、NBD 消息留在适配层 |
| option → core 初始化 | 配置只在启动前应用，不打开资源；调用方拥有注入资源，core 统一默认值、校验及卷格式核对，运行中不改分块策略 |
| afero → core | 一个适配器中按 inode 共享 core.File、句柄各有偏移；打开标志、路径错误和目录游标留在适配器 |
| stat → Source | 借用统计、日志和可取消Sync；服务拥有socket/listener/context，Close先停准入、取消并join请求，调用方之后才关闭引擎 |
| core → meta | 事务更新 inode 和 chunk 引用；后台替换必须比较预期引用，防止旧任务覆盖新数据 |
| core → format | chunk 大小、哈希和卷版本首次创建时固定；已有卷不一致或格式未知时拒绝打开 |
| core → writer | raw 文件发布完成后才可作为 staged 引用；pin 保护尚未完成后端确认的数据 |
| core → reader | 有界解码缓存、同块加载合并；返回内容不可被并发修改或提前复用 |
| chunk → codec | 编码结果报告真实格式/长度；保存格式决定后续解码，与当前板卡镜像无关 |
| chunk ref → decoder | 每个 chunk 保存实际 codec；注册表把 FPGA 名称规范化到标准 wire format，未知名称显式失败 |
| chunk → backend | 原始内容寻址，不可变对象原子发布；相同 hash 的并发写不能互相覆盖表示 |
| backend → 调用方 | Put 返回前消费输入；可选文件导入不支持时明确返回 ErrNotSupported |
| worker → 算法 | 版本与能力协商、请求大小/并发/超时有界；不会替文件系统确认 backend 持久化 |

## 持久状态与临时状态

| 状态 | 所在层与恢复依据 |
| --- | --- |
| 命名空间和引用 | `fs/meta` 的本地 bbolt B+tree 或 Pebble LSM，同时构建热路径内存索引 |
| 卷结构标记 | `format/volume` 元数据记录；固定版本、chunk 边界、哈希和 codec 注册表 |
| staged 原始块 | `<cache>/writeback`，与元数据实例绑定，按引用恢复 pin 和上传任务 |
| 已发布对象 | backend 中的 `chunks/xxh3-128/...` 不可变对象 |
| 编码 SSD 读缓存 | 可从 backend 重建，重启重新计量容量 |
| 解码内存、预取、可变缓冲 | 进程内有界状态；普通 Write 返回本身不构成持久化承诺 |
| 后台任务 | 内存中保存小型任务描述和磁盘引用，重启根据 staged 元数据重建 |

核心确认顺序为：原始缓存持久化 → staged 元数据 → backend 对象提交 →
条件替换元数据引用 → 元数据同步 → Unpin。clean raw 缓存继续服务读取，直到容量需要时淘汰。

当前完整性保证分布在写入哈希核验、codec 格式校验和核心加载长度检查中；
不能描述成所有读取（尤其 raw 范围读取）都重新计算整块 XXH3。

## 已实现范围与扩展点

- 2026-11-22 更新：Meta 已接通 pending-cut fresh native 安装、participant/writerlease 注册、最终打开后再 Start Raft；`utils/raft` 提供有界 InstallSnapshot primitive。placement 的双身份安装/participant restore 在私有 staging rebase `format/storage-identity`，跨身份 restore 以仅排除 identity 的完整逻辑 fingerprint 证明对象/引用/卷/marker 相等，并在 tail Apply 时保持 local identity。`VerifySnapshotRebase` 独立复核 source payload 与 final local candidate；journal v2 分开保存两者 Bytes/SHA256。运行中 InstallSnapshot 由 Authority 精确 sentinel 和 weighted Meta supervisor 受控重开 `Run`：关闭 listener/Raft/native/DB 后重新执行全部启动门禁，最多三次无进展；任一 cleanup close 失败转为普通 fatal error，不重开。真实三 Meta + 三 Data 产品子进程已验证追赶和恢复 follower 当选后的读回。该路径不是活动 Store hot swap；自动 WAL compaction 仍关闭，只有默认关闭的 admin-only `server raft compact-wal` 显式调用既有 safe gate。跨物理机/分区/掉电未验证。

- backend 当前实现为 Local、Memory、Afero、S3、Array 和 Prefix 视图；Afero 复用调用方的 Fs，同一 root 只使用一个写入实例，持久性依赖底层 Rename/Sync；AferoOptions 可选复用 fs/cache 的有界本地对象读缓存，默认关闭，实例命名空间隔离。S3 通过 AWS SDK v2 执行带校验的对象请求、条件不可变发布，并以 PutObject ETag + DeleteObject.IfMatch 释放 owner marker。可选 `ImmutableOwnerStore` 由 Memory、Linux Local、S3 和 Prefix 实现；Linux Local 在对象目录 flock 内比较 token 后删除，S3 条件删除需要 GetObject/DeleteObject 权限。Afero、非 Linux Local 或自定义叶缺少该能力时 Array 变更 fail closed。mount/blk/quota 共用 Local/S3/Array/Memory 选择，默认仍为 Local，自定义 Afero 由嵌入应用注入。
- Linux Local 对同一对象目录中已完成 link/rename 的发布使用 generation `SyncDir` barrier；文件/source `Sync`、原子发布和跨实例/跨进程持久性边界不变。该本地协调不构造分布式一致性，也不让等待中的目录项提前返回成功。目录缓存只表示祖先链曾完成同步，不是存在性：外部删除整棵成员树后 `AcquireOwner`/`put` 只在 `os.ErrNotExist` 时丢弃该条目、重建目录并重试一次，其它错误分类不变；见 [成员替换自愈](../docs/local-directory-cache-member-replacement-20261208.md)。
- 本地文件系统（包括 XFS）通过 Local 接入，多个独立目录通过 Array 聚合；setup/mount 不格式化文件系统。Runtime 先排空 core 再逆序关闭自己拥有的资源，注入资源由调用方释放。
- ArrayConfig 的 Local/S3/Memory 叶成员共用相同阵列算法；配置打开没有额外常驻连接需要关闭，SDK NewArray 借用调用方成员。布局指纹固定阵列 ID、成员 ID/顺序和几何，不包含叶类型；删除叶实现不改变对象格式或放置规则。
- 命令通过 WithMetadata 选择并由 core 管理 bbolt/Pebble/native。Engine 仍可扩展为其他事务引擎，自动备份要求引擎支持一致快照；backend 备份不提供分布式多写者协调。
- core 共享 Handle 维护 dirty/durable generation 与 backend 等级。成功 `File.Sync`、`Handle.Fsync` 或 `CommitExternal` 的 post-publish metadata barrier 会标记同一代；后续无新写入的 Close/Sync 复用确认，避免 `Sync(true)+Close` 重复 metadata/backend fsync。SetXattr、Link、Unlink、Rename 及 history mutation 只使受影响 inode 的 Handle 代际失效，不把无关 writer 标脏；初始句柄、失败同步、Write/SetAttr/Discard 和 external barrier 失败均保持未确认，跨共享 Handle 仍按同一代重试。
- 元数据事务、缓存clean淘汰和TRIM/删文件不直接回收物理对象。集群Data的显式GC单独捕获所有空间当前/历史/备份根，持publication freeze完成精确删除；单机Local/S3 backend没有同等集群GC流程。
- FPGA gzip 编码通过 SDK 适配；gzip 解码目前是 CPU 纯 Go 路径，含固定 Huffman 快速解码。
- 多算法 FPGA 依赖镜像与 SDK 能力，扩展构建用 `fpga_multialgo`；硬件细节不进入文件系统元数据接口。
- 新算法扩展 encoder/decoder 与 codec 注册，并按[卷格式](../docs/format.md)升级注册表；新 backend 扩展对象契约；新协议直接适配 core，避免增加重复存储引擎。
- 默认部署由 typed MetaServer/AuthServer 组装两个独立固定成员加权 Raft 组。未配置成员时加入自身；选举、提交与线性化读均需严格加权多数。Gateway 仅发现和转发，不能投票。Data RF3、远程 Compress、自动 repair/rebalance 已实现；Raft 在线物理 GC 尚未接入跨 leader 删除 fencing，拒绝启用。见[当前部署与区域拓扑](../docs/weighted-deployment.md)。
- 集群使用离线角色 AK/SK、WebSocket AUTH 和小型控制请求/响应 HMAC-SHA256，绑定 request ID/序号。Meta 发放目标隔离的 STS，Data/compute 本地验证范围和持久 epoch/incarnation，临时 SK 无签票权。bulk 以 XXH3-128 校验，明文可信网络不承诺保密；Gateway 不持签票密钥。
- Data 对象授权范围、receipt 序列化、响应证明和签名 header 由 `fs/cluster/data/auth.go` 统一定义，cmd 与 SDK 复用该规范，cmd 保留身份与 Issuer 策略。
- 标准 net/http 同端口提供 WebSocket 控制 RPC、HTTP stream 和签名 HEAD 探测；Nginx 管公网 TLS。direct 连接注册的 Data 内网/public入口，单入口 GET 直接完成同一响应/摘要校验，双入口继续竞速并在损坏后顺序重试；双入口写先探测再单次PUT；proxy 经 Gateway/Meta 的 /nodes。远程压缩按能力/队列/网络成本选择，失败回退 CPU，结果经完整验证后复用 chunk.Store。
- afero 已实现完整 Fs/File 方法及 io/fs.ReadDirFile，具体 FS 另提供硬链接 Link；实现afero.Symlinker和core.ResolvePath，不执行宿主权限检查，显式Chtimes支持atime/mtime并维护ctime，默认读取noatime。删除/覆盖打开目标的最后链接由共享 core 保留 orphan，目录 FD 通过可选 InodeRetainer 保留元数据；最后 close 才最终退休。
- `fs/cluster/files` 的共享文件 `refs` 只代表真实远端句柄；`getattr/file.stat` 在状态锁下按 `s.mu -> f.mu` 准入后以文件锁保护 Stat，不能把临时读计入句柄数。最后 Close/Release 和零引用清理等待已准入的 Stat，并保留对应的同步、失败传播与重试所有权。`file.close*` 在等 `f.mu` 时释放状态锁、响应 context，并在重试时复核 session epoch/handle/file。`session.close` 先短锁标记 closing/轮换 epoch，再在每会话 closeMu 下关闭 reference 与 handle；等 `f.mu` 时释放 `s.mu`、失败保留资源供重试，closing 会话拒绝新准入；`Quiesce` 用短锁 mutation barrier 排空已准入写入后逐文件 Sync，不再持 `s.mu` 等 `f.mu`。见[生命周期](../docs/server-stat-lifecycle-20261123.md)、[关闭等待](../docs/server-close-wait-cancellation-20261124.md)、[会话关闭](../docs/server-session-close-wait-20261124.md)与[Quiesce barrier](../docs/server-quiesce-barrier-20261124.md)。
- 同一文件服务进程内，兼容 HTTP 写计划会绑定 `sharedFile` 的本地代次，成功创建 direct 写 lease 后旧计划不能再发布或写入；被拒的未完成计划在表项仍匹配时回收。该代次不是跨 leader 的持久 fencing，后台写回元数据提交仍缺相应持久 admission，见[边界与回归](../docs/server-http-write-epoch-20261123.md)。
- 条件同 inode `rename_entry` 仍在最终元数据事务中核对源、目标和可选祖先版本，但只为不同 inode 的替换目标执行独立清理，避免重锁已持有的源文件锁；见[回归边界](../docs/server-rename-same-inode-20261123.md)。

`fs/cluster` 的 request MAC 对纯文本签票字段使用一次长度前缀 buffer，保持既有 HMAC 字节格式并减少认证分配；不改变 token、fencing、授权或确认边界。

集群 `fs/cluster/authority` 为 namespace 与 placement 提供统一应用 WAL，独立 `utils/raft` 的 WAL另存 term/vote/commit 与确定命令。多数派提交并完成本机 native Apply 后确认，weighted proposal 可在同一 gate 返回 completion proof，`replica.Engine` 调用 `meta.ApplyReplication` 在一次 native Update 内判断 marker 并应用确定 edits。失主或不确定结果后关闭旧会话并重建 core，不能将正常 Commit/Apply 短暂水位差当成失主。候选必须日志足够新，每 term 单票持久；配置哈希固定，优先级不改变 quorum。可选本机 snapshot 持久 opaque applied payload 与校验锚点，Authority `CPFSAUS1` 在共享 gate 内捕获全局前缀及所有 participant，并核对保留 journal head/domain watermarks 后恢复，随后从 S+1 重放；`PendingWeightedSnapshot`/`InspectLocalSnapshot` 可在 native 打开前取得同一校验 cut，Start 默认自动安装 Authority restore callback。v2 cut 可由 `InstallSnapshotBase` 重建不同 NodeID 的 inactive Authority bbolt，只接受相同的已提交前缀；旧 inode 硬链 backup、目录 Sync、临时新库原子 rename、再 Sync，ahead/分叉 fail closed。`MetaServer.Run` 对已通过 Raft durable anchor/hard state 与 `InspectSnapshotForConfig` 完整验证、但本机 journal 不可验证的 pending cut 执行关闭、base install、重开与精确 cut 校验，再装 fresh native 和 Start tail。核心把同一持久 applied snapshot 以有界 chunk 安装给落后 follower；若运行中 restore 仅因本地 journal 不覆盖 base 失败，独立 payload 校验与安全前缀分类成功时返回 `ErrSnapshotRestartRequired`，外层关闭全部资源并在同进程重开完整 `MetaServer.Run`，重新执行 listener、pending/base/native install、注册和 tail replay。重试仅接受 typed sentinel，最多三次无进展；任一 runtime/Authority/HTTP/transport close 失败时返回普通 fatal error，不使用可能仍被旧 handle 持有的资源重开。快照本身不裁剪 WAL；默认关闭的 admin-only `authority.raft.compact-wal` 可显式调用 `CompactRaftWAL` 的 leader/read-barrier/domain-watermark/verified-proof 门禁，启动、恢复和 snapshot 创建不会自动调用。该路径不是活动 Store hot swap。快照不授权投票，也不能凭丢失的自身权重恢复投票。

元数据备份由 core 保护快照 raw pin 并上传本地依赖，meta 负责 bbolt 一致镜像、SHA-256、保留策略和恢复校验。cmd 提供离线 backup/compact/rebuild 与进程所有权锁，活动索引仍在本地，备份不提供远程多写协调。

集群协调备份由 `fs/cluster/backup` 独立实现：Meta先quiesce文件入口并排空backend，持久登记本次对象保护根，再在统一authority gate内捕获三库同序号镜像；上传到独立 Local/S3 发生在屏障释放后，manifest 最后发布。离线恢复只发布全新目录，校验镜像、Data 副本身份和对象内容，生成新的 authority incarnation/epoch。停止并隔离原投票组后，通过 `server raft-init --journal` 将全部 commit/abort 历史及离线清理 suffix 生成新组，空 native DB 重放后完成新 quorum 屏障和 Data gate ACK 才能服务。

内容分块位于 fs/chunk，保持 core 的固定 raw 窗口寻址、缓存聚合和异步队列不变。元数据 inline manifest 描述有序 CDC 叶子，core 不感知子块编码；quota/备份恢复展开叶子引用。窗口大小、分块策略与上下限由 fs/format v2 固化。

公共选项覆盖 chunk Store/算法、分块、缓存、队列、重试、配额、备份及同步策略；协议专属参数保留在导出的 Options/Config。共享 SyncBackend 是持久化下限，Afero/blk 的局部 false 不能降低到 local。选项与导出覆盖表见 [fs/option](../fs/option/README.md)。

Namespace 创建通过 `fs/meta/create.go` 预编码独立事务，避免通用 manifest 差分和已有 inode 读取；新 dentry、新/父 inode 和 allocator 仍原子提交，持久 allocator 只前进。`CreateSized` 把普通文件的初始 non-zero Size 放进同一条 create 记录，未写区间仍是无 chunk 的空洞；core `CreateFile` 不再追加第二次 size `Modify`。`CreateSizedAdmitted` 在 mutation 串行内、RAM/名字发布前执行 quota reservation，事务失败由 `AbortCreate` 释放，成功后才 `CommitCreate`；`quotaSync` 阻止完整 `Reconcile` 跨越 admission/publication。异步队列、RAM 发布与同步边界保持，见[创建事务](../docs/metadata-create.md)和[小写延迟归因](../docs/multiwriter-smallwrite-write-profile.md)。

`fs/meta/pebble` 是独立实验 Store：I/D 分离、snapshot 读取、串行 indexed batch 原子修改，不加载全库；未接入当前 chunk/quota/backup/导出依赖。当前默认 bbolt 不变，原型不能被标记为生产元数据切换。

`fs/meta.Open(Options)` 另提供可复用的生产 bbolt/Pebble/native bucket 引擎，共用现有 Namespace、schema v7、chunk/quota/format。Pebble 原生目录与 bbolt 文件相互转换为统一的二进制 bbolt 交换镜像，Import/Migrate 先构建并校验私有目标库，再原子发布。此实现保留 Namespace 全量 RAM 索引，不等同于上述按需查询原型；公共选项 WithMetadata 在 core.New 打开数据库，Close 在 workers/备份后关闭；注入 Namespace 保留调用方所有权。CLI mount/blk、format/quota 和维护命令已接入同一组选项。

Namespace 的可选 `change.go` journal 只在完整成功 RAM 发布后记录有界 inode/dentry invalidation，带运行期 incarnation/generation/sequence；点属性与目录页可原子携带该 cursor。Namespace默认关闭，Meta服务开启1024笔；journal本身不创建goroutine，不等待订阅ACK。files认证长轮询和显式客户端缓存已消费该记录，RESET后清空重取；完整core pending事件和跨导出/远端内核通知尚未实现，不替代authority Gate、复制序号或fsync。契约见[metadata-changes](../docs/metadata-changes.md)和[客户端缓存](../docs/metadata-client-cache.md)。

对象阵列由 fs/backend.Array 包装 Local/S3/Memory，实现同一 Backend 契约；cmd 通过 ArrayConfig 打开，fs/option.WithChunks 供三个导出注入。ID、成员顺序和几何固化于成员 superblock 及元数据扩展键；不引入协议专属 RAID 状态。Put/PutImmutable/Delete/Repair 使用主成员既有 parts 空间中的条件 per-object 锁协调独立进程，不改提交格式；并发可变修改返回 ErrArrayBusy，锁残留按 fail-closed 处理。配置成员命名空间不得相同或嵌套，Memory 只用于测试。

历史记录位于现有 meta Engine 的扩展 bucket，引用不可变 backend chunk；增量对象也按内容寻址并共享，不进入 Namespace 全量索引。镜像交换和备份包含历史及其独占引用。RestoreEntry 以新 inode 原子发布，调用方必须管理导出生命周期。

可选 HistoryConfig 由 core 的固定条带锁保护，三种 export 共享 preimage 语义。Mode=backend 时每次 Write 远端确认；journal 时增量先入原 raw cache 下的有界日志，fsync 确认本地，checkpoint 将打包对象及版本提交远端。默认 nil 保留异步路径。离线 RestoreVersion 校验对象和配额，以新 inode 发布并保留 original-inode provenance，blk 用它验证卷几何。

历史维护命令在 writer 所有权锁内运行。backend 模式 list/show/status/prune 只读取 native DB；journal 模式先经 core 回放、提交本地日志，需要 backend 和 Namespace；checkpoint/restore 复用 core 配置，禁止新库隐式初始化，使用 CPU codec 并关闭自动备份。

集群运行依赖：三个 export → core.Access（files.Client）→ Meta 控制与 Data/compute HTTP。服务端 files.Server 复用 core；replica.Engine → authority → cluster 提供同步权威，placement 以共享 WAL 提交位置索引。core 不导入具体网络导出。协调备份在一个 barrier 捕获 namespace、placement、authority，Gateway 仅反代。

独立Auth包 `fs/cluster/auth` 的 `VerifyCredentials` 对常见小 grant 避免临时 map，仍完整执行 token MAC、过期、代数与节点 scope 校验；以bbolt类型化表保存namespace、credential和revocation，事务成功后发布不可变内存快照，JSON只用于首次bootstrap/旧代数库迁移。它通过受认证RPC为Meta查询调用方身份、签发已批准的精确Grant；`files` 接收 context-aware Issuer 和认证回调。Data HTTP 的成功 `VerifyRequest` 将派生 response secret 绑定在同一请求上下文并把 claims 直接交给 revocation 检查，未验证的独立响应调用仍回退到完整 `VerifyCredentials`；这不形成跨请求缓存或 TTL 授权。Auth 不进行文件布局/版本决策，远程签发失败不本地回退。代数以显式配置和独占持久状态前进，不接受 RPC 调用方任意提升。

`fs/cluster/gateway` 提供对等 Join 与有界反熵，所有网关交换成员与原始过期时间的服务租约。转发按 service owner 到目标网关再到本机服务，HTTP stream/WS 不经过 Auth；hop 上限防循环，失败不重放修改。只路由 Meta 已声明的 leader/epoch，不参与选主，管理 API 默认面向可信内网，可配置共享 mesh key。

当前多机运行图见[部署架构](../docs/gateway-auth.md)，可选用户隔离见[命名空间](../docs/namespace-multiuser.md)。Identity/Principal绑定NamespaceID，Meta认证后选择独立core与文件服务；metadata和placement共用物理库但分别对bucket/key加空间前缀，仍共用namespace/placement两域WAL。Data descriptor/ObjectID、STS、Compute Job和签收回执绑定空间，默认空间保留v1布局。协调备份v2用三镜像及完整空间清单；v3单scope恢复以当前全库为基底只替换目标空间、保留WAL并追加确定恢复记录。独立Auth账号DB及其HA状态另行备份。

资源调整基础：core.SetResourceLimits在组装方Quiesce后更新quota和三类缓存上限，raw缩容保留所有pin，允许暂时used超过新capacity并反压新增直至排空；后台chunk任务通过fs/option.WithChunkAdmission共用预算，内存与不可变文件入口均对整个任务及其CDC叶子只持一个许可。Auth的namespace权重用于分配剩余缓存，显式预留先扣除并检查溢出；raw按全局writeback-bytes与disk预算比例分配，启用时每个scope至少容纳一个chunk。namespace控制并发与worker上限受进程共享总预算限制。三种export继续只复用core，不实现各自调度。

Data维护基础已实现：placement按稳定容量/权重选择副本，Repair/Rebalance复制完整表示、验durable receipt并CAS发布，旧实体交给GC。GC需要完整当前/历史/备份根与全程publication freeze，按分页和对象/字节/时间预算执行；data持久inventory/保护租约及精确签名stat/delete，删除在epoch与revocation Guard内完成。

Data/Compute的epoch/revocation Guard覆盖完整HTTP请求与响应Flush，Data处理期限默认两分钟，兼容Meta文件stream取票据与计划的较早期限；取消回调以连接deadline唤醒阻塞I/O并在清除deadline前join。cmd的cluster_http_lifecycle仅组装服务生命周期：BaseContext绑定服务ctx，停止时原子关闭admission并取消请求，Shutdown超时Close后仍等待全部已登记handler退出，再关闭inventory、codec和状态锁，不把网络关闭当作资源使用结束。

Auth 使用独立加权 Raft 组，首条日志保存完整 typed seed；退休凭据、撤销记录和资源策略能从全日志恢复。共识 GroupID/Generation/Term 与 STS signing epoch/incarnation 分开；普通选举不改变签票代数，严格灾备才推进。网关记住已见 generation/term floor，仅路由当前 leader；物理服务路径允许固定成员复制。见[Auth Raft](../docs/weighted-auth.md)。

Auth管理与撤销：在线namespace/key管理由admin授权，Meta从Auth持久catalog创建scope并在共享资源预算内调度。用户STS绑定OriginAK/revision；撤销先提交Auth，再等待Meta排空用户操作并向全部配置Data与在线Compute安装持久门禁。`--wait`只有全体ACK后成功；服务后台票据不冒用用户身份。

Auth灾备恢复永久退休所有client/reader AK、擦除SK并保留身份/配额审计，native marker归0、保存来源序号。全部 Auth 成员从同备份/同新signing generation 建一致 typed seed 和全新 Raft WAL；服务/admin后续撤销需可信日志对账并轮换管理密钥，不能用只升epoch替代撤销。

备份对象保护与manifest生命周期同库持久化，绑定物理backend身份、key、digest；reconcile只在确认已发布manifest被删除后释放，未完成/未知保守保留。单空间恢复合并当前与选定备份保护，不回退其他租户的根。

备份manifest只要求当前/历史实际引用的对象。整库恢复会在保留的WAL前缀后追加有界CAS删除记录，裁去镜像内未引用placement，避免同hash新写误用已被GC删除的位置；leader/follower可按相同新epoch/incarnation各自从同一manifest恢复；需要裁剪的follower先以互换身份的临时offline leader写同一确定suffix，再精确同generation克隆为目标follower，保留相同完整WAL/head/native水位且不激活。单空间恢复只安装选中scope实际引用的位置，保留其他空间当前索引。

直连读计划可协商grant_format=2，按Data NodeID/storage incarnation批量签发精确对象集合STS，最多256 Objects；响应字典只传同一临时凭据一次。旧客户端仍用inline单对象票，新客户端接受旧服务器，完整对象授权与XXH3验证保持，见[读计划协议](../fs/cluster/files/README.md)。

各区域 Gateway 传播服务 Region/Owner；跨网关连接只拨 owner，私网服务地址只由 owner 使用。Meta/Auth固定副本以 `/v1/services/{kind}/{id}` 复制，Data/Compute发布相同服务前缀作为公开入口。region独立于身份和投票；Data优先分散region，读取可优先本区。真实两机仅公开Gateway NIC的故障与空盘重建证据见[跨机验证](../docs/weighted-crosshost-validation-20261109.md)。

- symlink 由meta以KindSymlink和内联target保存，core.Access统一创建/读取，FUSE把原始字节交给内核，Afero通过core.ResolvePath按组件解析。SDK绝对target限制在当前Access根，FUSE绝对target按客户端主机根解释；remote files只按认证namespace访问inode，target不授予跨空间权限。没有独立raw状态或数据传输计划，NBD没有路径树也不暴露symlink操作。

- 设备节点通过Access.CreateDevice原子保存KindCharDevice/KindBlockDevice和Rdev，files.mknod需writer授权且不可重放。FUSE仅回复类型/设备号，由客户端内核访问设备；CLI默认nodev，allow_dev显式允许。Afero仅管理属性，NBD仍限制普通文件镜像；设备流量不进入core/chunk/backend。

扩展属性由 `fs/meta/xattr.go` 管理独立键空间与不可变RAM快照，`core.Access` 统一暴露，FUSE处理内核权限/缓冲，files提供认证命名空间RPC；Afero/NBD标准接口无对应请求。历史、备份、复制及完整外部版本包含原始name/value，普通属性和数据manifest查询省略payload。详见[扩展属性](../docs/xattrs.md)。

远端一致性握手显式区分 strict/eventual：files.Server 的可选 MetadataState 回调在原 Gate 后采样实际可见 metadata cursor，失败拒绝握手；strict client 不连接 eventual server。重连固定初次 HomeEpoch 并单调推进 MinSeq 下限。此握手不自动启用缓存或复制，不把副本日志已 Apply 等同于其 core RAM 已发布。
`Namespace.ViewPublished` 在握手等冷路径排他等待 mutationMu，允许在修改完成 RAM 发布后采样 Home.Position；普通路径读取无新增门禁。callback 负责健康/持久检查，不能递归修改 Namespace。files 的 volume/heartbeat、namespace/inode 只读和已绑定 file.stat 在短状态锁内登记 session，随后并发执行；共享文件 Stat 通过文件锁而非临时句柄引用保护。部分 handle-data 和 plan 慢路径已外移，句柄关闭、rename/unlink、direct 和 Store/Raft 提交仍保留状态锁与生命周期门禁。见[并发回归](../docs/server-read-concurrency-20261123.md)与[生命周期](../docs/server-stat-lifecycle-20261123.md)。

DataVolume 把逻辑定位与去重分开：chunk.Ref 的 DataVolumeID/EncodedHash 由 fs/chunk 定义，core/meta不依赖cluster；placement用namespace+rawhash索引唯一canonical表示，持久对象行只存卷ID，RAM卷表解析完整RF3。记录校验对固定 RF3 使用有界前序重复检查，不改变空副本/三副本身份验证；区域优先读取在 Registry 身份/健康匹配后对固定副本做稳定分区，不改持久映射。固定 CPU raw 单叶由 `direct.prepare` 内的 placement 权威查询去重，其余编码/多叶路径先批量探测再压缩上传；三导出复用同一链路，RF3/publish/CAS/同步边界不变。整卷迁移先封卷，再复制完整对象集并一次CAS换路由；snapshot/backup携带路由并验证引用、scope和计数。物理Data键与精确STS不变；详情与限制见[DataVolume](../docs/data-volume.md)。
2026-11-25 `cmd/server` 的 `migration-fence` 是 authenticated Authority control-plane CLI：`fence` 从受限 JSON 文件读取 canonical fence，`clear`/`status` 可在 Files 退休后继续直达 Authority。它复用 admin identity、`MetaServer` 默认值、可选 Gateway 和 `/v1/control` RPC；不会停止服务、复制 native 目录或替代 `migration-rollout` 的外部生命周期编排，因此不构成跨物理机或掉电生产切换证明。
Authority HashiCorp target manifest/inventory loaders and per-member state
hashes consume stable bounded file descriptors. Linux uses `O_NOFOLLOW` and
post-read size checks; snapshot-tree inventory keeps the existing
`relative-path\x00` plus raw-byte digest format. Non-Linux uses the portable
`Lstat` fallback. This is local path-race hardening only and does not add
cross-host, power-loss, or production rollout proof. See
[stable-FD binding](../docs/authority-hashicorp-state-fd-binding-20261126.md).
`utils/hashicorpraft.LoadIdentity` 与 Authority target-state inventory 现在都使用有界稳定文件描述符读取 identity；Linux
拒绝 final symlink 并在读取后复核尺寸，非 Linux 保留 `Lstat` fallback。该路径安全修复不改变 identity JSON 格式或
HashiCorp WAL/启动语义，也不提供跨主机、掉电或生产 rollout 证据。
`MigrationRollout` keeps the pre-start HashiCorp destination inventory as transfer evidence. After rollback proof, it re-inspects opened target members; an unchanged member digest uses the original inventory, while a changed `raft.db`/snapshot digest requires rollback-proof version 3, publishes a separate `.rollback` inventory, and quarantines against that record. This does not weaken zero-write/fenced proof or add cross-directory atomicity, cross-host, or power-loss guarantees.
`MigrationRollout` treats a HashiCorp rollback before any destination member/inventory publication as an empty target and closes the durable intent; any present member without its inventory remains fail-closed. This does not solve post-start Raft metadata changes, cross-directory atomicity, cross-host transfer, or power-loss recovery.
Data HTTP PUT/GET、Forwarder 转发和 Maintenance `RegisterObject` 的 `io.CopyBuffer` 只借用进程内
64 KiB scratch pool；pool 不保存对象引用或请求状态（backing array 可能暂存 scratch 字节），释放由 handler 的 `defer` 保证，不能影响
descriptor-first、fsync、receipt、quorum、fencing 或取消边界。该步仅减少本机分配，详见
[Data transfer scratch-buffer pool](../docs/data-transfer-buffer-pool-20261126.md)。
Authority weighted/HashiCorp apply validates each decoded command hash once at
the untrusted ingress, then uses a private validated journal-store variant to
avoid a second full payload JSON marshal. The public/internal wrappers used by
recovery and direct replication remain fail-closed. This does not alter
canonical command bytes, entry hash input, replay, commit/abort, bbolt
transactions, native Apply, quorum, or confirmation semantics; the local
benchmark is diagnostic only. See
[Authority entry-hash hot path](../docs/authority-entry-hash-hotpath-20261126.md).
2026-11-26 current `8bddbdf` 复跑 Auth/Meta HashiCorp 三节点真实进程网络隔离：veth down 时多数派提交、无多数派拒写、替代选主和旧状态追赶通过；它仍只描述同宿主 Linux 网络，不改变生产默认 weighted 或跨机/掉电边界。
# 2026-11-26 rollout evidence envelope

`MigrationRollout` semantically decodes canonical v1 Meta/Auth fence wrappers and native drain envelopes before digest comparison, binding evidence kind, phase, IDs, destination and quiesce/drained payload. `migration-fence` preserves bare stdout and only wraps the evidence file under the complete coordinator fencing environment. This closes byte-only replay and Meta/Auth swaps without adding cross-host, power-loss or native/WAL conversion guarantees.
# 2026-11-26 rollout source-cut binding

Target proof validation reuses the canonical Authority source cut returned by bundle preflight; rollback reads the prepared Authority manifest without forcing mutable HashiCorp target inventory validation. Meta/Auth evidence therefore cannot pair current IDs with a different source history. Cross-host, power-loss and production-engine claims remain external.
# 2026-11-26 rollout command environment binding

External rollout argv now get a filtered inherited environment plus one current value for each coordinator-owned `CPFS_MIGRATION_*` key. This prevents stale parent process values from shadowing durable phase/identity state and does not alter distributed fencing semantics.
2026-11-27 weighted Raft WAL 持久化在同步 Update 中对可证明的连续追加 suffix 直接从已写 entry 尾项更新 `last/lastTerm`；hard-state、非连续/快照边界/无替换截断在同一 Update 内校验尾项，坏数据回滚并 fail-closed。协议、WAL 格式、quorum、Apply 与确认边界不变，性能报告仅作诊断定位，未授予端到端资格。
2026-11-27 weighted Raft Append response 在 commit cut 未变化时复用入口 `termAtLocked` lookup 的 CommitTerm，cut 推进仍走 termAt/entry 校验；仅省重复读，不改变协议、quorum、Sync、Apply 或 WAL。
2026-11-27 weighted Raft Append 在 `PrevLogIndex == state.Commit` 且入口 CommitTerm lookup 成功时复用 previous term；lookup 失败仍二次校验，避免掩盖 WAL 损坏。
2026-11-27 HashiCorp Authority 配置在 engine marker 前调用 adapter 的 side-effect-free `ValidateOptions`，校验 TCP 地址、静态成员/TLS、identity digest、snapshot 限制和 upstream `raft.ValidateConfig`；非法配置不产生 Authority/engine marker。
2026-11-27 weighted Raft leader replication batch 将 durable suffix 的逐 entry bbolt View 合并为一次 `entriesRangeLocked` read transaction；每项仍做 raw/cache、JSON、index、checksum 校验，pending/WAL/quorum/Sync 语义不变。
2026-11-27 cmd/server 增加 weighted Meta 真实 veth/netns 多数派门禁：三 Meta weighted-raft/三 Data product subprocess 在 disk4 隔离目录运行，验证 follower loss、leader loss、replacement 与重启追赶；不改变生产默认引擎。
2026-11-27 Authority HashiCorp target materialization rehearsal now has current HEAD normal/race evidence for three-member mTLS start, leader replacement and post-run quarantine; the transfer remains copy-only and does not create weighted-to-HashiCorp WAL.
2026-11-27 `fs/core.CreateFile` 仅在 metadata engine 明确声明 `DurableReplicatedCommitter` 时复用 create Update 已完成的 durable generation；其它引擎保持初始 dirty，避免把 capability 误当作通用 barrier。见 `docs/core-create-durable-generation-20261127.md`。
2026-11-28 weighted Raft committed replay 在 `applyCommitted` 中按 batch 上限预取连续 raw WAL；单次 bbolt View 只负责复制原文，校验、缓存和 native Apply 仍逐条进行，applyMu 与 snapshot/restore frontier 复核继续保证有序 prefix。该路径只优化本地读事务，没有改变 quorum/Sync/WAL/确认边界，也没有端到端性能资格。见[apply range prefetch](../docs/raft-apply-range-prefetch-20261128.md)。
2026-11-28 Authority 离线迁移的幂等 Execute 在验证已存在 destination 前取得 destination engine flock，沿 source→destination 顺序串行 marker/manifest/stamp/status 检查；这是本机检查锁，不是运行时 writer fencing。见[目标锁](../docs/authority-migration-destination-lock-20261128.md)。
2026-11-28 当前 `b9e5a74` weighted/HashiCorp 真实 veth/netns 门禁以纯 Go/race 产品重新通过；范围仍是同宿主多数派/少数派与追赶，默认 engine、跨机、掉电和 shared-block fencing 未闭合。见[当前门禁](../docs/meta-auth-hashicorp-netns-current-b9e5a74.md)。
2026-11-28 当前 `b9e5a74` target-state rehearsal 重新证明三成员 HashiCorp state materialize、重启/高任期替代和 rollback quarantine；该 copy-only 路径不转换 weighted WAL/native，也不提供跨目录、跨机、掉电或默认切换资格。见[rehearsal](../docs/authority-hashicorp-target-rehearsal-current-b9e5a74.md)。
2026-11-28 HashiCorp target inventory paths pass through the same bounded ancestor-symlink guard before read or publication; this protects local operator evidence only and does not fence running member state. See[inventory path guard](../docs/hashicorp-inventory-parent-path-guard-20261128.md).
2026-11-28 Authority entry-hash microbenchmark fixture explicitly raises only its test `MaxEntryBytes` to the supported 64 MiB ceiling, keeping production default 8 MiB and all journal/quorum/Apply/Sync boundaries unchanged.
2026-11-28 当前 weighted/HashiCorp product netns gates 已绑定 `b461404`：同宿主 Linux veth/多进程多数派、少数派拒写、替代选主和追赶通过；跨物理机、掉电、默认 HashiCorp switch 与 native/WAL migration 仍未证明。
2026-11-28 外部 operator command parser 在 basename denylist 前解析现有 executable symlink，阻止 `/tmp/link -> /bin/sh` 绕过 shell/no-op 策略；执行时替换竞态与跨机/掉电边界仍不被声称已解决。
2026-11-28 MigrationRollout durable state/config identity includes symmetric HashiCorp source-transfer intent binding; this is a local state-machine guard and does not convert native/WAL state or provide cross-host/power-loss proof。
2026-11-28 HashiCorp target-state rehearsal at `48a04af` confirms same-host three-member mTLS lifecycle and inventory-bound rollback; operator drain/fence, native/WAL conversion, cross-host and power-loss remain outside the architecture evidence。
2026-11-28 Explicit HashiCorp command assembly consumes the canonical target manifest's version-1 NodeID→PeerNodeID mapping when present, otherwise retaining the legacy shared spelling; runtime preflight rechecks the same identity before Raft open. No WAL/native conversion, wire/volume change, or cross-host/power qualification is implied. See [target identity assembly](../docs/hashicorp-peer-node-id-assembly-20261128.md).
2026-11-28 `EventualSnapshotRPCLostCommitResponseReconcilesReceiptBeforeEvents` now joins a bounded sender call after observing durable install, then verifies receipt-first reconciliation; this is test harness synchronization only and does not alter the eventual snapshot protocol or confirmation boundary. See [the regression note](../docs/eventual-snapshot-commit-test-stability-20261128.md).
2026-11-28 Weighted `PostCommitProof` mint/consume reuses a single captured Raft status with `snapshotState`/`decorateStatus`, avoiding a duplicate local status lock read; exact cut, `raftApplyMu`, quorum, Apply, Sync and fallback semantics remain. See [proof status snapshot reuse](../docs/postcommit-proof-status-snapshot-20261128.md).
2026-11-28 `authority` 新增 CPFSAIM1 artifact/sidecar：canonical decode + source-cut 校验后，以 bounded stable-file、fsync temp、NOREPLACE link、目录 fsync 持久化 image 和 migration/source-digest/SHA 证据；同 bytes 重试幂等，冲突和路径重定向拒绝。它只为未来 fresh HashiCorp staging 提供输入，不包含 WAL/quorum/source membership/fence，也不放宽 2+ 成员 non-empty startup gate。见 [artifact](../docs/authority-snapshot-image-artifact-20261128.md)。
2026-11-28 `MigrationRollout` 的 fencing→starting 边界现在要求 FenceCommand 之后读取 Meta/Auth canonical fence evidence，并按当前 Authority source cut 重验；exit-0/缺失证据保持 durable fencing，不执行 Start。native drain 仍在 target_confirming 才校验，未增加跨机 fence、WAL/native conversion 或掉电证据。见 [pre-start fence evidence](../docs/migration-rollout-prestart-fence-evidence-20261128.md)。
2026-11-28 `ValidatePreparedAuthorityMigrationWithSnapshotImage` 将 prepared migration 的 source/destination recheck 与持久 CPFSAIM1 artifact 绑定后才返回 payload；仍是离线只读 preflight，不生成 HashiCorp WAL、不导入 native、不执行 fence，也不改变多成员 fail-closed。见 [prepared image preflight](../docs/authority-prepared-image-preflight-20261128.md)。
2026-11-28 `Authority.CaptureAuthoritySnapshotImage` 复用 live `ViewBarrier` 与 FSM apply serialization 生成 canonical CPFSAIM1；它只返回稳定 applied prefix，不提供 quorum/membership/fence 或写入确认，随后必须由 artifact sidecar 绑定离线 migration cut。见 [capture API](../docs/authority-snapshot-image-capture-20261128.md)。
2026-11-28 MigrationRollout external commands repeat resolved executable validation immediately before exec; replacement by shell aliases fails closed without phase advance. This is local argv hardening only; descriptor pinning, operator fencing, cross-host and power-loss evidence remain open. See [executable identity](../docs/migration-rollout-executable-identity-20261128.md).
2026-11-28 `PrepareFreshStaticSnapshot` 可在任何 staging 写入前校验 `PayloadSHA256`，把 CPFSAIM1 artifact bytes 绑定到 fresh input；这仍是 initializing term/index-1 primitive，不是 weighted WAL 转换、source quorum proof、operator fence 或多成员 serving 授权。见 [payload digest](../docs/hashicorp-fresh-snapshot-payload-digest-20261128.md)。


## Benchmark process resource evidence

The Python runner assigns process roles explicitly and samples only copied
owned PID/PGID/starttime identities, checked before and after each I/O read.
It keeps at most 128 rows, first/last CPU and I/O observations and peak RSS;
missing/regressed counters remain explicit. Retained per-stage sidecars hold
full rows while report/summary carry size/SHA/path references. The independent
verifier reopens and validates those rows under the original per-stage
JSON budget. This is tooling only: sampling does not define a distributed
confirmation, physical-device traffic or complete worker lifetime. See
[actual diagnostic](../docs/multiwriter-process-io-20261128.md).
2026-11-29 Authority migration 的 `PrepareHashiCorpAuthoritySeed` 先读取与 manifest 精确匹配的 source durable `MigrationFence`（其安装路径含 quorum barrier），再由已验证 CPFSAIM1 应用快照为每个静态成员生成独立 fresh identity/configuration/raft.db/snapshot；初始化 marker、seed inventory 和 serving inventory 分离，失败只 quarantine。它不转换 weighted WAL，也不授予 source 成员集合、operator drain/fence、跨机或掉电资格，真实 Node.Start 仍负责恢复和 serving 激活。
2026-11-29 HashiCorp fresh seed 的 source membership 现在有独立 `WeightedSourceMembershipEvidence` canonical sidecar：它绑定 Authority migration/source digest、durable fence id、成员排序/权重规则和 weighted hard-state ConfigHash；RO inspector 不启动 weighted Node，也不改变 MigrationFence v1/manifest。证据仅为离线配置身份，fresh quorum/fencing、逐成员 native 切换、跨机与掉电仍独立 OPEN。
2026-11-29 `TestPrepareHashiCorpAuthoritySeedStartsThreeMembers` 把 CPFSAIM1 fresh seed 接到现有三成员 Authority helper，验证 synthetic source fence 下每成员 snapshot restore、domain watermark/value readback、post-seed append 与 leader SIGKILL failover；测试不改变生产接线，结论限定为同宿主 Linux loopback。
2026-11-29 source membership capture 复用 Authority `weightedView` 的 fresh quorum/native prefix barrier，再从 immutable weighted runtime 取得成员/hash；sidecar 与后续 `InstallMigrationFence` 仍由 caller quiesce 顺序编排，不能画成原子迁移或在线成员全体证明。
2026-11-29 Authority netns gate 在 `0bc996bf` 重新验证了真实 Linux veth 的多数派丢失、替代选主、追赶与 lease-expiry 前 fresh read/fence；它是同宿主传输/准入证据，不改变共识格式，也不覆盖跨机/掉电。
2026-11-29 fresh seed 在 target staging 前消费并离线复核 weighted membership sidecar、source fence 和 durable ConfigHash；source sidecar 可在 stopped source tree 中保存，仍只是配置身份 gate。
2026-11-29 `MigrationRollout` weighted-source regression now exercises the
public planner, reopened weighted runtime membership capture, durable source
fence, and Authority/native destination executors in one real bundle. Missing
or tampered membership evidence fails before first rollout state or external
Stop/Fence; valid evidence reaches `prepared`. This remains local same-host
operator-gate evidence and does not add WAL/native conversion or cross-host
qualification.
2026-11-29 `MigrationRollout` HashiCorp `target_confirming` now binds a v3 target proof to a fresh per-member post-start inventory. Identity/bootstrap/snapshot digests remain bound to the pre-start transfer inventory while `raft.db` may change during `Node.Start`; missing members or readback drift fail closed. v2 remains for non-HashiCorp targets. This is local rollout evidence only, not WAL/native conversion, operator drain/fence, cross-host or power-loss qualification. See [`target readback`](../docs/migration-rollout-target-readback-20261129.md).
2026-11-30 `HashiCorpAuthoritySeedSpec.ConversionReceiptPath` 在 fresh static seed 写入前校验 conversion receipt、source fence/membership 与 CPFSAIM1 artifact/image cut；它只扩大离线证据链，不解释 weighted WAL，也不把 initializing seed inventory 作为 serving 资格。见 [seed receipt](../docs/authority-hashicorp-seed-conversion-receipt-20261130.md)。
2026-11-30 `PublishHashiCorpConversionEvidence` 是 rollout 前置的 evidence promotion 边界：receipt/target/inventory 全部预检后按 canonical no-replace 发布三份固定记录；跨文件崩溃不被冒充事务，启动 gate 继续 fail closed。见 [promotion](../docs/hashicorp-conversion-evidence-promotion-20261130.md)。
2026-11-30 MigrationRollout starting 在配置 receipt 时跳过 target-only materialize，先 transfer completed inventory，再按 promotion helper 发布 receipt/inventory/target；state 保存 receipt SHA-256 以绑定 crash resume。见 [rollout promotion](../docs/migration-rollout-hashicorp-conversion-evidence-20261130.md)。
2026-11-30 Authority evidence promote CLI 复用 `InspectHashiCorpTargetState` 的 completed-marker/raft.db/snapshot 检查，再调用 promotion helper；seed initializing inventory 不能直接晋级。
2026-11-30 真实 process 流程保持 seed initializing 与 serving evidence 分离：三成员 Node.Start/participant restore 完成后，receipt/inventory/target 才逐 Authority 根发布，随后 cold reopen 由 startup gate 复核。

2026-11-30 MigrationRollout 的 HashiCorp receipt promotion 使用显式 NodeID→Authority runtime root map，完整成员集合按排序逐目录 no-replace 发布；`HashiCorpTargetStateDirectories` 不再承担 runtime 根目录语义，跨目录 rollback/原子性仍未闭合。见 [runtime map](../docs/migration-rollout-hashicorp-runtime-map-20261130.md)。

2026-11-30 多 runtime receipt promotion 在写 rollout state 及 prepared→stopping 前先比较全部 Authority manifest，避免到 starting 才发现目录失配；发布仍逐目录非事务。

2026-11-30 receipt runtime map 的 rollback 现在消费显式 NodeID→quarantine map，并把 destination/quarantine 两张 map digest 绑定 durable rollout state；逐目录失败保持 rollback intent。

2026-11-30 receipt-aware MigrationRollout 现在把 NativeManifestDigest 与实际 native manifest canonical SHA、逐域 watermark/文件元数据绑定；这是输入身份 gate，不是 WAL/native transaction。

2026-11-30 Authority target rehearsal 在 disk4 隔离目录实测 materialize→restart/readback→leader SIGKILL failover→post-run inventory→rollback quarantine normal/race 通过；证据仍限同宿主。

2026-11-30 Authority TransactBatch 在不可变 registry 上整批预校验 domain，再无锁完成 canonical entry 编码；该优化不改变 Raft term/quorum、native Sync 或 Lease/Fencing。

2026-11-30 Files FastCDC publication batch 在页组装期记录每 leaf canonical JSON 长度并精确累加 request envelope，flush 仍完整 marshal；不改变发布确认、Lease/CAS/Sync/RF3。

2026-11-30 FastCDC page assembly now computes candidate envelope size from a cumulative publication-byte counter in O(1); complete canonical request marshal remains at flush.

2026-11-30 Authority HashiCorp 三成员真实 namespace/veth 分区在当前 HEAD 重新证明 quorum write/read admission、stale rejoin fail-closed 与恢复收敛；跨物理机/掉电/operator fence/WAL-native 仍 OPEN。

2026-11-30 fresh HashiCorp seed 回收只消费 initializing inventory，并以逐成员 rename+fsync quarantine 保留失败状态；receipt gate、Node.Start 和 serving activation 不变。

2026-11-30 server seed operator flow now exposes initializing-state rollback through the Authority quarantine API; completed evidence promotion and Node.Start gates remain separate.
2026-11-30 First-start restore now has a strict canonical sidecar evidence layer. It binds a single initializing member to the migration, target, receipt, complete seed inventory, and member-state digest; no-replace publication is durable evidence only. The sidecar is deliberately outside `Node.Start` and serving activation until a future executor completes every member and finalizes the target.
The seed CLI publishes one sidecar per existing member directory plus a complete bundle after loading the same target/receipt/seed evidence; it does not start Raft, promote a partial set, or change the activation gate.
The bundle hashes the sidecars in target-member order and remains an offline coordinator input, separate from completed inventory publication and activation.
The disk-bound loader reads those sidecars from each state directory as a pre-Start gate; it has no serving or completed-inventory effect.
2026-12-01 `MigrationRollout` separates pre-release target proof from post-release target inventory validation; only the second matching digest plus leader completion permits `serving`. See [record](../docs/migration-rollout-first-start-readback-recheck-20261201.md).
2026-12-01 First-start rollback distinguishes initializing seed inventory from completed target inventory. Before activation completion, `MigrationRollout` calls `RollbackHashiCorpAuthoritySeedState` so each member is checked against its seed record before quarantine; completed target rollback remains inventory-bound. See [record](../docs/migration-rollout-first-start-seed-rollback-20261201.md).
2026-12-01 First-start sidecar startup has a phase-aware local state gate: initializing bootstrap requires a full seed-member digest reinspection, while completed bootstrap skips the historical seed digest and retains static conversion evidence. This prevents pre-Start state tamper without treating the sidecar as WAL/native restore or serving authorization. See [record](../docs/hashicorp-first-start-seed-state-readback-20261201.md).
2026-12-01 The first-start seed/readback path is rebound to HEAD `849b8c44` with real three-process TCP/mTLS normal/race evidence. It exercises fresh seed state, durable hold/release, completion promotion, post-cut append, cold reopen and failover; cross-host, power-loss, operator fence and weighted WAL/native conversion remain outside the result. See [e2e record](../docs/hashicorp-first-start-seed-readback-e2e-20261201.md).
2026-12-01 Authority migration fence retries re-enter the consensus read barrier and recheck leader, exact stable source cut and native domain watermarks before returning an idempotent success. A durable local fence alone is insufficient after crash or leadership change. This remains a retry safety gate, not an atomic external operator cut.
2026-12-01 HashiCorp `SnapshotPeerNodeIDs` is validated as a one-to-one static map before identity publication; duplicate producer peer identities fail closed. This is provenance validation and does not change mTLS or durable consensus.
2026-12-01 The migration-fence CLI binds complete rollout evidence to `ProofVersion`, `Quiesced`, `StableCut == Fence.Source` and valid JSON before atomic publication; coordinator schema validation remains authoritative.
2026-12-01 Authority HashiCorp network evidence at `fa8f3065` exercises real same-host veth isolation and mTLS Raft ports; replacement and stale-leader checks remain distinct from cross-host or power-loss claims.
2026-12-01 `fs/cluster/authority` adds an engine-neutral migration-fence control envelope carried by the weighted or HashiCorp Raft log. Its FSM path updates `authority-migration-fence-v1`, `authority-migration-control-v1`, and persisted state in one bbolt transaction; it deliberately leaves the application journal sequence/head unchanged. Fenced snapshots fail closed until a versioned image can carry this control state. Mixed-version voter capability negotiation and cross-host/power-loss qualification are not implemented.
2026-12-01 HashiCorp capability flow: `HashicorpConfig.options` supplies immutable `compactfs.authority.hashicorp-raft v1` and `compactfs.authority.migration-fence v1` capabilities. `secureStream` preserves the existing TLS/hello handshake, while `capabilityConn` lazily consumes reserved marker `0xc7` and returns ordinary first Raft bytes unchanged. `Node.AllVoterCapabilityBarrier` probes every static member and waits for all exact responses; Authority calls it after fresh quorum/native watermarks and before `InstallMigrationFence` retires the source term. There is no cache/TTL/majority shortcut and no snapshot/WAL/Sync change. See [`docs/hashicorp-capability-barrier-20261201.md`](../docs/hashicorp-capability-barrier-20261201.md).
2026-12-01 MigrationRollout state validation loads the configured HashiCorp target manifest and compares its migration ID and digest with the durable state before any target rollback or quarantine path. This closes replacement-manifest drift locally while preserving target/state formats; it does not add WAL/native conversion, operator fencing, cross-host or power-loss guarantees. See [`docs/migration-rollout-target-identity-state-20261201.md`](../docs/migration-rollout-target-identity-state-20261201.md).
2026-12-02 Files adds an optional bounded K=1..8 same-parent create batch: one weighted ordered range carries the namespace create at `seq` and one writerlease Acquire at `seq+1..seq+K`, then the existing first-window RF3/publication/Close path consumes each prepared lease. The method has a dedicated strict wire schema with recursive duplicate-key rejection and exact schema keys, an immutable reconnect capability, bounded handle/file/cleanup reservations, close-ticket-serialized installation and a clean pre-proposal capacity/conflict fallback that stops on every post-create or indeterminate outcome. Core and Meta batch publication release topology/quota/namespace locks through deferred unlocks, convert an injected durability panic into a sticky fail-closed recovery error, and conserve quota; the install wait observes cancellation and shutdown. This is same-host three-voter mechanism evidence only; throughput A/B, cross-host and power loss remain open. See [`docs/files-create-writerlease-batch-20261202.md`](../docs/files-create-writerlease-batch-20261202.md).
2026-12-02 Files adds an optional K=1..8 `direct.publish_commit_close_batch`: K already-prepared whole-file objects and K namespace mappings share one ordered Authority range carrying K placement commands followed by one native namespace command. Core locks the K file gates in stable inode order under one Meta mutation reservation; Meta prepares all prospective inode images in one payload and binds that command to the exact namespace sequence. Only lease-bearing items enter the final request, scalar create-lease fallbacks retain their completed result, the client rechecks the create generation before sending, and server identity failures are definite while only sorted file-lock contention retries. RF3 receipts, Lease/Fencing/CAS, native Apply/Sync, quorum and confirmation boundaries stay unchanged. This is same-host three-voter mechanism evidence; throughput A/B, cross-host and power loss remain OPEN. See [record](../docs/files-wholefile-close-batch-20261202.md).
2026-12-02 Whole-file batch preparation overlaps the K independent begin/prepare and RF3 upload chains after the shared create range. Each item still owns a distinct Handle, lease and `writeMu`; a failure cancels siblings, joins all goroutines, aborts prepared plans and sends no final range. Same-host diagnostic at c=1 measured 143.318 scalar versus 309.463 K=8 files/s with full readback; cross-host and power-loss evidence remain OPEN. See [record](../docs/wholefile-batch-concurrency-ab-20261202.md).
2026-12-02 Weighted Authority exposes an optional `NativeBatchApplyFunc` edge for already committed, checksum-verified commands in one ordinary native domain. The FSM keeps every original journal entry and per-domain applied marker step; only the second database's range write and explicit Sync are coalesced. The callback requires the full range to finish before Applied advances, and any failure leaves the exact committed/Pending prefix retryable by ordinary scalar Apply. Placement derives its acceptance limit from the Authority range constant and rejects same-domain predecessor gaps before opening the native transaction. See [record](../docs/placement-native-batch-20261202.md).
2026-12-02 The `server migration-authority` CLI is a machine-readable wrapper
around the existing offline Authority directory staging and quarantine APIs.
It validates the result after execution and emits manifest/digest evidence;
HashiCorp WAL conversion and multi-member state remain separate flows.
2026-12-03 HashiCorp first-start `MigrationRollout` now has an explicit
manifest-only root-set branch: source stable cut is checked without requiring a
prepared primary `authority.db`, then all target member roots are checked for
canonical migration/target manifests and forbidden local database markers.
Legacy prepared destination validation remains the default; fresh-root rollback
and weighted-WAL/native conversion are not implied.
2026-12-03 Rollback of that branch now reads a surviving member manifest from
destination or quarantine and uses the Authority root-set per-member
exactly-one validator before rename+fsync. A partial directory move can resume;
cross-directory atomicity, weighted-WAL/native conversion and physical-failure
evidence remain outside the architecture boundary.
2026-12-03 The `migration-authority-root-set` server command publishes this
boundary as strict prepare/rollback operations over canonical member maps. Its
result is manifest/target evidence only (`wal_converted:false`); it does not
start HashiCorp members or perform engine/native conversion.
2026-12-05 MigrationRollout 的 HashiCorp Authority destination/quarantine map 现在在 coordinator 层拒绝父子路径重叠（含 destination↔quarantine），补齐低层 fresh-root API 已有的 disjoint boundary；任何重叠均在外部 Stop/Fence/Start 或逐成员 no-replace publication 前 fail closed。逐目录 rollback 仍非跨目录事务。
2026-12-05 Data request auth keeps a derived response secret only in the original request context. It is bound to the Authority, signed headers including the signature, and the exact response target/operation/object scope; the Data signer also checks complete transfer identity. Changed verified contexts fail closed, while standalone callers use fresh credential verification. No cross-request cache or protocol/Sync change. See [record](../docs/request-auth-context-binding-20261205.md).

2026-12-05 Data transfer headers are decoded once per HTTP request. `RequestTransfer` stores the exact encoded header and decoded `Transfer` only in that request context; changed or malformed headers reparse, and no credential or cross-request state is cached. Request serialization and all receipt/Sync/RF3 boundaries stay unchanged. See [record](../docs/data-request-transfer-cache-20261205.md).

2026-12-05 `hashicorp_prestart_executor.go` adds a versioned immutable pre-start plan/checkpoint over already materialized HashiCorp roots, initializing seed state, source fence/membership evidence and restore bundle. Inspection rereads exact canonical digests; unopened rollback quarantines nested seed state before each whole Authority root. It intentionally does not create roots/seeds, convert WAL/native history, call Node.Start, fence or authorize serving.
2026-12-05 `MigrationRollout` state v11 binds weighted source capture to scoped HashiCorp first-start/state8. Transition digest schema v3 includes the normalized capture path; old state8 v2 remains byte-compatible. Capture/receipt/source-fence/native identity are revalidated before Status/Step side effects. This is evidence/version gating only; operator drain/fence, WAL/native conversion, started rollback and cross-host/power-loss qualification remain open. See [record](../docs/migration-rollout-source-capture-firststart-20261205.md).
2026-12-05 HashiCorp pre-start plan v2 optionally binds source capture path/SHA through prepare, inspect, checkpoint and rollback; empty preserves v1. This is offline evidence association only and does not create roots, convert WAL/native state or authorize serving. See [record](../docs/hashicorp-prestart-source-capture-20261205.md).
2026-12-05 `cmd/cluster` consumes the authority-owned pre-start plan/checkpoint as a versioned, read-only gate immediately before external target start. It binds source/target/member path identity and plan SHA without starting Raft or authorizing serving; the next production step is authenticated multi-member open/readback.
The HashiCorp target-status runner reuses the existing empty
`authority.migration.status` RPC and validates each member against the static
target manifest. Its set gate requires one shared leader term/ID and exactly
one leader; `Active` applies to that leader while followers may remain false.
Its canonical output is observation evidence only; the coordinator still owns
Start, activation, fencing, and serving boundaries.
2026-12-05 `cmd/cluster` state8 target confirmation now samples every fixed HashiCorp target endpoint before whole-transition capture. `fs/cluster/authority` typed status-set validation binds exact identities, stable frontiers, one term/leader and one leader role; `Active` is required only on the elected leader. The readback is diagnostic/selection evidence and does not authorize serving or replace the later authenticated whole proof. 见[记录](../docs/migration-rollout-status-readback-20261205.md)。
2026-12-05 state8 transition path preflight allows only the serving release plan plus its protocol-required `.complete` sibling; all other output/protected path overlaps still fail before external commands. 见[记录](../docs/migration-rollout-transition-path-preflight-20261205.md)。
2026-12-05 state8 transition config keeps the source-capture path empty when v11 capture is not selected; v11 source-capture remains normalized and digest-bound when present. 见[记录](../docs/migration-rollout-transition-optional-capture-20261205.md)。
2026-12-15 The array backend's RAID0 file path can import a seekable immutable representation directly into its one selected member; FileImporter hard-links on the same filesystem and direct ImmutablePutter streaming handles other members. Parity/mirror layouts still materialize independent parts through the bounded spool. Record format and durability semantics are unchanged.
2026-12-15 Architecture note: `core.ForegroundWriteActivity` is an optional one-way hint from a local Files HTTP transfer into core's existing foreground raw scheduling; it adds no reverse dependency, lock, wire field or acknowledgement semantics.
2026-12-15 Local-export fast write capability: a static-identity-only `FastLocalWrite` volume field permits one HTTP body round trip per bounded client write. This is an additive compatibility optimization, not distributed direct placement; old peers retain plan/transfer, and the existing core raw persistence, mutation admission, fencing and ACK boundary remain authoritative. See [record](../docs/writepath-http-fast-local-write-20261215.md).
