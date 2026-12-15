2026-12-15 Data client reuse in Files: one immutable `Transfer`→credentials table serves all grants in one direct window/object, preserving exact auth and creating a fresh client after renewal. Transport reuse, bounded slots, RF3, Lease/Fencing, CAS and Sync are unchanged. Validate affected Files normal/race/vet/build only; no FIO, fixed-replica, RAID/EC or long matrices. See [record](../../docs/writepath-data-client-reuse-20261215.md).

2026-12-15 Raw-first fallback descriptor reuse: the Files client uses `NewRawDescriptor` in the explicit busy fallback only for exact canonical raw leaves; other representations retain the encoded hash constructor. RF3/Lease/Fencing/CAS/Sync remain unchanged. Validate only affected Files normal/race/vet/build; no FIO, fixed-replica, RAID/EC or long matrices. See [record](../../docs/writepath-raw-fallback-descriptor-20261215.md).

2026-12-15 Raw direct-read hash reuse: `files.File.readWindow` trusts only the canonical raw predicate after `clusterdata.Get` has validated placement `EncodedHash`/length; compressed, CDC and mismatched references still decode and hash. No RF3, grant, descriptor, Sync or volume change. Validate only affected Files normal/race/vet/build; no FIO, fixed-replica, RAID/EC or long matrices. See [record](../../docs/writepath-raw-read-hash-reuse-20261215.md).

2026-12-15 Raw-first multi-window write pipeline: the Files client performs a read-only EOF check then schedules complete aligned in-EOF windows with at most eight workers; extension/partial/legacy/create-lease writes retain local serialization. Distributed window Lease/Fencing, RF3 receipts, mapping CAS and Sync remain authoritative. Validate only affected Files normal/race/vet/build; no FIO, fixed-replica, RAID/EC or long matrices. See [record](../../docs/writepath-raw-first-window-pipeline-20261215.md).

2026-12-15 Remote direct-read batching: `fs/cluster/files` advertises an additive `DirectReadBatch` capability for fixed chunks, returns a bounded contiguous `DirectPlans` list, and keeps per-window RF3 read grants. The client validates the immutable version/size/index sequence and reads at most eight windows concurrently; old peers and variable chunking retain scalar `direct.read`. Validate only affected Files normal/race/vet/build; no FIO, fixed-replica, RAID/EC or long matrices. See [record](../../docs/writepath-direct-read-batch-20261215.md).

2026-12-15 Raw-first descriptor hash reuse: Files' `begin_prepare` descriptor construction now reuses the existing raw hash, avoiding a second body scan without changing the descriptor identity or RF3/lease/CAS confirmation. Validate only the affected Files normal/race/vet/build; no FIO or unrelated matrices.

2026-12-15 Raw-first direct window concurrency: `fs/cluster/files.File.directWriteAt` skips its client `writeMu` only for complete aligned fixed windows in a raw-first session with `BeginPrepareFullWindow`/`PublishCommit` and no create lease. Distributed per-window Lease/Fencing, RF3 receipts and mapping CAS remain authoritative; partial/legacy paths remain serialized. Validate only the affected Files tests/race/vet/build; do not rerun FIO, fixed-replica, RAID/EC or long matrices. See [record](../../docs/writepath-raw-first-window-parallel-20261215.md).

2026-12-15 Raw-first scanner scheduling: the Files compactor skips periodic namespace Snapshot while queued/in-flight raw tasks are present and takes the next recovery scan after local work drains. This is local scheduling only; RF3, namespace/placement CAS, Lease/Fencing, native Sync and volume format are unchanged. Validate only the affected Files raw-first tests/race and package checks. See [record](../../docs/writepath-raw-first-scanner-20261215.md).

2026-12-11 Group-commit current-HEAD screen: with clean `615aa1fc` and one exact ELF, two fresh three-weighted-Meta/three-RF3-Data clusters ran 10,000 x 4 KiB c8 writepath, off then 250us/8-callers. Off measured 74.684548s / 133.897 files/s / p99 84,703us; on measured 82.467143s / 121.260 files/s / p99 97,298us. Both had zero failures, full readback, 20,000-object RF3 checkpoint content correlation and clean teardown. The fused create/lease and publish plans share namespace/writerlease domains, so scalar creates cannot safely merge and the scheduling window only adds latency/retry. The capability remains default-off; this same-host screen is not an optimization claim, 100k/1M, 32+ writer, cross-host, power-loss, 24h or formal qualification. See [record](../../docs/writepath-group-commit-current-head-615aa1fc-20261211.md).

2026-12-11 RPC persistent frame reader: server and client connection loops reuse one bounded byte buffer through `websocket.Conn.Reader`, avoiding `Conn.Read`/`io.ReadAll` allocation per frame; handshake one-shot helpers remain unchanged. Non-text frames are consumed before rejection, the backing buffer is dropped after frames above 64 KiB, and focused tests cover JSON/protocol, binary, oversize, read-limit and recovery paths. Wire/HMAC/deadline/order/limits and all durable boundaries are unchanged. Clean `f4191803` vs `ec014e40` ran eight mixed d24/f8 10,000x4 KiB cells (`old/new/new/old/new/old/old/new`): all passed with zero failures, full readback, direct `durable_closed`, lane overlap, 20,000-path RF3 content correlation and clean teardown. Four-per-arm descriptive median moved wall -1.618%, effective -1.493%, stage throughput +1.651%, direct p99 -5.071% and FUSE p99 -3.629%; this is scoped same-host evidence, not formal or cross-host qualification. See [record](../../docs/writepath-rpc-reader-buffer-ab-20261211.md).

2026-12-11 Canonical RPC frame writer: request/response frames whose private queue proves a successful `json.Marshal` payload now use an exact field-order direct encoder; escaped Unicode/HTML, padded or invalid payloads and all noncanonical frames fall back to the existing `encoding/json` writer. Wire bytes, HMAC, message admission, ordering and cancellation are unchanged. Dedicated byte/fallback tests, focused packages, race, full test/vet/pure build pass; fixed micro is 966.4→243.1 ns/op and 2→0 allocs, but no end-to-end result is claimed. See [record](../../docs/rpc-canonical-frame-fastpath-20261211.md).

2026-12-11 The Authority product-capture fixture keeps its three-voter election timeout at 3s while validating one owner/generation across a real quorum barrier and two observer calls. One parallel full-suite failure was traced to ordinary 100ms election churn, not a product generation regression; the observer replay guard remains unchanged. No production code, wire, volume, Sync/RF3, Lease/Fencing/CAS or format changed. The failing test passes 3/3. See [record](../../docs/authority-capture-fixture-election-stability-20261211.md).
2026-12-10 HashiCorp target runtime read-only check: `authority.ValidateHashiCorpTargetManifestForRuntime` exposes the existing target-vs-runtime validation in an explicit form that rejects a weighted or missing HashiCorp config instead of treating it as inapplicable. `cmd/cluster` uses it only for operator preflight; it opens no engine, publishes no marker and changes no FSM/wire/volume/Sync/RF3/Lease boundary. Four/six-member same-host product started-rollback passes with the gate; production default remains weighted, and cross-host, power loss, 24h and formal performance remain OPEN. See [record](../../docs/hashicorp-target-runtime-preflight-20261210.md).
2026-12-10 Offline Authority migration staging recovery: `authority.QuarantineIncompleteAuthorityMigrationStaging` is an explicit, lock-ordered operator action for a source whose prepare process stopped before publish. It revalidates the exact source manifest/engine/cut, verifies destination absence and deterministic staging presence, rejects valid complete staging or an existing archive, then performs one no-replace rename and syncs both changed parents. The source and destination remain untouched, and retry prepare can consume a newly created stage only after the old residue is safely archived. A real product ELF SIGKILL→recover-staging→prepare→validate→rollback lane passes retained 1.61s and `-count=3` 4.627s. No wire/volume/Sync/RF3/Lease/Fencing/CAS change; multi-member orchestration, production default, cross-host, power loss, 24h and formal performance remain OPEN. See [record](../../docs/migration-authority-prepare-interrupt-20261210.md).
2026-12-10 Serving-drain exact End replay history: `fs/cluster/authority` now persists a content-addressed canonical End command under a separate `history-end/` prefix in the same Authority transaction that clears the active drain, writes the latest record and advances the replay watermark. Replaying an older exact End validates those bytes instead of the mutable `last/` record, so a later begin cannot poison restart replay; a changed End still fails closed. The additive keys are ignored by older readers and do not change public records, Raft commands, snapshots, wire, Sync/RF3, Lease/Fencing/CAS or volume format. See [record](../../../docs/authority-serving-drain-end-replay-history-20261210.md).
2026-12-10 Serving-drain v2 mixed-version gate: `fs/cluster/authority` now advertises `compactfs.authority.serving-drain-v2` v1 on weighted and HashiCorp runtimes independently of migration capabilities. New begins and active v2 ends require every voter's advertised capability before proposal; a definite refusal leaves controls and applied cuts unchanged. Legacy v1 active records are ended with v1 commands. Weighted filtered-capability and real HashiCorp capability probes pass; cross-host, power loss, formal performance and a two-product-ELF rolling drill remain OPEN. See [record](../../../docs/authority-serving-drain-v2-mixed-version-20261210.md).
2026-12-09 Placement cold-slot capacity prime：`Store.PrimePrepareVolumes(ctx, []PrepareVolumeRequest)` 按与 `allocateVolume` 相同的 hash-slot 计算，把 K≤8 个文件的 volume seal/create 合并为一条 placement batch range（`ApplyBatch` 一条 bbolt Tx + 一次 Sync），只预留容量；不创建 Prepared/upload/attempt/reservation/lease，不改变每文件所有权。预提案校验/容量/成员几何拒绝返回 `ErrPrimeUnsupported` 并回退标量路径；提案后错误保持原样。`len(mutations)<=1` 不额外提交。单 writer cold 64-slot K=8 中位 201.7→212.7 files/s、placement-tx 0.371→0.191、authority-tx 1.488→1.129；warm/8-writer 无吞吐声明。无 wire/卷格式/Sync/lease/CAS 变化；同宿主 fixture，跨机/掉电/24h/正式性能 OPEN。见[记录](../../../docs/writepath-placement-prepare-prime-20261209.md)。

2026-12-09 Data 有界准入队列：`ServerConfig.AdmissionWait`（默认2s）与 `AdmissionQueue`（默认4096）把槽满立即503改为有界FIFO等待，`ForwardConfig` 同样接入 `acquireAdmission`；拒绝仍在读 body/对象锁/staging 之前，`IsCapacityBusy` 重发语义不变。生产默认16槽下8/32 writer×K=8 whole-file 均PASS（32 writer off 260.1/271.6/284.7 files/s），v4无收益声明。仅同宿主fixture，跨机/掉电/24h/正式性能仍OPEN。见[记录](../../docs/data-admission-queue-20261209.md)。

2026-12-09 Placement Data-capacity retry budget: only the exact pre-admission `503`+`ErrBusy` path now retries 30 bounded jittered times (~6.5s) instead of 10 (~1.9s), so a 32-writer × K=8 v4 fixture run that previously failed on transient saturation now passes. The matched single run did not show a v4 throughput or p99 gain (262.3 vs 270.0 files/s, 205.7 vs 179.3ms), and production Data defaults/cross-host/power loss/24h/formal performance remain OPEN. RF3, receipts, lease/fencing/CAS, Sync and formats are unchanged. See [record](../../docs/writepath-capacity-busy-budget-20261209.md).

2026-12-09 Files retirement ACK hold: `Files.HoldRetirement` lets a control handler register before it proposes a record that retires the serving generation; `Files.Close` waits for those holds (bounded by its context) before cancelling the Files-owned RPC listener, and the handler releases after `cluster.RPCResponseWritten(ctx)` or connection end. `beginMetaServingDrain` uses it, closing the external-supervisor `record applied / CLI EOF` window without changing generic `RPCServer.Close` or unrelated close/join behavior. Hold unit tests `-count=5` PASS 0.251s, `fs/cluster/files` 120.061s, external-supervisor normal `-count=3` 20.206s and race `-count=3` 26.271s. No wire, format, quorum, lease or Sync change; disconnect-before-write can still lose an ACK. See [record](../../docs/files-retirement-ack-hold-20261209.md).
2026-12-09 Authority group commit (opt-in): `fs/cluster/authority/group_commit.go` merges independent callers' ordered plans into one weighted Raft range (`EnableGroupCommit` + `transactBatchMany`). Per-caller prepare/sequences/results/errors, per-command journal/Apply/Sync and the confirmation boundary are unchanged; a failing or queued-cancelled caller is dropped alone; only the range tail may carry the exact post-commit proof and a full collector queue falls back to a single-caller proposal. Focused `-count=3` PASS 4.656s, race 2.818s, authority 139.435s. Product wiring, 8/32-writer A/B, cross-host, power loss and formal performance remain OPEN. See [record](../../docs/writepath-group-commit-20261209.md).
2026-12-08 Placement RF3 uploads retry only the Data server's definite pre-admission capacity refusal (`503` + exact `ErrBusy`) with bounded jittered backoff; other 503s and unknown outcomes stay single-shot. RF3, Sync, receipts, lease/fence, CAS and volume format are unchanged. See [record](../../docs/writepath-capacity-busy-retry-20261208.md).

2026-12-07 RPC target-stop lifecycle now exposes a request-scoped `RPCResponseWritten` boundary and waits for the local WebSocket writer's write attempt before cancelling the serving process. The existing queued boundary remains as a fallback; wire bytes, auth, limits, durability and distributed semantics are unchanged. See [record](../../docs/rpc-response-written-20261207.md).

2026-12-05 HashiCorp pre-start rollback now has a retry-specific exact-one observer: after seed or Authority rename/Sync interruption it validates the selected destination/quarantine copy and resumes through existing per-directory helpers. A completed rollback is idempotent; cross-directory atomicity, Node.Start, WAL/native conversion and distributed fencing remain outside this boundary. See [record](../../docs/hashicorp-prestart-rollback-retry-20261205.md).

2026-12-05 The Data request transfer decoder caches its exact-header-bound result only inside the current HTTP request; changed or malformed headers reparse. Serialization, request authentication, descriptor-first publication, receipt/Sync/RF3 boundaries and response bytes remain unchanged. See [record](../../docs/data-request-transfer-cache-20261205.md).

2026-12-05 Request-scoped response-secret reuse now binds the cached value to the authenticated signature and original request pointer; `VerifiedRequestSecretForScope` checks target/operation/exact object/size/request ID. A changed verified context is rejected, while callers with no verification context retain fresh credential fallback. No cross-request cache, wire/format or durability boundary. See [record](../../docs/request-auth-context-binding-20261205.md).

2026-12-05 Data request verification now retains its derived response secret on the same HTTP request, bound to the Authority instance; direct request MAC field reuse and exact-byte regression remain in the same authentication hot path. No cross-request cache, protocol or durability boundary was added. See [record](../../docs/request-mac-direct-fields-20261205.md).

2026-12-05 `SignRequest` and `VerifyRequest` now feed already-owned request fields directly to `requestMACText`, avoiding immediate header-map reads and duplicate size formatting while retaining canonical parsed-size behavior. MAC field bytes, request headers, authentication semantics and all Authority/RF3 confirmation boundaries stay unchanged; fixed 1000x local MAC microbenchmark is about 1,200--1,275 ns/9 allocs to 985--998 ns/8 allocs. See [record](../../docs/request-mac-direct-fields-20261205.md).

2026-12-05 `f4a764f2` RPC writer now reuses a connection-local `encoding/json.Encoder` and `bytes.Buffer` after each synchronous WebSocket write; exact JSON bytes, HTML escaping, HMAC, limits and confirmation boundaries stay unchanged. Fixed 1000-call frame microbenchmark: 523→236 B/op and 2→1 alloc/op (1139→985 ns/op). This is not end-to-end throughput evidence. See [record](../../docs/rpc-frame-encoder-reuse-20261205.md).

2026-12-05 RPC HMAC 超大 metadata streaming 使用连接私有1KiB分块缓冲，2MiB metadata 不再整块转 `[]byte`；字段顺序、确认边界和64KiB retention保持。见 [记录](../../docs/rpc-frame-authenticator-streaming-metadata-20261205.md)。

2026-12-04 Authority exposes a bounded stable artifact loader for source captures; later coordinator wiring can reuse the exact codec without path or JSON drift. No state format change. See[record](../../docs/migration-source-capture-loader-20261204.md).

2026-12-04 Authority source capture 增加 source-side offline validator，复读 durable weighted membership/fence 并绑定 native plan ID；后续 MigrationRollout config/state bridge 仍需版本化接线。见[记录](../../docs/migration-source-capture-source-binding-20261204.md)。

2026-12-04 Auth checkpoint 增加 capture-bound stopped-source preflight，复用只读 exact-generation inspection；不改变CPFSANS、fence、Stop/Wait或target serving语义。见[记录](../../docs/auth-checkpoint-stopped-source-preflight-20261204.md)。

2026-12-04 Auth子包拥有MaterializeAuthorityCheckpoint，不在cluster父包反向导入业务；本地工件完整性不提供分布式fence或serving权。 见[实现与实测](../../docs/auth-authority-source-checkpoint-20261204.md)。

2026-12-04 migration fence/source capture争用复用ErrNotReady及admin Unavailable，无新RPC。仅本地proposal前争用拒绝不会由本次安装fence；不能从任意RPC错误推断未提交，未知proposal仍按原语义退休。 见[修复与实测](../../docs/authority-migration-quiesce-lock-order-20261204.md)。

2026-12-04 认证 capture_source 精确路由由 Meta/Auth 组装，Authority 不反向依赖 Files/Auth；同一窗口绑定 native image/manifest/membership v2，实际 group 与全局 cluster 分开。外部证据认证、原cut fence、完整operator另验。 见[实现与实测](../../docs/weighted-source-capture-20261204.md)。

2026-12-04 Files.QuiesceProof consumes only its actual callback scope, avoiding namespace RLock recursion with queued AddNamespace/Close. Original v1/barriers/Sync stay; source migration remains separate. See [record](../../docs/files-quiesce-proof-writer-lock-20261204.md).

2026-12-04 activation transition的本地不可变intent/codec/逐成员重放归authority；父cluster无业务反向依赖和新RPC。局部文件Sync恢复不是分布式一致性或跨目录原子切换。 见[实现与实测记录](../../docs/hashicorp-activation-transition-intent-20261204.md)。

2026-12-04 authority新增whole初始化collector，父包只提供原RPC传输；service control identity与目标Raft member身份分开。Meta/Auth origin按精确control path访问，无新增RPC或父包反向业务导入；本地摘要不构成认证/授权。 见[实现与实测记录](../../docs/hashicorp-whole-initialization-transition-20261204.md)。

2026-12-04 初始化联合 API/DTO/strict codec/exact admin handler 归 authority 子包；父 cluster 无反向业务导入。产品持有 owner/当前身份观察，member 仍本地，whole-target 认证消费者与 coordinator 仍 OPEN。 见[实现与真实验证](../../docs/hashicorp-initialization-transition-capture-20261204.md)。

2026-12-04 VerifyHashiCorpSeedHistory是Authority本地leader观察API，无新共享transport方法或权限；完整seed连续历史与静态producer绑定不等于签名、all-member或迁移授权。 见[实现与真实回归](../../docs/hashicorp-seed-history-verification-20261204.md)。

2026-12-04 serving history 是 Authority 本地持久记录，不是新共识或共享 transport 权限；既有 exact admin RPC 可返回显式 history capture/member v2，认证、scope、预算及旧 v1 校验保留。 见[实现与实测记录](../../docs/hashicorp-serving-authorization-history-20261204.md)。

2026-12-04 新增exact authority.migration.capture_member管理方法。共享transport仍由原认证链/admin及service/member绑定守护，未知suffix不能旁路；报告为LocalOnly，不能作分布式授权。 见[接口与实测记录](../../docs/hashicorp-member-state-capture-20261204.md)。

2026-12-04 serving release 的持久计划与本地逐成员文件 consumer 属 authority；共享集群包不新增业务依赖或 RPC。opaque proof 不因 SHA/schema 合法就成为验证后的分布式证明。 见[执行与验收记录](../../docs/hashicorp-serving-release-plan-20261204.md)。

2026-12-04 新增 exact admin authority.migration.capture_init_effects；复用严格 v1 request，未知方法不可降级成 v1，结果不授予 serving。 见[实测记录](../../docs/hashicorp-initialization-application-effects-20261204.md)。

2026-12-04 Optional authority.migration.capture_init binds actual product milestones to bounded complete durable verification; shared handler requires admin and exact service/request binding. Existing wire/volume/v1 verifier contracts and original quorum/fencing remain. Local ownership is not distributed permission. See [record](../../docs/hashicorp-product-initialization-capture-20261204.md).

2026-12-03 Weighted Authority now preserves definite no-index preappend refusal without retiring activation; nonzero proposals and either existing unknown cause retain original ErrIndeterminate/retirement. Real old4FAIL+1positive, fixed Authority/Lease normal/race and all main gates pass on1639 frozen inputs. No API/format/Sync/quorum or throughput claim. See [record](../../docs/authority-weighted-preappend-refusal-20261203.md).

2026-12-03 Fused create/prepare Gate fold NOT_ADOPTED after fixed screen. No new distributed interface/format/admission merged; all1634baseline Go/module inputs restored. See [record](../../docs/files-create-prepare-gate-screen-20261203.md).

2026-12-03 Authority durable verification is a local owner API, with real quorum barrier and stable completed application frontier. It does not expose an RPC or authorize migration serving; product initdone, whole-member transition/release intent and coordinator readback remain separate work. See [record](../../docs/hashicorp-durable-state-verification-20261203.md).

2026-12-03 Authority owns the real quorum/application window for online native verification; business owners register optional complete-content Verify callbacks. A local versioned DTO/digest is neither distributed agreement nor external transition authorization; retain the existing native schemas and exact source/command bytes. See [online verification](../../docs/hashicorp-online-native-verification-20261203.md).

2026-12-03 Authority startup owns retained-log/history validation and a private image-bound callback scope. Placement/Auth reconstruct private native stores and writerlease reconstructs private complete RAM state. Local lifecycle guards are not consensus; old control replay requires verified exact records. See [cold replay record](../../docs/hashicorp-native-cold-replay-20261203.md).

2026-12-03 HashiCorp first-start live re-election now validates and reuses its historical Complete after the original fresh activation path, rejects future-term evidence and missing Complete after this process has successfully activated, and preserves original canonical bytes/no-replace publisher semantics. Real old-source three-process same-PID term3→4 fails; final normal/race and main gates are recorded separately. All volume/marker formats and public APIs stay unchanged. Coordinator activation/readback, verified whole-target transition and actual product qualification remain OPEN. See [record](../../docs/hashicorp-first-start-live-reelection-20261203.md).

2026-12-03 Authority owns first-start v2 required anchors, per-member serving leaves and operator authorization; product assembly owns gate installation, Files owns its optional early protocol RequestAdmission hook. Authorization names one permanent target and never supplies quorum/lease freshness. Publication retains no-replace/file+directory Sync. No journal/volume/Raft format change; transition-proof verification remains the caller's unfinished responsibility. See [record](../../docs/hashicorp-first-start-serving-hold-20261203.md).

2026-12-03 Authority.ObserveHashiCorp now joins a real quorum/FSM barrier, validates same-term leader and owned immutable identity, reads one persisted application/FSM/head cut, requires every registered native watermark, and consumes Node.ObserveStore under existing lifetime/apply guards. Mandatory shared bounds, owned result/digest and zero-on-error semantics are covered by real runtime tests and full normal/race/repository/vet/pure-build gates. This is a local observation only: snapshot/native-content/authorized-transition/service-ready proof remain excluded; actual coordinator activation/readback conflict stays OPEN. See [record](../../docs/authority-hashicorp-runtime-observation-20261203.md).

2026-12-03 Files scalar create panic cleanup preserves the existing Authority boundary: no synchronous Authority work under namespace reservation, one owner for planned token/cleanup permit, exact asynchronous cleanup on unknown/panic, no cleanup proposal for definite no-results failure. Original service/namespace fail-stop and batch path remain. See [record](../../docs/files-scalar-create-panic-ownership-20261203.md).

2026-12-03 Authority explicit `RegisterNativeWALSuffix` groups only a complete fresh native command followed by one registered WAL-only domain. It keeps native committed/Pending and original Apply/Sync before staging leases, then shares one synchronous completion transaction. NativeRange and scalar prefix failure semantics remain. No wire/format or distributed gate changes. See [record](../../docs/authority-native-wal-suffix-screen-20261203.md).

2026-12-03 The isolated bounded server `direct.begin_prepare_batch` parallel scheduler is NOT_ADOPTED after its fixed three-pair K8 screen: median -0.93936%, 1/3 positive. Existing scalar per-item server scheduling and distributed admission remain. Actual RPC counts, full reads and RF3 evidence are retained separately from throughput rejection. See [record](../../docs/files-begin-prepare-parallel-screen-20261203.md).

2026-12-03 修复后 batchcmp 三轮真实三 Meta/三 Data 运行均 0 failures、完整读回和 RF3 SHA 对齐；结果是 whole-file aggregate，不能归因单个 begin/prepare 控制 RPC。

2026-12-03 `direct.begin_prepare_batch` treats an all-item explicit pre-Acquire busy response as bounded retryable backpressure; transport, malformed, partial, and mixed replies remain non-replayable. See `docs/files-direct-begin-prepare-batch-20261203.md`.

2026-12-03 Files' optional `direct.begin_prepare_batch` is transport-level fusion only: per-item admission and ownership remain scalar, and server/client cleanup must fail closed on mixed or unknown results. See `docs/files-direct-begin-prepare-batch-20261203.md`.

2026-12-03 The Auth native snapshot process gate now consumes root-set API output for both its positive and wrong-generation roots before child HashiCorp seed state is created; this removes test-only top-level manifest copying while preserving the same-host boundary.

2026-12-03 HashiCorp Authority restart reconciliation now batches bounded contiguous journal reads (128 entries/4 MiB) before the unchanged per-entry native replay. It is an I/O overhead optimization with fail-closed sequence/JSON checks, per-entry cancellation and no format or confirmation-boundary change; see [record](../../docs/authority-hashicorp-replay-batch-20261203.md).

2026-12-02 Files adds an optional `CreatePrepare` control capability that composes existing create-with-lease and begin/prepare handlers without merging either Authority range. Its method is a dispatched mutation. The fused response retains the exact handle after create and never turns post-send ambiguity into a second name; busy/fallback objects and malformed plans fail closed, clean fallback alone is replayable, and RF3/native Apply/Sync/Lease/Fencing/CAS/final Close remain. See [record](../../docs/files-create-prepare-fusion-20261202.md).

2026-12-02 Files adds a distinct generation-bound batch issuer contract. It proves the captured Files term/activation and signs credentials in one fresh Authority view; plain `BatchIssuer` remains weaker and cannot skip the middle begin/prepare Gate. Canonical hits take a post-prepare Gate. Lease/Fencing, RF3, native Apply/Sync and quorum are unchanged. See [record](../../docs/direct-begin-prepare-gate-reuse-20261202.md).


2026-12-01 Files consumes weighted `TransactBatch` for `direct.publish_commit`: the placement publication and its dependent namespace mapping share one durable Raft range while each native domain keeps its own Apply and Sync. Batch committers must preserve caller domains; no HashiCorp/paired emulation, no cross-domain atomicity and no reduction in native durability steps is claimed.

2026-12-01 HashiCorp first-start runtimes now persist versioned attempt and post-callback completion markers. Crash/release windows and per-member sidecar identity fail closed; complete applied post-cut prefixes allow follower rejoin while unfinished local attempts retain the receipt cut gate. This remains same-host lifecycle evidence, not weighted WAL/native conversion or cross-host/power-loss qualification. See [activation crash gate](../../docs/hashicorp-first-start-activation-complete-20261201.md).

2026-12-01 HashiCorp target preflight selects live receipt-cut comparison only while `bootstrap-state.json` is initializing with a first-start sidecar; after completed activation it keeps static target/inventory evidence while allowing later journal terms. Real three-process post-cut append, member cold reopen and failover pass. See [cold-restart correction](../../docs/hashicorp-conversion-cut-restart-20261201.md).

2026-11-30 HashiCorp conversion evidence now binds the first activation to a live Authority cut readback (`Last/Committed/Applied/HeadHash/DomainApplied` versus receipt). The check latches after successful first activation; later leader terms still validate static receipt/inventory without rejecting legitimate new journal entries. Weighted WAL/native conversion and physical qualification remain open. See ../../docs/hashicorp-conversion-cut-readback-20261130.md.

2026-11-30 Authority first-start rollout now uses per-runtime canonical hold/release markers: sidecar-marked initializing state cannot activate until completed conversion evidence and a matching release are durable. The marker is metadata evidence only; weighted WAL/native conversion, operator drain/fence, cross-host and power-loss remain open.

2026-11-30 Files direct CDC windows consume weighted placement.PublishBatch through an immutable VolumeInfo capability. The request/reply JSON page is bounded at 256 KiB and 64 objects while the existing authenticated 4 MiB RPC frame guard remains; unknown outcomes never replay or scalar fallback. See [Files CDC batch](../../docs/files-cdc-publication-batch-20261130.md).

2026-12-01 Authority migration fence retries require a fresh quorum barrier and exact leader/cut/native-watermark revalidation even when the canonical fence is already durable. This is a fail-closed retry correction; it does not add a cross-host, power-loss or external operator-fence qualification. See [retry quorum gate](../../docs/migration-fence-retry-quorum-20261201.md).

2026-11-30 Placement PublishBatch uses true term-bound Authority range commit with sorted unique existing key stripes and strict virtual planning; local locks own resources only. Unknown returns no confirmed Records and must not enter mapping or replay. No wire/volume change or file-throughput claim. See [publication batch](../../docs/placement-publication-batch-20261130.md).

2026-11-30 Authority adds weighted-only explicit TransactBatch: one caller/prepare, independent original domain entries, term-bound durable Raft range and ordered native Apply/Sync. No automatic Files consumer, per-file command reduction or throughput qualification. New syscall evidence carries conservative786144 including trace/identity observations. See [implementation/evidence](../../docs/authority-mixed-transact-batch-20261130.md).

2026-11-30 RPC exact-JSON writer candidate NOT_ADOPTED: fixed three-pair c1 median +3.6764% <5%, c8 +2.9146%, 712/712 integrity checks; original production codec retained. Carry cumulative747284 (including prior599310) into the next diagnostic budget. See [record](../../docs/rpc-frame-encoder-screen-20261130.md).

2026-11-30 Auth exposes SnapshotParticipant for existing Authority Capture/Restore gates; full typed state includes original payload hash/retirements/feed, max32MiB. Same-host weighted→three HashiCorp process recovery passes; see [record](../../docs/auth-native-authority-snapshot-20261130.md).

2026-11-30 Authority derives snapshot producer bindings from one fully validated target/Authority manifest and supplies them before bootstrap snapshot validation. Shared ordinary fallback and all group/epoch/config checks remain; see [record](../../docs/hashicorp-snapshot-producer-binding-20261130.md).

2026-11-30 Auth derives MultiUser from transaction-visible namespace keys before native commit/RAM publication. Legacy open repairs only the header, retaining applied/feed/catalog bytes and original consensus boundaries; see [record](../../docs/auth-first-namespace-policy-20261130.md).

2026-11-29 weighted Files consumes the original v1 AcquireAfterRelease kernel: local mutexes transfer cleanup ownership only; distributed decisions still use original Authority quorum/Sync/Apply. Fixed screen passed c1/c8 +10.7448%/+14.0008%; see [record](../../docs/files-release-acquire-screen-20261129.md).

2026-11-29 writerlease AcquireAfterRelease merges exact completed-lease cleanup with one new lease using existing v1 Remove semantics, preserving original consensus and durable Apply. The separate weighted Files ownership wiring/A-B now pass; see [kernel](../../docs/writerlease-acquire-after-release-kernel-20261129.md).

2026-11-29 HashiCorp Authority marker preflight now rejects missing/mismatched local signer keys and malformed local certificate DER before any Authority database or engine marker is created. See [record](../../docs/hashicorp-local-key-preflight-20261129.md).

2026-11-29 The per-handle direct durable Sync/Fsync elision was withdrawn because server core Handle durability is shared across sessions by inode; no client-local proof may bypass that boundary.

2026-11-29 Authority migration 增加多成员 fresh HashiCorp state seed：从已验证 CPFSAIM1 为每个 member 生成独立 `raft.db`/snapshot，失败保留至 quarantine；不改变 weighted WAL、应用格式或确认边界。

2026-11-29 T 私有 recorder 只在隔离副本观察 caller-rooted Meta RPC 阶段；共享 Gate cohort 和 Raft async Apply 不归属于 caller，主树 cluster 包未改。

2026-11-29 scalar Acquire免clone候选NOT_ADOPTED并撤回；当前writerlease规划仍clone，已有weighted WAL-only range Apply保留。TxExact公式不是所有副本的恒等式，但原screen FAIL和主性能未过门槛均保持；无新分布式接口，见[报告](../../docs/writerlease-acquire-borrow-screen-20261129.md)。

2026-11-29 RPC response 成功入队后由 writer 独占 retire，writeFrame 前移除 active；未入队由 handler 回收，取消不提前释放预算。三例 normal/race 各150 PASS及旧两断言失败留证，完整17QA与独立审核已完成；无 wire/确认边界变化，见[报告](../../docs/rpc-response-retirement-20261129.md)。

2026-11-29 Files 夹具显式区分 namespace 删除前重叠成功与删除后 ENOENT，不改变 RPC、共识或生产生命周期。旧失败与本步六QA分别保留，见[报告](../../docs/read-unlink-fixture-order-20261129.md)。

2026-11-28 HashiCorp Bootstrap 改等真实 ReadBarrier/FSM future并在等待后复核ctx/poison，普通写仍VerifyLeader，原term/quorum/native Sync/格式保持。旧四失败叶由离线WAL两条不同seq1证实；五case×20 normal/race各100叶PASS、三overlay负控真实FAIL，完整17QA/四实际ELF/八normal-race网络门禁通过。1415输入110d4d38…冻结，无文件吞吐A/B，不修已有poison WAL，20.5397倍写差距与迁移/在线重建/跨机掉电继续OPEN。 见[实现与证据](../../docs/authority-hashicorp-bootstrap-prefix-20261128.md)。

2026-11-28 weighted Bootstrap fresh-zero在prepare前比较新旧journal标量并拒绝engine未完成前缀，已有历史no-op不改、不作fresh read证明。真实expected-term提案/quorum/Apply/native Sync/RF3和Lease/Fencing保持，无新分布式接口；focused与三负控已完成、完整17QA及八项真实normal/race网络门禁已通过。 见[记录](../../docs/authority-bootstrap-cut-20261128.md)。

2026-11-28 weighted raw Entry单遍decoder筛选NOT_ADOPTED，c1中位−0.2922779556%/1正未达原门槛；Authority生产decoder回b188，五兼容测试+Fuzz保留。Entry/WAL/wire、quorum/Apply/native Sync/RF3及Lease/Fencing不变，无新分布式接口；候选真实八项网络QA不追授恢复树。 见[记录](../../docs/weighted-entry-decode-screen-20261128.md)。

2026-11-28 HashiCorp View/内部LeaderBarrier/migration fence quorum helper各保留真实新LogBarrier，只省其前重复VerifyLeader。无新公共分布式接口/协议或格式；migration clear仍直接Node以支持fenced状态，多数派丢失早期窗口与正常/实际race服务已实测。 见[实现与真实验证](../../docs/hashicorp-read-admission-20261128.md)。

2026-11-28 weighted Meta给同代default/child Files共享sealed-cohort Gate，每批仍真正ViewBarrier+generation check，后到者不能复用旧proof。Lease Acquire仍scalar，8986159显式内核保留，旧collector未恢复；无新RPC或格式，root拥有worker Close。 见[实现与实测](../../docs/meta-files-gate-cohort-screen-20261128.md)。

2026-11-28 Files collector候选真实三Meta/RF3合批少2,994 Authority Tx，但c8中位4.9902600961%未达原5%而撤回；生产Files仍scalar，8986159显式range内核保留。无新生产接口/格式。 见[筛选记录](../../docs/files-acquire-range-screen-20261128.md)。

2026-11-28 weighted Authority 接入可选 Raft ApplyBatch，仅 fresh stable 同 WAL-only 域合并 journal+applied；Writerlease 显式虚拟 AcquireBatch 与一次 StageBatch 所有权，native 域及 HashiCorp/paired 单条路径保持。无新 RPC/格式，Files collector 尚未接线。见[实现](../../docs/authority-wal-range-apply-20261128.md)。

2026-11-28 files begin+prepare同RPC候选未达到原性能门槛并撤回；当前无新capability或接口，原Gate/Acquire/RF3/Sync保持。见[记录](../../docs/direct-begin-prepare-screen-20261128.md)。

2026-11-28 files format-2 reads now use the existing BatchIssuer for at most three independently approved target/pages per fresh Meta view; exact token scopes and independent external Auth admission remain. See [read-page batch](../../docs/read-page-grant-batch-20261128.md).

2026-11-28 Authority migration fence 的 quiesce handler 现在覆盖“durable fence 后 evidence 写回前崩溃”的重试：同一 canonical fence 重新取 quiesce evidence 并 idempotent 返回原 source cut，不同 fence 仍拒绝。首次 fence 的 active/stable/quorum/native watermark gate 不变；不提供跨机 fencing、WAL/native conversion 或掉电资格。见 [`../docs/authority-fence-evidence-retry-20261128.md`](../../docs/authority-fence-evidence-retry-20261128.md)。

2026-11-27 `validateConsensus` 对显式 HashiCorp engine 要求 consensus 成员是等正权、正 priority 的静态 voter，HashiCorp/HTTP 成员 ID 与 pins 精确对应，并要求本地 Advertise 命中静态 Raft 地址；HTTP endpoint 与 Raft address 不做字符串比较。启动前 fail-closed 记录见 [配置门禁](../../docs/hashicorp-consensus-membership-gate-20261127.md)。

2026-11-27 RPC payload fast path 仅对本进程 json.Marshal 后且仍由该帧拥有的 payload 跳过重复 fitsFrame 预检；wire/手工帧仍完整校验，最终 Marshal/HMAC/长度边界不变。见 [RPC 记录](../../docs/rpc-payload-validation-fastpath-20261127.md)。

2026-11-27 direct.prepare 同 RPC 读证明候选筛选未采纳：主树保持原 fresh Gate/fresh RF3 与1384/e5a，私有候选仅留disk4；局部轮数变化不作吞吐、事务或生产API结论。见报告 `docs/direct-prepare-read-proof-screen-20261127.md`。

2026-11-27 Acquire cohort候选未采纳：三对c1/c8中位观察−0.579312%/+0.518242%，未达预声明5%；36DB无可观察整轮事务减少/多请求合批证明，完整QA/产品/首审PASS不能称提速。候选6prod+5newtests仅留disk4，当前Authority/Acquire生产仍single。 见[未采纳筛选](../../docs/writerlease-acquire-cohort-screen-20261127.md)。

2026-11-27 cleanup gate内候选NOT_ADOPTED，当前无ReleaseBatchFunc；原ReleaseBatch/Authority确认与格式保持，真正groupcommit仍须multi-entry owner与虚拟prepare/StageBatch。 见[筛选](../../docs/cleanup-gate-cohort-screen-20261127.md)。

2026-11-27 Authority 普通 weighted Transact 动态准入后再次核标量 cut 与 Activation/activeTerm，变化安全拒绝并由新显式请求重新准入；本机检查不替代原 quorum。真实 journal Tx→RAM 发布暂停复现旧代码提交重复序号后 fail-closed；修复保留原共识/持久边界。 见[准入修复](../../docs/authority-admission-cut-20261127.md)与[拒绝筛选](../../docs/placement-native-atomic-screen-20261127.md)。

2026-11-27 [publish_commit候选](../../docs/direct-publish-commit-lock-screen-20261127.md)正确性/两轮真实weighted+Hashi普通及实际race通过，但三对c8−4.550%、0/3正向，NOT_ADOPTED。主树原锁/两事务仍在，没有新分布式接口或wire/格式；native Authority合并仅审查，snapshot恢复须原顺序，禁止ahead旁路。

2026-11-27 [Files状态锁筛选](../../docs/files-state-wakeup-screen-20261127.md)三对无吞吐收益，候选已撤回；没有新增分布式接口、wire/依赖或格式。current仍原状态锁/原事务，后续短锁化必须防dropLease提前ReleasePrepared与cleanup预算丢失，不能用本机owner替代native Lease/Fencing。

2026-11-27 files direct.begin短锁预占有界pending/cleanup/mutation，snapshot后释放file，持久Acquire与签票不持namespace/file锁；最终复核原session epoch、handle/file/cache、pending、writeEpoch与期限。原分布式Lease/Fencing及native准入保持，无新wire/API，见[实现](../../docs/direct-begin-lock-boundary-20261127.md)。

2026-11-27 Authority 进程测试端口改为父 socket 全生命周期保留、逐 child 继承 FD；新的 SecureTransport.Listen 为本地 adapter，nil 默认与原认证保持。RPC 优化独立 park，原 race 端口失败保留。见[记录](../../docs/hashicorp-listener-handoff-20261127.md)。

2026-11-27 Authority 可选 TransactWithPostCommitProof/ViewAfterCommit/Revoke 仅复用同操作成功 weighted proposal 的 exact cut；实际 native Sync 必须执行，任何 cut 不符回原 barrier，已知失活/fence 拒绝。proof 不进 wire/session/后台；低层调用方必须实际结束时撤销，见[契约](../../docs/postcommit-quorum-proof-20261127.md)。

2026-11-26 Hashi已激活同term leader因dispatch backlog短窗不得触发Meta退役；Authority限定self/Started/activation/非suspend-poison条件，原Node进度和所有业务准入保持。见[独立修复](../../docs/hashicorp-dispatch-readiness-20261126.md)。

2026-11-26 Authority新增RegisterWALOnly/StageApplyFunc/StagedApply显式注册契约，生产仅writerlease：完整校验的有界delta跨默认同步journal+Applied+Hashi hook事务，提交后Publish，失败Discard；旧pending/abort/replay与native域保留原Apply。无新RPC/日志或卷格式，不是多命令group commit；主树与真实weighted/Hashi产品门禁、A/B见 [记录](../../docs/writerlease-wal-atomic-apply-20261126.md)。

2026-11-26 writerlease 普通 Apply 在 Authority 已验证 journal hash/decision 后，对已应用非零 seq 幂等；HashiCorp reconciliation 后上游可能重复旧 index，fresh 状态仍必须完整重建。见[恢复修复](../../docs/writerlease-replay-idempotence-20261126.md)，不改变原 Sync/quorum 或格式。

2026-11-26 writerlease.Manager 新增 bounded exact ReleaseBatch；files 可选接入单 worker，在 Acquire 前预留 MaxPlans cleanup budget，立即处理并只合并既有积压。共识/格式与确认边界不变，详见 [cleanup batch](../../docs/lease-cleanup-batch-20261126.md)。

# cluster：集群基础协议与组件目录

2026-11-27 RPC steady-state 的 `frameAuthenticator` 由每个连接方向的读/写循环独占，复用 HMAC 与按完整 MAC 输入长度限制在 64 KiB 内的 scratch；大输入流式认证，不保留大型 buffer。握手及原 `frameMAC/signFrame/validFrame` 保留，全部 wire 字段、每帧 MAC/seq/身份/到期/deadline/资源检查不变。签名字符串独立持有，reader/writer 不共享 keyed state，无全局 pool/凭据 cache；循环退出后释放对象引用，不宣称密钥内存清零。新 oracle/真实 WebSocket 测试验证跨帧复用与并发、坏签名拒绝、取消/关闭/连接内到期；完整root/实际weighted及Hashi普通/race与1540项审计通过。512B签名/验签1/0分配，但三对c1 +2.10%、c8 −1.71%，无整体收益，见[报告](../../docs/rpc-frame-authenticator-20261127.md)。

2026-11-26 新增可选 `BatchIssuer`：输入是有序、独立批准的精确 grants，成功时逐项同序返回 credentials，失败不得返回部分凭据。它不合并 target/object/upload/attempt scope，也不增加 wire protocol；Meta 将 RF3 三副本签票放进一次 fresh Authority ViewBarrier。详见 [Meta RF3 grant batch](../../docs/meta-rf3-grant-batch-20261126.md)。

继承[存储层约定](../AGENTS.md)和[根约定](../../AGENTS.md)。

2026-11-26 `rpc.go` 的 `frameMAC` 对小 payload 用单一长度前缀 buffer 保持 `cpfs-rpc-v1` 原始字段字节并减少每帧短生命周期分配；超过 64 KiB 的 payload 保留流式旧路径，避免大 `RawMessage` 复制。协议字段/顺序、HMAC、资源限制和确认边界不变。受控结果见 [RPC frame MAC hot path](../../docs/rpc-frame-mac-hotpath-20261126.md)，只属于本机 microbenchmark，不是端到端性能资格。

2026-11-26 `requestMAC` 使用一次长度前缀 text buffer 保持原 HMAC 字节协议并减少
请求认证的短生命周期分配；`VerifyRequest` 的授权、过期、节点/对象范围与签票边界
不变。详见 [request MAC hot path](../../docs/request-mac-text-hotpath-20261126.md)。

2026-11-26 `VerifyCredentials` 使用无切片 token 分割，并对小 grant 使用无 map 的
重复检查；大 grant 仍走有界 map，token MAC/过期/epoch/节点 scope 语义不变。详见
[credential verification hot path](../../docs/auth-verify-alloc-hotpath-20261126.md)。

本目录同时是实际 Go 基础包 `cluster` 和集群组件目录。基础包只拥有传输、身份、签票原语、Registry与持久门禁，不能导入子包形成聚合入口；业务调用方直接导入所需公开包。

| 子包 | 实际职责 |
| --- | --- |
| [auth](auth/AGENTS.md) | 持久账号/namespace/AK目录、资源策略、撤销feed和精确STS |
| [authority](authority/AGENTS.md) | Meta/Auth共用应用WAL、确定Apply、quorum门禁和Raft适配 |
| [placement](placement/AGENTS.md) | RF3选址、命名空间内容索引、DataVolume内存路由、整卷CAS迁移与GC原语 |
| [files](files/AGENTS.md) | 远程core.Access、文件会话/租约与精确传输计划 |
| [writerlease](writerlease/AGENTS.md) | Meta Raft 中的持久范围 Writer Lease、epoch、FenceAll 与 WAL-only 重放 |
| [backup](backup/AGENTS.md) | 协调镜像、manifest、完整与单空间离线恢复 |
| [data](data/AGENTS.md) | 不可变对象HTTP流、完整性校验、签名回执与有界转发 |
| [gateway](gateway/AGENTS.md) | 对等发现、服务租约与HTTP/WS路由 |

- `rpc.go` 使用标准 HTTP listener 和 WebSocket 提供有界控制 RPC；文件 body 不放入控制消息。常见可打印 ASCII
  帧的 `fitsFrame` 只做无分配精确 JSON 长度计算，特殊转义字段回退 `encoding/json` 并校验 RawMessage；最终
  writer 仍执行标准 marshal、HMAC 签票和资源上限检查，不能把预检优化当作确认或安全边界变化。
- 调用者拥有 listener/HTTP server；RPCServer.Close 显式取消并关闭升级连接，HTTP Shutdown 不负责它们。
- RPCClient 拥有升级连接、读写循环和待处理请求；Close 等待其循环退出。Handler 必须响应 context 取消，取消不能回滚已持久化操作。
- 长期身份 key 与各节点 token/临时 secret/receipt 用途 key 隔离。STS 仅转换调用方已批准的 grant，不解释文件 ACL，也不提供独立持久性或选主。
- HMAC 认证完整小型控制消息/描述，数据只由上层使用 XXH3-128 校验。明文可信内网不提供保密；不增加 TLS 或在线秘密封装。
- 共识状态由 authority 与 utils/raft 管理，RF3由 placement/data 负责，文件语义由 files 负责；本基础包不代替这些职责。
- `config.go` 读取严格 JSON 角色凭据；client/reader 不持有节点密钥，data 只持有自身密钥，meta 持有签发和长期身份集合。节点替换磁盘的 incarnation 与集群恢复 incarnation 分开。
- `registry.go` 维护有界、可过期的节点租约和能力描述；登记 ID 必须等于已认证 node Principal。租约只决定放置和路由，不替换对象索引中的副本身份，也不构成选主或 fencing。

验证基础包：`CGO_ENABLED=0 GOWORK=off go test ./fs/cluster`；整个目录族用 `go test ./fs/cluster/...`。生命周期、并发与取消追加相应包的 `CGO_ENABLED=1 GOWORK=off go test -race`。

- Consensus配置只定义固定成员/物理身份；weighted engine 使用权重/优先级，HashiCorp engine 使用独立静态成员地址与 TLS pin，不在共识层按meta/auth角色分支；typed服务组装状态机与RPC身份。MetaServers只是发现种子。Region是网络区域标签，不能用于授权；带服务路径的HTTP(S)地址允许Gateway定向复制。Consensus.Generation用于新组灾备发现，STS AuthEpoch/incarnation另管业务票据。

- PersistentGate 持久保存 epoch/incarnation，只有带本节点用途密钥签名的更新才能前进；同 epoch 不换 incarnation，重启不回退。返回已签名的精确 ACK；切换后旧 STS 不再通过。

- Issuer 是带 context 的 Meta 已批准 grant 签发回调；独立 Auth 可替换签发位置，不能授予客户端自行布局或发布版本的权限。auth 角色凭据独立于 Meta/Data/client。

- 名称与 opaque ID 的纯规则直接使用 fs/namespace；本包不保留旧 CanonicalNamespace/ValidNamespaceID 转发或别名。
- Config 的可选静态 namespace catalog 将展示名映射到不变 opaque ID，空名称/root 为默认空 ID；服务身份不带用户 scope。RPC Principal.NamespaceID 只来自已认证 Identity，客户端声明不改变归属。AuthorizeGrant 以原始 AK 核对角色、有效期和 namespace；多用户客户端禁止用可重名 Principal 替代 AK，后台仅唯一 Meta 服务身份可显式选择已登记 scope。
- 非默认 Grant.NamespaceID 进入完整票据 MAC 并使用 token version 2，让旧节点拒绝；默认空间继续 version 1。验证时要求 token 版本与 namespace 是否为空完全匹配，不能降级或改 scope。对象/卷的最终对应关系仍由上层 Meta/Data 核对。

- 用户STS的origin AK和持久credential revision以token v3绑定；Persistent RevocationGate事务落盘后更新内存，凭据撤销不能因Data重启失效。节点用途key签名安装与精确cursor ACK防止回退；撤销只阻止后续请求准入，不撤回已传出的字节。

- PersistentGate/RevocationGate.Guard以独立操作锁将不可逆节点删除与代数/撤销安装排序，callback可读取当前Authority/State但不得递归更新门禁。

- RevocationGate另存{authority generation,cursor}事务header，推进代数或迁移旧库从0全量拉取，不从历史AK事件max推导cursor；历史revision floor/tombstone永久保留。恢复Auth退休旧AK的低revision禁用事件只加强墓碑，不降低floor；低revision启用必须拒绝。cursor持久化失败不能返回签名ACK；同代数查询不阻塞正在传输的节点操作。
2026-12-01 HashiCorp first-start sidecars are now checked against the local initializing member state before runtime open; the completed-state path keeps static receipt/inventory checks and permits later journal advancement. This is a local digest gate, not WAL/native conversion or cross-host/power-loss evidence. See [seed readback](../../docs/hashicorp-first-start-seed-state-readback-20261201.md).
2026-12-04 Files 批量 close 的 inode 锁序在加锁后直接复用到 defer 解锁，去除一次分配和 sort；不改变分布式确认边界，也没有新的性能矩阵。见 [`docs/files-publish-close-lock-order-reuse-20261204.md`](../../docs/files-publish-close-lock-order-reuse-20261204.md)。

2026-12-04 HashiCorp offline target-state transfer now checks inventory paths against both source and destination member trees before any read/write; see [record](../../docs/hashicorp-state-transfer-inventory-isolation-20261204.md).

2026-12-04 HEAD `1b728f7a` real HashiCorp Authority netns/veth majority/fence/read-admission gates passed normal/race; see [evidence](../../docs/authority-hashicorp-netns-current-1b728f7a.md).
2026-12-04 Authority whole-target proof compares same-leader initial/final seed history/tree while preserving independent follower-local log evidence. 见[记录](../../docs/hashicorp-whole-leader-window-history-20261204.md)。
2026-12-05 RPC 大帧认证继续保持完整 HMAC 输入与 64 KiB retention 上限；大 payload 分支只把有限 metadata prefix/suffix 放入连接私有 scratch，metadata 自身超限仍流式写入。字段顺序、签名、资源限制和确认边界不变。独立 oracle 与 2 MiB metadata 负控覆盖；256 KiB reuse sign/verify 分别为 64/0 B、1/0 alloc，属于微基准，不是端到端性能资格。见 [记录](../../docs/rpc-frame-authenticator-large-payload-20261205.md)。
2026-12-05 follow-up 将大帧 metadata 预算计算移入 streaming 分支，避免普通小帧增加第二次字段扫描；legacy HMAC、64 KiB retention 和大 metadata 负控不变。见 [记录](../../docs/rpc-frame-authenticator-large-payload-20261205.md)。
2026-12-05 大帧 HMAC streaming fallback 用连接私有1KiB数组分块写超限 metadata，避免将2MiB字符串转换为临时整块 `[]byte`；字段顺序、长度前缀、owner-loop与64KiB retention不变。2MiB metadata sign/verify为64/0 B、1/0 alloc，仅局部 micro 证据。见[记录](../../docs/rpc-frame-authenticator-streaming-metadata-20261205.md)。

2026-12-05 大帧 HMAC 的 streaming fallback 对超限 metadata 使用连接私有 1KiB 分块，避免把多MiB字符串转换为临时 []byte；wire字节、长度前缀、64KiB retention 和 oracle 不变。2.25MiB metadata reuse sign/verify 为64/0 B、1/0 alloc，仅局部 micro 证据。见 [记录](../../docs/rpc-frame-authenticator-large-payload-20261205.md)。
2026-12-05 RPC outbound size admission now records the conservative max-sequence/max-signature proof next to each queued request/response, so the single writer does not recompute the same bounded JSON-size check. The writer still enforces the final encoded frame limit; payload validation, sequence/signature, wire bytes and quorum/Sync/RF3 boundaries are unchanged. This is a local hot-path optimization only; no end-to-end qualification. See [record](../../docs/rpc-frame-size-admission-reuse-20261205.md).

2026-12-05 Authority 新增离线 HashiCorp pre-start package plan/checkpoint；仅组合已有 root/seed/bundle 校验、exact fence/membership digest 与未启动 rollback quarantine，不授 WAL/native、Node.Start、fence/serving 或跨目录原子性。见 [记录](../../docs/hashicorp-prestart-package-executor-20261205.md)。
2026-12-05 `cluster/authority` 向 rollout 暴露 `MigrationFenceSHA256`，只计算去除 operation token 的稳定 fence digest；它不改变 fence JSON/共识格式，也不实现 started rollback executor。见 [记录](../../docs/migration-rollout-started-rollback-intent-20261205.md)。
2026-12-05 Authority operation Begin/End responses now have live-safe token/base-fence validation helpers; they do not reopen the source bbolt writer or provide owner/target lifecycle proof. See [record](../../docs/authority-operation-response-validation-20261205.md).
2026-12-07 Authority migration operation proof is routed through the
channel-owned Meta/Auth owner-drain session and samples local QuiesceProof
only while that barrier is held. Exact operation/fence/evidence validation is
required; this is not target/quarantine or cross-host qualification. See
`../../docs/migration-rollout-owner-proof-rpc-20261207.md`.
2026-12-09 HashiCorp membership plans are now carried through the product config path: `membership_plan_file`/`join_existing` install the caller-validated plan in `authority.HashicorpConfig`, plan pins replace the static pin table for the planned voter set, and `authority.membership.config|add|remove` expose admin-only Raft configuration changes over authenticated control RPC. `authority.membership.*` still commits through the upstream configuration log; the plan is authorization only. Real four-process product evidence covers bootstrap 3 → AddVoter meta-4 → rolling plan revision 2 → RemoveServer meta-3 → leader SIGKILL and continued writes (PASS 5.66s on disk4). The offline `server membership-plan` CLI is implemented; online pin rotation remains OPEN; same-host loopback only, not cross-host/power-loss qualification.

2026-12-10 Reverse migration operator API: `fs/cluster/authority` now exposes bounded source-file preparation, deterministic journal-bound staging, strict prepared manifest/engine/journal/domain/weighted-Raft validation and one-rename quarantine for a stopped HashiCorp→weighted conversion. The product command lives in `cmd/server`; no native DB, Data object, serving grant or production default changes. Retained real cut 47 passed the product lifecycle and a real 16 MiB prepare SIGKILL gate. CLI-only processes and same-host SIGKILL are not cross-host or power-loss evidence. See [record](../../docs/authority-hashicorp-reverse-cli-20261210.md).

2026-12-10 HashiCorp reverse genesis stays inside `fs/cluster/authority`: the new offline primitive converts a stopped target journal to a fresh weighted identity/Raft group without copying native DBs or starting serving. It publishes v2 `authority-reverse-genesis.json`; the real retained target cut 47 replayed to the same cut. CLI, native/Data readback, started-rollback composition, cross-host and power loss remain OPEN. See [record](../../docs/authority-hashicorp-reverse-genesis-20261210.md).
2026-12-14 `cluster/files.AsyncCompactor` now has a local quiet-window scheduler to keep representation replacement out of active raw-first write bursts. This is a scheduling hint only; Data RF3 receipts, Authority admission, namespace CAS, lease/fence and Sync boundaries remain unchanged. See `files/AGENTS.md` and the profile record.
2026-12-14 Direct fixed/raw control fusion: the optional Files capability `begin_prepare_full_window` removes one Meta control round trip for complete chunk-aligned non-zero windows while retaining the old path for partial writes and old peers. No RF3, Lease/Fence/CAS, namespace Sync or volume-format boundary changed; only focused same-host evidence exists so far. See [record](../../docs/writepath-begin-prepare-aligned-20261214.md).
2026-12-15 Compatibility HTTP transfer admission now binds the successful STS credentials verification to the exact request before the deadline context is installed. The later plan/object VerifyRequest still checks expiry, scope, request MAC and body hash; it reuses only the already-derived token secret, removing duplicate token JSON/MAC work for remote local-export writes. This is a local request-path optimization with no wire, lease, namespace, ACK or Sync change. Focused cluster/files tests and race are required; unrelated distributed matrices are not.
2026-12-15 Files compatibility transfers bracket body/hash/core write/ACK with the optional local foreground scheduler hint. This is not a distributed lock or a wire capability; Lease/Fencing, CAS, Sync and receipts are unchanged. See [record](../../docs/writepath-http-foreground-transfer-20261215.md).
2026-12-15 Static identity write MAC: `SignIdentityRequest`/`VerifyIdentityRequest` cover target, session, handle, offset, object size/hash and request ID for the local-export fast lane. This is separate from Authority STS transfer credentials and never grants cross-node/object access; callers must bind the scope to live session/handle ownership and validate the complete body. Validate the focused MAC tamper tests with affected package normal/race/vet/build.
