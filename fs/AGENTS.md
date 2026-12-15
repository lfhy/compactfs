2026-12-15 Remote Data client reuse: direct read windows and RF3 object uploads share one short-lived `clusterdata.Client` with an immutable exact-Transfer credential table; renewed grants use a fresh client. HTTP transport, slot bound, descriptor/hash, receipts, Lease/Fencing, CAS, Sync and confirmation remain unchanged. Validate affected Files normal/race/vet/pure build only; no FIO or unrelated matrices. See [record](../docs/writepath-data-client-reuse-20261215.md).

2026-12-15 Remote raw fallback descriptor reuse: the busy `begin_prepare` fallback reuses the known raw hash with `NewRawDescriptor` only for an exact raw representation; compressed/mismatched/invalid bodies retain `NewScopedDescriptor`. No RF3, Lease/Fencing, mapping CAS or confirmation change. Validate only affected Files normal/race/vet/pure build; no FIO or unrelated matrices. See [record](../docs/writepath-raw-fallback-descriptor-20261215.md).

2026-12-15 Remote raw-read hash reuse: after Data verifies a canonical raw representation's encoded hash and exact length, Files returns the owned bytes without a second raw hash; compressed/CDC/mismatched references retain full DecodeVerified. RF3 grants, descriptor checks and fallback remain unchanged. Validate only affected Files normal/race/vet/pure build; no FIO or unrelated matrices. See [record](../docs/writepath-raw-read-hash-reuse-20261215.md).

2026-12-15 Remote raw-first write pipeline: `files.File.directWriteAt` uses an authoritative read-only stat before bounded eight-worker scheduling of complete in-EOF fixed windows; EOF extension and all legacy/partial/create-lease paths stay serialized. The existing per-window Lease/Fencing, RF3 receipts, mapping CAS and Sync confirmation remain unchanged. Validate only affected Files normal/race/vet/pure build; no FIO or unrelated matrices. See [record](../docs/writepath-raw-first-window-pipeline-20261215.md).

2026-12-15 Remote direct-read batching: fixed-chunk Files sessions may request up to 64 contiguous direct plans in one control RPC, while the client bounds Data reads to eight concurrent windows and retains the single-window path for old/CDC peers. This is an additive transport capability; RF3 grants, version checks, namespace/placement CAS, Sync and volume formats are unchanged. Validate only affected Files tests/race/vet/pure build; do not run FIO or unrelated RAID/EC/long matrices. See [record](../docs/writepath-direct-read-batch-20261215.md).

2026-12-10 Offline Authority migration staging recovery: `fs/cluster/authority.QuarantineIncompleteAuthorityMigrationStaging` locks the stopped source, revalidates its manifest/engine/database cut, requires the destination and explicit quarantine absent, and moves only a deterministic staging directory that is incomplete or fails exact destination validation, using an atomic rename and syncing both changed parents. Valid complete staging, overlap, symlinks and an existing archive fail closed; source and destination bytes are unchanged, and a later normal prepare validates and publishes. The real product SIGKILL gate exercises the new CLI action, prepare and rollback; retained PASS 1.61s and `-count=3` 4.627s. Same-host PASS only; multi-member orchestration, production default, cross-host, power loss, 24h and formal performance remain OPEN. See [record](../docs/migration-authority-prepare-interrupt-20261210.md).

2026-12-09 K=8 whole-file placement prepare 摊销：`fs/cluster/placement.PrimePrepareVolumes` 在一次 ordered placement range 内提交一个 K≤8 batch 的 cold-slot volume seal/create，随后每文件仍独立 Prepare（自己的 reservation/upload/attempt plan、lease/fence/epoch/CAS、RF3 receipts 和 `durable_closed`）。修正旧归因（fixture 漏注册生产 native batch）后 K=8 稳态 placement-tx≈0.16/file；单 writer cold 64-slot 配对 A/B 中位 201.7→212.7 files/s（+5.45%），placement-tx 0.371→0.191、authority-tx 1.488→1.129；warm/8-writer 只记录结构性 Tx 下降，不声明吞吐。无 wire/卷格式变化；同宿主 fixture，产品多进程/跨机/掉电/24h/正式性能仍 OPEN。见[记录](../docs/writepath-placement-prepare-prime-20261209.md)。

2026-12-09 `fs/cluster/data` 增加有界准入队列：`AdmissionWait` 默认2s、`AdmissionQueue` 默认4096，Server与Forwarder共用 `acquireAdmission`；超时/队列满仍是预读 body 的确定 ErrBusy。生产默认16 Data槽下8/32 writer K=8 whole-file由失败转为PASS（32 writer off 260.1/271.6/284.7 files/s）。无卷格式/Sync/RF3/Lease变化；跨机/掉电/24h/正式性能OPEN。见[记录](../docs/data-admission-queue-20261209.md)。

2026-12-09 Placement Data-capacity retry budget: only the exact pre-admission `503`+`ErrBusy` path now retries 30 bounded jittered times (~6.5s) instead of 10 (~1.9s), so a 32-writer × K=8 v4 fixture run that previously failed on transient saturation now passes. The matched single run did not show a v4 throughput or p99 gain (262.3 vs 270.0 files/s, 205.7 vs 179.3ms), and production Data defaults/cross-host/power loss/24h/formal performance remain OPEN. RF3, receipts, lease/fencing/CAS, Sync and formats are unchanged. See [record](../../docs/writepath-capacity-busy-budget-20261209.md).

2026-12-09 RAID/EC rebuild commit-record replica failure is now scoped on real Local members: `TestArrayRebuildCommitRecordFaultFailsClosedAndResumes` replaces member 0, fails only its `/objects/` record write during rebuild, and proves the durable cursor stays at zero with sibling records present while `Stat` fails closed; clearing the fault and resuming the same state directory converges all 9 records (8 live + 1 tombstone), reads every payload back and hides the tombstone. `-count=3` 0.662s, focused race 1.341s, backend 16.000s. Same-host injection only; physical faults, cross-host, power loss and formal performance remain OPEN. See [record](../docs/array-rebuild-record-replica-eio-20261209.md).
2026-12-09 Files generation retirement now waits for committed control acknowledgements: `Files.HoldRetirement` and `Files.Close` form a scoped barrier around serving-drain begin, and `beginMetaServingDrain` releases the hold only after the RPC writer attempted the response. The deterministic external-supervisor race EOF is closed without changing generic `RPCServer.Close`; normal/race lifecycles and the files package pass. No volume format, RPC wire, Sync, RF3, Lease/Fencing or confirmation-boundary change; a disconnected client can still lose an ACK and must query applied status. See [record](../docs/files-retirement-ack-hold-20261209.md).
2026-12-04 Auth source checkpoint可在target消费前只读比较authenticated capture、停止源和新checkpoint的native watermark/逻辑digest；外部operator仍需证明fence/Stop/Wait。见[记录](../docs/auth-checkpoint-stopped-source-preflight-20261204.md)。

2026-12-04 Auth新增原Authority native section→离线raw DB能力，沿原schema/marker/digest完整验证；无新卷格式、导出参数、quorum或确认边界变化。 见[实现与实测](../docs/auth-authority-source-checkpoint-20261204.md)。

2026-12-04 迁移quiesce内的Authority本地所有权争用明确拒绝并释放native callback；原Auth全callback Apply排空/proof v1、卷格式、Lease/Fencing、RF3、Sync和确认边界保持。 见[修复与实测](../docs/authority-migration-quiesce-lock-order-20261204.md)。

2026-12-04 weighted source capture 复用原 Authority gate→fresh quorum→Apply 窗口和 native participants/readers；产品提供本地 quiesce，不把它当全员 drain。新增 wrapper/membership 兼容与输出上限不改变卷、Sync 或默认 engine。 见[实现与实测](../docs/weighted-source-capture-20261204.md)。

2026-12-04 Files migration proof uses an immutable callback-owned namespace scope after original drain/flush; never recursively acquire the pinned namespace RLock behind a queued writer. Local lifecycle repair only; no owner-drain or distributed qualification. See [record](../docs/files-quiesce-proof-writer-lock-20261204.md).

2026-12-04 Authority activation intent只固定本地转换/激活重放；不改变core、FUSE/Afero/NBD选项、RF3、Lease/Fencing、卷格式或确认边界。完整生产切换仍需coordinator原proof/plan消费者。 见[实现与实测记录](../docs/hashicorp-activation-transition-intent-20261204.md)。

2026-12-04 whole-target collector归cluster/authority，直接使用父cluster认证RPC，不引入导出协议依赖。原source/seed/工件与跨成员identity/application绑定，不改变FUSE/Afero/NBD、RF3、Lease/Fencing或确认边界；授权协调器仍OPEN。 见[实现与实测记录](../docs/hashicorp-whole-initialization-transition-20261204.md)。

2026-12-04 Authority 联合初始化证据与 Meta/Auth 实际进程接线新增局部验证入口；fs/core、三种导出、卷格式、Lease/Fencing、RF3 与 Sync 边界保持，完整迁移授权继续独立验收。 见[实现与真实验证](../docs/hashicorp-initialization-transition-capture-20261204.md)。

2026-12-04 Authority seed-history只验证原seed后的控制缺口，不改卷、native snapshot、Sync/RF3/租约、core或FUSE/Afero/NBD选项；没有新默认配置、CLI或RPC。 见[实现与真实回归](../docs/hashicorp-seed-history-verification-20261204.md)。

2026-12-04 首启协议2的 origin/intent 归 Authority；不改卷、WAL、native snapshot、Sync、RF3 或 Lease/Fencing 确认边界。局部持久授权尝试历史不能代替完整迁移证明。 见[实现与实测记录](../docs/hashicorp-serving-authorization-history-20261204.md)。

2026-12-04 member-local观察复用完整native/durable恢复链及原本地Apply所有权；不改导出、卷格式、Sync、RF3或Lease/Fencing确认边界。 见[接口与实测记录](../docs/hashicorp-member-state-capture-20261204.md)。

2026-12-04 Authority 新增本地 trusted-operator release plan/resume，不修改导出、卷/WAL/快照格式、RF3 或确认边界。逐成员授权不等于跨目录原子切换，业务仍须原 fresh quorum/generation/lease/fencing。 见[执行与验收记录](../docs/hashicorp-serving-release-plan-20261204.md)。

2026-12-04 初始化效应仅是历史本地观察；完整 native/durable 验证先行，保留原导出、Sync、RF3、租约与卷格式。 见[实测记录](../docs/hashicorp-initialization-application-effects-20261204.md)。

2026-12-04 Actual Meta/Auth initialization capture v1 now binds immutable product owner milestones to one complete Authority durable/native/barrier window and exposes exact authenticated admin RPC/CLI. Same-host actual product normal/race and all five main gates pass on 1,650 frozen inputs after independent Gateway fixture repair a0c828d7. Historical local observation only; transition proof for every member, initialization effect classification, durable release plan and fenced rollback and performance/physical qualifications remain OPEN. See [record](../docs/hashicorp-product-initialization-capture-20261204.md).

2026-12-03 Weighted Authority now preserves definite no-index preappend refusal without retiring activation; nonzero proposals and either existing unknown cause retain original ErrIndeterminate/retirement. Real old4FAIL+1positive, fixed Authority/Lease normal/race and all main gates pass on1639 frozen inputs. No API/format/Sync/quorum or throughput claim. See [record](../docs/authority-weighted-preappend-refusal-20261203.md).

2026-12-03 Current clean3989 SDK264 runtime diagnostic retained full reads/RF3,2complete parsed Meta/Data traces,11joined processes/14rebound ports and102artifact audit. External root preflight FAILED then shell continued: no quiet-window or overall/performance PASS, no rerun. Aggregate syscall/sched waits are diagnostic only, not ACK fractions; original Sync/quorum/RF3/fencing/Close and formats unchanged. See [record](../docs/multiwriter-runtime-trace-20261203.md).

2026-12-03 Linked File Close now retires local references under the existing topology read lock after original successful sync/opMu ownership; orphan observation stays inside that lock, and orphan fallback preserves the original write-lock recheck/reap/retry path. Actual old Create-gate timeout and predicate-outside-lock orphan negative retained; fresh affected normal/race and full test/vet/pure build all pass. No new API/format/durability or throughput qualification. See [record](../docs/core-linked-close-topology-20261203.md).

2026-12-03 Fused create/prepare dispatcher Gate fold was withdrawn after fixed A/B. Original core/files Gate/Sync/RF3/quorum/fencing and all exports remain; correct private candidate is not current behavior. See [record](../docs/files-create-prepare-gate-screen-20261203.md).

2026-12-03 Authority.VerifyHashiCorpDurableState consumes the owned Raft/snapshot observation within the existing native verifier Apply window, binds original source plus actual snapshot reconstructions and one complete recovery chain. No storage option, export path, format, Sync or default-engine change. See [record](../docs/hashicorp-durable-state-verification-20261203.md).

2026-12-03 Online native verification is separate from restoration and serving authorization. Existing core/export storage options and Sync/RF3/quorum/lease boundaries remain; native participants only compare active state with an owned private reconstruction and report cleanup errors. See [online verification](../docs/hashicorp-online-native-verification-20261203.md).

2026-12-03 Cold HashiCorp startup verifies snapshot plus retained history against complete namespace, placement, writerlease and Auth native contents, keeping the already-durable Authority cut. This does not weaken regular runtime restore, synchronization, lease/fencing or product admission. See [cold replay record](../docs/hashicorp-native-cold-replay-20261203.md).

2026-12-03 HashiCorp first-start live re-election now validates and reuses its historical Complete after the original fresh activation path, rejects future-term evidence and missing Complete after this process has successfully activated, and preserves original canonical bytes/no-replace publisher semantics. Real old-source three-process same-PID term3→4 fails; final normal/race and main gates are recorded separately. All volume/marker formats and public APIs stay unchanged. Coordinator activation/readback, verified whole-target transition and actual product qualification remain OPEN. See [record](../docs/hashicorp-first-start-live-reelection-20261203.md).

2026-12-03 First-start serving quarantine adds versioned local evidence and an explicit trusted-operator admission API, not a distributed lease or new storage option. Files RequestAdmission protects protocol entry before namespace/account/watcher effects; original core/native/quorum/fencing/Sync boundaries remain. Volume formats and legacy hold bytes are unchanged. External proof consumer/complete conversion remains OPEN. See [record](../docs/hashicorp-first-start-serving-hold-20261203.md).

2026-12-03 Authority.ObserveHashiCorp now joins a real quorum/FSM barrier, validates same-term leader and owned immutable identity, reads one persisted application/FSM/head cut, requires every registered native watermark, and consumes Node.ObserveStore under existing lifetime/apply guards. Mandatory shared bounds, owned result/digest and zero-on-error semantics are covered by real runtime tests and full normal/race/repository/vet/pure-build gates. This is a local observation only: snapshot/native-content/authorized-transition/service-ready proof remain excluded; actual coordinator activation/readback conflict stays OPEN. See [record](../docs/authority-hashicorp-runtime-observation-20261203.md).

2026-12-03 Scalar Files create-with-lease now registers one cleanup-owner defer before reserving its permit. Panic/unknown transfers the exact planned token asynchronously; definite no-proposal only refunds its permit; successful handle installation alone transfers ownership. No native/Sync/quorum/ACK/format change or new performance claim. See [record](../docs/files-scalar-create-panic-ownership-20261203.md).

2026-12-03 Weighted Meta opts complete namespace-create + WAL-only writerlease suffix ranges into Authority completion grouping: journal Tx3→2 with original namespace Apply/Sync, command bytes, quorum and ACK boundary. No storage option, CLI/TOML, export protocol or volume format changes. Same-host scalar whole-file screen median +5.69246%; separated FUSE/Afero/NBD Create→Write is not a measured speedup. See [record](../docs/authority-native-wal-suffix-screen-20261203.md).

2026-12-03 Bounded parallel server begin/prepare candidate NOT_ADOPTED: fixed three-pair same-host screen median K8 gain -0.93936%, only 1/3 positive, below the original 5%/2-of-3 gate. Main production files remain unchanged. Original integrity/race successes do not grant throughput adoption. See [record](../docs/files-begin-prepare-parallel-screen-20261203.md).

2026-12-03 当前 HEAD 三轮 whole-file batchcmp 已在修复后完成，aggregate median 1.727895x（计时窗口）/1.410456x（含 setup），仅作同宿主诊断，未单独统计 begin/prepare RPC。

2026-12-03 Files whole-file batch begin/prepare now retries only an all-item, no-plan pre-Acquire `busy` reply after asynchronous cleanup permit pressure; no durability or format boundary changed. See `docs/files-direct-begin-prepare-batch-20261203.md`.

2026-12-03 Files' `direct.begin_prepare_batch` remains an optional files/cluster control fusion; core, export adapters, volume format and durability boundaries are unchanged. See `../docs/files-direct-begin-prepare-batch-20261203.md`.

2026-12-02 Optional Files `create_data_with_lease_batch` places a K=1..8 same-parent namespace create batch and its ordered writerlease Acquires in one weighted Authority range at `seq` and `seq+1..seq+K`. Pre-proposal validation reserves bounded lease/cleanup plus `pendingHandles`/`pendingFiles`; only capacity/conflict fallback. Publish runs after `s.mu` is released, while the close ticket serializes installation. Gate fold requires `EntryGateFold.CreateLeaseAdmission` and all prerequisites, with two callback admissions. Strict wire, immutable capability and no-replay unknown handling hold. Same-host three-voter tests cover K=1/K=8, panic and partial native Apply/reopen; cross-host, power-loss, throughput and online recovery of an ownerless durable prefix remain OPEN. See [record](../docs/files-create-writerlease-batch-20261202.md).
2026-12-02 Core direct snapshots may consume only an exact durable-create generation from a fresh Handle; Files prefers that optional proof and falls back to the original versioned/scalar snapshot. A concurrent open/write, local/eventual engine, mutation, stale/consumed proof or error keeps the full metadata barrier. No volume/wire or RF3/Lease/final-Close change. See [record](../docs/files-created-direct-snapshot-20261202.md).


2026-12-01 Optional ordered-range publication: `direct.publish_commit` can place the placement command and the dependent namespace mapping in one weighted Raft range while both native domains still Apply and Sync independently. The pre-drain/CAS/admission boundary, RF3 receipts, Lease/Fencing and confirmation-after-durable-apply are unchanged; unsupported engines keep the scalar path. A/B pending, no throughput claim.

2026-12-01 HashiCorp conversion preflight no longer rechecks a historical receipt cut on every completed-runtime restart: only initializing first-start sidecar state gets the live cut gate; completed members use static receipt/inventory and can catch up legal later entries. No storage/export format or confirmation boundary change. See [cold-restart correction](../docs/hashicorp-conversion-cut-restart-20261201.md).

2026-11-30 Files consumes the bounded placement publication batch only for multi-leaf FastCDC windows. RF3 PUT joins, receipt/canonical checks, final mapping admission, Sync and volume formats remain unchanged; no 4KiB or throughput claim. See [Files CDC batch](../docs/files-cdc-publication-batch-20261130.md).

2026-11-30 Placement explicit publication batches retain original v1 commands and per-entry native Apply/Sync, exposing a bounded API for already-completed PUTs. Weighted assembly only; no automatic export/Files consumer or throughput qualification. See [publication batch](../docs/placement-publication-batch-20261130.md).

2026-11-30 Authority adds weighted-only explicit TransactBatch: one caller/prepare, independent original domain entries, term-bound durable Raft range and ordered native Apply/Sync. No automatic Files consumer, per-file command reduction or throughput qualification. New syscall evidence carries conservative786144 including trace/identity observations. See [implementation/evidence](../docs/authority-mixed-transact-batch-20261130.md).

2026-11-30 RPC exact-JSON writer candidate NOT_ADOPTED: fixed three-pair c1 median +3.6764% <5%, c8 +2.9146%, 712/712 integrity checks; original production codec retained. Carry cumulative747284 (including prior599310) into the next diagnostic budget. See [record](../docs/rpc-frame-encoder-screen-20261130.md).

2026-11-30 No-history external single-check candidate NOT_ADOPTED: fixed three-pair c1 median +1.1052% <5%; c8 +0.6485%, 705/705 integrity checks and 12000 measured writes plus12000 fullreads pass. Candidate source/tests stay only in disk4; active code retains original Get/CAS/quota/Modify boundaries. See [screen](../docs/core-external-single-check-screen-20261130.md).

2026-11-30 Auth native snapshot callbacks preserve schema2/raw markers and publish RAM only after original DB Update succeeds. Export options/volume formats unchanged; see [record](../docs/auth-native-authority-snapshot-20261130.md).

2026-11-30 Authority HashiCorp target runtime accepts a mapped remote snapshot producer without changing local identity or exports/storage options. Real same-host install+cold-reopen passes; see [record](../docs/hashicorp-snapshot-producer-binding-20261130.md).

2026-11-30 Auth first namespace immediately requires user origin AK; legacy header repair preserves exact native marker and all other records. No export/storage option or volume-format change; see [record](../docs/auth-first-namespace-policy-20261130.md).

2026-11-29 weighted Files connects AcquireAfterRelease with bounded completed-token handoff. FUSE/Afero/NBD share the existing Files direct client; backend Sync, RF3, Lease/CAS and volume/wire formats remain. Same-host matched c1/c8 screen passed; see [record](../docs/files-release-acquire-screen-20261129.md).

2026-11-29 AcquireAfterRelease is a caller-owned writerlease kernel: at most 64 exact tokens plus one acquisition share original quorum/Sync/Apply. FUSE/Afero/NBD share Files; weighted assembly now supplies the tested consumer; no CLI/TOML/volume/wire change. See [kernel](../docs/writerlease-acquire-after-release-kernel-20261129.md).

2026-11-29 Authority HashiCorp Open fails with ErrEngineIdentity before marker/database publication when local TLS DER or signer key is unusable; remote-peer trust settings remain independent. See [record](../docs/hashicorp-local-key-preflight-20261129.md).

2026-11-29 Files does not elide remote Sync/Fsync from a per-client direct-write proof: shared inode Handle generations can be advanced by another writer, so the server barrier remains authoritative.

2026-11-29 core 创建夹具仅修 Engine commit→Namespace RAM publication 的等待顺序，FUSE/Afero/blk 生产路径及 Sync/quorum/RF3 均未变。定向负控、重复和六QA见[报告](../docs/core-create-publication-fixture-20261129.md)。

2026-11-29 Acquire借用规划候选已撤回，三种export仍经原core/files的scalar clone路径，Sync/quorum/RF3保持；本步仅保留测试与拒绝记录。原screen及首轮恢复FAIL、新f9来源六QA分别绑定，见[报告](../docs/writerlease-acquire-borrow-screen-20261129.md)。

2026-11-29 共享控制 RPC 修复响应可见与 active 退休顺序，三种 export 经原 core/files 路径可达；无新 option/API/格式，Sync/quorum/RF3 保持。定向证据已完成、完整17QA与独立审核已完成，见[报告](../docs/rpc-response-retirement-20261129.md)。

2026-11-29 Files 只修 getattr/unlink 生命周期测试的事件顺序，保留删除后 ENOENT 并覆盖合法重叠成功；生产存储与同步边界未改。重复验证、六QA与后续基线重绑见[报告](../docs/read-unlink-fixture-order-20261129.md)。

2026-11-28 HashiCorp Bootstrap 改等真实 ReadBarrier/FSM future并在等待后复核ctx/poison，普通写仍VerifyLeader，原term/quorum/native Sync/格式保持。旧四失败叶由离线WAL两条不同seq1证实；五case×20 normal/race各100叶PASS、三overlay负控真实FAIL，完整17QA/四实际ELF/八normal-race网络门禁通过。1415输入110d4d38…冻结，无文件吞吐A/B，不修已有poison WAL，20.5397倍写差距与迁移/在线重建/跨机掉电继续OPEN。 见[实现与证据](../docs/authority-hashicorp-bootstrap-prefix-20261128.md)。

2026-11-28 weighted Bootstrap只补fresh-zero准备边界，native Update/marker/Sync、真实term-bound quorum和Apply保持；FUSE/Afero/NBD经原core/files路径，无新option/API/格式。已过真实反例/normal-race重复/机制负控，完整17QA已通过，18项/47引用独立审计完成，资源仅按later单cut陈述；不修既有poison WAL或授吞吐资格。 见[记录](../docs/authority-bootstrap-cut-20261128.md)。

2026-11-28 weighted flat Entry decoder候选因真实c1三对中位−0.2922779556%/1正未过预声明而撤回；生产回b188，兼容测试/Fuzz保留，FUSE/Afero/NBD经原core/files路径，无新option/API/格式或确认边界。micro收益不授文件吞吐资格，写差距继续OPEN。 见[筛选记录](../docs/weighted-entry-decode-screen-20261128.md)。

2026-11-28 HashiCorp read admission 去掉真实 Barrier 前的重复验证，FUSE/Afero/NBD 经原 core/files/replica 可达，无新 option/CLI/TOML/格式。quorum/FSM/native Sync/RF3及借用资源的 Close join保持；完整QA与实际race产品netns通过，但默认weighted差距未修复。 见[实现与真实验证](../docs/hashicorp-read-admission-20261128.md)。

2026-11-28 weighted Meta组装层只合并Files并发准入的fresh ViewBarrier；FUSE/Afero/NBD仍共用原core/files路径，Lease Acquire/Sync/存储选项及格式未变。c8诊断中位+10.3548865741%、c1−0.2645906961%；旧Acquire collector仍撤回。 见[实现与实测](../docs/meta-files-gate-cohort-screen-20261128.md)。

2026-11-28 Files并发Acquire collector候选已撤回，三种export仍共用原core/files scalar路径；显式Authority/Writerlease range kernel保留。真实事务减少与吞吐门槛分开，不增加storage option/协议或持久保证。 见[筛选记录](../docs/files-acquire-range-screen-20261128.md)。

2026-11-28 Authority/Writerlease 新增显式 WAL-only range Apply 与 AcquireBatch，完整原日志项同同步事务后统一发布；三种 export 仍原 core/files scalar Acquire 路径，无新 option/CLI/TOML/格式或吞吐结论。见[实现](../docs/authority-wal-range-apply-20261128.md)。

2026-11-28 direct immutable publish proof: the files adapter may consume only the explicit core snapshot proof for its matching commit; generic external publication keeps the independent pre-drain. No RF3/quorum/Sync boundary changed. See [`docs/core-direct-snapshot-proof-20261128.md`](../docs/core-direct-snapshot-proof-20261128.md).

2026-11-28 Authority fence evidence retry now accepts the exact already-durable fence inside a fresh caller-owned quiesce callback while keeping the original StableCut; different fence identities still conflict and first-install checks remain strict. This is local crash-window recovery only. See `../docs/authority-fence-evidence-retry-20261128.md`.

2026-11-27 direct.prepare 同 RPC 读证明候选筛选未采纳：主树保持原 fresh Gate/fresh RF3 与1384/e5a，私有候选仅留disk4；局部轮数变化不作吞吐、事务或生产API结论。见报告 `docs/direct-prepare-read-proof-screen-20261127.md`。

2026-11-27 Acquire cohort候选未采纳：三对c1/c8中位观察−0.579312%/+0.518242%，未达预声明5%；36DB无可观察整轮事务减少/多请求合批证明，完整QA/产品/首审PASS不能称提速。候选6prod+5newtests仅留disk4，当前Authority/Acquire生产仍single。 见[未采纳筛选](../docs/writerlease-acquire-cohort-screen-20261127.md)。

2026-11-27 普通 weighted 写入拒绝旧 journal cut 与新激活状态拼接，guard 位于资源拥有型 prepare 之前；保留原 term-bound quorum、native Apply/Sync、格式和三种导出链。R native-first placement 候选未采纳，当前 native 域仍原两笔 Authority 事务。 见[准入修复](../docs/authority-admission-cut-20261127.md)与[拒绝筛选](../docs/placement-native-atomic-screen-20261127.md)。

2026-11-27 [publish_commit锁边界筛选](../docs/direct-publish-commit-lock-screen-20261127.md)未采纳且已撤回；当前三种export仍原core/files长锁与确认路径，无新接口/CLI/格式。候选本机publisher资源所有权不等于分布式Lease；跨inode进展回归通过不能充当整体提速。

2026-11-27 通知式Files状态锁候选未采纳，三种export/原core/files链和Sync/quorum/RF3/fencing均保持；不能把隔离worktree测试通过画为当前生产行为。当前仍原状态锁，后续publish长路径需独立owner保护和实测，见[筛选](../docs/files-state-wakeup-screen-20261127.md)。

2026-11-27 direct.begin沿原core/files链供三种export使用，无新option/CLI/TOML/卷格式。不可把非过期pending owner或mutation pin当持久租约；late Acquire清理移交与durable Release完成分开，见[边界](../docs/direct-begin-lock-boundary-20261127.md)。

2026-11-27 RPC稳态HMAC由读写循环分别拥有，三种export经原core/files链可达，无新option/CLI/TOML/卷格式；确认边界不变。micro低分配与三对真实写无整体收益分开记录，见[证据](../docs/rpc-frame-authenticator-20261127.md)。

2026-11-27 Authority Linux 进程 fixture 持有父 listener 并经 FD 交接/重启，native Sync 与各 export 接线不变；这只是测试端口所有权修复，不构成性能、跨机或掉电资格。见[记录](../docs/hashicorp-listener-handoff-20261127.md)。

2026-11-27 external mapping 经 meta.PostCommitSyncer/Scope→replica→Authority 使用同操作一次 proof，core 立即 defer finish；普通 FUSE/Afero/NBD、History 与不支持引擎保持原 Sync。无配置/卷格式变化，见[实现与实测](../docs/postcommit-quorum-proof-20261127.md)。

2026-11-26 Hashi Authority的生命周期Ready与底层dispatch进度分开：仅同已激活leader的严格backlog保活，所有逐次quorum/native准入保持。见[实现与限制](../docs/hashicorp-dispatch-readiness-20261126.md)，不授予提前确认。

2026-11-26 Writer Lease纯RAM域在Authority显式WAL-only注册后合并fresh Apply的journal/applied事务；namespace/placement/Auth原生持久化、核心Sync及三种export复用关系保持。新增本地FSM接线无存储选项或卷格式。见 [实现](../docs/writerlease-wal-atomic-apply-20261126.md)。

2026-12-02 Meta supports a bounded eight-file same-parent create batch with one mutation/directory reservation, contiguous prospective inodes, per-file admission and one deterministic namespace payload. The one native command binds one exact Authority sequence; Publish is all-or-nothing, and sequence mismatch or indeterminate outcome conserves admissions, skips the complete inode range and enters recovery. The change journal preserves one publication boundary, and the Files batch endpoint remains future work; scalar creation and all existing formats are unchanged. See [record](../docs/files-create-batch-namespace-20261202.md).

2026-12-02 Core adds the quota/Handle half of bounded multi-file create. `PrepareCreateFileBatch` keeps topology→quota→namespace mutation order once, reserves every member, exposes no Handle before one exact namespace command publishes, and commits/open all members only after success. Meta admissions perform reverse rollback on definite failure and conservative conservation on mismatch/unknown outcome; core never applies a second outcome. Files adoption and all throughput claims remain future work. See [record](../docs/core-create-batch-20261202.md).

# fs：共享文件系统存储层

继承[根开发约定](../AGENTS.md)。本目录负责文件系统相关能力，目录本身不增加聚合 Go 包。

## 分层与依赖

- `core` 协调文件读写、缓存、配额和后台提交；`meta` 提供命名空间、事务引擎与确定复制批次原语，不依赖集群或共识。
- `stat` 拥有 Unix socket 路径、HTTP 端点、listener 和请求生命周期，通过 Source 借用 core 的 StatsSnapshot、Logs 和 Sync；core 只保留统计/日志 ring，不导入 stat、net/http 或 pprof。调用方先关闭诊断再关闭其借用的引擎。
- `replica` 真正适配 meta.Engine 与 authority.Authority，拥有注册、提交、读屏障和 base 生命周期；`namespace` 仅共享空间名称/opaque ID 纯规则，不管理账户和存储。
- `option` 定义三种导出共用的配置类型与 `With*`；不依赖 core/export，不打开资源。新增共享能力先补通用选项，再核对 FUSE/Afero/blk 与 CLI/TOML。
- `format` 固定卷版本、chunk 边界、哈希和 codec 注册表标识；实际压缩格式仍逐 chunk 记录。
- `chunk` 处理内容寻址、去重和对象表示；`backend` 提供不可变对象存储接口及实现。这些底层包供本地引擎与分布式服务共同使用，不作为 core 的内部组件归并。

2026-11-26 Local backend 在对象目录对已完成 link/rename 的 `SyncDir` 使用进程内
generation barrier，文件 `Sync`、原子发布和跨实例/跨进程持久性边界不变；详见
[Local directory-sync hot path](../docs/local-directory-sync-hotpath-20261126.md)。

2026-11-26 Data maintenance catalog 对并发 `recordInventory` 使用有界本地 bbolt
group commit；每个调用等待 durable transaction 后才返回，payload/RF3/quorum/fencing
边界不变。详见 [Data inventory group commit](../docs/data-inventory-group-commit-20261126.md)。
- `cache` 是编码对象缓存，`cache/reader` 是解码内存缓存，`cache/writer` 是持久 raw 缓存。
- `quota` 实现实时逻辑额度与用量分析。以上包由 `cmd` 或嵌入应用组装，供 FUSE、NBD 和 afero 使用。
- core 不依赖具体导出协议；quota 不导入 core；父 cache 不导入其 reader/writer 子包。

## 开发思路

数据持久化、引用发布、pin 解除与缓存淘汰必须有明确顺序。变更跨层语义时，
同时检查崩溃恢复、重试、并发覆盖和取消，保持独立本地写入与后台上传阶段。
卷格式、未知 codec 与旧卷判断必须显式失败，不能用当前配置猜测历史数据。
新增能力放在负责该语义的已有包，通用且只依赖标准库的工具再考虑下沉 utils。

验证：`CGO_ENABLED=0 GOWORK=off go test ./fs/... ./export/... ./cmd/...`；涉及并发时对受影响层追加 race，修改流程同步更新 `codemap/`。

- `cluster` 是有真实实现的 RPC/身份/STS/Registry/持久门禁基础包，同时作为集群组件父目录；它不导入子包。`cluster/data` 提供不可变对象与签名流，`cluster/placement` 管 RF3、region分散与加权修复，`cluster/files` 实现共享远程 core.Access。
- `cluster/authority` 是 Meta/Auth 共用的应用 WAL、确定 Apply、native水位和准入适配；通过独立 `utils/raft` 核心承载共识。Meta 与 Auth 使用独立组，选举/提交/线性化读需严格加权多数；丢盘节点由排除自身的存活多数确认并追齐后恢复票权。
- `cluster/auth` 用 bbolt 事务与不可变内存快照管理账号、资源策略和 Meta 已批准的精确 STS；`cluster/backup` 捕获 namespace/placement/authority 协调镜像并实施离线恢复。账号库另行备份，文件版本和布局仍由 Meta 决定。
- `cluster/gateway` 维护对等成员、服务租约和 HTTP/WS 路由；发现不参与 quorum，反熵不续租，持久 peers 不含签票密钥。Raft在线物理GC仍因跨leader删除fencing未接入而拒启。
2026-12-05 `fs/cluster/authority` 的 `MigrationFenceSHA256` 是 started rollback coordinator 使用的稳定 fence identity digest helper；不改变 fs 层确认边界、卷格式或跨机/掉电资格。见 [记录](../docs/migration-rollout-started-rollback-intent-20261205.md)。

2026-12-05 Authority pre-start package executor 仅固定已有 HashiCorp root/seed/restore 证据的 immutable plan/checkpoint 与未启动 quarantine 边界；不改变卷格式/确认边界，不宣称 WAL/native conversion、跨机、掉电或 started rollback。见 [记录](../docs/hashicorp-prestart-package-executor-20261205.md)。
2026-12-15 Remote raw-first write scheduling: the local-export compatibility HTTP body now reports its complete foreground interval through optional `core.ForegroundWriteActivity`; core remains protocol-neutral and all write/Sync/CAS boundaries stay unchanged. See [record](../docs/writepath-http-foreground-transfer-20261215.md).
