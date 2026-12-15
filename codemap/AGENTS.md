2026-12-15 Map direct Data client reuse: `files.readWindow` and `files.uploadPreparedObject` share a bounded `clusterdata.Client` per operation, with immutable exact-Transfer credential lookup and fresh clients after renewal. See [record](../docs/writepath-data-client-reuse-20261215.md).

2026-12-15 Map raw-first fallback descriptor reuse: `files.newDirectUploadDescriptor` uses the known raw identity only for exact raw leaves in the explicit busy fallback; compressed/mismatched representations retain full encoded descriptor construction. See [record](../docs/writepath-raw-fallback-descriptor-20261215.md).

2026-12-15 Map raw direct-read hash reuse: after `clusterdata.Get` authenticates exact placement bytes, `files.readWindow` skips only the canonical raw leaf's duplicate DecodeVerified hash; compressed/CDC/ambiguous refs retain full decoding. See [record](../docs/writepath-raw-read-hash-reuse-20261215.md).

2026-12-15 Map raw-first multi-window write pipeline: the Files client first samples authoritative EOF, then schedules complete aligned in-EOF windows with an eight-worker bound; extension/partial/create-lease/legacy paths remain serialized. Server per-window Lease/Fencing, RF3, mapping CAS and Sync are unchanged. See [record](../docs/writepath-raw-first-window-pipeline-20261215.md).

2026-12-15 Map remote direct-read batching: `fs/cluster/files` advertises `VolumeInfo.DirectReadBatch`, the server snapshots one fixed-chunk version into bounded `reply.DirectPlans`, and the client validates and fetches up to eight windows concurrently. This removes repeated control RTTs only; old peers, variable chunking, RF3 grants, Sync, CAS and volume format remain unchanged. See [record](../docs/writepath-direct-read-batch-20261215.md).

2026-12-15 Deployment evidence map: `cd50b273` is the deployed pure-Go ELF for the local `server meta --local-export` owner and storage/GPU `/cpfs` clients; the separate `/mnt/cpfs-fio` client remains untouched. The one post-deploy diagnostic is 95.122/111.662 MB/s write/read with SHA/cleanup/14T StatFS PASS, so the write target and formal/cross-host qualification remain open. See [record](../docs/local-remote-raid0-20261214.md).

2026-12-15 Raw-first scanner map: `AsyncCompactor` keeps periodic recovery snapshots out of the way while queued/in-flight work remains in its local scheduler set, then resumes the next tick after drain. This reduces avoidable namespace cloning only; it is not a distributed progress signal and does not alter raw confirmation or CAS boundaries. See [record](../docs/writepath-raw-first-scanner-20261215.md).

2026-12-14 Map remote StatFS: `files.Server` samples `core.StatFSProvider` during the replayable `volume` query, `files.Client.StatFS` validates the optional response, and FUSE converts it to kernel `statfs`. Absent/unsupported capacity remains explicit unknown; no wire version, storage format or durability boundary changes. See [record](../docs/remote-statfs-capability-20261214.md).

2026-12-11 Map mixed direct+FUSE c32 A/B: `fs/cluster/files/publish_close_coalescer.go` remains the default-off adaptive scheduler; this evidence step changed no production code. The same clean-ELF path was measured with 24 independent SDK plus eight FUSE writers, requiring full readback, direct `durable_closed`, lane overlap, RF3 content correlation and clean ownership release. See [record](../docs/writepath-mixed-c32-current-head-b1faa1e3-20261211.md).
2026-12-11 Map started-rollback control-leader failover: `cmd/server` owns a test-only lifecycle addition after control-bound quarantine. It SIGKILLs the active control-only leader at durable `quarantine_partial`, waits for the five survivors to elect a higher-term replacement, restarts the killed copied root with its original arguments, requires exact six-member applied-cut convergence, then invokes the unchanged product End. No production route, checkpoint/Authority/journal/Raft format, lease, fence, CAS, Sync or volume path changed. Three lifecycle rounds and focused race both continue through End `closed` and reverse; same-host loopback/SIGKILL only. See [record](../docs/started-rollback-control-leader-failover-20261211.md).
2026-12-11 Map started-rollback control retirement fallback: `cmd/server/meta_raft.go` owns `controlBootstrap`, which moves only `/v1/control` to the stable bootstrap RPC handler once `closeServices` starts retiring the published Files generation, and resets when a new generation is installed. Data routing, authentication, serving admission and the applied fence are unchanged. A retained `a3d32ab6` EOF is fixed; the ELF `a351d20a...` passes six-member `-count=3` plus a fresh run. See [record](../docs/started-rollback-control-retirement-fallback-20261211.md).
2026-12-11 Coalesced publish-close crash-prefix map: the Files native crash test now exercises three independent authenticated scalar finals through one server K=3 group and kills a real child at all four native/Authority proof/close boundaries. It verifies cold recovery and a new write without changing production protocols or formats. See [record](../docs/writepath-publish-close-coalesced-crash-prefix-20261211.md).
2026-12-11 Map adaptive publish-close peer wait and A/B: `fs/cluster/files/publish_close_coalescer.go` owns the local `peerWait` scheduling hint that removes repeated collection delay for an isolated caller and re-enables it when another request is already queued. The clean `83724ac0` pair kept c1 flat and reduced c8 paired-median wall by 20.2%, with success/full-readback in all cells. The change does not enter ownership, identity, publication, recovery, wire or volume code. See [record](../docs/writepath-publish-close-adaptive-peer-wait-20261211.md).
2026-12-10 Map opt-in Files server publish-close coalescing: `fs/cluster/files` owns the bounded local queue and exact ownership transfer into the existing K-file publication range; `cmd/server` only parses/passes the window and `scripts/benchmark-multiwriter.py` exposes it for writepath diagnostics. Every item retains principal/session/handle/lease/fence/CAS/receipts/Sync and close outcome; no wire or volume change. See [record](../docs/writepath-server-publish-close-coalesce-20261210.md).
2026-12-10 Map HashiCorp mixed-version serving-drain lifecycle: `cmd/server` owns the optional old-product-ELF voter replacement, exact cut checks, upgrade/downgrade recovery, all-voter restoration before End, and the real three-Meta/three-RF3-Data drain/failover sequence. The fixture's publication-retirement wait and replacement rejoin are test sequencing for existing contracts, not a gate relaxation. Same-host loopback only; cross-host, power loss, external operator, 24h and formal performance remain OPEN. See [record](../docs/authority-hashicorp-mixed-version-lifecycle-20261210.md).
2026-12-10 Map serving-drain exact-End replay history: `fs/cluster/authority/serving_drain.go` owns the additive `history-end/` marker and older-command replay check; the marker is written in the same bbolt transaction as active removal, `last/` and the replay watermark. No public record, Raft/snapshot/wire or volume format changes, and no Sync/RF3/Lease/Fencing/CAS boundary changes. See [record](../docs/authority-serving-drain-end-replay-history-20261210.md).
2026-12-10 Map serving-drain v2 mixed-version capability: `fs/cluster/authority` owns the independent weighted/HashiCorp capability and pre-proposal barriers for new begins and active v2 ends; v1 active records keep v1 end commands. The negative proof filters one voter's capability in a real three-voter Raft/HTTP fixture and checks unchanged cuts/state before recovery. No wire or volume format changed. Two-product-ELF rolling, cross-host, power loss and formal performance remain OPEN. See [record](../docs/authority-serving-drain-v2-mixed-version-20261210.md).
2026-12-10 Map migration-hold follower serving drain: Authority owns the exact-hold follower begin/end primitives and v2 preserving record; `cmd/server` owns follower-local hold verification, authenticated status forwarding, leader-side target revalidation and strict CLI routing. No Files evidence or activation is fabricated for followers, and exact hold-aware End preserves the fence/token. Real product-process and race gates pass on the same host; mixed-version rolling upgrade, real `>3`, cross-host, power loss and formal performance remain OPEN. See [record](../docs/authority-serving-drain-under-migration-follower-20261210.md).
2026-12-10 Map five-member migrated HashiCorp started-rollback: `cmd/server` owns the ordered plan-added voter fixture and real five-process lane; the pre-existing v2 effective-target, target-stop/proof, control-copy, quarantine and End implementations consume all five IDs without production changes. The immutable target/conversion receipt remain three members. Normal/count2/race and four-member regression pass on a real product ELF; unbounded membership, cross-host, power loss and formal performance remain OPEN. See [record](../docs/migrated-started-rollback-five-member-20261210.md).
2026-12-11 Map the opt-in HashiCorp production address preflight in the existing `cmd/cluster/consensus_override.go` command-assembly layer. It reuses the loaded plan and rejects non-concrete Meta/consensus/bind/advertise/static/effective-voter addresses before listener or Authority creation; DNS is not resolved, so no cross-host property is inferred. No new directory, RPC, wire or volume format. See [record](../docs/hashicorp-production-preflight-20261211.md).
2026-12-09 Map four-member migrated HashiCorp started-rollback: `cmd/cluster` derives a version-2 effective target from the immutable three-member target plus the byte-exact live membership plan and revalidates it before every action; target stop/proof, control copies, control-only membership, quarantine and End consume four members while `hashicorp-target.json` stays three. `cmd/server` owns the opt-in real product lane; `fs/cluster/authority` owns rollback target/inventory/bootstrap-state and the plan-added control-source fix; `utils/hashicorpraft` validates snapshots against the plan-widened configuration. Normal PASS 10.70s/11.23s, race 52.29s. Same-host loopback only; cross-host, power loss, 24h, K8s/operator and formal performance remain OPEN. See [record](../docs/migrated-started-rollback-four-member-20261209.md).

2026-12-07 Test-only network evidence hardening maps Meta/Auth leader census over reachable `/replicaz` members; multiple active-ready leaders or Term/LeaderID disagreement fail closed, excluded/unreachable members remain explicit. Focused normal/race tests pass with real netns gates disabled; no production protocol or physical qualification. See ../docs/netns-leader-census-20261207.md.

2026-12-05 Map `cmd/server migration-authority-first-start` as the operator assembly for the Authority pre-start package plan/checkpoint executor. The command loads canonical path maps and source identity, while `fs/cluster/authority` owns exact digest validation and quarantine ordering; no Node.Start, WAL/native conversion or serving grant is hidden in the CLI. See [record](../docs/hashicorp-prestart-package-cli-20261205.md).

2026-12-05 `f4a764f2` 新增连接私有 RPC JSON frame encoder/buffer reuse：标准 JSON 字节保持不变，64KiB 后释放大 buffer；仅局部分配 micro 证据，正式吞吐/生产切换边界不变。见[记录](../docs/rpc-frame-encoder-reuse-20261205.md)。
2026-12-05 当前 HEAD `115a7b5d` 的 docs 记录绑定源码 `6668b50d` 完成 disk4-only 3×1,000 old/current c=1 独立 verifier PASS；它是同宿主结构性基线，不能写成局部 encoder 的端到端收益。见[资格](../docs/old-singlewriter-f4a764f2-3x1-qualification-20261205.md)。

2026-12-05 Map current `4f8fb3e8` RPC oversized-metadata streaming and HashiCorp quarantine all-member preflight; retain micro/same-host limits and open production conversion boundaries.

2026-12-04 Map `LoadMigrationSourceCapture` as the stable bounded file boundary for CLI-published authenticated source captures; it remains read-only until coordinator wiring. See[record](../docs/migration-source-capture-loader-20261204.md).

2026-12-04 Map `ValidateMigrationSourceCaptureAtSource` as the read-only bridge from authenticated weighted capture to exact offline manifest, durable fence/membership and native plan identity; no serving or operator lifecycle claim. See [record](../docs/migration-source-capture-source-binding-20261204.md).

2026-12-04 Map MigrationRollout target confirmation and state8 release_pending as consensus-owned source-fence gates; serving is the post-proof boundary. See [target source-fence recheck](../docs/migration-rollout-target-source-fence-20261204.md).

2026-12-04 codemap 绑定 HEAD `616d655a` 的 Meta HashiCorp iptables/netns 三 Meta+三 Data 产品证据；同宿主 namespace/iptables only，跨机/掉电/正式性能仍未闭合。见[记录](../docs/meta-iptables-network-isolation-616d655a-20261204.md)。

2026-12-04 Auth checkpoint source-preflight复用capture约束与exact-generation inspection，失败即拒绝artifact替换；不改变卷格式或确认边界。见[记录](../docs/auth-checkpoint-stopped-source-preflight-20261204.md)。

2026-12-04 Meta registration flow avoids a second JSON marshal for an already aligned heartbeat; drift still performs authenticated gate ACK and canonical response. This is a local CPU/allocation optimization only. See [record](../docs/meta-registration-heartbeat-reuse-20261204.md).

2026-12-04 地图补充 weighted Auth 旧 leader 存活、veth隔离、replacement cut、恢复后 stale 拒写与重启追赶流程；保持同宿主边界。见[记录](../docs/auth-weighted-live-stale-netns-20261204.md)。

2026-12-04 地图绑定 Meta HashiCorp Raft 端口 iptables/netns 隔离与 replacement cut 收敛；这是同宿主网络证据，不代替跨机/掉电。见[记录](../docs/meta-iptables-network-isolation-20261204.md)。

2026-12-04 architecture/flows 记录 old/current coordinator 在 floor/build/workload 前执行 child 同等 disk2/disk4 resolved root guard；allow-any 不得绕过真实执行安全边界。见[记录](../docs/old-singlewriter-root-guard-20261204.md)。

2026-12-04 地图标出Auth原CPFSANS四表→新raw checkpoint→真实native planID→原cut fence→全员Stop/Wait→既有executor/bundle；机制与完整operator/正式性能保持分层。 见[实现与实测](../docs/auth-authority-source-checkpoint-20261204.md)。

2026-12-04 地图标出native-held migration try gate/Apply与普通/FSM/Clear原路径；TryLock仅拒绝本地争用，不授quorum/fence/serving。 见[修复与实测](../docs/authority-migration-quiesce-lock-order-20261204.md)。

2026-12-04 地图新增 source capture：admin→实际产品local quiesce→单fresh weighted/native窗口→敏感新0600工件；v2实际RaftGroupID与产品cluster分开，后续原cut fence仍独立。 见[实现与实测](../docs/weighted-source-capture-20261204.md)。

2026-12-04 Map Files proof scope as local callback ownership, never distributed synchronization or native owner drain; namespace membership remains pinned by original read lock. See [record](../docs/files-quiesce-proof-writer-lock-20261204.md).

2026-12-04 地图记录test-only coordinator OShelper的stdin/FD结果管道、父产品所有权、signal cancellation与唯一Wait；无生产RPC/配置/卷格式变化，跨物理机/掉电不由该图推导。 见[进程恢复与验证](../docs/hashicorp-coordinator-process-recovery-20261204.md)。

2026-12-04 地图记录cmd/cluster state8/proof5消费者与cmd/server显式配置；原authority API继续拥有activation/collector/plan。已有文件接缝不是跨目录事务、selfSHA不是外部认证；旧默认保持。 见[实现与验证范围](../docs/hashicorp-rollout-initialization-transition-20261204.md)。

2026-12-04 地图新增activation intent的Prepare-only与全员evidence→release重放、严格原raw/time/identity/source绑定和64MiB预算。原serving proof消费者与state8仍计划能力；不得把离线selfSHA当认证或跨目录事务。 见[实现与实测记录](../docs/hashicorp-activation-transition-intent-20261204.md)。

2026-12-04 地图增加authenticated whole collector→严格ProofSet/独立source验证流程；成员本地重试保持原leader锚，不能再造barrier。目录map无实际root/无symlink保证；不增加依赖、RPC、默认引擎或格式，grant/coordinator仍另验。 见[实现与实测记录](../docs/hashicorp-whole-initialization-transition-20261204.md)。

2026-12-04 记录新 authority 两 API/DTO/RPC、server 两 CLI 与 hashicorpraft 原始 tree 观察的依赖及持有边界；旧协议/目录/格式保持。self SHA 与全员本地采集不自动形成 serving 授权。 见[实现与真实验证](../docs/hashicorp-initialization-transition-capture-20261204.md)。

2026-12-04 记录Authority显式seed-history验证hook与新v1摘要，不把本地LogSHA或retained seed变成成员共识/文件未替换/serving证明；无新目录、依赖反向、格式或默认引擎变化。 见[实现与真实回归](../docs/hashicorp-seed-history-verification-20261204.md)。

2026-12-04 地图记录 Meta Run拥有独立注册队列，既有局部调度mutex不作分布式一致性；真正准入由每轮原 LeaderBarrier/quorum/native完成。所有性能结论限定固定 bootstrap RPC screen，C1回退与整体OPEN项保留。 见[实现与固定A/B记录](../docs/meta-registration-cohort-20261204.md)。

2026-12-04 地图新增 protocol2 origin/intent、capture/member response2 与 rollout state7 流程，保留 legacy 不升级、supported publisher 信任边界和整体 OPEN 项。 见[实现与实测记录](../docs/hashicorp-serving-authorization-history-20261204.md)。

2026-12-04 地图新增member-local API/DTO/admin RPC与CLI，显式区分原leader barrier、原八静态记录、本地complete frontier、外部固定anchor和未实现whole-proof consumer；记录busy可用性限制。 见[接口与实测记录](../docs/hashicorp-member-state-capture-20261204.md)。

2026-12-04 新 plan/complete v1、Prepare/Resume API 和 no-replace/fsync 归 authority；本地 CLI/TOML 归 cmd/server，实际产品回归归 cmd/server、cmd/auth。没有新增目录、依赖、RPC、默认 engine 或卷格式。 见[执行与验收记录](../docs/hashicorp-serving-release-plan-20261204.md)。

2026-12-04 新增应用效应 API 属 authority，专家分类归 auth/placement/writerlease/meta，namespace 接线归 replica，产品/RPC/CLI 归 cmd；无新目录或依赖。 见[实测记录](../docs/hashicorp-initialization-application-effects-20261204.md)。

2026-12-04 Auth native snapshot fixture releases final parent listener copies after all runtime 3→5→6/revocation/digest assertions and before original 8s serial stop/join. Original integrated race join FAIL is retained; logs/source support a backlog path without a failure-time stack. Isolated parent plus 8 test lines normal/race/full/vet/purebuild pass on 1650 frozen inputs; production unchanged, pending effects feature excluded and needs requalification. See [record](../docs/auth-native-final-listener-release-20261204.md).

2026-12-04 Actual Meta/Auth initialization capture v1 now binds immutable product owner milestones to one complete Authority durable/native/barrier window and exposes exact authenticated admin RPC/CLI. Same-host actual product normal/race and all five main gates pass on 1,650 frozen inputs after independent Gateway fixture repair a0c828d7. Historical local observation only; transition proof for every member, initialization effect classification, durable release plan and fenced rollback and performance/physical qualifications remain OPEN. See [record](../docs/hashicorp-product-initialization-capture-20261204.md).

2026-12-04 Gateway follower test now retains its replica endpoint before Gateway/Run startup using the existing listener owner; original bind-conflict race FAIL is retained, production unchanged. Isolated parent+one-test affected normal/race/full/vet/pure build pass on1639 frozen inputs. Pending initialization capture was archived and excluded, then must be restored/requalified. See [record](../docs/metadata-replica-gateway-listener-20261204.md).

2026-12-03 Weighted Authority now preserves definite no-index preappend refusal without retiring activation; nonzero proposals and either existing unknown cause retain original ErrIndeterminate/retirement. Real old4FAIL+1positive, fixed Authority/Lease normal/race and all main gates pass on1639 frozen inputs. No API/format/Sync/quorum or throughput claim. See [record](../docs/authority-weighted-preappend-refusal-20261203.md).

2026-12-03 Weighted replication now treats a validated higher snapshot floor as a probe hint only, bounded by durable Commit/last and an owner-local search floor. Real lost-ACK old16-response loop and fixed2-response exact anchor/new two-voter quorum/full FSM/cold reopen pass normal/race; bad-hint controls retain quorum state. Main affected/race/full/vet/pure build pass, all1638 inputs frozen. ACK/Sync/format/default/API unchanged; no throughput or physical qualification. See [record](../docs/raft-snapshot-forward-floor-20261203.md).

2026-12-03 Weighted follower term-conflict scanning now stops at the first log index S+1 above committed snapshot S. Real old16HTTP fixed-loop FAIL and fixed normal/race6-response convergence/cold-reopen PASS retained, plus original fixture failures. Full affected/race/repository/vet/pure build pass; no ACK/quorum/Sync/format/API or throughput claim. Other below-snapshot forward-hint recovery and full production/physical/performance acceptance remain OPEN. See [record](../docs/raft-snapshot-conflict-floor-20261203.md).

2026-12-03 Current clean3989 SDK264 runtime diagnostic retained full reads/RF3,2complete parsed Meta/Data traces,11joined processes/14rebound ports and102artifact audit. External root preflight FAILED then shell continued: no quiet-window or overall/performance PASS, no rerun. Aggregate syscall/sched waits are diagnostic only, not ACK fractions; original Sync/quorum/RF3/fencing/Close and formats unchanged. See [record](../docs/multiwriter-runtime-trace-20261203.md).

2026-12-03 Linked File Close now retires local references under the existing topology read lock after original successful sync/opMu ownership; orphan observation stays inside that lock, and orphan fallback preserves the original write-lock recheck/reap/retry path. Actual old Create-gate timeout and predicate-outside-lock orphan negative retained; fresh affected normal/race and full test/vet/pure build all pass. No new API/format/durability or throughput qualification. See [record](../docs/core-linked-close-topology-20261203.md).

2026-12-03 Map fused Gate screen as rejected evidence only: median+2.985007% below5%, no candidate API/format/default/confirmation change retained. See [record](../docs/files-create-prepare-gate-screen-20261203.md).

2026-12-03 Map weighted read owner retirement as local scheduling: per-round skipped slots plus atomic availability/notification capture, followed by a new authenticated nonce quorum. It does not add a distributed interface, lease cache, format or durability claim. See [record](../docs/raft-read-peer-retirement-20261203.md).

2026-12-03 Map owned snapshot directory lifecycle, bounded durable observation and its same-cut Authority consumer. Preserve legacy NativeState v1 and explain selected recovery chain versus older snapshot native comparisons; no new package, format or distributed authorization. See [record](../docs/hashicorp-durable-state-verification-20261203.md).

2026-12-03 Map the real Authority barrier/strict journal/native Verify flow and local DTO ownership separately from cold Restore capability and future authorized transition proof. There is no new RPC, on-disk format, storage option or dependency direction. See [online verification](../docs/hashicorp-online-native-verification-20261203.md).

2026-12-03 Map real Meta first-start phases as held initialization, durable Complete, independent FenceAll/placement identity/namespace Files readiness, fixed operator grant and original fresh-quorum admission. Tests qualify the actual product mechanism only; they do not implement an external transition producer/consumer. See [Meta process record](../docs/meta-hashicorp-first-start-serving-process-20261203.md).

2026-12-03 Map the owned startup store handle, complete retained history, image-bound native reconstruction, crash-safe retained Authority cut and completed-FSM capture frontier. Record additive local interfaces separately from distributed wire/consensus APIs; no format or acknowledgement change. See [cold replay record](../docs/hashicorp-native-cold-replay-20261203.md).

2026-12-03 Map actual AuthServer.Run v2 held-init→Complete-still-held→explicit operator authorization→fresh-quorum business. Same-host normal/race qualify this mechanism only; fixture external proof digest is not a coordinator proof consumer. No production interface/dependency/format change. See [record](../docs/auth-hashicorp-first-start-serving-process-20261203.md).

2026-12-03 HashiCorp first-start live re-election now validates and reuses its historical Complete after the original fresh activation path, rejects future-term evidence and missing Complete after this process has successfully activated, and preserves original canonical bytes/no-replace publisher semantics. Real old-source three-process same-PID term3→4 fails; final normal/race and main gates are recorded separately. All volume/marker formats and public APIs stay unchanged. Coordinator activation/readback, verified whole-target transition and actual product qualification remain OPEN. See [record](../docs/hashicorp-first-start-live-reelection-20261203.md).

2026-12-03 Map the explicit first-start product quarantine as Authority-owned v2 anchor/leaf/operator grant, Files early protocol hook and Meta/Auth composition. Preserve original quorum/generation/lease edges, v6 staging-only lane and legacy byte compatibility. No complete transition proof consumer or actual v2 product startup qualification. See [record](../docs/hashicorp-first-start-serving-hold-20261203.md).

2026-12-03 Authority.ObserveHashiCorp now joins a real quorum/FSM barrier, validates same-term leader and owned immutable identity, reads one persisted application/FSM/head cut, requires every registered native watermark, and consumes Node.ObserveStore under existing lifetime/apply guards. Mandatory shared bounds, owned result/digest and zero-on-error semantics are covered by real runtime tests and full normal/race/repository/vet/pure-build gates. This is a local observation only: snapshot/native-content/authorized-transition/service-ready proof remain excluded; actual coordinator activation/readback conflict stays OPEN. See [record](../docs/authority-hashicorp-runtime-observation-20261203.md).

2026-12-03 Map owner-side local Store.Observe→Node.ObserveStore as a necessary but insufficient migration proof primitive: single owned readTx/strict bounds/identity/static configuration, sparse logs/no snapshots or quorum authorization. No producer/consumer integration or distributed protocol yet. Preserve actual activation defect OPEN. See [record](../docs/raftstore-consistent-observation-20261203.md).

2026-12-03 Map first-start post-release full-inventory readback as an actual OPEN integration defect, not merely source speculation. Genuine activation barriers mutate raft.db with stable app/test-domain/static cut; Step stays target_confirming. Consistent owner-side observation is being developed separately and is not yet a main interface or serving proof. See [FAIL](../docs/migration-rollout-real-activation-readback-20261203.md).

2026-12-03 Prepared cleanup-turnover is rejected performance evidence, not a main interface or flow. Fixed scalar median+2.688042% fails original+5%; exact Remove counters do not imply completed provenance or one saved range/file. Existing main scalar ownership and native/WAL suffix remain. See [record](../docs/files-prepared-turnover-screen-20261203.md).

2026-12-03 Map native cut HeadHash admission to Authority's existing 32/64 compatibility contract; SHA256 and complete source-cut identity stay strict. Separate real weighted planner/executor composition from full Meta/Auth native/activation rollout. See [record](../docs/native-migration-headhash-20261203.md).

2026-12-03 Map scalar create-with-lease permit/token ownership through panic: one early guard, exact asynchronous cleanup for unknown/planned work, unused-permit refund for definite no-proposal, and successful createLease handoff. The consensus/Sync/format boundary is unchanged; no throughput extrapolation. See [record](../docs/files-scalar-create-panic-ownership-20261203.md).

2026-12-03 Map the explicit native-prefix/WAL-suffix Authority completion API and weighted Meta registration separately from NativeRange. State failure prefixes, retained native Sync, no format/wire changes, actual Tx3→2 and the precisely scoped whole-file screen; do not generalize K1 helper throughput to separated export operations.

2026-12-03 Record the NOT_ADOPTED begin/prepare parallel server screen as rejected evidence, not current architecture or a new distributed interface. Main scheduling/confirmation boundaries remain unchanged; the actual three-pair median is -0.93936%.

2026-12-03 Map explicit single-Authority Meta/Auth scope through CLI, durable state v5/proof v4, selected evidence and owned command environment; preserve the legacy unscoped contract and pre-RPC route validation. This does not coordinate both groups atomically or qualify the full operator lifecycle.

2026-12-03 Map completed opened first-start rollback as canonical external proof → whole-set runtime identity/inventory validation → durable rollback inventory → intact per-root no-replace quarantine → native quarantine. Nested state stays inside its Authority root; partial whole-root retries re-read the selected quarantine. Half-open/detached-state recovery remains open.

2026-12-03 Map Auth migration control through QuiesceForAuthorityMigration (local barrier, exact ErrMigrationFenced exception) into the existing authoritative canonical-fence/fresh-quorum callback. Normal Quiesce and data admission remain unchanged; the barrier is not a distributed fence. See [record](../docs/auth-migration-fence-retry-20261203.md).

2026-12-03 First-start target-confirmation flow now binds operator proof evidence before completed inventory/receipt/release publication; post-finalize validation is retained. Document the precheck as an ordering repair, not a new distributed fence or lifecycle qualification. See [record](../docs/migration-rollout-evidence-before-release-20261203.md).

2026-12-03 Map first-start sidecars to fresh Authority roots, nested state to exact root/hashicorp, and post-Start roots to the separate runtime static validator. No bbolt open or second mutable-WAL scan is added; offline fresh validation and full readback remain distinct. See [record](../docs/migration-rollout-opened-roots-20261203.md).

2026-12-03 Map receipt-backed rollout initialization to the already durable source fence ID, with source fence/membership/native identity drift rejected before external commands. Synthetic conversion payload tests remain explicitly separate from WAL/native conversion.

2026-12-03 Map new rollout IDs as 128-bit crypto/rand values in the existing 32-lowercase-hex migration syntax; historical IDs keep their original bytes. This is compatibility with existing fence/hold gates, not a new authorization mechanism.

2026-12-03 The server MigrationRollout map now includes first-start restore bundle/seed inputs and the fresh-root condition that permits empty legacy primary Authority paths only with complete per-member destination/quarantine maps. This is operator input assembly; lifecycle conversion and physical qualification remain separate.

2026-12-03 Auth native snapshot process mapping now records canonical root-set staging/validation before both normal and negative-control HashiCorp seed creation; no test-local top-level manifest copy remains.

2026-12-03 The Authority map's real Linux seed/first-start process regressions now call root-set staging and validation before per-member HashiCorp seed creation; the test path no longer hand-writes top-level migration/target manifests. This remains same-host evidence.

2026-12-03 The Authority map now records the target-aware fresh root-set staging boundary: manifest-only roots, exact member/path/source checks and per-directory quarantine; HashiCorp seed/WAL and rollout wiring remain separate. See [record](../docs/hashicorp-authority-root-set-20261203.md).

2026-12-03 当前地图记录修复后 aggregate batchcmp 三轮证据，同时保留单独 begin_prepare_batch 因果计数缺口。

2026-12-03 The Files map records `48f6cbe2` all-busy pre-Acquire retry semantics and the retained failed diagnostic; no performance or distributed-scope expansion is inferred.

2026-12-03 Codemap now records Files `direct.begin_prepare_batch` as an optional strict K=1..8 fixed/raw control fusion with unchanged Authority/native/RF3/Close boundaries and no throughput qualification. Keep implementation facts tied to `fs/cluster/files` and the dedicated record.

2026-12-02 Weighted Meta production assembly opts into the complete placement->namespace native range after domain/participant registration. The map distinguishes two Authority journal Tx from unchanged native Sync/Raft/RF3 and from pending throughput evidence; see [record](../docs/meta-native-range-wiring-20261202.md).

2026-12-02 Weighted pending replication now has a static campaign-eligibility gate. Mixed-Priority voter configurations append locally before fanout unless self is quorum; original formats/votes/Sync/quorum remain. The observed deadlock and scope are in [record](../docs/raft-pending-noncampaigner-recovery-20261202.md).

2026-12-02 architecture maps the explicit RegisterNativeRange kernel primitive and its exact complete-pattern/owned-frontier/two-journal-Tx contract. Production registration and performance remain planned; native per-domain visibility is not cross-domain atomicity.

2026-12-02 architecture maps the native batch/proof outer SIGKILL fixture and its cold original-WAL, native-domain, exact-root replay, RF3 accounting and child-race checks; internal Tx-to-Sync and physical/product-process gates remain separate.

2026-12-02 architecture records source-owned migration fence control versus explicit destination, required-subset versus original exact capability APIs, cross-engine all-voter admission and legacy seed compatibility. Snapshot compatibility is separate from fresh-import/serving authorization.

2026-12-02 README maps the production native placement batch/exact-proof integration test and its actual transaction/readback assertions; the one-process test does not supply SIGKILL, physical or throughput qualification.

2026-12-02 Map the optional Files create-with-writerlease batch as one weighted ordered Authority range: namespace batch at `seq`, K writerlease Acquires at `seq+1..seq+K`, strict opt-in wire/capability, pre-proposal bounded reservation, Publish outside `s.mu`, close-ticket serialization and two-admission Gate fold only with `EntryGateFold.CreateLeaseAdmission`. Keep clean capacity/conflict fallback, no-replay unknown outcomes, same-host three-voter evidence and ownerless-prefix recovery/restart limits explicit. See [record](../docs/files-create-writerlease-batch-20261202.md).
2026-12-01 Snapshot map: Authority fenced snapshot payloads now use versioned CPFSAIM1 v2/CPFSAUS1 v3 metadata while preserving no-fence v1/v2 bytes; source cut/control marker binding and restore fence semantics are recorded in `codemap/architecture.md` and `codemap/flows.md`. Mixed-version capability and cross-host/power-loss limits remain explicit. See [snapshot fence v2](../docs/authority-snapshot-fence-v2-20261201.md).

2026-12-01 Map the public first-start rollback rehearsal as a local durable coordinator path with bound receipt/bundle/seed evidence and all-member quarantine. Keep synthetic-evidence, external-fence, weighted WAL/native, cross-host and power-loss limits explicit. See [record](../docs/migration-rollout-public-first-start-rollback-20261201.md).

2026-12-01 Map the stricter Authority netns applied-cut assertion: exact aggregate watermarks, head hash and `DomainApplied` maps are required for same-host convergence evidence; do not expand it to cross-host, power-loss, operator-fence or weighted WAL/native qualification. See [record](../docs/authority-hashicorp-netns-applied-cut-20261201.md).

2026-12-01 Map the FastCDC publication envelope-size cache as a local preflight optimization only. It rechecks Lease/Session/Handle identity, preserves final canonical marshal and all RF3/Lease/CAS/Sync boundaries, and carries no formal throughput claim. See [record](../docs/files-publication-batch-envelope-cache-20261201.md).

2026-12-01 Map Authority HashiCorp netns/veth evidence to source behavior commit `520495a0` (majority/read gates normal/race on disk4) and retain the same-host-only boundary; it is not cross-host, power-loss, operator-fence or weighted WAL/native evidence. See [record](../docs/authority-hashicorp-netns-current-520495a0.md).

2026-12-01 MigrationRollout HashiCorp first-start flow now has a post-release runtime completion gate: at least one valid leader callback marker is required before `serving`, with strict validation of any existing member markers. Keep the all-member offline inventory check and document same-host limits. See ../docs/migration-rollout-first-start-completion-gate-20261201.md.

2026-12-01 Map first-start activation as two durable phases: an optional per-member attempt marker crosses the local leader barrier, and a completion marker follows callback plus final barrier. Sidecar identity/receipt bindings and complete post-cut prefix proof remain fail-closed; this is not WAL/native or cross-host/power evidence. See [record](../docs/hashicorp-first-start-activation-complete-20261201.md).

2026-12-01 Map the receipt preflight phase split: initializing sidecar state performs one live source-cut readback; completed state validates static evidence so post-cut journal advancement and cold rejoin remain valid. Keep this separate from WAL/native conversion and cross-host/power evidence. See [record](../docs/hashicorp-conversion-cut-restart-20261201.md).

2026-11-30 Map the HashiCorp conversion cut readback as a one-time live source-cut proof latched after first activation; later terms validate static receipt/inventory while allowing new entries. Keep it separate from weighted WAL conversion and cross-host/power-loss claims. See [record](../docs/hashicorp-conversion-cut-readback-20261130.md).

2026-11-30 `codemap/architecture.md`, `flows.md` and `README.md` record MigrationRollout v4 fresh HashiCorp first-start sidecar/seed preflight, post-Start completed evidence promotion, and per-runtime activation release. Keep WAL/native/cross-host/power-loss limits explicit.

2026-11-30 Map `HashiCorpFirstStartRestore` as versioned canonical offline evidence only: it binds one initializing seed member to authority/target/receipt/seed digests and uses no-replace publication. Keep the future executor, all-member finalize, activation hold, and serving gate distinct; do not draw this sidecar as WAL/native restore or production engine switch. See [sidecar](../docs/authority-hashicorp-first-start-sidecar-20261130.md).
The seed CLI may publish the per-member sidecars only into existing regular state directories; it does not infer a complete bundle or alter activation.
The bundle is a separate all-member evidence hash; keep it distinct from completed inventory and serving activation.
The disk-bound loader is the safe pre-Start edge for future rollout wiring; it does not publish target evidence or start a node.

2026-11-30 architecture/flows 需标出 conversion receipt gate 是显式 opt-in 的 target/inventory preflight，不是 HashiCorp WAL importer 或 restore。
2026-11-30 architecture/flows 记录 conversion receipt 仅为离线 source-cut 证据；不得把它画成 HashiCorp Node.Start/WAL importer 或生产 engine switch。
2026-11-30 architecture/flows 需引用 Meta HashiCorp 独立端口 iptables 门禁的同宿主边界；不要把它扩写为跨物理机或掉电证明。

2026-11-30 The Files direct client now has a bounded FastCDC multi-leaf publication consumer backed by placement.PublishBatch. Mapping remains a separate direct.commit admission; update the map and flow when changing this boundary.

2026-11-30 Map explicit placement publication batching and static weighted constructor wiring, retaining per-entry native Apply/Sync and original v1 commands. Record resource ownership/unknown prefix and absent Files consumer; do not turn Raft Tx counts into throughput. See [publication batch](../docs/placement-publication-batch-20261130.md).

2026-11-30 Map the completed bounded CPU diagnostic separately from production batching: sampled Meta stacks overlap, Data1 sample count is7 per stage, and measured coverage contains setup/idle/cleanup. No new runtime path or performance qualification; cumulative820180. See [CPU evidence](../docs/multiwriter-cpu-diagnostic-20261130.md).

2026-11-30 Authority adds weighted-only explicit TransactBatch: one caller/prepare, independent original domain entries, term-bound durable Raft range and ordered native Apply/Sync. No automatic Files consumer, per-file command reduction or throughput qualification. New syscall evidence carries conservative786144 including trace/identity observations. See [implementation/evidence](../docs/authority-mixed-transact-batch-20261130.md).

2026-11-30 RPC exact-JSON writer candidate NOT_ADOPTED: fixed three-pair c1 median +3.6764% <5%, c8 +2.9146%, 712/712 integrity checks; original production codec retained. Carry cumulative747284 (including prior599310) into the next diagnostic budget. See [record](../docs/rpc-frame-encoder-screen-20261130.md).

2026-11-30 No-history external single-check candidate NOT_ADOPTED: fixed three-pair c1 median +1.1052% <5%; c8 +0.6485%, 705/705 integrity checks and 12000 measured writes plus12000 fullreads pass. Candidate source/tests stay only in disk4; active code retains original Get/CAS/quota/Modify boundaries. See [screen](../docs/core-external-single-check-screen-20261130.md).

2026-11-30 Auth native participant is registered by shared command assembly: bounded raw-record image, same-generation transactional restore, monotone revocation/retirement and ahead-native tail admission. See [record](../docs/auth-native-authority-snapshot-20261130.md).

2026-11-30 HashiCorp target manifest provides trusted producer NodeID→Peer mapping to both bootstrap snapshot validation and runtime restore. Original envelope/local marker and group identity remain; see [record](../docs/hashicorp-snapshot-producer-binding-20261130.md).

2026-11-30 HashiCorp startup obtains its sparse-WAL cut only from the first fully verified snapshot in upstream priority order; raftstore VisitLogs checks actual records in one View. See [record](../docs/hashicorp-snapshot-covered-wal-gap-20261130.md).

2026-11-30 Meta activation fences retain exact Authority generation, using only bounded term/Activation audit reasons. No new interface or format; see [record](../docs/meta-long-incarnation-activation-20261130.md).

2026-11-30 Auth namespace membership derives its MultiUser policy within the same native transaction; restart repair changes only a legacy false header. See [record](../docs/auth-first-namespace-policy-20261130.md).

2026-11-30 map old/current cumulative preflight separately from historical per-stage qualification: known-over-budget execution refuses before build, low floor is unproven. See [record](../docs/old-singlewriter-cumulative-budget-20261130.md).

2026-11-29 map the active weighted Files cleanup/acquire consumer, same namespace generation scope and original worker permit/WG ownership. The matched diagnostic screen passed, while formal old/current and physical qualifications remain open. See [record](../docs/files-release-acquire-screen-20261129.md).

2026-11-29 writerlease AcquireAfterRelease is a bounded explicit consumer of existing v1 acquire Remove, retaining one durable decision and unknown planned-token ownership. The bounded weighted Files consumer is now connected and screened. See [kernel](../docs/writerlease-acquire-after-release-kernel-20261129.md).

2026-11-29 HashiCorp transport startup now validates local DER and signer key correspondence before marker publication; peer RootCAs/dial ServerName remain remote verification settings. See [record](../docs/hashicorp-local-key-preflight-20261129.md).

2026-11-29 Current Meta/Auth HashiCorp product netns evidence is bound to `11daf32c` plus the fallback fix (Auth 4.28/4.92s; Meta 15.79/17.14s normal/race). The ordinary multi-member identity fallback is intentional; target manifests remain authoritative when present. See [evidence](../docs/meta-auth-hashicorp-netns-current-11daf32c.md).

2026-11-29 Authority HashiCorp netns/veth evidence is rebound to HEAD `917ee031`: normal/race MajorityIsolation 1.30/1.46s and ReadAdmissionBeforeLeaseExpiry 12.52/19.86s. Same-host Linux only; production drain/fence, WAL/native conversion, cross-host and power-loss remain open. See [current gate](../docs/authority-hashicorp-netns-current-917ee031.md).

2026-11-29 Auth HashiCorp product netns map now records the live stale leader rejoin negative control and its disk4 same-host-only scope; it does not represent cross-host, power-loss, operator fencing or WAL/native conversion.

2026-11-29 Auth HashiCorp netns map now records a live old leader that reconnects after replacement, rejects its first direct namespace mutation, and stays at or below the replacement cut until catch-up; evidence is same-host Linux only. See [Auth live stale gate](../docs/auth-hashicorp-live-stale-netns-20261129.md).
2026-11-29 写路径热点地图绑定 `c4084307`：disk4 direct fixed/raw profile 显示 RPC/JSON、ExternalVersion、系统调用和 GC 均在诊断热路径；未找到可安全独立合入的生产优化，正式 20× 差距保持 OPEN。见 [报告](../docs/multiwriter-writepath-hotpath-audit-20261129.md)。

2026-11-29 `MigrationRollout` HashiCorp target confirmation records a fresh post-start inventory digest in proof v3. `raft.db` may change during `Node.Start`, but identity/bootstrap/snapshot records remain bound to pre-start inventory; same-host fail-closed evidence only.

2026-11-29 Authority map: HashiCorp target preflight now checks all static-member TLS pins against runtime configuration before Node.Open; local fail-closed identity only, with no cross-host or power-loss qualification.

2026-11-29 Meta product netns fixtures now share the per-run kernel-name token rule with Authority/Auth fixtures; current product netns normal/race evidence is recorded without widening physical-host claims.

2026-11-29 netns test topology names are per-run tokens rather than PID-only; this is test cleanup/repeatability, not a production networking or fencing change. See [record](../docs/netns-harness-unique-names-20261129.md).

2026-11-29 地图记录 direct snapshot 的 exact version 从 core proof 传入 Files plan，消除重复 hash；没有新增卷格式、RPC 或确认边界，局部 benchmark 不能替代正式 20× 性能结论。见 [记录](../docs/direct-snapshot-version-reuse-20261129.md)。

2026-11-29 地图记录 `MigrationRollout` durable `starting` 恢复前的 Meta/Auth fence evidence 复核；篡改或 source-cut 漂移会保持 phase 并 fail closed。该项只覆盖本机 crash-resume，不扩展 operator fence、WAL/native conversion、跨机或掉电语义，详见 [`migration-rollout-start-resume-fence-revalidation`](../docs/migration-rollout-start-resume-fence-revalidation-20261129.md)。

2026-11-29 Current Authority netns gate is rebound to `21c41a95` with four fresh disk4 normal/race runs; the matrix still excludes cross-host, power-loss and operator-fence qualification.

2026-11-29 地图新增真实 weighted source→membership/fence→三成员 HashiCorp Node.Start 组合门禁；身份/marker/domain/readback/failover 通过，仍限同宿主，不闭合 WAL/native、operator fence、跨机或掉电。见 [live source seed](../docs/authority-hashicorp-live-source-seed-process-20261129.md)。

2026-11-29 地图记录 current-head old/current 正式比较的实际 3×(1k,10k) 矩阵、独立 verifier 绑定与 20× write gap；不把同宿主结果扩展为跨机、掉电或优化资格。

2026-11-29 地图记录真实 weighted rollout bundle 的 Step gate 正负向回归；只验证本机 evidence ordering，不增加 production API、卷格式或跨机资格。

2026-11-29 地图记录 seed CLI 的真实 weighted source 正负向组合回归及证据边界；测试不增加运行时接口、卷格式或跨机资格。

2026-11-29 architecture/flows 记录 migration planner 的 source-owned weighted `raft/` 读取顺序与严格 runtime ownership gate；仅解除真实 manifest 规划阻塞，不增加 serving、格式或性能承诺。

2026-11-29 Meta 写路径阶段诊断在隔离 T 副本完成，主树不新增包/API；阶段区间只作同进程 union 诊断，不能跨进程相加或称 syscall/性能资格。见 [报告](../docs/multiwriter-meta-phase-diagnostic-20261129.md)。

2026-11-29 地图继续描述主树原 commit notify、ReadID LeaderCommit 与 bool wanted；私有 piggyback capability 未采纳、未进入主树。候选完整归档，两代QA与拒绝结果各保来源，不把局部机制证据写为生产提速。 见[拒绝记录](../docs/raft-commit-piggyback-screen-20261129.md)。

2026-11-29 地图仅引用[私有阶段诊断](../docs/multiwriter-writepath-phase-diagnostic-20261129.md)的实际API/RPC/PUT区间，不把D/checkout插桩登记为生产API或将c8累计当wall份额。Sync/quorum/RF3及格式保持，写差距OPEN，本步六QA已实测全部退出0。

2026-11-29 README/architecture新增独立离线journal开发工具入口；它不进入产品依赖，以完整链与native marker替代scalar Tx门槛，原screen失败和同步语义保持，见[范围](../docs/multiwriter-offline-journal-verifier-20261129.md)。

2026-11-29 weighted native Applied checkpoint screen NOT_ADOPTED：固定三对 c1 中位 +2.6747598814% 未达原 5%，c8 +2.4210270531%；12k写/全读及候选17QA通过不授提速。七份生产及三份候选专用测试完整归档后撤回，当前无 RegisterDurableNative API；恢复首轮full FAIL与独立core夹具修复0e27357分开留证，最终1417/0a746538恢复六QA全部通过。历史20.5397倍差距及其余验收仍OPEN。 见[拒绝记录](../docs/authority-native-checkpoint-screen-20261129.md)。

2026-11-29 architecture 仅澄清 core 创建测试的 commit/RAM/Handle 三个时点，生产依赖与锁序未变；证据集中在[报告](../docs/core-create-publication-fixture-20261129.md)。

2026-11-29 地图记录Acquire仍scalar clone及既有range Apply可达性；借用规划候选已撤回，组件收益与12case原verifier FAIL分开。未来事务模型先独立正确验算，见[报告](../docs/writerlease-acquire-borrow-screen-20261129.md)。

2026-11-29 architecture/flows 记录 RPC response queue→writer 退休→写帧的唯一所有权和有界反压；不将本机完成顺序当作共识/持久性或性能改进。见[报告](../docs/rpc-response-retirement-20261129.md)。

2026-11-29 地图只更新 Files 测试顺序与证据边界：允许删除提交前重叠读成功，删除后仍须 ENOENT；生产依赖/格式未变，Acquire候选须新干净基线重绑。见[报告](../docs/read-unlink-fixture-order-20261129.md)。

2026-11-28 HashiCorp Bootstrap 改等真实 ReadBarrier/FSM future并在等待后复核ctx/poison，普通写仍VerifyLeader，原term/quorum/native Sync/格式保持。旧四失败叶由离线WAL两条不同seq1证实；五case×20 normal/race各100叶PASS、三overlay负控真实FAIL，完整17QA/四实际ELF/八normal-race网络门禁通过。1415输入110d4d38…冻结，无文件吞吐A/B，不修已有poison WAL，20.5397倍写差距与迁移/在线重建/跨机掉电继续OPEN。 见[实现与证据](../docs/authority-hashicorp-bootstrap-prefix-20261128.md)。

2026-11-28 地图新增weighted Bootstrap fresh-zero prepare守卫：单份engine快照+新旧Authority cut复核，保留真正term-bound quorum/Apply/Sync；本地Status只拒绝准备，不冒充分布式证明。已有历史no-op与Active前seed保留，完整17QA/八项真实网络门禁通过，无新API/格式/性能结论。 见[记录](../docs/authority-bootstrap-cut-20261128.md)。

2026-11-28 地图记录weighted flat Entry筛选未采纳，生产仍b188原严格decoder，新增兼容测试/Fuzz仅作coverage；没有新公共API/格式/确认边界。CPU micro收益不能覆盖真实c1筛选失败，串行同步事务优化与20.5397倍差距继续OPEN。 见[报告](../docs/weighted-entry-decode-screen-20261128.md)。

2026-11-28 地图更新HashiCorp读流程：新quorum-committed LogBarrier→真实FSM future→View末尾term/Active，而非Verify+Barrier双验证。write/activation/snapshot Verify保留，migration clear直接Node；没有新API/格式/默认切换或weighted性能结论。 见[实现与真实验证](../docs/hashicorp-read-admission-20261128.md)。

2026-11-28 地图增加8cd3639正式3×(1k/10k)证据，保留现生产Go源码及1411输入4a98078a…；10k写仍20.5397倍差距，证据PASS不画成性能目标闭合，无新API/格式/引擎切换。 见[正式对比记录](../docs/old-singlewriter-qualification-8cd3639.md)。

2026-11-28 地图新增weighted Files sealed-cohort准入，仅预封闭成员共享下一次真实ViewBarrier，无TTL/cache或新分布式格式。root保存失败join的worker owner，health保留独立Gate；实际c8诊断通过，原Authority/native写路径不变。 见[实现与实测](../docs/meta-files-gate-cohort-screen-20261128.md)。

2026-11-28 地图保持Files scalar：range collector真实减少2,994 Authority Tx，但三对c8中位4.9902600961%未达原5%而撤回；不能把候选callback/stats画成生产接口，显式8986159内核保持。 见[筛选记录](../docs/files-acquire-range-screen-20261128.md)。

2026-11-28 地图记录 weighted WAL-only ApplyBatch 和显式 AcquireBatch：有界原命令、虚拟规划、一次 durable Tx 后发布；Files collector 及端到端改善仍未实现，不把本机事务门禁外推为性能或分布式物理资格。见[报告](../docs/authority-wal-range-apply-20261128.md)。

2026-11-28 地图以[Meta FD实测](../docs/multiwriter-meta-fd-20261128.md)定位Authority/WAL写流；不得从每DB调用数推导wall因果，也不得把未实现的公开Sync缓存或后台timer候选画入生产。

2026-11-28 基准地图记录角色与owned identity绑定、sidecar SHA链和128进程/首末样本预算；它是开发工具证据接口，非产品分布式API、卷格式或新的持久保证。见[诊断](../docs/multiwriter-process-io-20261128.md)。

2026-11-28 weighted freelist实验已撤回，地图继续原bbolt opts；局部Sync保留/少写页与真实写无提速分开，下一步分进程I/O证据不能猜聚合归因。见[记录](../docs/raft-freelist-screen-20261128.md)。

2026-11-28 begin+prepare候选未采纳，地图维持生产两RPC，无新接口/格式；正确性/审计PASS与性能门槛分开。见[记录](../docs/direct-begin-prepare-screen-20261128.md)。

2026-11-28 format-2 RF3 read-page issuance now shares one fresh Meta view for up to three exact read-page grants through the existing batch interface; independent Auth admission and per-token scopes remain. See [read-page grant batch](../docs/read-page-grant-batch-20261128.md).

2026-11-28 地图区分 fresh HashiCorp staging 的只读 identity/log/snapshot 验收与 serving/migration 授权；adapter envelope 仅校验 opaque payload 的长度与摘要，不解析 Authority CPFSAIM1。见 [staging validation](../docs/hashicorp-fresh-snapshot-validation-20261128.md)。

2026-11-28 当前地图绑定 `b9e5a74`/`67555c2` 的 netns、target rehearsal 和本机迁移路径 guard；这些只描述已实测的同宿主与本机边界，默认 engine/跨机/掉电仍 OPEN。

2026-11-27 `243277f` 的严格 CreateFile 在 replicated Update/native Sync 已成功时复用 durable generation，避免首次 ExternalSnapshot 重复元数据 Sync；只作用于明确 capability，unknown/local/eventual 和后续写入仍 dirty。disk4 A/B 仅一对成功 smoke，不是正式性能资格，见 `docs/core-create-durable-generation-ab-20261127.md`。

2026-11-27 direct.prepare 同 RPC 读证明候选筛选未采纳：主树保持原 fresh Gate/fresh RF3 与1384/e5a，私有候选仅留disk4；局部轮数变化不作吞吐、事务或生产API结论。见报告 `docs/direct-prepare-read-proof-screen-20261127.md`。

2026-11-27 验收措辞澄清：709218d历史百万级与dcdfbae历史旧/新PASS保持各自原范围；OPEN仅指尚未绑定当前HEAD的复验及原未闭合项，不撤销历史证据，不为本次短screen重授资格。 见[范围澄清](../docs/writerlease-acquire-cohort-screen-20261127.md)。

2026-11-27 Acquire cohort候选未采纳：三对c1/c8中位观察−0.579312%/+0.518242%，未达预声明5%；36DB无可观察整轮事务减少/多请求合批证明，完整QA/产品/首审PASS不能称提速。候选6prod+5newtests仅留disk4，当前Authority/Acquire生产仍single。 见[未采纳筛选](../docs/writerlease-acquire-cohort-screen-20261127.md)。

2026-11-27 [同步调用实测](../docs/multiwriter-sync-wait-diagnostic-20261127.md)仅为owned进程诊断，无新增生产接口/格式或确认变化；当前性能差距与真正groupcommit保持OPEN，原Sync/quorum/RF3保持。

2026-11-27 same-cut ACK 候选未合入，当前生产仍 H queued-kick 交接；不添加候选 API/格式，不把局部少 Append 写成提速，见[筛选](../docs/raft-samecut-ack-screen-20261127.md)。

2026-11-27 HashiCorp TLS测试的拒绝与接纳绑定到改变后的指纹、alive peer和真实Accept；生产API/格式与依赖不变，见[记录](../docs/hashicorp-tls-rejection-fixtures-20261127.md)。

2026-11-27 weighted Raft固定peer的复制owner退出交接新增本机wanted位；架构/流程记录调度而非共识权重，原持久确认不变，见[报告](../docs/raft-replication-handoff-20261127.md)。

2026-11-27 namespace native-first单Authority事务仅为未采纳私有候选，当前地图不得把RegisterDurableNative/NewDurableNativeEngine写成生产接口；实际资格与性能边界见[记录](../docs/namespace-native-atomic-screen-20261127.md)。

2026-11-27 地图新增eventual replica私有listener注入与测试FD所有权；nil保留生产net.Listen，父socket存活不等于TCP离线。U新namespace优化目前只在独立候选，不能提前画入生产路径。 见[端口所有权修复](../docs/metadata-replica-listener-ownership-20261127.md)。

2026-11-27 地图当前只保留普通 weighted prepare 前的标量 cut/Activation/activeTerm 复核；变化即拒绝，不自动重跑资源拥有型 prepare。R RegisterDurableNative/placement 单事务候选未采纳，不画成当前接口或 group commit；原 native Sync/两 Authority 事务保持。 见[准入修复](../docs/authority-admission-cut-20261127.md)与[拒绝筛选](../docs/placement-native-atomic-screen-20261127.md)。

2026-11-27 [publish_commit锁边界](../docs/direct-publish-commit-lock-screen-20261127.md)候选NOT_ADOPTED；地图保留当前原长锁/两持久事务，不把private publisher owner、新测试或仅审查中的native Authority事务合并画成已落地。

2026-11-27 地图只描述当前原Server.mu与长publish critical section；通知式候选未采纳，不能把private stateMutex、新测试或局部唤醒保证写成已上线实现。三对筛选与W严格窗口诊断范围见[报告](../docs/files-state-wakeup-screen-20261127.md)。

2026-11-27 direct.begin地图须区分本机pending资源与持久WriterLease，snapshot/file锁、Acquire/签票锁外、最终state→TryLock顺序及HTTP未执行等待/已完成ACK。原长publish_commit/append和正式性能差距继续单独跟踪，见[报告](../docs/direct-begin-lock-boundary-20261127.md)。

2026-11-27 地图区分per-loop HMAC私有所有权与RPC wire/分布式确认；scratch按完整输入限制64KiB、签名独立、无全局credential cache。三对小矩阵无整体收益，根/产品/1540项审计不提升跨机/掉电/正式性能资格，见[记录](../docs/rpc-frame-authenticator-20261127.md)。

2026-11-27 地图区分 SecureTransport.Listen 本地工厂与 wire/共识接口，记录 FD 所有权、nil 默认、完整认证及父 backlog 跨 child 退出的限制。见[记录](../docs/hashicorp-listener-handoff-20261127.md)。

2026-11-27 地图记录同 external Update→Sync 的 weighted一次 proof、本地可选API、实际native Sync与finish撤销，History/Hashi/changed cut回退和无整体性能收益；源码计数与运行时hit ratio分开，见[报告](../docs/postcommit-quorum-proof-20261127.md)。

2026-11-26 Authority生命周期Ready、底层Hashi dispatch进度与逐次业务quorum/native准入分别描述；同term backlog保活不能画成已完成native Apply。见[证据](../docs/hashicorp-dispatch-readiness-20261126.md)。

2026-11-26 百万报告地图单独索引709拓扑补审，不能把此前三族审计外推全部历史；区分保留性能数值和撤回metadata完整资格。见 [sidecar](../docs/multiwriter-cap1m-topology-erratum-20261126.md)。

2026-11-26 WAL-only地图需区分一条命令的本地事务合并与多命令group commit，借出Manager锁/有界delta的所有权、原Apply重放和本地FSM返回与writer ACK边界。实际c1/c8诊断没有整体收益，不把Tx.ID下降写成端到端吞吐提升。见 [记录](../docs/writerlease-wal-atomic-apply-20261126.md)。

2026-11-26 地图记录 Data/Compute 注册失败退避与 heartbeat 的边界：只有成功ACK推进expiry，Authority backup barrier跨expiry仍拒绝Data；原E2E通用403与受控回归因果分开。见 [注册退避](../docs/node-registration-backoff-20261126.md)。

2026-11-26 Writer Lease 旧序号重放依赖 Authority 已核对的 journal hash/decision，再由普通 Apply 的 RAM applied 幂等处理；不得将 RAM 计数或 m.mu 描述成独立分布式准入证明。见[恢复修复](../docs/writerlease-replay-idempotence-20261126.md)。

2026-11-26 benchmark 地图区分真实等权配置与历史硬编码误报；生产者读取 generated weight/priority，消费者严格校验。历史数值和原件不改，拓扑元数据完整资格按[勘误](../docs/benchmark-topology-reporting-20261126.md)撤回。

2026-11-26 weighted pending 地图记录远端有效 ACK、潜在 self 权重、同步 entry+hard Commit 后才发布、取消保留尾部与换代清理；不把单条事务合并叫多命令 group commit，基准权重元数据错误与真实配置分别记录。

2026-11-26 architecture/flows/README 记录固定服务 generation、atomic Files/gate bundle 与 native direct admission 的所有权和能力限制；全局 dirty retirement 与 generic/HTTP/background 跨代提交保持单独 open。

2026-11-26 architecture/flows/README 增加 optional direct.publish_commit 流程、prepared bytes/PUT receipts 所有权、canonical winner、异步 lease cleanup 与兼容升级顺序；性能仅引用对应四 case 同宿主诊断，不能外推正式旧/current、跨机或掉电。

2026-11-26 architecture/README 记录 HashiCorp 正常 native Apply Pending 不额外撤销生命周期 Active；proposal/read barrier 与持久确认不变，底层 dispatch Ready 短窗口和 Files 代际绑定仍单独跟踪。

2026-11-26 README/architecture 记录 target inventory 时间无关的同状态匹配、首次 canonical record 所有权与 Execute 返回值；保留 member/identity 严格校验和原发布/迁移边界。

2026-11-26 README/architecture记录HashiCorp原live plan native admission回归和skip-admission因果负控；namespace数值明确为Authority记录的apply watermark，非独立native marker直读。

2026-11-26 architecture/README记录Authority legacy分类后的同bytes字段检查结果复用、standalone/envelope自检和Payload所有权；完整校验及持久边界不变。

2026-11-26 README索引dcdfbae正式3×2旧/current对比：来源/数值/清理资格通过，资源scope及磁盘不可比明确；91.898对2250.352 ops/s差距保留，产品架构与确认边界未变。

2026-11-26 architecture与README记录HashiCorp产品paused-writer netns回归、产品health晚于Authority.Active的就绪边界、真实race产品与FenceAll负控；native admission和跨机/掉电/完整rollout仍分开登记。

2026-11-26 architecture与README记录weighted Raft read-through decode cache；它只复用当前字节完全相同的已验证条目，Data返回独立，8项/1MiB上限、冷miss成本与HashiCorp不受影响均保持明确。

2026-11-26 architecture与README记录direct.prepare阶段所有权、pending/mutation及晚结果拒绝；正式吞吐、direct.publish/commit和剩余共识瓶颈保持未闭合。

2026-11-26 architecture 记录精确 ReleaseBatch 与 active/queued/in-flight 共用 MaxPlans 清理预算、队列所有权、可取消关闭及普通负载未形成合批的边界。

2026-11-26 architecture记录files.Close的single releaseDone waiter、锁外ctx等待、资源重试所有权和底层Close仍可能不可取消的边界。

2026-11-26 architecture记录external Auth batch单RPC/单snapshot、双独立门禁和fail-closed升级顺序；标量兼容及实际性能范围与源码、报告同步。

2026-11-26 地图新增 Auth migration-fence 控制路径记录：Meta `/v1/control` 与 Auth `/v1/auth/control` 的 NodeID 选择、测试边界和未闭合的跨节点/跨物理机/掉电资格均与实现同步。

# codemap：当前实现的维护地图

2026-11-26 architecture 记录 RF3 BatchIssuer 的 fresh view、精确单票、失败整批拒绝与 external Auth 仍逐票 RPC 的边界；性能数字仅引用同机诊断，不扩大为资格。

2026-11-26 `architecture.md` now records inventory-bound digest checks for existing HashiCorp quarantine members during rollback retry; per-member publication remains non-atomic.

2026-11-26 `architecture.md` now records stable-FD source binding for native migration inspection/hash/copy; it remains local source hardening without native/WAL conversion or cross-host evidence.

2026-11-26 `architecture.md` now records stable-FD binding for the server migration fence JSON input; the change remains local input hardening.

2026-11-26 `architecture.md` now records stable-FD binding for the server HashiCorp target-state directory map; this is local input hardening and does not expand lifecycle or cross-host evidence.

2026-11-26 `architecture.md` now records the opt-in HashiCorp target-state lifecycle rehearsal and the shared Authority-generation meaning of target `incarnation`; the run remains same-host evidence only.

继承[根开发约定](../AGENTS.md)，索引见 [README](README.md)。

## 职责与维护方法

- `directories.md` 覆盖全部受维护目录、关键文件与对应 AGENTS；新增或移动包时先更新这里。
- `architecture.md` 记录职责、依赖方向、跨层契约和扩展边界，不把调用流程误画成 Go 包依赖。
- `flows.md` 记录启动、写入、读取、后台提交、同步与恢复的顺序及失败行为。
- `technology.md` 记录实际依赖、格式、选型原因与代价；版本以 `go.mod` 为准，计划与已实现能力分开。
- 与实现、分层指南和使用文档在同一步 commit 更新；只改受影响的地图，不为了凑更新重写无关页面。
- 文件链接使用相对路径；示意图注明表达的是编译依赖还是运行流程。性能引用原始报告，不复制孤立数字。
- 删除实现时同步移除当前目录、API 和工具入口；历史报告通过归档说明访问当时源码，不将历史性能或命令写成当前能力，不修改原始 JSON。

验证：本地链接存在、受维护目录均有 AGENTS、包名与 `GOWORK=off go list ./...` 一致、命令与配置来自源码，执行 `git diff --check`。

2026-11-27 architecture/flows now bind Raft append response/previous-term reuse, one-View replication range reads, HashiCorp marker preflight, and weighted Meta veth/netns majority-loss gates to their current commits; all performance and network claims remain scoped diagnostics or same-host evidence.
2026-11-28 `b9e5a74` 的 weighted/HashiCorp netns normal/race 门禁重新绑定到当前产品与 disk4 证据；地图只记录同宿主 Linux 多数派/追赶，默认 engine、跨机、掉电和 migration rollout 仍 OPEN。见 `../docs/meta-auth-hashicorp-netns-current-b9e5a74.md`。

2026-11-28 Authority CPFSAIM1 artifact/sidecar binding is mapped in `architecture.md` and the dedicated document; it is staging evidence only and must remain separate from WAL conversion, quorum/membership proof, operator fencing and production cutover.
2026-11-28 当前 `b9e5a74` target-state rehearsal normal/race 已绑定 disk4；地图只记录同宿主 materialize/failover/quarantine lifecycle，不把它扩展成 WAL/native migration、跨机、掉电或默认 engine switch。
2026-11-28 current map records HashiCorp inventory path guard before read/publish; it is local input hardening only, not runtime fencing or migration completion. See `../docs/hashicorp-inventory-parent-path-guard-20261128.md`.
2026-11-28 cmd/cluster/migration_rollout.go 的 durable state/evidence/HashiCorp rollback inventory 现在逐级拒绝 final/ancestor symlink，并在 coordinator 状态锁、state/evidence 读写前复核；地图只记录本机路径 hardening，不升级跨机、掉电或生产切换证据。详见 docs/migration-rollout-path-guards-20261128.md。
2026-11-28 server target-state map loader now rejects final/ancestor symlinks before stable-FD decoding; map format and transfer semantics remain unchanged, and this entry records only local CLI path hardening.
2026-11-28 process command map now records resolved existing executable identity checks for shell/no-op aliases; this is local command-input hardening only and leaves lifecycle/cross-host/power-loss qualification open.
2026-11-28 MigrationRollout source-transfer intent is now recorded as a symmetric durable-config binding; resume cannot drop source inputs and bypass target materialization. This remains local rollout correctness, not cross-host or power-loss evidence.
2026-11-28 MigrationRollout pre-start fencing evidence is mapped separately from target-confirming native drain; the new Meta/Auth source-cut gate only closes a local exit-zero-without-evidence window and must not be described as cross-host fencing or migration completion.
2026-11-28 The image-aware prepared-migration preflight is mapped as a read-only source/destination plus CPFSAIM1 binding; future engine-specific staging must add independent WAL, membership/quorum and rollback proof.
2026-11-28 Live CPFSAIM1 capture is mapped as a ViewBarrier/apply-bound read operation; artifact publication and future engine conversion must remain separate evidence layers.
2026-11-28 Map rollout executable identity checks as local command hardening only; do not describe them as an external fence or cross-host lifecycle proof.
2026-11-28 Keep fresh staging payload-digest validation mapped as input integrity only; it does not establish source consensus equivalence or production cutover.
2026-11-29 地图新增 Authority live stale rejoin netns 回归：旧 leader 存活且 veth 恢复后的第一次写在 replacement cut 上 fail-closed；只绑定 disk4 同宿主网络，不外推跨机、掉电、operator fence 或 WAL/native conversion。见 [current gate](../docs/authority-hashicorp-netns-current-20261129.md)。
2026-11-29 architecture map rebinds the Authority-only netns/veth gate to current HEAD `9c6474316bcf` with normal/race timings 1.47/1.15s and 17.05/16.89s; this remains same-host evidence only.
2026-11-30 architecture/flows 记录 fresh HashiCorp seed 可选 conversion receipt 前置校验；seed inventory 的 initializing 状态不能作为 completed startup gate 或 serving 证明。见 [seed receipt](../docs/authority-hashicorp-seed-conversion-receipt-20261130.md)。
2026-11-30 architecture/flows 记录 conversion evidence promotion 只发布已完成 target inventory；不得把多文件 no-replace 晋级描述成跨文件事务或 Node.Start/WAL restore。
2026-12-01 Map the RPC optimization boundary: handshake `frameMAC` uses the existing assembled path, while steady-state `frameAuthenticator` owns bounded scratch per connection; no global pool/cache is allowed. Durable bbolt/Raft and JSON/syscalls remain the unoptimized production costs. See [screen](../docs/rpc-frame-mac-screen-20261201.md).
2026-12-01 Map the rollout safety boundary as proof → hold release → leader completion → full target readback recheck → `serving`; any target inventory drift fails closed. See [record](../docs/migration-rollout-first-start-readback-recheck-20261201.md).
2026-12-01 Map first-start rollback as a separate initializing-seed path: when no completed or rollback inventory exists, the rollout uses the seed inventory API to validate and quarantine each member; target-state rollback remains for completed inventories. This is local failure isolation only. See [record](../docs/migration-rollout-first-start-seed-rollback-20261201.md).
2026-12-01 Map the phase-aware first-start seed readback: initializing member state is compared with sidecar `SeedStateSHA256`, while completed members use static receipt/inventory checks and may advance after the cut. This remains local tamper evidence only. See [record](../docs/hashicorp-first-start-seed-state-readback-20261201.md).
2026-12-01 Bind the first-start seed/readback flow to HEAD `849b8c44` with the real disk4 three-process normal/race results (0.690s/1.914s); retain the same-host-only boundary. See [e2e record](../docs/hashicorp-first-start-seed-readback-e2e-20261201.md).
2026-12-01 Map the HashiCorp rollout target identity guard: `MigrationRollout.validateStateConfig` loads the configured target manifest and compares its migration ID/digest with durable state before status, rollback or quarantine inspection. Missing/replaced/drifted manifests fail closed before mutation; this is local evidence only. See [`../docs/migration-rollout-target-identity-state-20261201.md`](../docs/migration-rollout-target-identity-state-20261201.md).
2026-12-03 Map fresh-root rollout validation separately from legacy prepared
destination validation: `ValidateAuthorityMigrationSource` checks the source
stable cut, `ValidateMigrationBundleForHashiCorpFirstStart` validates native
bytes, and `ValidateHashiCorpAuthorityRootSet` checks each manifest-only member
root. This closes only the local preflight gap; fresh-root rollback,
weighted-WAL/native conversion and physical qualifications remain open.
2026-12-03 Map fresh-root rollback through
`RollbackHashiCorpAuthorityRootSetToQuarantines`: explicit source/destination/
quarantine identities are checked before stable NodeID-ordered rename+fsync, and
partial completion is retryable. It remains per-directory evidence, not a
cross-directory transaction or production cutover proof.
2026-12-03 Map `server migration-authority-root-set prepare|rollback` as the
strict operator wrapper around these APIs: canonical bounded maps and JSON
digests are exposed, while service start, WAL/native conversion, fencing and
physical-failure qualification stay outside the command.
2026-12-04 state8 初始化转换的 ConfigDigest v2 绑定恢复/回滚静态路径与 per-member maps；旧无版本 state8 在读写前 fail closed，旧 state1..7 不变。见 `../docs/hashicorp-transition-path-binding-20261204.md`。
2026-12-04 Files batch close now reuses the inode-sorted lock order for reverse unlock; this is a local allocation/sort reduction without a new throughput claim. See `../docs/files-publish-close-lock-order-reuse-20261204.md`.

2026-12-04 HashiCorp `CPFS-RFT1` transport identity now includes exact peer incarnation equality before Raft handoff; see [record](../docs/hashicorp-transport-incarnation-binding-20261204.md).

2026-12-04 首启 transition leader hint 在 proof 前精确绑定 HashiCorp consensus engine；见 [记录](../docs/hashicorp-transition-leader-consensus-gate-20261204.md)。

2026-12-04 HashiCorp target-state transfer rejects both inventory cross-tree overlaps before materialization; see [record](../docs/hashicorp-state-transfer-inventory-isolation-20261204.md).

2026-12-04 state8 rollback checks destination/quarantine per-member activation release and Complete artifacts before any legacy rollback side effect; see [record](../docs/hashicorp-transition-partial-activation-rollback-20261204.md).

2026-12-04 Current HEAD `1b728f7a` HashiCorp Authority netns/veth evidence covers majority loss, fence leader kill and pre-lease read admission; see [record](../docs/authority-hashicorp-netns-current-1b728f7a.md).

2026-12-04 Product Meta HashiCorp netns/veth current-head evidence covers real ELF, three Meta/three Data and stale-writer/native-admission paths; see [record](../docs/meta-hashicorp-netns-product-current-1b728f7a.md).
2026-12-04 state8 rollback map now guards per-member activation attempt markers alongside release/Complete in destination and quarantine roots; orphan artifacts fail closed before side effects. 见[记录](../docs/hashicorp-transition-orphan-activation-attempt-20261204.md)。
2026-12-04 rollout map records the durable source-fence reread at PhaseFence/PhaseStart for consensus-backed sources; paired legacy evidence remains scoped. 见[记录](../docs/migration-rollout-current-source-fence-20261204.md)。
2026-12-04 地图补充无 receipt weighted source 的 rollout ID 复用 SourceFenceID，保证 sidecar/durable fence/state 同一身份。见[记录](../docs/migration-rollout-source-fence-id-20261204.md)。
2026-12-04 地图补充 whole-target 同 leader 两轮 retained history/tree 一致性，跨成员局部日志摘要保持独立。见[记录](../docs/hashicorp-whole-leader-window-history-20261204.md)。
2026-12-05 Map the bounded metadata-scratch path for large RPC-frame HMACs: payload and over-limit metadata remain streamed, with wire bytes and confirmation boundaries unchanged. See [record](../docs/rpc-frame-authenticator-large-payload-20261205.md).
2026-12-05 Map the post-`9cee1dd1` Auth HashiCorp namespace/veth regression: three real processes retain majority-loss, replacement, stale-write rejection and catch-up evidence, with same-host limits. See [record](../docs/auth-hashicorp-netns-current-9cee1dd1.md).
2026-12-05 Map the large-frame follow-up: metadata sizing runs only after the small-frame path fails the 64 KiB complete-input bound, preserving the local allocation optimization without adding a normal-frame scan. See [record](../docs/rpc-frame-authenticator-large-payload-20261205.md).
2026-12-05 Map the post-`28d3016e` Auth HashiCorp namespace/veth regression, including majority loss, replacement, stale-write rejection and catch-up; retain same-host limits. See [record](../docs/auth-hashicorp-netns-current-28d3016e.md).
2026-12-05 Map the HashiCorp quarantine all-member preflight: member digests and target paths are checked before any rename, while the per-member filesystem boundary remains non-atomic. See [record](../docs/hashicorp-quarantine-preflight-20261205.md).
2026-12-05 Map the `c1047598` Meta HashiCorp iptables/netns rerun: three Meta plus three RF3 Data processes pass majority loss, fencing, stale-write rejection and catch-up with same-host limits. See [record](../docs/meta-iptables-network-isolation-c1047598-20261205.md).
2026-12-05 Map oversized RPC metadata streaming through the authenticator's owner-local 1 KiB buffer; no wire, confirmation, or retention-bound change. See [record](../docs/rpc-frame-authenticator-streaming-metadata-20261205.md).

2026-12-05 Map streaming HMAC metadata chunking: strings over the complete-input bound are written through a 1 KiB connection-local buffer, retaining exact length-prefixed bytes and the 64 KiB scratch cap. See [record](../docs/rpc-frame-authenticator-large-payload-20261205.md).

2026-12-05 `fs/cluster/authority/hashicorp_prestart_executor.go` 组合已有 root-set/seed/restore bundle 的 pre-start immutable plan/checkpoint；`RollbackHashiCorpPreStartPlan` 先 quarantine nested seed 再 whole Authority root，始终拒绝 opened/completed/authorized artifacts。
2026-12-05 Map MigrationRollout source-capture v11 as a scoped first-start/state8 evidence bridge with transition digest v3; preserve v2 state8 bytes and v9/v10 unscoped compatibility. See [record](../docs/migration-rollout-source-capture-firststart-20261205.md).
2026-12-05 Map the state8 pre-start plan/checkpoint binding in `cmd/cluster` and the canonical checkpoint validator in `fs/cluster/authority`; both are read-only evidence gates before external Start. See [record](../docs/migration-rollout-prestart-plan-gate-20261205.md).
2026-12-05 Map the read-only `migration-authority-target-status` runner and the Authority typed member-status validator as exact target-set identity/frontier evidence; neither component starts Raft or grants fence/serving. See [record](../docs/hashicorp-target-status-readback-20261205.md).
2026-12-05 Authority now has a durable `MigrationOperation` token/hold over the existing fence bucket and admin RPC. Begin/end pass fresh quorum, watermark and all-voter capability gates; clear is rejected while held and snapshots/restart retain the token. This is the distributed protection primitive for started rollback, not the rollback executor or cross-host/power-loss proof. See [record](../docs/authority-migration-operation-hold-20261205.md).
2026-12-05 `cmd/cluster` started rollback intent is an existing rollout-state nested, compatible increment: before writing it, `fs/cluster/authority` reads the durable source fence and binds `MigrationFenceSHA256` plus the `MigrationOperation` token; it only prevents legacy rollback/Step from crossing the boundary and does not execute drain/quarantine/release. See [record](../docs/migration-rollout-started-rollback-intent-20261205.md).
2026-12-05 Meta/Auth RPC assembly routes Authority operation-hold begin/end through the same closed authenticated migration-admin boundary; Authority remains the sole quorum/watermark/capability owner. See [record](../docs/authority-operation-hold-product-route-20261205.md).
2026-12-05 Started intent lifecycle validation rejects pre-claimed hold flags and replay into an ended intent; no finalizer or target executor is implied. See [record](../docs/migration-rollout-started-rollback-intent-20261205.md).
2026-12-05 Started rollback exposes a post-End observer that persists `hold_ended` only after durable source-fence token removal and immutable identity/digest validation; it deliberately leaves phase closure to the future executor.
2026-12-05 `cmd/cluster/migration_rollout_started_rollback_proof.go` maps a separate canonical owner/target proof envelope and read-only source-fence/token validator. It is not an executor and does not grant serving, quarantine, End or cross-host/power-loss semantics. See [record](../docs/migration-rollout-started-rollback-proof-20261205.md).
The same package exposes bounded non-symlink proof-file loading; it remains an input codec and does not execute external commands.
The checkpoint sidecar maps monotonic started-rollback progress outside the rollout state; it preserves token/base-fence identity and partial member sets but is not a lifecycle executor.
Target member-set digest recomputation is mapped as a local codec check only; it does not replace authenticated manifest/inventory reads.
Authority operation response validators are mapped as the live-safe alternative to offline source-fence reads for future executor callbacks.
2026-12-05 Map started rollback live-result bind/observe as the no-offline-read bridge from authenticated Authority operation responses to durable intent state; End response fixtures do not close the checkpoint or prove token removal. See [record](../docs/migration-rollout-live-operation-response-20261205.md).
2026-12-05 Map ValidateStartedRollbackProofResult as the live-safe proof-input bridge from Authority Begin responses to started rollback intent; it does not authenticate owner drain or target stopped state. See [record](../docs/migration-rollout-live-proof-response-20261205.md).
2026-12-06 Map AdvanceStartedRollbackCheckpointResult as the live-safe active-stage sidecar bridge; it accepts token-present Begin only and leaves End/closed recovery on the offline path. See [record](../docs/migration-rollout-live-checkpoint-response-20261206.md).
2026-12-06 Map AdvanceStartedRollbackCheckpointEndResult as the token-absent live End bridge for hold_ended/closed; active stages use Begin and closed-writer recovery remains available. See [record](../docs/migration-rollout-live-end-checkpoint-20261206.md).
2026-12-06 Map checkpoint binding as requiring a durable operation hold for every stage after prepared; this is a local fail-closed invariant, not a drain/stop proof.
2026-12-06 Map current e0bd6eff Authority HashiCorp netns/veth regression: normal/race pass with same-host scope only; retain production rollout and physical qualification as open.
2026-12-06 Map current 55be213f Meta/Auth HashiCorp product netns/veth evidence as disk4 same-host regression only; no cross-host, power-loss or production-rollout qualification.

2026-12-06 `cmd/cluster/migration_rollout_started_rollback_executor.go` maps the retry coordinator between a caller-owned authenticated `OwnerDrain` scope, live Authority response validators, started proof validation and the fsynced checkpoint sidecar. It snapshots state, calls target/quarantine integrations outside the rollout flock, skips completed member IDs after a retry, and consumes exact End responses for hold_ended/closed. It remains an integration boundary for target lifecycle evidence. See [record](../docs/migration-rollout-started-rollback-executor-20261206.md).
2026-12-07 Source commit `ce2a05ca` binds real disk4 Meta/Auth netns/veth/iptables normal/race evidence to ELF SHA-256 `98f69dfd...`; all six gates pass after census correction. No cross-host, power-loss or formal performance claim. See ../docs/current-head-netns-census-ce2a05ca-20261207.md.
2026-12-07 HashiCorp state inventory precomputes one static member configuration digest before bounded workers and reuses it for member identity checks; disk hashes and fail-closed semantics remain per member. See ../docs/hashicorp-state-inventory-static-digest-20261207.md.
2026-12-14 Map update: the raw-first compactor owns a local 100ms quiet-window scheduler (bounded and recoverable), while RF3+namespace durable mapping and placement/namespace CAS remain the correctness boundaries. The disk2 profile record is diagnostic only; do not describe it as formal or cross-host throughput.
2026-12-14 Map update: direct fixed-window confirmation still contains durable lease acquisition, RF3 Data PUT/receipt, placement+namespace range and lease release. The disk2 isolation record separates Local file persistence from the in-memory fixture; it does not qualify cross-host throughput or authorize changing Sync semantics.
2026-12-14 Map fixed/raw aligned begin+prepare: the client/server control path now fuses begin and prepare for a complete non-zero fixed chunk behind an additive capability, while preserving old-peer and preimage fallback. RF3 placement, namespace CAS/Sync and lease admission remain in the existing final publication path. See [record](../docs/writepath-begin-prepare-aligned-20261214.md).
2026-12-14 Map local RAID0 remote export: `cmd/server/local_export.go` is the explicit single-owner assembly for a fixed local backend. It bypasses distributed placement/consensus, keeps static identity authentication and storage locking, and serves the same runtime to storage/GPU clients; it does not claim remote performance or cross-host evidence.
2026-12-14 Map update: local fixed-RAID0 remote export uses the explicit Files `ConcurrentWrites` scheduling capability; it does not alter volume format, direct placement, RF3, or durability semantics. Keep GPU throughput claims bound to the real storage↔GPU deployment evidence.
2026-12-14 Map update: the local-export raw quiet-window scheduler records raw activity and holds staged compaction for at most 100ms after a write burst, with a 2ms in-flight yield and UnderPressure escape. It is local scheduling only; do not infer namespace, durability, or cross-host performance changes.
2026-12-15 Codemap update: raw-first `direct.begin_prepare` now builds its raw descriptor from the already computed content hash, removing a duplicate body scan while retaining exact descriptor/object identity and RF3/Lease/CAS boundaries. This is a local CPU reduction, not a formal remote-performance result. See [record](../docs/writepath-raw-first-descriptor-hash-20261215.md).

2026-12-15 Codemap update: raw-first fixed complete windows on one `files.File` may overlap after capability-gated client serialization removal; server-side per-window lease/fence, RF3 and mapping CAS remain the authority, and partial/create-lease/legacy paths retain `writeMu`. This is a focused same-host correctness change, not a formal throughput or remote FIO result. See [record](../docs/writepath-raw-first-window-parallel-20261215.md).

2026-12-15 Codemap update: remote FUSE `MaxWrite=0` follows `files.Client.RemoteMaxIO`; the map must state the kernel cap, explicit-limit precedence, MaxIO reconnect fence and unchanged durability/wire boundaries. This map-only update uses the affected link/diff checks, not broad test or performance matrices.
2026-12-15 Codemap update: the local-export HTTP body-transfer interval is now represented as an optional core scheduling hint; no dependency direction or persistence boundary changed. See [`docs/writepath-http-foreground-transfer-20261215.md`](../docs/writepath-http-foreground-transfer-20261215.md).
