2026-12-02 Optional `Client.CreateDataWriteClose` uses `direct.create_data_with_lease_begin_prepare` when the server advertises `CreatePrepare`. The fused handler composes the existing create-with-lease and begin/prepare handlers, reducing three serial control requests to two without reducing either Authority range, four payloads, three native Apply/Sync edges, three RF3 PUTs or final Close. The method is a dispatched mutation for role/recovery/cache checks. Only a clean, ownership-free pre-mutation fallback permits the old two-request create path. After create, fallback/busy/error responses retain the exact handle; busy/fallback objects and malformed plans fail closed, while post-send unknown results never replay create. A committed reply lost before decode permits no direct handle Close but leaves session Close able to drain its handle/lease. `CreatePrepare` is strict across reconnect; formats remain compatible. See [record](../../../docs/files-create-prepare-fusion-20261202.md).
2026-12-02 `directExternalSnapshot` first asks the optional `ExternalSnapshotForDirectCreatedWithVersion` capability. Only a fresh core Handle's exact durable create generation is reusable; `ready=false` falls back to the versioned/scalar snapshot and an error never downgrades. Concurrent open/write, non-durable engines, mutation and stale/consumed proofs keep the full barrier. The whole-file path still executes create Authority range/native Apply+Sync, fresh Gates, RF3, Lease/Fencing/CAS, publication and Close; this is not a throughput qualification. See [record](../../../docs/files-created-direct-snapshot-20261202.md).


2026-12-02 The new-object `direct.publish_commit_close` path uses `Store.PublishBatchWithProof` and `PreparedExternalCommit.PublishCommitted`; only the exact namespace-tail proof can skip the duplicate post-Publish fresh metadata barrier/native Sync. Ordinary `direct.publish_commit`, canonical hit, old/unsupported stores, history/CDC, stale or absent proof, and `orphansPending` use the full path. Range Apply/Sync, RF3 receipts, Lease/Fencing/CAS and quorum are unchanged; proof is process-local. Full tests/vet/build pass. See [record](../../../docs/files-whole-file-postcommit-proof-20261202.md).

2026-12-02 `direct.begin_prepare` omits its middle standalone Gate only with a generation-bound batch issuer: `ServerConfig.IssueBatchAtGeneration` checks the captured term/activation and signs in the same fresh Authority view. The dispatcher entry Gate remains; canonical hits take a Gate after preparation; plain `IssueBatch` and nil issuers retain the historical second Gate. `NewServer` requires a Gate for this capability. Final publication remains independently gated. Lease/Fencing/CAS/expiry, RF3 receipts, ordered ranges, native Apply/Sync and quorum are unchanged. Focused normal/race tests and full repository test/vet/build gates pass; a separately bound exact-ELF A/B remains required. See [record](../../../docs/direct-begin-prepare-gate-reuse-20261202.md).

2026-12-02 Optional `Client.CreateDataWriteClose` implements a new fixed/raw first-window create-with-lease -> begin-prepare -> three RF3 PUTs -> `direct.publish_commit_close` path. The final request keeps the original placement+namespace ordered range, RF3 receipt, Lease/Fence/CAS/expiry and native Sync/Apply checks, then runs the original core fresh Sync/Close under `Server.mu -> file.mu`; only both succeeding return `durable_closed`. Pre-handler and definite admission refusals are explicit `rejected`; canonical-hit post-publication failures and indeterminate outcomes stay `unknown` and never replay, while committed-mapping/close-pending keeps the handle. A bounded exact completed-handle tombstone after either ordinary `file.close` or the whole-file final allows only the same principal/session retry, including capability-disabled fallback with a lost Close ACK on the current server. `WholeFileCloseResult.Path` reports the actual combined/ordinary/create-lease-fallback branch and must not be inferred from capability. Capability is immutable across reconnect; this is same-host three-voter/three-Data mechanism evidence, not cross-host, SIGKILL/reopen, power-loss or throughput qualification. See [record](../../../docs/files-whole-file-close-20261202.md).

2026-12-02 `File.HasFirstWriteLease` exposes immutable response evidence for the optional create lease, and the benchmark records actual `create_data_with_lease_files` versus `scalar_create_data_files` even when a worker later fails. Capability negotiation alone is not treated as proof of the measured path; this is evidence plumbing, not throughput. See [record](../../../docs/create-lease-path-counters-20261202.md).

2026-12-02 Create-with-lease now falls back before proposal when no cleanup permit is available. A real c=2 smoke exposed 64-slot asynchronous cleanup backpressure as `EAGAIN` after 502 operations; optional optimization backpressure is no longer surfaced as a failed file. Prepared create/pending handle/mutation release through the existing abort path; no Authority proposal, inode or lease crosses the fallback boundary. See [record](../../../docs/create-lease-cleanup-fallback-20261202.md).

2026-12-02 The benchmark worker invokes `CreateDataWithLease` only for the measured new-file write action; seed/chunk/sync setup retain scalar create after a real 32-writer seed run exposed bounded-plan EAGAIN. Baseline servers fall back through the immutable capability before any proposal, while capable measured writes record `create_data_path=create_data_with_lease`. `HasCreateWithLease` exposes the reconnect-locked session capability for diagnostics. This corrects a no-op A/B path only and makes no throughput claim. See [record](../../../docs/create-lease-benchmark-path-20261202.md).

2026-12-02 Optional `create_data_with_lease` and SDK `CreateDataWithLease` put the original namespace create and writerlease acquire in one weighted ordered range at `seq`/`seq+1`. The first matching fixed/raw full-window write adopts the create lease without a second Acquire; mismatch synchronously releases it before scalar begin, and close/expiry clean it once. Old `CreateData`, old/non-weighted peers, CDC/history/ineligible sizes keep the original path; RF3, placement, mapping, RF3 receipts, Sync/quorum/CAS/fencing and confirmation boundaries remain. Three-voter mechanism tests pass locally; no cross-host, power-loss or performance claim. See [record](../../../docs/files-create-writerlease-range-20261202.md).

2026-12-02 full-window raw `direct.begin_prepare` optionally combines the ordinary begin snapshot/Gates, durable writerlease Acquire, placement reservation and Data grants in one control request; unsupported peers, partial/growing windows, CDC, append, history and non-raw encoding keep the scalar pair. Only explicit busy retries and only explicit fallback falls back; errors, lost ACKs and malformed replies never replay. Three-pair c=1 smoke measured +6.56%/+4.59%/+6.11% (median +6.11%), meeting the predeclared gate, but it removes a control round trip rather than Authority commands or native Sync, so the 20.54x gap remains OPEN. See [record](../../../docs/direct-begin-prepare-rebase-20261201.md).


2026-12-01 fixed/raw full-window `direct.begin_prepare` is restored on top of the merged placement+namespace publish range. It executes the original begin snapshot/Gate, durable writerlease Acquire and ordinary prepare reservation in one optional immutable capability; only explicit busy retries and only explicit fallback returns to the two-request path. Errno, transport errors, lost ACKs and malformed replies neither replay nor fall back. Fresh Gates, Lease/Fencing, RF3 receipts, CAS, native Sync and quorum are unchanged. Historical c1 median +4.993%% was below the 5%% gate; a new A/B bound to this combined HEAD is still required, so no throughput adoption claim is made. See [record](../../../docs/direct-begin-prepare-rebase-20261201.md).

2026-12-01 fixed/raw single-window `direct.publish_commit` uses one ordered weighted-Raft range for the original placement command plus its dependent namespace mapping when the store exposes the batch capability and the core file exposes the prepared direct commit. RF3 receipts are still signature-verified first; the mapping payload is built inside the range from the canonical ref the placement record selected, applied at the exact following sequence, and RAM/handle durability is marked only after the whole range succeeded. Unknown outcomes never fall back to the scalar path; append, CDC/multi-object, history, old peers and unsupported engines keep the original two-transaction flow. Bound three-pair c=1 smoke (1000x64 KiB) measured +3.15%/+2.65%/+2.08%, median +2.65%, below the 5% gate: the mechanism stays, the 20x gap stays OPEN. See [record](../../../docs/multiwriter-placement-namespace-range-20261201.md).

2026-12-01 FastCDC `uploadBatchLeaves` now caches the exact fixed Lease/Session/Handle envelope length within one upload window and invalidates on identity changes. The final request still uses the canonical marshal; publication bounds, RF3, Lease/Fencing, CAS, mapping `direct.commit`, Sync/quorum and unknown-outcome handling are unchanged. This is a local preflight allocation reduction with no formal throughput claim. See [envelope cache](../../../docs/files-publication-batch-envelope-cache-20261201.md).

2026-11-30 Multi-leaf FastCDC `uploadWindow` may join RF3 PUTs and publish missing objects in one `direct.publish_batch` page (max 64, request/reply JSON max 256 KiB). `VolumeInfo.PublishBatch` is immutable across reconnect; only weighted placement capability advertises it. Full receipt/canonical validation precedes marking objects published, and original `direct.commit` retains mapping Lease/Fence/expiry/CAS/native admission. Fixed raw, single-leaf CDC, old/paired/Hashi peers stay scalar; no throughput result. See [implementation record](../../../docs/files-cdc-publication-batch-20261130.md).

2026-11-29 weighted release+acquire consumer：`ServerConfig.AcquireAfterRelease` 只可与同一 durable batch manager 组装；nil 保持即时清理/scalar。原单 worker 至多借出一批64个已完成计划的完整精确 token，原 MaxPlans permit/releaseWG 保留到 callback join；只读借用不得保留或修改。旧5秒 deadline 不延长，预留1秒独立flush，满容量/full batch/Quiesce/Close触发独立尝试；新/旧ctx取更早期限，明确未提案错误把cleanup交回原worker及旧ctx，unknown/panic不隐式重放。direct.begin未知结果的精确新token归原defer清理；legacy append仍scalar并请求flush。Close仍先RPC join再seal，Quiesce等原mutation pin。固定三对同宿主 screen 已通过，正式 old/current 与物理资格仍 OPEN；见[报告](../../../docs/files-release-acquire-screen-20261129.md)。该 consumer 不更改fresh Gate/native admission/RF3/Sync/卷或wire。

2026-11-29 direct begin/legacy direct plan 携带 core snapshot 返回的精确 `ExternalVersion`，去掉同一 immutable entry 的第二次 hash；optional interface 缺失时保留一次 fallback hash，wire、Lease/CAS、Authority/Data durability 与 Sync 边界不变。见[版本复用记录](../../../docs/direct-snapshot-version-reuse-20261129.md)。

2026-11-29 withdrawn client-side direct durable Sync/Fsync elision: the proof was per remote File but core.Handle durability is shared by inode across sessions. Keep server Sync/Fsync until a server-side generation/probe preserves that boundary. See [withdrawal](../../../docs/direct-durable-sync-elision-withdrawn-20261129.md) and the cross-handle negative regression.

2026-11-29 T 诊断把 files.gate_wait、state/file lock、snapshot、lease、publish 和 namespace commit 作为嵌套观察区间；它不改变 direct write/Sync/Close 所有权或错误边界，主树未接入。

2026-11-29 `read_pin_lifecycle_test.go` 用可选 FS.GetAttr/Unlink 门建立真实先后关系；等待测试保留 ENOENT，新正例允许未提交删除的重叠读成功，两例 cleanup 释放门/文件锁并 cancel、join 全部自有 worker。仅夹具修改，旧 race 七失败与新 normal/race 各400 PASS、六QA见[报告](../../../docs/read-unlink-fixture-order-20261129.md)。

2026-11-28 Files本包仍原Gate调用；weighted组装方现传入sealed-cohort fresh Gate，仅调用开始前已入队成员共享新证明。取消不创造token，生命周期归Meta runtime；health/签票/Engine.Sync独立。此步未恢复AcquireBatch候选/worker/stats或修改Lease/CAS确认。 见[实现与实测](../../../docs/meta-files-gate-cohort-screen-20261128.md)。

2026-11-28 direct.begin Acquire range collector候选未采纳并完整撤回：10新回归与全门禁通过，三对c8中位4.9902600961%严格未达5%。两个新测试文件及全部候选留disk4，不删除现有仓库测试；当前无AcquireBatch配置/worker/stats，原scalar路径保持。 见[筛选记录](../../../docs/files-acquire-range-screen-20261128.md)。

2026-11-28 begin+prepare候选已完整撤回：14新回归与全门禁PASS，三对c1中位+4.9929637955%未达原5%，c8−0.2525363755%；源码/测试保留disk4，生产仍两个RPC。见[筛选记录](../../../docs/direct-begin-prepare-screen-20261128.md)。

2026-11-28 format-2 `readGrants` 复用既有 `IssueBatch`，每批最多三张独立 read-page 票、每票最多256对象；原 scalar fallback、精确 scope/版本/region顺序与失败整计划丢弃保持。Raft Meta 使用一次 fresh ViewBarrier，外部 Auth 保留独立 batch admission。无新接口/格式/选项，不影响 Sync/RF3/Lease/Fencing。见 [read-page batch](../../../docs/read-page-grant-batch-20261128.md)。

2026-11-28 direct begin/append dispatch uses the core single-use snapshot proof and direct commit/window wrappers; test doubles without the optional interface retain the generic path. This removes only a duplicate pre-drain, not RF3, leases, CAS, quorum, Sync or confirmation boundaries. See [`docs/core-direct-snapshot-proof-20261128.md`](../../../docs/core-direct-snapshot-proof-20261128.md).

2026-11-28 `commitDirect` 对恰好一个已发布对象的固定窗口直接比较 `chunk.Ref`，避免为单对象提交分配 published map；append/多对象和空/未发布集合保留原拒绝与 map 校验。lease、CAS、Authority quorum、Data RF3、Sync 和确认边界不变。见 [`docs/direct-commit-single-object-fastpath-20261128.md`](../../../docs/direct-commit-single-object-fastpath-20261128.md)。

2026-11-28 `Client.beginDirect` 在确认的 `EAGAIN` 重试循环中复用单个 2ms retry timer，避免高冲突时每轮分配 `time.Timer`；两分钟上限、caller cancel、只重试明确 busy、lease/pending/Authority quorum/Data RF3/Sync 确认边界不变。见 [`docs/direct-begin-retry-timer-20261128.md`](../../../docs/direct-begin-retry-timer-20261128.md)。

2026-11-27 direct.prepare 同 RPC 读证明候选筛选未采纳：主树保持原 fresh Gate/fresh RF3 与1384/e5a，私有候选仅留disk4；局部轮数变化不作吞吐、事务或生产API结论。见报告 `docs/direct-prepare-read-proof-screen-20261127.md`。

2026-11-27 Acquire cohort候选未采纳：三对c1/c8中位观察−0.579312%/+0.518242%，未达预声明5%；36DB无可观察整轮事务减少/多请求合批证明，完整QA/产品/首审PASS不能称提速。候选6prod+5newtests仅留disk4，当前Authority/Acquire生产仍single。 见[未采纳筛选](../../../docs/writerlease-acquire-cohort-screen-20261127.md)。

2026-11-27 延迟cleanup cohort未采纳，当前仍门禁前drain，无deferredBatchWriterLeases；候选deadline/carry/permit/WG/Close及真实gate负控保留disk4。 见[筛选](../../../docs/cleanup-gate-cohort-screen-20261127.md)。

2026-11-27 publish_commit有界owner短锁候选已因提速筛选未过而完整撤回，当前仍原Server.mu→file.mu覆盖Store.Publish/native commit。候选retired预算/cleanup/HTTP freshGate/Quiesce/Close回归仅在隔离源通过；v2只修旧取消test实际owner.done同步，655old不改+1适配+2new。不得把候选资源owner画为已上线或分布式Lease，见[NOT_ADOPTED记录](../../../docs/direct-publish-commit-lock-screen-20261127.md)。

2026-11-27 每Server通知式stateMutex仅在隔离worktree筛选，未进入主树；原Server.mu sync.Mutex/lockContext 1ms轮询保留。局部synctest/取消/真实RPC与全门禁通过，但三对c1−2.16%/c8−1.12%不满足预声明采纳条件。下一步publish_commit锁外工作必须有有界owner保护Prepared/lease表项与pending预算、state外等待及重验，不能直接解锁，见[完整筛选](../../../docs/files-state-wakeup-screen-20261127.md)。

2026-11-27 `handleDirectBegin`拥有不被TTL回收的`directBeginOwner`，不增加真实handle refs。active leases+pendingBegins共用MaxPlans（含旧append），batch cleanup permit在Acquire前预占；snapshot局部defer覆盖Inode/Snapshot panic，Acquire/placement/签票在两锁外。发布只按s.mu→f.mu.TryLock重获，校原session principal/epoch/closing、handle.file/cache identity/retiring、pending owner、writeEpoch、ctx/expiry；只有成功安装才推进writeEpoch。失败精确record移交原async cleanup后释放mutation pin，不能称Release持久完成；Close仍RPC join→seal→Wait。其余legacy direct和未执行HTTP在pending.done（append冲突仍EAGAIN）上释放state等待，HTTP唤醒fresh Gate失败503；已done ACK先重放且WriteAt不重复。客户端取消回复是未知结果，测试必须等服务端ctx.Done再断言无晚发布。原transfer fence测试保留HTTP先写/未早grant与payload，并校完整384B预分配内容和真实Ref；CreateData末参是size，0600=384。见[记录](../../../docs/direct-begin-lock-boundary-20261127.md)。

2026-11-26 可选 ServerConfig.DirectCommitAdmission 在原 strict metadata serialized prepare 内先校验服务固定代际，再执行原 durable lease Validate；callback 必须纯读取且不能递归 Check/ViewBarrier/metadata。NewServer 要求 RequireDurableLeases、有效 Leases/Store 与 FileSystem.Namespace().Store().Engine 的 CommitAdmissionEngine 能力，否则拒绝配置，memory/eventual 不得静默忽略。该回调仅保护 direct mapping commit，不覆盖 generic RPC、兼容 HTTP transfer 或 background 写回，也不改变 CloseLocal/Sync 资源释放。真实单 weighted voter 加 offline observer、native bbolt 与认证 RF3 HTTP 回归在原 RPC publication 后真正换 term/Activation、暂不 FenceAll，证明仍有效旧 token 不能跨服务代际提交；这不是多进程、跨机或掉电证据。

2026-12-02 Weighted whole-file `create_data_with_lease` and `direct.publish_commit_close` may fold only their dispatcher entry Gate into the already-required Authority write range through `ServerConfig.EntryGateFold`. Create requires a service Gate, the exact batch committer and durable leases, repeats captured-generation admission inside its real two-payload batch before encoding/proposal; final close retains strict generation plus durable lease/CAS in its one placement+namespace range. Nil, old-peer, non-weighted/HashiCorp and unrelated methods keep it. RF3, native Sync, quorum and volume/wire formats are unchanged, and the theoretical fresh-read count is 6->4. Exact-ELF A/B at `4d3fec93` measured +7.890580%/+6.071698%/+6.238937%, median +6.238937%, ADOPTED, with all 12,000 writes durable-closed and RF3/cleanup PASS; it reduces admission reads only and the 20.54x gap remains OPEN. See [record](../../../docs/files-entry-gate-fold-ab-20261202.md).

# files：共享文件操作的网络入口

2026-11-26 `VolumeInfo.PublishCommit`（JSON `publish_commit`）是协议13/14的可选 capability，重连必须保持同一值。
仅固定分块、CPU raw、非 append 的最终单窗口写在所有 RF3 PUT join 并按既有阈值续租后，
用一次不可重放的 `direct.publish_commit` 替代独立 publish/commit 两个控制请求；prepare 命中
canonical 时继续普通 commit，旧 peer、压缩编码、CDC、append 继续原路径。通用 writeLeaf
只上传/发布叶子，不能隐式提交命名空间。FUSE/Afero/NBD 共用此 direct 客户端，无格式或 CLI/TOML 变更。

服务端按原 mutation/readonly/quiesce、session/handle/lease/inode gates 准入，拒绝客户端 refs
和 append，校验三份原始签名回执后执行原 Store.Publish；按准备 descriptor 的 raw hash/size
核对返回的完整 canonical Ref（允许其他 writer 的 codec/DataVolumeID 获胜），再执行原
commitDirect/native durable lease admission。placement 与 namespace 仍为两次 Authority 事务，
RF3、Sync、CAS 和确认边界不变；只有 namespace commit 成功才 dropLease，durable Release
继续既有最佳努力清理。失败可留下已持久 publication，客户端只 best-effort abort 原 lease，不回滚 placement、不 fallback/replay；丢 ACK
仍是结果不确定。合并路径最后续租发生在 Publish 前，慢 Publish 可能耗尽 TTL 并拒绝后续提交；
它没有服务端自动续租，不保证与旧路径的 Publish 后续租具有同样可用性。

真实认证 WebSocket + 三 Data HTTP 回归覆盖精确 RPC 数、旧 peer、canonical 竞争、坏回执、
取消/只读/quiesce、丢 ACK 和 capability 变化；单本地 weighted voter 配合原生 replica namespace、
placement、writerlease FSM 的回归在 publication 后 FenceAll/CAS/过期时保留基线映射。
这些测试不属于跨物理机、掉电或端到端性能资格；[完整回归与四 case 诊断](../../../docs/direct-publish-commit-20261126.md)保留来源、失败与边界。

2026-11-26 `direct.prepare` 在 `s.mu` 下预占 `writeLease.pendingObjects` 与 mutation pin，`Store.Prepare` 和 RF3 签票均在状态锁外执行，不持 `f.mu`，避免与其余 direct 的 `s.mu → f.mu` 形成反向等待。4096 对象预算由 installed+pending 共享，`direct.lookup` 的新增 canonical 命中也必须计入 pending。尚未安装的 Prepared 由该调用独占；abort、续租、handle/session 关闭或取消后的迟到结果必须重验 session epoch、handle/file、同一 lease 指针与 durable token/epoch/fence/期限，失败由调用在锁外 `ReleasePrepared`，再归还原 lease 的 pending 并结束 mutation。ReleasePrepared 只解除 RAM reservation，不撤销已持久 placement、descriptor protection 或 Data 对象。

准备票据期限不超过捕获的 lease 和 Prepared 两者期限，安装前两者都必须仍有效。Quiesce 拒绝新 prepare；已计数的调用允许完成安装，barrier 等待安装或锁外清理结束才 flush/capture。Server.Close 先取消并 join RPC owner，超时保留资源以供显式重试；取消后的 pending/mutation 回收仍需取得短状态锁，不能据此宣称其他旧 direct 路径的状态锁等待也严格有界。真实 RPC 回归使用真实 placement/RF3 HTTP 和可控 signer/fake renewal surface，覆盖无关 GetAttr、abort/renew/session/file close、4095+1 预算、Store/签票/取消失败、单 reservation 容量重用、Quiesce 与 Close；不属于跨机、网络分区或掉电证明。FUSE/Afero/NBD 保持同一 direct 协议、卷格式与提交确认边界。

2026-11-26 可选 `batchWriterLeases.ReleaseBatch` 在 NewServer 时建立单 cleanup worker，最多64个完整精确 token，只立即处理首项并非阻塞收取既有积压，不设置固定 linger。batch 模式 Acquire 前必须 nonblocking 预占一个 MaxPlans permit，active lease、queued cleanup 和 in-flight batch 共用该预算；满时在 Acquire 前返回 EAGAIN。Acquire 失败归还；成功计划或构造失败把 permit 一次性移交 cleanup；错误、取消、过期与成功均结束尝试并归还。队列容量同 MaxPlans，入队必持 permit，因此不需要 overflow goroutine，也不得 default 丢弃任务。每任务从 enqueue 起只有5秒，整批采用最早 deadline，已超时任务结束而不续开预算；这是既有最佳努力清理边界，不能替代 durable Lease/Fence。

Close 在 RPC/reaper 退出、最终 drop 后持状态锁幂等 seal cleanupQueue，再于锁外等待任务 releaseDone 与独立 workerDone；worker 不依赖 s.ctx 提前退出，不计入 releaseWG。记录 slice 由 worker 拥有、复用有界数组，callback 不得在返回后保留或异步读取；需要留证的测试替身必须复制。未配置 batch 或 NewServer 后才装的 legacy lease surface 保留 scalar 清理。FUSE/Afero/NBD 继续共用原 direct 生命周期，无格式或 CLI/TOML 改动。真实 RPC tests 使用可控 WriterLeases 替身验证预算/聚合/精确 renew token/错误/期限/关闭；共识与重放由 writerlease 包另验，不能混称跨机/掉电。

2026-11-26 `Server.Close` 在停止 RPC、join reaper，并在 `s.mu` 内 closed/drop 最终 lease 后，只初始化一次 `releaseDone` waiter；waiter 只等待 `releaseWG` 并关闭 channel，不碰存储。Close 必须释放 `s.mu` 后按调用方 context 等待，再可取消重拿锁，由显式调用执行 reference/file 清理。超时保留所有权，并发/重试共用 channel；全部 releaseWG.Add 生产者必须在 waiter 建立前停止。回归使用真实 direct RPC 与可控 WriterLeases 测试替身，不能冒充真实共识/故障。`ReleasePrepared` 和实际 reference/file Close 仍可能不响应 context，见[Lease cleanup 关闭期限](../../../docs/server-close-lease-cleanup-deadline-20261126.md)。

2026-11-25 `Server.QuiesceProof` 只允许在 `Quiesce` callback 的 barrier 内成功，遍历 default 与所有已发布
namespace，要求每个服务 `quiescing && mutationOps==0 && !closed`，返回版本化的 cluster/node、namespace、
metadata-instance 和零 mutation 计数。它证明本机文件层已排空并完成 callback 前的 flush，不证明 Authority
stable cut、native watermark、跨节点隔离或掉电；rollout 调用方必须再绑定 durable Authority migration
fence。见源码 `quiesce_proof.go` 与 focused 回归。

可选客户端 MetadataCache 缓存 GetAttr/Lookup/目录页，使用共享 option.MetadataCacheConfig；nil 只表示查询不命中客户端缓存，不能单独证明服务端严格一致。缓存不缓存负查询/文件句柄Stat，不改变修改/数据/fsync门禁。`ClientConfig.Consistency` 默认 `strict`，拒绝服务端 `eventual`；显式 `eventual` 接受两种有效模式，未知模式一律 `ESTALE`，旧服务未声明模式时按 strict。`HomeEpoch`/`MinSeq` 在 volume 握手及重连时作为 authority fence；重连必须保留初次观察的精确 epoch（含空值），不能低于最近一次成功握手的序列，并在成功后提高下限。服务端 `ServerConfig.MetadataState` 在 Gate 成功后动态取同一份 `{Consistency, HomeEpoch, MinSeq}`，只允许广播已发布到本服务 Namespace 的状态，不能提前广播仅已落复制日志的游标；callback 失败拒绝握手。未提供 callback 时静态 `HomeEpoch`/`MinSeq` 保持 strict。durable outbox 由组装方负责。files.Client 以 MetadataCacheTTL 向 FUSE 暴露配置 TTL 而不是每项剩余寿命；普通 Lookup/Getattr 的内核正租约与用户态缓存叠加可接近 2×TTL，在途或 eventual 落后可能更久。FUSE 的远端 READDIRPLUS 不再预取可能迟到的 inode/属性。metadata.changes 通过认证WS提供绑定scope/卷/实例/authority epoch的有界失效，等待释放守卫，交付前重验Gate；journal read 的首包和 25ms hint 都不持 `s.mu`，读后重验 closed/session/epoch 才交付，避免慢本地元数据读阻塞 namespace 准入（见[长轮询并发](../../../docs/server-metadata-feed-concurrency-20261124.md)）；溢出/断连/换代清缓存，关闭cancel/join后最终清空。详见[缓存契约](../../../docs/metadata-client-cache.md)，并验证晚到响应、硬链接/目录依赖、预算和正常关闭。

- 控制请求的 `changes_after` 使用 `omitzero`：普通 RPC 和初始零游标订阅省去空 cursor，解码仍为零值；非零 incarnation/generation/sequence 原样传输。wire 回归同时核对编码量和订阅游标语义，不改变协议版本或 scope。

继承[集群层约定](../AGENTS.md)、[存储层约定](../../AGENTS.md)和[根约定](../../../AGENTS.md)。

- 每个命名空间服务端独占一个 core.Access；客户端实现同一接口，三个 export 共享接入方式。不能把远端 KV 当作各客户端的 Namespace。
- Create/GetAttr/Readdir/SetAttr/Remove/Rename 沿现有 Kind/Entry 传递 socket/FIFO 元数据，仍经过角色、namespace 和 authority 门禁；特殊节点不经 OpenData 分配数据句柄或签发 HTTP/STS 数据计划。IPC 端点由挂载客户端所在主机内核拥有，只持久/复制路径属性，不承诺跨主机或跨挂载通信。
- Link/Unlink/RenameEntry/RenameEntryFlags 是 writer 控制操作，按已认证 namespace 绑定 inode 和实际 parent/name；响应 Nlink 来自同一共享 inode。rename_entry 的 rename_flags 支持 NoReplace/Exchange；NoReplace 先拒绝已有目标，Exchange 保留两侧 shared DataFile。任一侧活动 direct lease 都挡住实际交换；非最后 unlink/替换不关闭其他名字的 DataFile，不因新增别名复制数据或签发额外传输计划。

- `open` 同样使用短锁准入：`pendingHandles` 与 `beginMutationLocked` 在 `s.mu` 下预占，真实 `OpenData` 在锁外执行，最终短锁复核 session epoch/closing 后发布共享文件与句柄；取消或迟到发布使用脱离已取消 deadline 的 5 秒清理 context 关闭未发布 DataFile。空闲缓存淘汰以 `sharedFile.retiring` 阻止新 opener 附着，`CloseLocal` 不持 `s.mu`；`remove`/`rename`/`rename_entry`/`unlink` 遇到 retiring 目标返回 `EAGAIN`，不得持 `s.mu` 等待 `f.mu`。见[open 锁边界](../../../docs/server-open-lock-boundary-20261124.md)。
- `create_data` 使用同一短锁准入：在 core 前分配 handle、计入 `pendingHandles` 和 mutation，锁外执行真实 namespace create/DataFile open；最终复核 session epoch/closing，发布时若并发 open 已建立同一 inode 的 shared file 就复用它并关闭重复 DataFile。取消或迟到关闭不安装 handle，也不尝试撤销已线性化的目录项。`MaxHandles` reservation 与 open、inode.retain 共用；空闲淘汰仍走 `retiring` 与锁外 `CloseLocal`。见[create_data 锁边界](../../../docs/server-create-data-lock-boundary-20261124.md)。
- `link` 在短锁内完成 closed/quiesce、session/closing/预算准入，保留活动 direct lease 的 `EAGAIN` 探测并计入 mutation；`core.Link` 在 `Server.mu` 外由 `meta.Namespace.Link` 的 `mutationMu` 原子提交 dentry、Nlink 与时间戳。Quiesce/全局同步排空已准入 link，barrier 期间新 link `EBUSY`；探测后新到的 direct lease 与提交可重叠，但 direct.commit 的完整外部版本复核会失败关闭。见[link 锁边界](../../../docs/server-link-lock-boundary-20261124.md)。
- `remove` 在短锁内保留 retiring/GetAttr/lease 探测；仅对 refs=0 且将失去最后链接的 cache entry 设置 `retiring`，在锁外执行 `CloseLocal`，失败清除 retiring 并保留 cache，成功后才删条目，再在锁外执行 inode-only `core.Remove`。Quiesce/全局同步排空 close 与删除。只携带 inode 的删除选择 core 提交时的 canonical link，丢失响应后不可自动重放；准入后新到 direct lease 不在本步被全程 fence，打开 handle 按既有 orphan 规则保留数据。`unlink`/`rename_entry`/`rename` 都已由后续提交拆出短锁准入。见[remove 锁边界](../../../docs/server-remove-lock-boundary-20261124.md)。
- `unlink` 在短锁内完成 closed/quiesce、session/closing/预算、retiring、当前 dentry 查询、typed kind 校验、活动 direct lease 探测和条件版本预检；仅对 refs=0 的最后链接 cache entry 设置 `retiring`，在锁外只持 `f.mu` 执行 `CloseLocal`，失败清除 retiring 并保留 cache，成功后才删条目，最后在锁外执行 `core.Unlink`/`UnlinkEntryCAS`/`UnlinkEntryPathCAS`。Quiesce/全局同步排空 close 与提交。普通 unlink 的线性化点是 core 提交时解析到的当前名字，准入 kind/版本预检不是身份证明；最终事务重验类型与 token，冲突保留新 entry。retired cache 属于准入时观察到的 inode，名字被替换时不影响新 inode。`rename_entry` 与 `rename` 已由后续提交拆出。见[unlink 锁边界](../../../docs/server-unlink-lock-boundary-20261124.md)。
- `rename_entry` 在短锁内完成 closed/quiesce、session/closing/预算、rename flag/capability、源/目标查询、NoReplace/Exchange 形状、retiring 与活动 direct lease 探测、两个 dentry 的版本预检；仅对 refs=0 且将失去最后链接的**不同**目标 inode 设置 `retiring`。锁外先执行目标 `CloseLocal`（失败清除 retiring 并中止），再执行源 `Sync(ctx,true)` 并在提交结束前保持源 `f.mu`，最后执行 `core.RenameEntryFlags`/条件 CAS/PathCAS；Quiesce/全局同步排空 close、sync 与提交。线性化点是 core 事务重新解析的 dentry 对，准入预检不是身份证明；同一 inode 的 Exchange/移动不重复加锁或关闭。见[rename_entry 锁边界](../../../docs/server-rename-entry-lock-boundary-20261124.md)。
- `rename`（inode 路径）在短锁内完成 closed/quiesce、session/closing/预算、源 retiring/lease 探测、目标查询与 retiring/lease 探测；仅对 refs=0、Nlink<=1 的目标 cache 标记 `retiring`。锁外先执行目标 `CloseLocal`（失败清除 retiring 并中止），再执行源 `Sync(ctx,true)` 并在 `core.Rename` 返回前保持源 `f.mu`，最后锁外提交 inode rename；Quiesce/全局同步排空 close、sync 与提交。目标 Lookup 只决定 retire 谁，最终事务重新解析；tail flush 通过已移动 inode 落盘，不复活旧名字。见[rename 锁边界](../../../docs/server-rename-lock-boundary-20261124.md)。
- 可选 `entry_versioning` capability 增加 `entry_version`、条件 rename 的 `source_expected`/`expected` 和条件 unlink 的 `expected`；`entry_path_versioning` 另允许 `path_guarded` 与有界 `ancestry`，由 core 在最终事务核对完整 root-to-parent 目录链。条件 rename 必须在同一 RPC 中核对源和目标；同一 inode 的 no-op 也不能绕过目标 token 或最终 CAS，但不得把已锁住的同一对象当作独立目标重复加锁和关闭。冲突同时保留 `meta.ErrVersionConflict` 与 `ESTALE`，只读查询可重连重试，条件 mutation 永不自动重放；两个 capability 在重连时都不得升降级，`path_guarded` 不能发给只声明基础能力的旧 peer。旧 peer 返回 ENOTSUP，协议仍为兼容的 13/14 可选扩展。详见[条件命名发布](../../../docs/entry-version-cas.md)。
- unlink 在同一个控制 RPC 传 UnlinkKind（Any/NonDirectory/Directory），先验证参数，再查询当前目标并在租约或 CloseLocal 前校验类型，core/meta 最终事务重验；不额外从 FUSE 发 Lookup。Unknown 为 EINVAL，错类不关闭共享 DataFile，不放宽 writer/namespace/Gate。files 协议13/14拒绝会忽略此语义的旧端，不自动重放删除。
- WebSocket 仅传有界控制消息；文件内容走同端口 HTTP body，以短期、精确范围 STS 授权，完整长度和 XXH3-128 校验后才写入或交付。
- 每 inode 共享一个 DataFile 并排序操作；句柄绑定认证主体与会话，有界数量、计划期限与会话清理。未完成请求的网络错误不能解释为操作未提交，也不自动重放修改。
- 本包依赖组装方传入权威 Gate；结果不确定时控制和既有 HTTP 计划一并停止准入。删除/替换打开文件最后链接由 core 保留 orphan，旧远端 FD 可继续 Stat/读写；最终远端 release 归还共享 core 引用。
- 身份在所属命名空间内按整卷授予只读/读写能力，不能宣称服务端逐 inode POSIX ACL。Gateway 只转发，不取得签票密钥。
- `node.*`、`authority.*`、`backup.*`、`writerlease.*` 属于控制扩展，必须交给 `ServerConfig.Other` 的专用 handler 自行校验角色；`writerlease.*` 仅接受 admin，不能把它们当普通文件方法，也不能在文件服务层复用 client/reader 权限放行。

验证：真实 net/http + WebSocket、跨客户端覆盖与同步、坏签名/过期/截断/取消、关闭恢复；生命周期改动追加 race。

- Close失败保留共享文件与句柄；完整 Server.Close 停止RPC后可用新context重试，其后台任务/文件锁等待遵守期限。`file.close*` 使用独立短锁准入路径，等待共享文件锁可取消并在每次重试复核 session epoch/handle/file；取得两把锁后的 core Close 仍可能不响应 context。`session.close` 先以短锁标记 closing/轮换 epoch，再在每会话 closeMu 下逐个关闭 reference 与 handle；等待 `f.mu` 时释放 `s.mu` 并可取消，失败保留 session/handle/plan 供重试，closing 会话拒绝新准入。`Quiesce` 先用短锁安装 mutation barrier，拒绝新的 create/remove/rename/open/close/direct 写、handle 数据操作与 write plan，并计数排空已准入的 handle 数据操作、HTTP 写、file.close 与 session.close；之后逐文件在 `f.mu` 下 Sync 且不持 `s.mu` 等锁，再 FS Sync 并 capture。取消返回错误并撤销 barrier，可重试；只读 getattr/lookup/readdir/read plan 继续服务。服务器文件同步错误不能把内部副本取消映射为EINTR，避免系统调用无限自动重试。

- direct 写入：Meta 单 inode 租约/完整版本 → 批量内容去重探测 → miss 才编码/分配 DataVolume → RF3 同表示上传 → 签名 receipt → placement 发布 → backend/history 元数据提交。每次 Write 已确认 backend；proxy 只改变路由。完整覆盖不读旧数据，raw fixed 借用请求拥有的不可变 buffer 到三个 PUT 全部退出。
- 固定 CPU raw 单叶没有编码/lookahead 可省，客户端在 `direct.prepare` 前跳过 `direct.lookup`；`Store.Prepare` 仍是权威去重、canonical Ref、容量 reservation 与三副本票据边界。`fpga-raw`、压缩 codec 和多叶 CDC 保留预探测。该优化不改变 RF3、receipt/publish、metadata CAS、lease admission 或 Sync；raw miss/hit 的精确 RPC 数和 canonical 存储不变性由目标协议测试覆盖。
- 严格 Meta 的 direct 写计划在 Data 上传前取得 Authority 持久 `writer-lease`，计划 ID 即 lease ID；窗口范围可并行，扩长/append/截断为 Exclusive。`direct.commit` 的 external metadata admission 在共享 Authority gate 内验证 namespace/inode/writer/session/handle/range/epoch/fence/expiry，撤销或换代后返回 stale 类错误且不发布旧映射。commit 的 admission 错误必须经 `leaseError` 映射，保留 `ESTALE`/`EAGAIN` 而不是落成 EIO。新 term 必须先 FenceAll 才开放服务；`RequireDurableLeases` 缺 manager 拒绝启动，缺 durable token 的 admission fail closed。Release 异步、失败可等过期，但关闭时必须等待释放任务结束。
- `volume.writer_renew` 只在 direct Store 与 durable Lease manager 同时存在时声明。计划响应带 `lease_epoch`、`lease_fence` 和到期半程 `renew_after`；客户端在后续窗口上传及最终提交前调用不可重放 `direct.renew`。Meta 校验原 handle/session/文件、精确 epoch/fence，先持久 Renew 再更新本地 plan 与读取 STS；旧 epoch、伪造 fence 和未续租过期计划返回 ESTALE。`lease_epoch` 是 domain 全局事件序号，可因其他 Writer 的操作跳跃，客户端只要求同 lease 严格前进、fence 不变且新期限有效。重连不得降级该能力。
- 同一 `writer_renew` 服务额外声明 `writer_renew_objects` 时，客户端可在 `direct.prepare` 后、三个 RF3 PUT 前调用不可重放 `direct.renew_object` 重签已准备但未发布的上传票；复用原 ObjectID、UploadID、AttemptID、descriptor 与三节点转移范围。Meta 必须先核对精确对象、未发布状态、canonical Ref、namespace 和 reservation 期限，再持久 Renew；Renew 成功后即使后续 STS 签发失败也保留新 epoch 并清空旧读票，不返回部分 Object。新写 STS 的期限取 durable lease 与 placement reservation 的较早值，客户端拒绝晚于计划期限、范围变化或不足三副本的响应。Append 的后续窗口只合并 lease 公共字段，不能要求响应 Index/Ref 与本地窗口相同。当任一 RF3 PUT 收到 Data `403` + `unauthenticated`（或本地对完整票据明确判定过期）时，客户端对该副本最多自动重试一次；同一对象的三路 worker 共享一次不可重放 `direct.renew_object`，复用原 ObjectID/UploadID/AttemptID/descriptor/节点范围，只安装新 STS 和严格前进的 lease epoch。网络错误、503、无码 403、普通权限拒绝、重签失败或 `ESTALE` 都不重试且不安装未验证 epoch。该重试不能撤销已经准入并传输的旧 bearer PUT；最终安全边界仍是 `direct.commit` 的 durable admission。重连不得降级该能力。
- 双入口写入有签名 HEAD 探测，成功入口按 node/incarnation/地址缓存一分钟，上限1024；失败只失效缓存，不自动重放 PUT。读取竞速由 data 管理，解码和完整窗口校验后才交付。

- compute.members/plan 只向 writer 发放 compute-only STS；调度不授予数据或元数据写权限。客户端有界刷新租约成员，按网络/排队成本选节点并保留同格式 CPU 回退；proxy 同样经 /nodes 路由。

- ServerConfig.Issue / ComputeServerConfig.Issue 可将精确计划交给独立 Auth；RPC Authenticate 查询不应被本地全量 Keys 绕过。所有签发调用传递请求 context，Auth 失败不得退回本地签票或发布引用；Authority 仍用于本地校验已签票据。
- 可选 `ServerConfig.IssueBatch` 对一个批准对象的健康副本列表统一调用：RF3 写先要求完整三副本，再交给批回调；每副本仍使用独立 target/incarnation/descriptor/upload/attempt/expiry token。返回数量不匹配、错误或取消均拒绝整份响应，不回退 scalar/local 签票；nil 保持原逐副本 `Issue`。生产 Meta 的 batch 在一次 fresh Authority ViewBarrier 内调用 raw signer，不能递归已包 Check 的 issuer。FUSE/Afero/NBD 远端写复用原 direct 路径，不改卷或协议。详见 [Meta RF3 grant batch](../../../docs/meta-rf3-grant-batch-20261126.md)。

- ServerConfig.NamespaceID绑定认证Principal；默认Server的Namespaces路由表仅由组装方提供，客户端不能选其他scope。卷响应签名并核对NamespaceID，HTTP按已验STS scope路由且再核对VolumeID/PlanID；每scope独立会话/句柄/租约。Close拥有子服务；Quiesce按固定顺序对父子服务逐个安装 mutation barrier，排空已准入写入并逐文件 Sync 后才进入authority barrier。direct descriptor与compute Job绑定scope，签票传原始AK。

- 客户端断连只允许 volume/getattr/lookup/readdir/heartbeat/compute.members 重新认证并重试一次；重连必须核对相同NamespaceID、VolumeID和不可变格式。写入、分配句柄、租约和传输计划结果未知时绝不自动重放。既有句柄保留但跨会话返回ESTALE，失败Close不得丢失句柄；计算调度不得绕过连接锁直接调用旧rpc。

- Admission按Auth策略接受1..1000000权重，namespace并发上限还受共享进程总预算限制；取消排队与重复release不得泄漏许可。后台chunk与控制请求分别持有独立共享预算。

- 兼容 `/v1/files/` HTTP 在取得用户门禁之前，用已验STS到期时间与请求开始时 PlanTTL 的较早值绑定期限；默认路由与目标 namespace 服务取消也必须唤醒请求。门禁覆盖 Admission、服务/计划/文件锁、body、写入、签名 ACK 和 Flush；所有锁排队遵守 context。真实 socket 读写 deadline 由取消回调提前触发，清理先等待回调结束再还原 keepalive deadline，超时不得隐式返回成功。

- 新client在direct.read/direct.begin请求grant_format=2，Meta仅对该协商格式按node/incarnation批量签读取STS，每页最多256个精确ObjectScope，并在响应字典只传一次票据；写票的upload/attempt不合并。缺省旧格式继续逐对象inline；新client兼容旧server响应，未知格式和无效字典引用拒绝，签发失败不得返回半计划。

- schema8文件服务协议为默认空间v13/命名空间v14，显式拒绝旧协议；Entry和AttrUpdate传递atime/mtime/ctime与精确atime setter，服务端ctime由权威meta/core维护。direct提交更新时间与本地一致，backend表示替换不更新时间；noatime读取不发额外修改RPC。

- `reference.go` 的 inode.retain/release 为远端目录 FD 保留 core.InodeReference，ID 绑定 namespace/principal/session 与连接 generation，与普通 handle 共用 MaxHandles 预算；读者允许持有目录引用。`inode.retain` 在短锁准入后锁外调用 core RetainInode，发布前复核 closed/quiesce/session epoch 与预算，拒绝时关闭新引用；`inode.release` 在短锁内校验所有权并计入 mutation，core Close 在锁外执行；成功后短锁删除映射，失败保留以便重试，已经准入的 retain/close 也会被 Quiesce 排空。session 关闭/过期、Server.Close 仍拥有最终引用清理，失败保持可重试资源。打开目标替换不预先关闭共享 DataFile；lease 门禁和原有确认边界仍有效。

- symlink 是writer控制操作，readlink是reader查询；均通过已认证namespace和权威Gate。target用显式[]byte的JSON base64字段往返，Entry通用JSON不传target，保留非UTF8路径。Readlink可重新认证重试一次，Symlink结果未知不重放；既有inode数值相同也不允许跨namespace查目标。协议v13/v14拒绝旧客户端/服务端。

- mknod是不可自动重放的writer mutation，CreateDevice按认证namespace及权威Gate保存rdev，reader只能查询。设备inode不允许OpenData、HTTP数据计划或STS；远端只复制设备号，不访问服务端的宿主设备。schema8默认/命名空间协议13/14显式拒绝旧协议。
- `create`/`mknod`/`symlink` 在短锁 admission 与 `beginMutationLocked` 后移到锁外，仅 core namespace 提交目录项；它们不读取 handle/plan/lease 表。Quiesce 和全局同步会排空在飞提交，barrier 期间新 create 返回 `EBUSY`。见[namespace create 边界](../../../docs/server-namespace-create-lock-boundary-20261124.md)。

- getxattr/listxattr是可重连重试的reader查询；setxattr/removexattr是不可重放的writer操作，按已认证namespace和权威Gate执行，活动direct租约拒绝修改。name/value使用[]byte控制字段和NUL名单，不能以JSON string/map损坏非UTF8；单值及名单最大64KiB，继续保持有界控制消息。security.capability在共享core处拒绝/隐藏，不能从RPC绕过；服务器仍为整卷角色权限，不声称有逐inode POSIX ACL。协议13/14匹配schema8/history07/batch6。`setxattr`/`removexattr` 在 `s.mu` 下完成 session、closing、预算、活动 direct lease 探测和 mutation 准入，复制请求字段后锁外提交；`meta.Namespace.mutationMu` 仍是单条属性事务的原子点，Quiesce/全局同步排空已准入提交，barrier 期间新请求 `EBUSY`。探测后新到的 direct lease 与属性提交可重叠，但 direct commit 的完整外部版本复核会拒绝旧基线。见[xattr 锁边界](../../../docs/server-xattr-lock-boundary-20261124.md)。

- `block.geometry` 是块卷打开时的几何校验/首记录提交，不是 handle 数据操作：短锁内完成 closed/quiesce 规则、session/closing/预算准入，并在可写请求上计入 mutation；`EnsureBlockGeometry`（含末尾 `SyncMetadata` 的 orphan 收割与引擎 fsync）在锁外执行。只读请求保留既有 barrier 豁免且不 pin，可写请求在 barrier 期间 `EBUSY`；Quiesce/全局同步会排空已准入的可写校验收尾。记录按 inode 生成固定字节，`engine.Update` 已接受但同步失败时重试幂等，不需要服务器侧回滚对象，也不改变 direct lease。见[block.geometry 锁边界](../../../docs/server-block-geometry-lock-boundary-20261124.md)。

- `direct.lookup` 每页最多256个 `(RawHash, RawSize)`，scope只能来自认证主体；命中先保留可提交引用，不压缩、不上传。`direct.prepare/publish` 必须返回完整 canonical Ref（包括真实 codec、DataVolumeID、EncodedHash），不能仅比较 descriptor。读取从已批准 inode Ref 经 RAM 卷表派生精确对象，不逐内容查位置库；按健康成员批签后仍优先本 region。租约结束、签票失败、会话和服务关闭释放 RAM reservation；不得持文件服务全局锁等待不可取消的 I/O 清理。定位及容量边界见[DataVolume](../../../docs/data-volume.md)。

- `direct.append` 在权威 inode 的当时 EOF 创建同一上传计划，串行同 inode 的写与破坏性操作。前导部分窗口继承旧尾部；全部窗口经 RF3 验证后一次完整 inode CAS。请求须低于 MaxIO 且其映射和叶子受有界预算限制。append 使用可选握手位；旧服务返回 EOPNOTSUPP，不能降级成 Stat/WriteAt。仅确认的 EAGAIN 可重试，丢回复或投票故障不重放。过期在最终 metadata mutation 准入处二次检查。

- EOF 内的 `direct.begin` 按 `ChunkSize` 窗口授予计划，不同窗口的 Data 上传可并行；并排的两个字节范围落在同一窗口仍互斥。扩长、append 和已有 inode 级变更门禁继续等全部冲突计划结束。`direct.commit` 保留 scope/handle/session、计划期限与 RF3 canonical Ref 验证，之后用窗口 CAS 仅合并目标引用。NBD、FUSE、Afero 和 Native 的普通远端写共用此路径，没有新增 CLI/TOML 或格式开关。

- 普通控制 RPC、`metadata.changes` 和兼容 HTTP 写计划的 authority Gate 调用不得占用 namespace 的 `s.mu`；Gate 返回后必须在短锁内重新核对 closed、session/handle/plan 归属和活动 lease。该改动只缩短等待 Gate 时对同 namespace 状态表的阻塞，不改变 Gate 的失败语义、HTTP 最终重验、Writer Lease admission、Store/Raft 线性化点或关闭排空；跨 inode 的 Store/Authority 全局串行仍需单独优化和真实基准证明。

- `volume`、`heartbeat`、`getattr`、`lookup`、`entry_version`、`readlink`、xattr 读、`readdir` 和 `file.stat` 在短锁准入后可在状态锁外执行。`file.stat` 必须精确校验 handle/principal/session/file 和会话身份；`getattr` 每次等待后重查对象。共享文件 Stat 在 `s.mu -> f.mu` 顺序取得文件锁后释放状态锁，不得以临时读引用改变代表真实句柄的 `refs`；末句柄关闭或零引用清理等待读取后必须执行自己的关闭边界并传播错误。Stat 等待锁可取消；`file.close*` 与 `session.close` 也有独立的可取消等锁路径（session.close 在等待期间不持有 `s.mu`），`Quiesce` 已不再持 `s.mu` 等待 `f.mu`，但 reference Close 和取得两把锁后的 core Close 仍可能不响应 context。完整 `Close` 仍先停止 RPC 并等待全部 handler；见[生命周期](../../../docs/server-stat-lifecycle-20261123.md)、[关闭等待](../../../docs/server-close-wait-cancellation-20261124.md)与[会话关闭](../../../docs/server-session-close-wait-20261124.md)。

- `file.setattr`、`file.truncate`、`file.discard`、`file.sync`、`file.flush`、`file.fsync` 使用独立 handle-data 路径：在 `s.mu` 下复核 closed/session/handle、租约冲突和 session 预算，并在同一锁序内 `TryLock` 共享文件；获得 `f.mu` 后立即释放 `s.mu` 再调用 core。不同 inode 可并行，等待文件锁和取消不占用状态表；活动 direct lease 对 setattr/truncate/discard 仍返回 EAGAIN。`file.close*` 使用独立短锁准入、可取消等锁并在重试时复核 session epoch/handle/file，取得两把锁后仍按原同步/失败传播/所有权语义执行；direct、session close、rename/unlink 和生命周期继续在状态路径。全局 `sync` 与 `Quiesce` 共用 mutation barrier：先排空已准入写入，再在短锁 pin 下逐文件 backend Sync 和 FS Sync，期间拒绝新的 open/create/close 及数据 mutation、只继续只读请求；失败或取消撤销 barrier，捕获期间第二个独占 barrier 返回 EBUSY。见[全局同步边界](../../../docs/server-global-sync-barrier-20261124.md)。该改动没有正式集群 A/B，不得用它回填吞吐结论。

- 兼容 HTTP 的 `read.plan`/`write.plan` 在短锁 admission 后释放 `s.mu`：read 在 `s.mu -> f.mu` 下固定共享文件，只持文件锁复制有界正文；签票在两把锁外执行。签票前必须占用 `pendingPlans` 配额，`len(plans)+pendingPlans` 不得超过 MaxPlans，防止并发未完成计划突破内存上限；发布前重新核对 context、期限、session epoch/principal/handle/file、plan ID/容量及 write 的活动 direct lease，lease 清理后再次检查 context 与期限。成功或失败关闭均须推进 session epoch；出错/取消归还 pending 预算，拒绝过期或比申请范围更长的 credential，plan 期限不超过 credential。签票 callback 必须并发安全且响应 context，不响应时其 pending slot 将被有界保留。

- 成功创建 direct 写 lease 时在 `s.mu` 下更换该共享 inode 的进程内 `writeEpoch`。write plan 在签票前记录，发布前以及 HTTP 最终取 `f.mu` 前复核；已完成结果先于代次判定，不能重写。被 410 拒绝的未完成旧计划只在表项指针仍匹配时删除以归还容量。代次只覆盖本服务进程内成功的 direct lease 更替，不是持久 lease token；HTTP 后台写回没有继承持久 lease admission，不能据此声称跨 leader fencing。客户端当前将 410 当通用传输错误；见[写代次边界](../../../docs/server-http-write-epoch-20261123.md)。

2026-11-26 `DirectCommitAdmission` 仅在实际 strict admission-aware namespace、durable leases 和 Store 齐全时接受；它在原 lease Validate 之前执行，不能递归 Authority barrier，也不包装 Sync/Close。真实换代因果回归与边界见 [服务代际](../../../docs/meta-files-generation-20261126.md)。

The direct snapshot proof's one-pair pure-Go disk4 A/B is recorded as a
方向性观察 only; no multi-scale or production throughput claim follows.
See [`docs/core-direct-snapshot-proof-ab-20261128.md`](../../../docs/core-direct-snapshot-proof-ab-20261128.md).

2026-11-30 FastCDC `uploadBatchLeaves` 使用每 leaf 一次 publication JSON 编码与精确 envelope 字节累加，避免候选页重复 marshal；flush 仍用完整 `publicationBatchRequest` 作为 wire canonical source。Lease/Fencing/CAS/Sync/quorum/RF3 不变，无正式吞吐结论。见 [size preflight](../../../docs/files-publication-batch-size-preflight-20261130.md)。

2026-11-30 Follow-up `23b05561` keeps cumulative publication bytes during `uploadBatchLeaves`; candidate size checks no longer rescan the page, so the production assembly path is O(n). The standalone helper retains page summation for canonical-size regression tests.
