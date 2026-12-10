2026-12-11 Mixed direct+FUSE c32 diagnostic (same-host scoped PASS): clean `104d906d`/ELF `eb16764b...` ran 24 independent SDK writers and 8 FUSE POSIX writers through one mount in a single shared-window 10,000 x 4 KiB cell. All 10,000 files read back; direct 7,500/7,500 were combined+`durable_closed`, FUSE verified 2,500/2,500, 20,000 RF3 paths/SHA correlated and all 41 owned processes/ports/mount were cleaned. Wall/effective were 90.935/82.203s, 121.651 files/s; FUSE p95/p99 1.880/2.252s versus direct 270.899/352.423ms. Start load average 11.76 prevents causal attribution; this is not an A/B, cross-host, power-loss, RAID/EC or formal performance qualification. Next compares standalone direct-c32/FUSE-c8/mixed on one ELF/window and profiles the tail. See [record](writepath-mixed-direct-fuse-104d906d-20261211.md).

2026-12-09 Scalar coalescing 10k product A/B: at clean `40e724ab`, four 10,000-file cells per invocation, off/on on separate disk4 clusters. Off 107.78/142.48/156.21/159.72 files/s; on (200 µs, max 8) 97.01/127.25/145.78/207.30 (0.90/0.89/0.93/1.30x), c=8 p99 116.3→89.9 ms. Every cell wrote 10,000 `durable_closed` files with zero rejected/unknown and full readback. Only the 8-thread same-parent case gains, so the lane stays default-off; 100k, cross-Client, 32+ tails, cross-host and power loss remain OPEN. See [product A/B](writepath-coalescing-product-ab-20261209.md#6-10k-文件扩展head-40e724ab).

2026-12-09 Kernel-FUSE mount baseline (same-host scoped, not a coalescing A/B): `benchmark-multiwriter.py --profile fuse` drives one real mount process and c=1/2/4/8 independent POSIX writers through `O_EXCL`+`Write`+`Sync`+`Close`. Clean `34fbc450` on disk4: 64.73/107.73/113.35/113.13 files/s, p50 15.4/18.4/35.2/70.4 ms, p99 18.0/22.6/39.6/76.3 ms, 4,000 files verified, 0 failures; throughput saturates at c=4. Separated FUSE writes use core chunked `WriteAt`, so the opt-in SDK coalescer does not apply; FUSE-side whole-file aggregation needs a deferred-create protocol and stays OPEN. See [record](writepath-fuse-mount-baseline-20261209.md).

2026-12-08 RAID/EC concurrent degraded reads: real `backend.Local` raid5 and ec(k=4,m=2) tolerate injected read EIO on selected members; 16 goroutines × 25 full reads are byte-identical. `Stat` remains fail closed while redundancy is incomplete, one extra loss fails `Get`, and restoring members recovers reads then `Stat`. `-count=3` 1.236s, focused race 2.015s. No degraded write/rebuild/format/Sync change; physical EIO/torn write, rebuild-under-read, cross-host and power loss remain OPEN. See [record](array-degraded-reads-20261208.md).

2026-12-08 Whole-file batch commit attribution: `BoltEngine.CommitCount` (diagnostic only) shows the scalar lane needs 2.000 native/meta commits + 3.000 syncs per file, while K=8 batch needs exactly 2 commits + 3 syncs per 8-file batch (0.250 + 0.375 per file). Median 14.127→5.179 ms/file (2.728x) over three alternating pairs. Per-file begin/prepare, RF3 PUT, Sync/Close, lease and CAS stay intact; counts exclude placement.db, raft.db and Data fsync. Cross-host and formal performance remain OPEN. See [record](writepath-whole-file-batch-lane-20261208.md).

2026-12-08 Review at `d61bfea4`: the five-track gap review and next-step order are in [`multiwriter-five-track-review-d61bfea4-20261208.md`](multiwriter-five-track-review-d61bfea4-20261208.md). No new PASS; it consolidates the two scoped closures from this round and keeps production drain, cross-host, power loss, formal performance, product partial-marker crash, leader-change×crash×GC, unreadable-member partial records, degraded writes, physical EIO/torn write/hot-swap and long-retention rehearsal OPEN.

2026-12-08 RAID/EC partial commit-record replication: on real `backend.Local` raid1/5/6/10/50/60/ec arrays, all parts are durable and one selected member's commit-record publish fails with injected EIO. `PutImmutable` fails `ErrArrayUnavailable`, `Stat` remains fail closed while a record replica is missing, and the next `Stat` after the fault clears replicates the identical record to every member; payload readback and reopen pass. An identical immutable retry is `ErrExists`, so callers must reconcile ambiguous writes with Stat/readback. `-count=3` 0.390s, focused race 1.238s. No format/Sync/confirmation change; physical EIO/torn write/hot-swap, retention rehearsal, cross-host and power loss remain OPEN. See [record](array-partial-record-replication-20261208.md).

2026-12-08 Whole-file scalar/batch matched A/B: on one three-voter fixture with real bbolt and three `backend.Local` Data trees, scalar `CreateDataWriteClose` and K=8 `CreateDataWriteCloseBatch` were run in three alternating pairs (20 operations each). Every result was asserted `combined`/`durable_closed`. Median 14.278 → 5.050 ms/file and 70.04 → 198.0 files/s (2.827x); per-file allocation fell from ~2.55 MB/15.3k to ~1.78 MB/11.6k. The shared create+lease and placement+mapping ranges are amortized, while per-file begin/prepare, RF3 PUT, Sync/Close and Lease/Fencing stay unchanged. Data was confined to disk4 via `CPFS_WHOLEFILE_BENCH_ROOT` and removed. Test-only; cross-host, power loss and formal performance remain OPEN. See [record](writepath-whole-file-batch-lane-20261208.md).

2026-12-08 Write-path grouping attribution: 32 concurrent goroutines × 20 synchronous bbolt `Update` calls produce only 61–69 commits for 640 updates (0.095–0.108/write), so the synchronous barrier already merges overlapping callers. The earlier ~1.09 `meta.db` commits/write in the 1/8/32-writer matrix is arrival-order bound, not a missing batch window; no sync delay or window widening is justified, and no production/Sync/RF3/format change was made. The supported amortization lever is the existing batch API surface. Batch-lane matched A/B, cross-host and formal performance remain OPEN. See [record](writepath-sync-grouping-attribution-20261208.md).

2026-12-08 RAID5 rebuild now survives two further member losses at the right boundary: an empty replacement member has already initialized its superblock when members 1/2 are detached behind regular files (so `Local` cannot silently recreate them). The rebuild fails `ErrArrayUnavailable` at the first undecodable object, persists `failed` with the previous cursor and a bounded redo, then restoring both trees completes the same state directory and a reopened array reads all seeded payloads byte-identically (`-count=3` PASS 0.42s, focused race PASS 1.26s). No production code, format, Sync or degraded-write change. Physical hot-swap/EIO/torn write, concurrent degraded reads, commit-record convergence, cross-host and power loss remain OPEN. See [record](array-rebuild-member-loss-20261208.md).

2026-12-08 Started-rollback now recovers a real coordinator crash after target stop: the product-ELF target-proof coordinator is SIGKILLed at `owner_drained` after all three target-stop RPCs stopped their Meta processes and published target-owned markers, but before the target proof/checkpoint. Offline recovery reads the byte-identical fence from every stopped HashiCorp target root, requires the checkpoint operation token and every marker, rebuilds completions/post-stop inventory/target proof without Stop/Wait, and advances to `target_stopped` without reopening the weighted source bbolt; the same run completes whole-root control copies, three control-only processes (`meta-2` term 5), proof-bound quarantine and `closed` (PASS 11.18s, disk4 loopback). New fence-bound unit tests remove the weighted source directory before recovery. Coordinator crash before markers, production operator drain, cross-host, power-loss and formal performance remain OPEN. See [record](started-rollback-target-proof-crash-recovery-20261208.md).

2026-12-07 Started-rollback End now recovers an Authority-durable End that precedes the local `quarantine_partial` checkpoint write: only an exact token-absent result with unchanged migration/base-fence identity advances to `closed`, without replaying End, and completed members must exactly match the target proof at `quarantine_partial`, `hold_ended` and `closed`; the helper also rejects an empty-member closed checkpoint. A validated `closed` checkpoint is revalidated locally against retained proof and durable rollout state before credentials or Authority access. This is scoped local crash-state evidence; cross-host, power-loss, complete product CLI and formal performance remain OPEN. See [record](migration-rollout-end-crash-recovery-20261207.md).

2026-12-07 Started-rollback target checkpoint retries at `target_stopped` or later no longer require a live Authority `Begin` result; the helper binds target proof identity/map digests to durable intent, requires the same canonical digest, and keeps live validation at `owner_drained`. See [record](migration-rollout-target-terminal-retry-20261207.md).

2026-12-07 Started-rollback owner checkpoint retries at `target_stopped` or later no longer require a live Authority `Begin` result; the helper still binds the owner proof to durable intent and rejects foreign services. `owner_drained` retries continue to require live validation. See [record](migration-rollout-owner-terminal-retry-20261207.md).

2026-12-07 Started-rollback operation artifacts now reject malformed lower-case hex identity, token and fence fields before any remote call; owner-proof CLI input also requires its durable checkpoint before Authority contact. These are scoped preflight fixes only.

2026-12-07 Current source `d06f8e03` completed the disk4 2×(1,000/10,000) old/current matrix within the conservative 687,398/1,000,000 record floor. Producer and independent verifier passed 18 checks over 26 rehashed artifacts with zero stage failures; 10,000-file write median was 117.340 current vs 1,195.404 legacy ops/s. This is same-host, shared-load structural evidence, not cross-host, power-loss, multi-writer scaling or a formal performance-target claim. See [record](old-singlewriter-d06f8e03-2x2-qualification-20261207.md).

2026-12-07 Current source `372a263f` product ELF `3e6cec5e...` reran Meta HashiCorp veth/iptables and Auth product netns normal/race on disk4; all six gates passed. This is same-host real-process evidence only; cross-host, power loss, complete target-process rollback and formal performance remain OPEN.

2026-12-07 Scoped fix: a target proof retained before its checkpoint can be resumed from current completion evidence without rerunning target Stop/Wait; per-member inventory digests and the rebuilt canonical proof must match before `target_stopped` advances. Real target-process CLI, cross-host, power loss and formal performance remain OPEN.

2026-12-07 Scoped fix: started-rollback End now validates durable local evidence before Authority observation and treats a validated `closed` checkpoint as an idempotent terminal state with no live End result. Real product CLI, cross-host, power loss and formal performance remain OPEN.

2026-12-07 Scoped fix: staged started-rollback End now resumes a durable `hold_ended` crash point to `closed` after exact token-absent Authority validation, without repeating End or target/quarantine work. Real product CLI, cross-host, power loss and formal performance remain OPEN. See [record](migration-rollout-end-hold-retry-20261207.md).

2026-12-07 Added staged `started-rollback-end`: complete quarantine coverage, exact owner-barrier End, token-absent response-loss recovery and hold_ended/closed checkpointing. Real product CLI, cross-host, power-loss, cross-directory atomicity and formal performance remain unqualified.

2026-12-07 Added staged `started-rollback-quarantine`: active target proof/operation, manifest/inventory/root-map reload, pending-member whole-root quarantine, and `quarantine_partial` checkpoint. Authority End, complete rollback, cross-host, power-loss and formal performance remain unqualified.

2026-12-07 Added staged `started-rollback-target-proof`: active exact-token owner hold, explicit target Stop/Wait/stopped-marker/inventory, durable intent inventory binding, no-replace target proof and `target_stopped` checkpoint. Quarantine, Authority End, complete rollback, cross-host, power-loss and formal performance remain unqualified.

2026-12-07 Added the staged `started-rollback-owner-proof` action. It re-enters an active authenticated Authority hold with the exact durable Begin token, requests Proof, retains callback evidence plus a canonical owner envelope byte-identically, and persists the owner_drained checkpoint. Target stop, quarantine, Authority End, complete rollback, cross-host, power-loss and formal performance remain unqualified.

2026-12-07 Current HEAD `2ee1c541` network evidence refreshed with rebuilt product ELF SHA `d96a9c83...`; Meta veth/iptables and Auth product netns normal/race passed. This does not claim cross-host, power-loss, complete rollback or formal performance.

2026-12-07 Product-owned started-rollback preparation now has an explicit live Authority/fence/Begin action and inventory-bound durable HoldStarted state. This is a preparation seam only; it does not qualify full rollback lifecycle, cross-host, power-loss or formal performance.

2026-12-07 Incremental owner-drain recovery: the authenticated started-rollback adapter now re-reads Authority status and replays an exact durable Begin token when an active operation survives coordinator restart, rebuilding the Meta/Auth local owner barrier. Focused normal/race tests pass; this remains a scoped seam and does not claim full rollback, cross-host, power-loss or formal performance qualification. See [`migration-authority-owner-reentry-20261207.md`](migration-authority-owner-reentry-20261207.md).

2026-12-07 Scoped test-only network evidence hardening: Meta/Auth netns waiters now retain a reachable-member census and reject multiple active-ready leaders or Term/LeaderID disagreement; focused normal/race tests pass without enabling real netns gates. This does not add a production API/protocol, and no new cross-host, power-loss or performance qualification is claimed. See [record](netns-leader-census-20261207.md).

2026-12-07 Scoped helper hardening: `server migration-rollout started-rollback` resolves and hashes each Cancel/Wait executable during descriptor load, then rechecks the same file before every retry invocation. Focused normal/race negatives reject missing and replaced helpers. This does not supply product-owned owner/target artifacts or close the full started-rollback lifecycle, cross-host, power-loss or formal performance gates. See [record](migration-rollout-helper-executable-binding-20261207.md).

2026-12-07 Started-rollback quarantine now has a product assembly batch boundary: pending members are validated together and the durable whole-root helper runs once per attempt, while retries reload all identities and the legacy per-member callback remains. This reduces repeated local I/O without changing Authority hold, proof or End semantics; full lifecycle, cross-directory, cross-host, power-loss and formal performance remain open. See [record](migration-rollout-quarantine-batch-20261207.md).

2026-12-07 Added the product-owned started-rollback operation/intent generator. It durably retains a canonical token artifact before Begin, retries response loss with the same token, and binds authenticated Begin to `HoldStarted`; owner proof, real target helpers, quarantine/End, cross-directory, cross-host, power-loss and formal performance remain open. See [record](migration-rollout-artifact-generator-20261207.md).

2026-12-07 Live started-rollback preparation now consumes authenticated Authority Begin responses and writes the exact durable intent under the rollout state lock, checking token/fence/identity binding without reopening bbolt. This prepares a product-owned artifact generator but does not provide owner/target proof, helper lifecycle, quarantine/End, cross-host, power-loss or formal performance qualification. See [record](migration-rollout-live-intent-prepare-20261207.md).

2026-12-07 当前 HEAD `bcd210be` 重跑真实网络隔离：Meta HashiCorp netns/veth normal/race 15.769s/17.340s，Auth product ELF netns normal/race 4.798s/7.015s，均覆盖多数派丢失、替代选主、旧 writer fencing、追赶和 target-stop batch inventory。证据限同宿主 Linux，不闭合跨机、掉电、完整 started-rollback 或正式性能。详见[current-head-network-isolation-bcd210be](current-head-network-isolation-bcd210be-20261207.md)。

2026-12-07 真实阻塞：现有 Auth/Meta target-stop fixture 只有进程、manifest、stopped marker 和 inventory，缺少 started-rollback durable intent/operation hold、owner proof、conversion receipt、Authority End/EndStatus、target helper/admin 与 quarantine roots；不能拼接 no-op 或手写 proof 冒充完整 CLI PASS。详见[started-rollback-cli-live-blocker-20261207](started-rollback-cli-live-blocker-20261207.md)。

2026-12-07 增量：started-rollback server runtime 已启用四 worker 上限的独立 target Stop/completion 并行，仍保持全员 stopped 后单次 inventory、路径重叠拒绝和确定性错误顺序。三成员 authenticated normal/race 通过；这是同宿主编排优化，不是正式性能、完整 CLI 生命周期、跨机或掉电资格。详见[migration-rollout-target-parallel-runtime-20261207](migration-rollout-target-parallel-runtime-20261207.md)。

2026-12-07 增量：备份恢复 readiness fixture 将 30ms Data heartbeat 的租约窗口从 500ms 调到 5s，避免 race/full-suite 调度在最终探针与首次单次 mutation 之间制造测试租约过期；不覆盖 lease-expiry failover。

2026-12-07 增量：新增独立 `cpfs server migration-rollout started-rollback` CLI 组装路径，要求 canonical operation/owner proof/runtime descriptor、完整成员 endpoint/admin/request/completion/intent/Cancel/Wait 和 checkpoint/identity/frontier；旧 `step`/`rollback` 不变。该步只证明 fail-closed 组装和 hook 身份复核，真实三成员 product CLI、跨目录原子性、跨机、掉电和正式性能仍 OPEN。详见[migration-rollout-started-rollback-cli-20261207](migration-rollout-started-rollback-cli-20261207.md)。

2026-12-06 追加真实阻塞：仅预发布 `hashicorp-target.json` 的 Auth product netns 尝试在选主前被严格拒绝，日志为 Authority migration manifest 缺失；未形成 leader 或 completion PASS。必须先完成 migration-manifest/target-manifest/engine-open 生产链，再重跑 inventory。详见[记录](hashicorp-target-inventory-auth-peer-identity-20261206.md)。

2026-12-06 真实 Auth product netns Stop→batch inventory 尝试记录为 FAIL/CLOSED-BLOCKED：全员 stop 后严格 Inspect 到达实际 HashiCorp state，但普通运行时共享 `raft:<GroupID>` 与唯一 target-manifest `PeerNodeID`/严格 state matching 冲突；未发布 completion PASS。需先做版本化 identity binding 或 manifest-selected startup，再重跑三成员证据。详见[记录](hashicorp-target-inventory-auth-peer-identity-20261206.md)。

2026-12-06 新增显式 generic builder：`NewHashiCorpTargetStopInventorySetWithStateDirectories` 要求 caller 传入完整 manifest、supervisor 和 state-dir map，再绑定 deferred batch reader；不从 intent/process 路径推导、不接管 RPC/Cancel/Wait/owner drain/quarantine/End。该步为后续 Meta/Auth 三成员真实接线准备，尚未宣称 CLI/跨机/掉电/正式性能完成。详见[记录](hashicorp-target-stop-batch-inventory-20261206.md)。

2026-12-06 性能/正确性增量：typed stop-all 路径新增 set-level batch inventory，所有成员 stopped 后只做一次严格本地 Inspect+SHA，再复用 digest 写 completion；existing completion retry 跳过扫描且不重拨。focused normal/race 通过。该优化仍不等同 authenticated Meta/Auth product 接线或正式性能资格；owner drain/quarantine/End、跨目录、跨机、掉电继续 OPEN。详见[记录](hashicorp-target-stop-batch-inventory-20261206.md)。

2026-12-06 增量：typed `NewHashiCorpStartedRollbackExecutor` 现强制调用 `RunAllStoppedThenInventory`，全员 target-owned stopped marker 通过后才允许 inventory；已有 completion 不能绕过 accepted-only/missing stopped 证据。focused normal/race 通过。该步仍未接入 Meta/Auth CLI 的 authenticated inventory reader、owner drain/quarantine/Authority End，跨目录原子性、跨机、掉电和正式性能继续 OPEN。详见[记录](migration-rollout-hashicorp-executor-two-phase-20261206.md)。

2026-12-06 新增 additive two-phase target-stop：`Stop`/`Complete` 分离，manifest set 先全员停止再收集 inventory，target-owned stopped marker 支持 crash/retry 时不重拨；normal/race focused 通过。该步未闭合 Authority End/quarantine、跨目录、跨机、掉电或正式性能。见[记录](hashicorp-target-stop-two-phase-20261206.md)。

2026-12-06 target-owned stopped marker 已接入 Meta/Auth owner wrapper，并在 supervisor 侧实现 accepted-digest 绑定恢复；只有 accepted request + clean same-target Run return 才生成，accepted-only/malformed/mismatch fail-closed。focused normal/race 通过；该证据不等同 inventory、Authority End、serving、跨机或掉电。见[记录](hashicorp-target-stop-stopped-marker-20261206.md)。

2026-12-06 当前 HEAD `ed4396a3` 新增 target-owned accepted marker：handler 在 callback/ACK 前以 canonical no-replace+fsync 发布，exact retry 复用同一 ACK identity；normal/race focused authority 0.029s/1.092s，全量 test/vet/build 通过。该证据不包含 queue delivery、Stop/Wait、全员 inventory、Authority End、跨机或掉电，production lifecycle 接线仍 OPEN。

2026-12-06 当前 HEAD `6d8bb620`：Authority HashiCorp netns/veth 多数派/fence/read-admission 全套 normal 25.953s、race 18.297s，通过新增进程存活断言避免 child crash 冒充分区；范围仍限同宿主网络。`7939c4e5` 将 manifest-bound per-member stop/inventory set 接入严格 rollback factory，但生产 CLI、owner drain、quarantine/End、跨机和掉电仍未闭合。

2026-12-05 局部闭合：`MigrationRollout` 新增 nested started rollback intent，真实 weighted durable source fence + Authority operation hold prepare/bind、canonical state round-trip 和缺失 hold fail-closed 通过；`Step`/旧 `Rollback` 不会误用 pre-start rollback。目标 drain、成员 stop/readback、逐目录 quarantine、operation release、跨机/掉电与正式性能仍 OPEN。见[记录](migration-rollout-started-rollback-intent-20261205.md)。
2026-12-05 局部接线：Meta/Auth 产品认证迁移管理路径现在路由 Authority operation-hold begin/end 精确方法；仅闭合 dispatch，不改变 Authority barrier 或宣称完整 started rollback、跨机、掉电和正式性能。见[记录](authority-operation-hold-product-route-20261205.md)。
2026-12-05 局部收紧：started intent 不再接受 caller 伪造 hold 阶段，已结束 token 不能通过 Bind 重放；End 后 ACK 丢失观察和完整 executor 仍未闭合。见[记录](migration-rollout-started-rollback-intent-20261205.md)。
2026-12-05 局部恢复：End ACK 丢失可由 durable source-fence observer 证明 token 已移除且 base digest 未变，并持久 `hold_ended`；不宣称 target/owner rollback executor 或 phase closed。见[记录](migration-rollout-started-rollback-intent-20261205.md)。

2026-12-05 局部优化：Files direct写窗口复用Dial时规范化chunk policy，3.38ns vs 25.63ns、0 alloc；不外推为端到端吞吐或正式old/current性能，HashiCorp切换/跨机/掉电仍OPEN。见[记录](files-chunking-policy-cache-20261205.md)。

2026-12-05 当前 HEAD `e84d0a79` 完成按每独立矩阵≤1M口径声明的2×(1k,10k) old/current c=1 实跑，floor 687,398，producer与独立verifier均PASS；write 180.169/2320.931、append 102.681/1839.832、random_read 420.565/73858.366 ops/s。该结果只覆盖disk4同宿主 loopback单writer，不能外推跨机、掉电或正式性能；默认3×(1k,10k,100k)保持超限拒绝，历史账本不改。见[资格记录](old-singlewriter-e84d0a79-2x2-qualification-20261205.md)。

2026-12-05 `f4a764f2` 局部性能修复：`runWriter` 使用连接私有 `json.Encoder`/`bytes.Buffer` 复用响应编码存储，并在超过64KiB后释放；字段字节、HTML escaping、HMAC、长度/确认边界未变。固定 1000 次 frame micro 为 `json.Marshal` 523 B/2 alloc、复用 236 B/1 alloc，ns/op 1139→985。全仓 normal、vet、纯 Go build 以及 fs/cluster normal/race 通过；这不是端到端 old/current、quorum、RF3、Sync 或跨机性能资格，正式写入差距仍 OPEN。详见 [记录](rpc-frame-encoder-reuse-20261205.md)。

同一提交后的 opt-in Linux netns 回归继续通过：多数派隔离 normal/race 1.157s/2.648s，migration-fence leader-kill normal/race 1.051s/2.090s。该组是同宿主 veth/netns 的 fencing/多数派回归，不是跨物理机、掉电或正式性能资格。

当前 HEAD `6668b50d` 另完成 disk4-only 独立 3×1,000 old/current c=1 矩阵，producer 与独立 verifier 均 PASS，floor 96,414。write current/legacy 为 178.977/2347.421 ops/s，append 为 97.571/1895.382，random_read 为 415.741/71818.737；该结果是当前分布式确认链的同宿主基线，没有 encoder 前后端到端 A/B，也不关闭正式性能、跨机、掉电、RAID/EC 或生产 HashiCorp 切换缺口。详见 [资格记录](old-singlewriter-f4a764f2-3x1-qualification-20261205.md)。

2026-12-05 当前 HEAD `3f94c946` 重绑真实 Meta HashiCorp iptables/netns 三 Meta+三 RF3 Data 产品门禁，normal 6.846s/race 9.600s；保留同宿主边界，不把它写成跨机、掉电、默认 engine 切换或正式性能资格。详见 [current evidence](meta-iptables-network-isolation-3f94c946-20261205.md)。

2026-12-05 增量：seed CLI 按 action 拒绝无关的 source/fence/image/bundle/quarantine 参数，消除“传入但未消费”的误导；不改变卷格式、wire、seed/rollback 或 serving 语义。完整 HashiCorp engine 切换与跨机/掉电/性能仍 OPEN。详见 [action-scoped flags](migration-authority-seed-action-flags-20261205.md)。

2026-12-05 增量：first-start sidecar CLI 改为先预计算并预检所有成员与 bundle，已知输入错误不再留下前半套 sidecar；逐文件 no-replace 发布和 offline/non-serving 边界保持。normal/race 负例覆盖已加入，完整 HashiCorp production switch、WAL/native、跨目录原子性、跨机/掉电与正式性能仍 OPEN。详见 [sidecar preflight](migration-authority-seed-sidecar-preflight-20261205.md)。

2026-12-04 Addendum: added the bounded `LoadMigrationSourceCapture` file boundary for CLI artifacts. Round-trip and strict codec checks pass; this remains read-only and does not change rollout state, serving authorization or the open coordinator/operator/cross-host/power-loss/performance status. See[record](migration-source-capture-loader-20261204.md).

2026-12-04 Addendum: Authority now provides a read-only `ValidateMigrationSourceCaptureAtSource` boundary for exact source capture/manifest/cut, durable weighted membership/fence and separate native migration ID. Real three-voter normal/race focused tests pass. This is a source-artifact primitive; coordinator capture consumption, operator drain, full conversion, cross-host, power-loss and formal performance remain open. See [record](migration-source-capture-source-binding-20261204.md).

2026-12-04 Addendum: target proof and state8 release_pending now reread the durable weighted/HashiCorp source fence before Confirm, activation, or ResumeServing. The real weighted clear-fence regression passed normal/race and complete cmd/cluster normal/race. This narrows a same-host coordinator window; it does not alter the report's open cross-host, power-loss, operator-drain, conversion, or formal performance status. See [record](migration-rollout-target-source-fence-20261204.md).

2026-12-04 增量：当前 HEAD `616d655a` 重新绑定 Meta HashiCorp iptables/netns 三 Meta+三 Data 产品 normal/race 证据，保留 disk4 原始日志和产品 ELF SHA。它只覆盖同宿主多数派隔离、旧 writer fencing 与恢复收敛，不提升跨机、掉电、完整 operator 或正式性能验收。见[记录](meta-iptables-network-isolation-616d655a-20261204.md)。

2026-12-04 补充：Auth source checkpoint新增capture-bound stopped-source只读preflight；真实三Auth fresh fence→Stop/Wait→逐源sequence+ReplicationDigest normal/race通过。该接口不替代外部fence/进程Wait或serving授权。详见[记录](auth-checkpoint-stopped-source-preflight-20261204.md)。

2026-12-04 补充：Meta aligned node.heartbeat 复用已验证JSON，register/epoch漂移仍执行gate ACK和canonical marshal；normal/race cmd/server包测试全通过。该步仅减少编解码分配，不提供端到端吞吐资格。详见[记录](meta-registration-heartbeat-reuse-20261204.md)。

2026-12-04 增量闭合 weighted Auth 同宿主 live-stale replacement-cut 窗口；不宣称跨机、掉电、完整迁移或正式性能完成。见[记录](auth-weighted-live-stale-netns-20261204.md)。

2026-12-04 增量闭合当前Meta HashiCorp真实iptables/netns多数派丢失/恢复与旧writer fencing窗口；仍不宣称跨机、掉电、Auth完整source operator或正式性能完成。见[记录](meta-iptables-network-isolation-20261204.md)。

2026-12-04 增量修复 old/current coordinator 宽 work-root 的部分运行风险；真实 execute 现在先做 disk2/disk4 resolved root guard。正式性能与完整1M预算仍OPEN。见[记录](old-singlewriter-root-guard-20261204.md)。

2026-12-04 增量新增Auth原CPFSANS四表离线checkpoint API/CLI，真实3Auth capture→真实nativeID fence→全员停止→原native executor/bundle已通过本步资格。无默认engine/格式变化，不把源侧材料闭合提升为完整切换或性能/物理通过。 见[实现与实测](auth-authority-source-checkpoint-20261204.md)。

2026-12-04 增量修复native-held migration反序等待Authority所有权；本地争用返回原NotReady/Unavailable，独立重试仍需原fresh quorum/exact cut/native/Sync。完整操作链、当前正式性能及物理验收保持OPEN。 见[修复与实测](authority-migration-quiesce-lock-order-20261204.md)。

2026-12-04 持续实现新增源端认证联合capture、membership v2实际group绑定和私有CLI工件发布；本步资格范围与最终实测见新增报告。完整切换、source operator/native drain/raw Auth checkpoint、并发锁序与正式性能/物理阻塞继续OPEN。 见[实现与实测](weighted-source-capture-20261204.md)。

2026-12-04 增量修复Files迁移quiesce proof在排队namespace writer下的真实锁死，改为实际callback固定范围并保留v1/Sync/确认语义。完整source operator、membership groupID、owner drain、正式性能和物理验收仍OPEN。见[记录](files-quiesce-proof-writer-lock-20261204.md)。

2026-12-04 增量：实际state8 coordinator每Step独立OS进程，pending/首次serving检查点SIGKILL及后续新PID恢复；没有生产协议/格式/API变化。原四工件/plan/time保持，完整源operator、Step内/Sync/grant中途kill、started fenced rollback、正式性能与物理仍OPEN。 见[进程恢复与实测](hashicorp-coordinator-process-recovery-20261204.md)。

2026-12-04 增量：显式state8/proof5把原activation intent、认证whole proof、固定serving plan接公开Step；release_pending后独立Step才grant。旧1..7与默认engine不升级，原source/operator和started fenced rollback及正式当前版本/物理资格仍OPEN，本报告不宣称整体完成。 见[实现与实测范围](hashicorp-rollout-initialization-transition-20261204.md)。

2026-12-04 增量完成独立activation transition intent：固定原inventory raw/semantic/time与静态/source链，精确恢复file/parent Sync和部分释放；实际产品业务/换主/冷恢复保留原字节。旧卷/共识确认/默认/导出不变；coordinator状态接线、whole-proof serving/release_pending/fenced rollback及正式性能/物理验收仍OPEN。 见[实现与实测记录](hashicorp-activation-transition-intent-20261204.md)。

2026-12-04 增量实现authenticated whole-target初始化collector/ProofSet/独立source验证；修复整轮重试再造barrier的真实追赶循环，原两次FAIL、夹具误报与最终实测分别保留。旧quorum/Sync/RF3/Lease/Fencing/导出/默认引擎不变；coordinator原读回/持久双intent/release_pending/回滚、正式性能及物理/在线RAID仍OPEN。 见[实现与实测记录](hashicorp-whole-initialization-transition-20261204.md)。

2026-12-04 增量完成同窗口 leader/member 初始化联合证据与真实Meta/Auth接线：新两API/RPC/CLI及tree observer，旧格式/Sync/Lease/Fencing/RF3/默认引擎/三导出保持。首轮真实FAIL及两utils修复保留，最终五主门禁/actual artifact/资源复核通过；本步不授完整生产切换或性能资格。全员认证消费者、原coordinator读回冲突、durable release_pending与fresh-fenced rollback、正式性能及物理/在线RAID项继续OPEN。 见[实现与真实验证](hashicorp-initialization-transition-capture-20261204.md)。

2026-12-04 seed-history只新增本地leader严格历史验证，区分真实seed/日志retention拒绝与旧snapshot恢复；首轮fixture失败及最终QA见报告。没有本步吞吐数据、all-member迁移权限或跨机/掉电结论。 见[实现与真实回归](hashicorp-seed-history-verification-20261204.md)。

2026-12-04 增量优化HashiCorp Meta注册：预排caller共享一次新LeaderBarrier，late另轮，保留native Sync/原身份ACK/租约/Fencing；关闭完整join。局部bootstrap RPC两轮C3/C16明显减少wall但C1一轮+12.16%，不等于文件或active Meta性能资格；完整迁移consumer、正式old/current及物理项仍OPEN。 见[实现与固定A/B记录](meta-registration-cohort-20261204.md)。

2026-12-04 增量实现 serving protocol2：Start前 origin与grant前持久intent，丢grant仍可观察attempted；typed capture/member response2保留旧v1严格校验，rollout state7与显式CLI策略不自动升级。原始QA失败与最终门禁见报告；whole-transition/完整控制历史/coordinator/fencedrollback、正式性能及跨机掉电继续OPEN。 见[实现与实测记录](hashicorp-serving-authorization-history-20261204.md)。

2026-12-04 增量实现：CaptureHashiCorpMemberState及exact admin/CLI固定外部原leader文件/cut，核完整native与本地恢复链，不要求follower产品owner/Complete。漂移先判NotReady，已知不完整frontier先拒绝；卷格式/Sync/Lease/Fencing/RF3/导出与默认引擎不变。原繁忙拒绝与静止心跳窗口正面结果分开，最终五门禁与真实Meta/Auth资源/14份证据审计通过；整体迁移/正式性能/物理仍OPEN。 见[接口与实测记录](hashicorp-member-state-capture-20261204.md)。

2026-12-04 增量结果：独立首启 serving release v1 plan/.complete 与 prepare/resume CLI 完成，固定全员intent先持久化，再补齐原授权；业务/换主/冷恢复后精确重试。普通/race/全仓/vet/纯Go构建与真实Meta/Auth资源复核通过。原coordinator post-activation完整inventory读回、全员证明/控制历史/verified consumer及安全回滚仍OPEN；没有新增性能或物理资格。 见[执行与实测记录](hashicorp-serving-release-plan-20261204.md)。

2026-12-04 新增应用效应 API/RPC/CLI 与四域专家分类，真实 Meta/Auth normal/race 和完整门禁通过，旧 v1/卷格式/Sync/quorum/RF3/导出不变。全员转换、原 coordinator、release/回滚、正式性能和物理验收未完成。 见[实测记录](hashicorp-initialization-application-effects-20261204.md)。

2026-12-04 Auth native snapshot fixture releases final parent listener copies after all runtime 3→5→6/revocation/digest assertions and before original 8s serial stop/join. Original integrated race join FAIL is retained; logs/source support a backlog path without a failure-time stack. Isolated parent plus 8 test lines normal/race/full/vet/purebuild pass on 1650 frozen inputs; production unchanged, pending effects feature excluded and needs requalification. See [record](auth-native-final-listener-release-20261204.md).

2026-12-04 Actual Meta/Auth initialization capture v1 now binds immutable product owner milestones to one complete Authority durable/native/barrier window and exposes exact authenticated admin RPC/CLI. Same-host actual product normal/race and all five main gates pass on 1,650 frozen inputs after independent Gateway fixture repair a0c828d7. Historical local observation only; transition proof for every member, initialization effect classification, durable release plan and fenced rollback and performance/physical qualifications remain OPEN. New interface/RPC/CLI adds sanitized historical local owner+durable chain evidence only. Existing quorum/Lease/Fencing/Sync/RF3/exports and formats remain. No new million-file or old/new performance report. See [record](hashicorp-product-initialization-capture-20261204.md).

2026-12-03 Weighted Authority now preserves definite no-index preappend refusal without retiring activation; nonzero proposals and either existing unknown cause retain original ErrIndeterminate/retirement. Real old4FAIL+1positive, fixed Authority/Lease normal/race and all main gates pass on1639 frozen inputs. No API/format/Sync/quorum or throughput claim. See [record](authority-weighted-preappend-refusal-20261203.md).

2026-12-03 Weighted replication now treats a validated higher snapshot floor as a probe hint only, bounded by durable Commit/last and an owner-local search floor. Real lost-ACK old16-response loop and fixed2-response exact anchor/new two-voter quorum/full FSM/cold reopen pass normal/race; bad-hint controls retain quorum state. Main affected/race/full/vet/pure build pass, all1638 inputs frozen. ACK/Sync/format/default/API unchanged; no throughput or physical qualification. See [record](raft-snapshot-forward-floor-20261203.md).

2026-12-03 Weighted follower term-conflict scanning now stops at the first log index S+1 above committed snapshot S. Real old16HTTP fixed-loop FAIL and fixed normal/race6-response convergence/cold-reopen PASS retained, plus original fixture failures. Full affected/race/repository/vet/pure build pass; no ACK/quorum/Sync/format/API or throughput claim. Other below-snapshot forward-hint recovery and full production/physical/performance acceptance remain OPEN. See [record](raft-snapshot-conflict-floor-20261203.md).

2026-12-03 Current clean3989 SDK264 runtime diagnostic retained full reads/RF3,2complete parsed Meta/Data traces,11joined processes/14rebound ports and102artifact audit. External root preflight FAILED then shell continued: no quiet-window or overall/performance PASS, no rerun. Aggregate syscall/sched waits are diagnostic only, not ACK fractions; original Sync/quorum/RF3/fencing/Close and formats unchanged. No production code/API/format change in this step; formal current old-new/whole-member transition/release-plan/physical qualifications remain OPEN. See [record](multiwriter-runtime-trace-20261203.md).

2026-12-03 Linked File Close now retires local references under the existing topology read lock after original successful sync/opMu ownership; orphan observation stays inside that lock, and orphan fallback preserves the original write-lock recheck/reap/retry path. Actual old Create-gate timeout and predicate-outside-lock orphan negative retained; fresh affected normal/race and full test/vet/pure build all pass. No new API/format/durability or throughput qualification. Ordinary throughput/current formal old-new and production HashiCorp whole-member transition/release intent/fenced rollback/physical qualifications remain OPEN. See [record](core-linked-close-topology-20261203.md).

2026-12-03 Fused Gate-fold candidate withdrawn: fixed3pair median+2.985007% below5% despite1584full reads/RF3/0failures/unique audit. No new production interface/format/acknowledgement/performance claim. Current ordinary/formal gap, whole-member HashiCorp transition/release plan and physical qualifications remain OPEN. See [record](files-create-prepare-gate-screen-20261203.md).

2026-12-03 Continued engineering: a real weighted ReadBarrier skipped-owner lost-wake counterexample is repaired with fresh-round retry and unchanged ordinary-failure backoff. The clean1a79 SDK216/full-read/RF3 profile is diagnostic only; the historical performance gap, current formal comparison, whole-member HashiCorp release proof and physical qualifications remain OPEN. See [record](raft-read-peer-retirement-20261203.md).

2026-12-03 Added two local APIs for bounded owned durable state and same-window Authority recovery verification. Preserve exact existing NativeState/command/snapshot/volume formats and durability. The [record](hashicorp-durable-state-verification-20261203.md) distinguishes complete original-source/native checks, every snapshot native reconstruction, one selected Raft recovery chain and compacted clear metadata limits. Complete Multi-Writer acceptance remains OPEN: product initdone/all-member transition/coordinator/release-intent/fenced rollback, current performance and physical qualification are not completed. Final focused-v5 normal/race each pass44 leaves; final main-v3 affected normal/race, repository test, vet and pure trimpath build all exit0 on1633 frozen repository Go/module inputs. Actual product fixtures in both modes have independently rebound ports and no owned helper residue; full proof/physical/performance exclusions remain.

2026-12-03 Added local online source-image+committed-tail native verification: actual quorum barrier/current application window, strict full journal/FSM checks and four independent full-content consumers, including zero-tail/same-marker divergence. Exact existing legacy/abort command compatibility is tested through real proposals; candidate FAILs/interrupted gate retained, final1628-input normal/race/repository/vet/purebuild all0 with actual Meta/Auth product regressions. No new distributed API, format or confirmation change. The coordinator activation/readback bug is still OPEN: Raft coverage, product initdone, verified whole-transition consumer, durable release-intent/partial-grant retry/fenced rollback remain required. Formal current performance, RAID/EC online rebuild writes, cross-host and physical power loss are not completed. See [online verification](hashicorp-online-native-verification-20261203.md).

2026-12-03 Meta v2 product startup/failover/minority/native-cold-recovery now has actual3Meta/3RF3 normal/race qualification on core28adcad7 plus one new test, all1617 input hashes equal main and all five main gates0. Auth and Meta process mechanism gaps are narrowed; Complete still differs from product initialization/readiness, source fence and external proof remain controlled fixtures. No new production API/format/acknowledgement/performance change in this step. Verified whole-target transition/coordinator readback repair, durable release intent/partial-grant retry/fenced rollback, formal current old-new/throughput gap, cross-host and physical power loss remain OPEN. See [record](meta-hashicorp-first-start-serving-process-20261203.md).

2026-12-03 Native cold replay now fixes the actual Meta seed/native-ahead restart failure with full retained history and all native contents verified, durable Authority cut preserved across process SIGKILL, historical-control identity and completed-FSM capture guards. Final9-package normal/race/repository/vet/build all0. Actual3Meta/3RF3 normal/race passes on all final production hashes, with explicit fixture proof; its isolated test integration/committed-parent qualification is separate. Four additive local Go interfaces add no distributed wire/format/acknowledgement change. Full verified activation/coordinator/release-intent/fenced rollback, throughput gap/formal old-new, cross-host and physical-power-loss acceptance remain OPEN. See [record](hashicorp-native-cold-replay-20261203.md).

2026-12-03 Actual Auth v2 first-start product serving/failover/minority/recovery is now normal/race qualified after0fc1fd57, with no production changes in this step and all main gates0. This narrows the startup gap for Auth only: fixture external proof digest and controlled checkpoint-copy fence do not qualify complete migration. Actual v2 Meta/post-activation service assembly, original coordinator readback repair, verified whole-target transition/release intent/fenced rollback and physical/formal performance acceptance remain OPEN. See [record](auth-hashicorp-first-start-serving-process-20261203.md).

2026-12-03 补充：[首启进程重新当选修复](hashicorp-first-start-live-reelection-20261203.md)已真实复现旧代码同PID term3→4后Raft Leader/Ready而Authority不激活。修复保留历史Complete字节并复验链和任期，原quorum/回调/读屏障保留；同进程成功激活后丢失Complete及未来任期记录拒绝。普通/race与完整门禁详见记录。此为Authority内核同宿主进程证据，真实产品首启、转换证明消费者、原activation读回冲突、性能和物理资格仍OPEN。

2026-12-03 补充：[首启服务隔离](hashicorp-first-start-serving-hold-20261203.md)已实现版本化 marker、Meta/Auth/Files 入口接线及显式 rollout v6 分阶段门禁。授权 API 只接受可信 operator 的声明，不验证外部证明内容；v6 不允许旧 proof 放行业务或已启动目标离线回滚。真实 activation 读回冲突、完整转换证明消费者、v2 产品三进程启动与物理资格仍 OPEN；没有新增性能结论。

2026-12-03 补充：[Authority运行时一致观测](authority-hashicorp-runtime-observation-20261203.md)已接入真实读屏障、应用/FSM/head与原生水位检查，并通过完整普通/race/全仓测试、vet与纯Go构建。它仍是本地观测接口；没有快照覆盖、原生内容或服务就绪/授权转换证明。协调器激活后读回冲突仍OPEN，性能、完整生产切换、跨机与物理掉电资格不变。

2026-12-03 补充：[一致逻辑Raft观察接口](raftstore-consistent-observation-20261203.md)已实现并通过完整门禁：同一owned bbolt只读事务、有界自有输出、严格坏记录/取消/生命周期/配置验证。它是本地底层能力，尚未接Authority迁移证明，不含snapshot/quorum/serving资格；真实activation读回冲突仍OPEN，无新增性能结论。

2026-12-03 补充：[真实activation读回冲突](migration-rollout-real-activation-readback-20261203.md)已复现且仍OPEN：三进程实际激活、同term及相同应用/测试native/static cut下，两次读屏障改变Raft库存，公开Step精确FAIL并停target_confirming。正常自有进程/端口均回收；源与Meta/native envelope仍为fixture，不是完整产品迁移。修复尚未实现，不能删库存校验凑PASS。

2026-12-03 补充：[prepared-turnover固定实测](files-prepared-turnover-screen-20261203.md)不采纳：scalar三对中位+2.688042%低于预定5%，全部5376文件读回、RF3与唯一独审通过，完整预留口径960430/990000。候选及新增API留在隔离目录，主树无此优化，不能与31b既有百分比相加；完整生产迁移、正式当前旧/新、跨机和物理掉电仍OPEN。

2026-12-03 补充：修复真实非空 weighted Authority 的32字符 HeadHash 被 native迁移器64字符校验拒绝的问题；旧代码实际FAIL，修复后公开planner/executor与全量normal/race/test/vet/build通过，保留64兼容、SHA256及完整cut绑定，见[记录](native-migration-headhash-20261203.md)。这是本机迁移校验修复；完整生产转换/activation/rollback、跨机与物理掉电仍OPEN，没有新增性能结论。

2026-12-03 补充：weighted native-prefix/WAL-suffix completion 已在31b33613落地，原绑定同宿主scalar whole-file三对A/B中位+5.69246%，3/3正向，AuthorityTx3→2且nativeSync/quorum/RF3/ACK保持，见[实测与范围](authority-native-wal-suffix-screen-20261203.md)。后续[scalar create panic所有权修复](files-scalar-create-panic-ownership-20261203.md)真实复现3个泄漏窗口并通过完整normal/race/full/vet/build；它没有新增吞吐实跑。正式当前HEAD旧/新、分离导出延迟、外部迁移与跨机/物理掉电仍OPEN，不能累计局部百分比成整体资格。

2026-12-01 Same-host Authority HashiCorp netns recovery evidence was tightened: recovered subsets must match exact `Last/Committed/Applied/HeadHash` and `DomainApplied` maps. MajorityIsolation normal/race 1.35/2.42s and ReadAdmissionBeforeLeaseExpiry 13.04/15.40s passed on disk4. This is evidence strengthening only; cross-host, power-loss, operator drain/fence and weighted WAL/native conversion remain unfinished. See [record](authority-hashicorp-netns-applied-cut-20261201.md).

2026-12-01 Current Authority network evidence is bound to source behavior commit `520495a0`: real Linux netns/veth MajorityIsolation normal/race 1.280/2.498s and ReadAdmissionBeforeLeaseExpiry 15.610/14.588s pass from disk4. This strengthens same-host majority/read-admission evidence only; cross-physical-host networking, physical power loss, operator drain/fence and weighted WAL/native conversion remain unfinished.

2026-11-29 补充：weighted Files 精确cleanup/下一Acquire合并已通过固定三对同宿主A/B，c1 +10.7448%、c8 +14.0008%，12k测写与全读零失败；每文件每副本Authority/Raft命令5.08091→4.08236，最终lease全空。原Sync/quorum/RF3/fencing保持，详见[实现与实测](files-release-acquire-screen-20261129.md)。该诊断不关闭正式约20×差距、当前百万复验、迁移/在线重建/跨机/掉电OPEN项。

2026-11-29 补充：T 私有 Meta phase diagnostic 已完成，两组固定目录结果与 7,314 项独立审计见 [报告](multiwriter-meta-phase-diagnostic-20261129.md)；它仍是诊断证据，不授正式吞吐、跨机或掉电资格。

2026-11-29 weighted scalar commit piggyback 未采纳：固定c1中位4.778374048790468%未达原5%，c8 guard及12k写/全读正确性通过。候选源码/六测试与原失败全部留私有artifact，主树仍原提交通知/读probe；两代17QA及独立审计不覆盖门槛，20.5397倍差距/正式/迁移/物理OPEN保持。 见[拒绝记录](raft-commit-piggyback-screen-20261129.md)。

2026-11-29 新增[写路径阶段诊断](multiwriter-writepath-phase-diagnostic-20261129.md)：clean dc22056产品+私有SDK完成固定c1/c8两例，2k写/全读、38k spans全ok；RPC占c1 87.122%、c8各worker97.184–97.416%，下一定位begin/publish_commit服务端子阶段。主树4955生产/API/格式/确认边界不变，原v1 verifier FAIL与v2不重跑c1留证；未授提速，20.5397倍差距/正式/迁移/在线重建/跨机掉电仍OPEN，本步六QA已实测全部退出0。

2026-11-29 新增build-ignore离线journal工具，以完整Authority/Raft链、DomainApplied及两native marker核对停止态；scalar Tx差值仅观察，旧screen FAIL不变。工具normal/race及六QA通过不授提速、当前正式或物理资格，见[报告](multiwriter-offline-journal-verifier-20261129.md)。

2026-11-29 weighted native Applied checkpoint screen NOT_ADOPTED：固定三对 c1 中位 +2.6747598814% 未达原 5%，c8 +2.4210270531%；12k写/全读及候选17QA通过不授提速。七份生产及三份候选专用测试完整归档后撤回，当前无 RegisterDurableNative API；恢复首轮full FAIL与独立core夹具修复0e27357分开留证，最终1417/0a746538恢复六QA全部通过。历史20.5397倍差距及其余验收仍OPEN。 见[拒绝记录](authority-native-checkpoint-screen-20261129.md)。

2026-11-29 core 创建夹具只补 Engine事务与Namespace RAM发布的顺序，全部原断言与730生产输入保持；强制旧FAIL、新normal/race重复及六QA分别绑定。此前screen拒绝、原恢复full FAIL及20.5397倍差距/正式/物理OPEN不改变，见[报告](core-create-publication-fixture-20261129.md)。

2026-11-29 scalar Acquire借用规划筛选未采纳，主门槛失败且原screen最终FAIL；生产恢复clone，仅保留测试，无API/格式或吞吐变化。候选17QA、原acdf fullFAIL与RPCfix后六QA各保来源，历史20.5397倍差距和正式/迁移/物理资格继续OPEN，见[报告](writerlease-acquire-borrow-screen-20261129.md)。

2026-11-29 RPC 完成顺序修复保留队列/执行中限流与取消所有权，旧两断言真实失败、新normal/race各150 PASS及Eventual各20次完成；完整17QA与独立审核已完成。无吞吐结论、新API/格式或跨机/掉电资格，原Acquire NOT_ADOPTED与旧FAIL不变，见[报告](rpc-response-retirement-20261129.md)。

2026-11-29 Files仅修getattr/unlink测试时序，保留ENOENT并补合法重叠成功正例；旧race七失败、新normal/race各400 PASS、六QA和44项独立审计分开留证。无生产/API/格式变化，Acquire候选原完整QA仍FAIL、E2E未执行；新基线重绑及20.5397倍差距/正式/迁移/跨机/掉电仍OPEN，见[报告](read-unlink-fixture-order-20261129.md)。

2026-11-28 HashiCorp Bootstrap 改等真实 ReadBarrier/FSM future并在等待后复核ctx/poison，普通写仍VerifyLeader，原term/quorum/native Sync/格式保持。旧四失败叶由离线WAL两条不同seq1证实；五case×20 normal/race各100叶PASS、三overlay负控真实FAIL，完整17QA/四实际ELF/八normal-race网络门禁通过。1415输入110d4d38…冻结，无文件吞吐A/B，不修已有poison WAL，20.5397倍写差距与迁移/在线重建/跨机掉电继续OPEN。 见[实现与证据](authority-hashicorp-bootstrap-prefix-20261128.md)。

2026-11-28 weighted Bootstrap fresh-zero correctness修复新增准备前七项journal cut/engine完整前缀检查，真实term-bound quorum/Apply/native Sync及非空history no-op保持；unfixed三真实反例、修复normal/race各80PASS与三机制负控已完成，完整17QA/四实际ELF及八项真实normal-race网络门禁通过，18项/47引用独立审计完成，资源仅按later单cut陈述。无新公共分布式接口/格式或吞吐A/B，不修既有poison WAL，20.5397倍性能差距与迁移/在线重建/跨机掉电继续OPEN。 见[记录](authority-bootstrap-cut-20261128.md)。

2026-11-28 weighted flat Entry decoder候选经固定三对A/B判NOT_ADOPTED，c1中位−0.2922779556%/1正，c8+0.3231007384%；raw CPU micro收益与12k全写全读零失败不等于文件提速。生产回b188、五兼容测试+Fuzz保留，15候选QA/6恢复QA及2499/4279受限审计各自通过。无新公共分布式接口/格式/确认边界；正式20.5397倍写差距、迁移/在线重建/跨机掉电继续OPEN。 见[记录](weighted-entry-decode-screen-20261128.md)。

2026-11-28 clean detached8cd3639的正式old/current声明矩阵3×(1k/10k)完成，原独立verifier18检查PASS、12rawround+6current summary，wall2192.968275s。10k write107.676 vs2211.629289 ops/s（current/legacy0.04868628，仍慢20.5397倍），random_read391.996 vs71188.052931；PASS仅指证据/正确性矩阵，不是性能目标达成。 后续文档提交与该实测commit分开标识；当前1M/物理验证/Hashi生产迁移及写性能目标仍OPEN。 见[正式对比记录](old-singlewriter-qualification-8cd3639.md)。

2026-11-28 新增已采纳weighted Files sealed-cohort fresh Gate：每批新鲜多数派读、晚到下一轮，无新RPC/格式；三对c8中位+10.3548865741%、c1−0.2645906961%、12k全写全读零失败，全QA与实际race产品netns通过。只限同宿主诊断，历史单Writer差距、正式当前资格/迁移/在线重建/跨机掉电仍OPEN。 见[实现与实测](meta-files-gate-cohort-screen-20261128.md)。

2026-11-28 Files range collector实际三对筛选未采纳并完整撤回：c8中位4.9902600961%严格低于原5%，真实少2,994 Authority Tx仅作whole-case证据。生产仍8986159显式内核+scalar Files，无新增生产接口/格式；完整Multi-Writer验收、写差距与物理/迁移阻塞继续OPEN。 见[筛选记录](files-acquire-range-screen-20261128.md)。

2026-11-28 [Meta具体FD实测](multiwriter-meta-fd-20261128.md)进一步绑定Authority/WAL主写流及成功同步调用量，保留全部确认边界和公开Sync新I/O错误检查；1k写/全读通过但无A/B提速结论。多命令合批、历史写性能差距及原OPEN项不变。

2026-11-28 [分角色资源证据](multiwriter-process-io-20261128.md)已补：有界owned identity双检、首末sidecar、独立算术/摘要验证，2k写和2k全读无失败。本轮Meta约94% sampled write_bytes只指向下一步具体DB追踪；未新增生产接口/卷格式或提速、跨机、掉电资格，正式性能差距及其余OPEN项保持。

2026-11-27 Acquire cohort候选未采纳：三对c1/c8中位观察−0.579312%/+0.518242%，未达预声明5%；36DB无可观察整轮事务减少/多请求合批证明，完整QA/产品/首审PASS不能称提速。候选6prod+5newtests仅留disk4，当前Authority/Acquire生产仍single。 见[未采纳筛选](writerlease-acquire-cohort-screen-20261127.md)。

2026-11-27 新增公开raft.Node.ProposeBatchInTerm及其真实单Tx/whole-tail ACK/ordered Apply/取消与重放回归；生产Authority仍single，整体吞吐未证改善，通用groupcommit与原未完成资格继续OPEN。 见[实现](weighted-durable-batch-20261127.md)。

2026-11-27 cleanup gate候选未合入：c1−1.625%、c8+1.944%<5%，实际18DB没有多token合批；大幅性能差距与通用groupcommit/Authority接线仍OPEN。 见[筛选](cleanup-gate-cohort-screen-20261127.md)。

2026-11-27 [Raft复制交接修复](raft-replication-handoff-20261127.md)保留旧worker退出窗口内的新kick，固定peer一位wanted且无全局自激；原确认/格式不变。确定性回归与普通/race完整门禁通过，不单凭本步声称整体吞吐或最终Multi-Writer验收完成。

2026-11-27 [namespace单Authority事务候选](namespace-native-atomic-screen-20261127.md)未采纳：三对c1/c8中位+0.130%/−0.043%，仅1/3并发对正向。完整正确性、真实产品及独立审计PASS与性能结论分开；当前生产无该新增接口，整体性能差距和未完成验收仍OPEN。

2026-11-27 V已修复eventual重启测试端口所有权：private factory nil原net.Listen，原native/RPC/持久化不变；定向/负控/完整root均真实完成。无新增公共分布式接口或吞吐声明，U原优化须新HEAD重测后再决定。 见[端口所有权修复](metadata-replica-listener-ownership-20261127.md)。

2026-11-27 本步修复普通weighted取消后旧journal cut与重新激活状态拼接导致的重复seq/持久Raft拒写：guard在prepare前拒绝，0prepare/0append，后续fresh成功。无新增分布式接口/卷格式；完整root/真实weighted和Hashi普通及实际race产品通过。R RegisterDurableNative候选已因原性能筛选未过及重入缺口撤回，c1+2.95%/c8+3.80%不称稳定提速。整体性能差距和剩余Multi-Writer验收继续OPEN。 见[准入修复](authority-admission-cut-20261127.md)与[拒绝筛选](placement-native-atomic-screen-20261127.md)。

2026-11-27 性能修复仍未完成：[P publish_commit长锁候选](direct-publish-commit-lock-screen-20261127.md)虽通过局部进展/两轮根与真实产品门禁，三对c1−0.317%、c8−4.550%、c8 0/3正向未达提速screen，已撤回。主树长锁/convoy、正式旧新差距及其余既有外部资格保持OPEN；native Authority事务合并仅下一步审查，不宣称已实现。

2026-11-27 性能修复仍未完成。[通知式Files状态锁候选](files-state-wakeup-screen-20261127.md)已通过完整正确性门禁，但三对c1−2.157%/c8−1.124%未达预声明采纳条件，已撤回，不叠加成整体提速。W新增真实热写等待诊断严格窗口/独立payload及RF3核对通过；长publish状态锁、正式旧新差距、真正groupcommit和既有外部资格仍open。

2026-11-27 [direct.begin锁边界](direct-begin-lock-boundary-20261127.md)增加本机pending所有权与锁外Acquire/签票，原lease/native CAS/Sync/quorum/RF3保持，无新公开接口/配置/卷格式。完整root/实际产品普通及race/1553检查通过；4800写0失败但c1−0.805%、c8+0.454%，不宣称整体提速或完成Multi-Writer全验收。剩余性能、全局退役、完整rollout、在线RAID及物理资格继续OPEN。

2026-11-27 [RPC loop HMAC](rpc-frame-authenticator-20261127.md)仅改善稳态分配，无新公开接口/格式，原认证及quorum/Sync/RF3保持；完整门禁与实际产品普通/race、1540检查通过。三对写4800成功0失败，c1 +2.10%、c8 −1.71%，主要性能差距/真正groupcommit/全局退役/完整rollout/在线RAID与物理资格未完成。

2026-11-27 [HashiCorp listener handoff](hashicorp-listener-handoff-20261127.md)关闭一项真实进程测试端口 close/rebind 竞态，新增本地可选工厂不改变认证/共识/持久边界。原 race 失败保留且原占用者未记录；性能优化另行验证，正式性能差距与跨机/掉电/完整 rollout 保持未完成。

2026-11-27 [post-commit quorum proof](postcommit-quorum-proof-20261127.md)在同external mapping操作复用成功weighted proposal的线性化点，最多省一次读quorum而保留native Sync/错误；History/Hashi/不符cut原路。完整root/实际三Meta三RF3产品普通及race通过，AB3200写0失败、独立1024检查，但c1 −1.85%、c8 +3.78%，未解决整体性能差距，也不关闭正式当前HEAD对比、全局退役、完整rollout、在线RAID故障写、跨物理机/掉电。

2026-11-26 [Hashi dispatch backlog保活](hashicorp-dispatch-readiness-20261126.md)闭合一项正常派发短窗误退役机制：真实旧负控失败，root全量与netns普通/实际race通过，业务quorum/native prefix/Sync保持。原file.sync EOF日志归因仍有限；本步未包含proof性能优化、未产生新吞吐资格。

2026-11-26 [709百万拓扑勘误](multiwriter-cap1m-topology-erratum-20261126.md)：原MD/raw/summary的120/100/80错误，实际三Meta权重1/1/1、priority100/80/60。原20PASS不验证该维度，元数据完整资格撤回；429.873/3559.473/1761.788/72250等历史性能数值保留，未重测或重授跨机/掉电/旧新资格。

2026-11-26 [Writer Lease WAL-only Apply](writerlease-wal-atomic-apply-20261126.md)新增本地Stage/Publish/Discard契约，把fresh纯RAM域Apply缩为1笔同步Authority事务；native域/peer协议/卷格式保持。root与真实三Meta三RF3普通/实际race门禁通过，但四case端到端无整体收益（c1 +0.76%、c8 -1.69%），正式性能差距仍待解决。

2026-11-26 [节点注册退避修复](node-registration-backoff-20261126.md)只修完整seed失败后的固定等待：默认保留，短heartbeat受限，合法ACK与过期拒绝不变。原backup E2E403缺机器码，不能把受控负控当原事件精确归因；性能/跨机/掉电仍按各自未闭合项处理。

2026-11-26 [Writer Lease 重放幂等修复](writerlease-replay-idempotence-20261126.md)用原 Register/Apply 的实际单 voter Hashi、注入 Apply error、raw committed Pending 与正常重启证明旧代码失败/修后通过。full/race/vet/build及独立三 Hashi Meta/三 RF3 netns 普通/实际 race 通过；只修恢复边界，无吞吐、物理跨机/掉电或完整生产 rollout 新资格。

2026-11-26 [基准权重修复与历史勘误](benchmark-topology-reporting-20261126.md)：14 current raw/14 summary 错误权重已与 42 Meta 配置逐项核定，实际等权/优先级100/80/60；历史拓扑元数据完整资格撤回，原数值与 PASS 原件保留但不能重追认。producer/consumers 已修、200次真实写 smoke 与完整 Go 门禁通过，仅报告正确性，不新增性能或跨机/掉电/生产切换资格。

2026-11-26 [weighted pending提交](weighted-pending-atomic-commit-20261126.md)在不提前计self ACK/不减Sync、Authority/native/RF3边界下将稳定Proof本地两事务合为一事务；完整测试、错误计票负控、SIGKILL与真实产品恢复通过。当前四case吞吐中位观察+10.88%/+5.41%，原报告Meta权重元数据错误按真实配置说明并保留，不能作为正式旧/current或跨机/掉电签收；完整groupcommit与剩余工程仍未完成。

2026-11-26 [Meta Files generation](meta-files-generation-20261126.md)新增本地ServerConfig.DirectCommitAdmission、固定服务Gate/cache身份与原子health束；direct mapping在原native prepare内组合代际+lease检查，入口不能借新Active。定向因果负控、完整门禁与独立产品netns均验证；generic/HTTP/background和dirty owner退役尚未闭合，无新性能或跨机/掉电/完整生产切换结论。

2026-11-26 新增可选VolumeInfo.PublishCommit与direct.publish_commit，fixed/raw window省一个控制往返而不合并持久事务；旧peer/CDC/压缩/append仍原路径，错误和丢ACK无重放，滚动升级先Meta再client新session。affected/full/race/vet/build 与普通/实际 race 产品 netns 均通过；两组交错诊断 3200 writes/0 failure，中位 c1/c8 观察 +3.80%/+4.31%，仅同宿主小矩阵，未关闭正式性能差距。正式dcdfbae 10k write差距和跨机/掉电/完整生产rollout未关闭，见 [增量报告](direct-publish-commit-20261126.md)。

2026-11-26 HashiCorp native Apply 生命周期修复：正常 durable Committed/native Applied 的 Pending 差异不再额外撤销 Active；proposal/read barrier、native Apply 和 Sync 全部保留。它不改变正式 10k write 对照的性能差距，也没有新增跨机/掉电或完整生产 rollout 资格，见 [修复与限制](hashicorp-native-apply-readiness-20261126.md)。

2026-11-26 修复离线 HashiCorp target inventory 同状态重试跨秒被拒，首次观察文件和完整 member/identity 校验保留；不改变原迁移原子性或验收边界，见 [记录](authority-hashicorp-inventory-idempotence-20261126.md)。

# CompactFS 分布式 Multi-Writer 内核交付报告（2026-11-24）

本报告是阶段交付索引，事实以源码、提交、`docs/multiwriter-acceptance-matrix.md` 与
`.agents/note/ISSUES.md` 为准。未通过项按原文保留，不用单元测试冒充跨节点/物理故障证据。

## 1. 源码位置与构建

- 仓库：`/root/compactfs`，分支 `main`，本报告对应 `daf23bd`。
- 纯 Go：`CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/compactfs .` 通过；
  全仓 `go test -p=2 -count=1 ./...` 54 包 `ok`/0 FAIL；`go vet ./...` 通过；
  `-race` 覆盖 `files`/`authority`/`hashicorpraft`/`meta`/`core`/`replica` 全部通过。
- 单机模式、Afero/FUSE/NBD 导出与既有卷格式未改；新增能力都是可选路径。

## 2. 本轮新增能力（提交）

| 提交 | 行为 |
|---|---|
| `db0baf6` | `remove` 的真实 core 删除移出 `Server.mu`，短锁准入 + mutation pin |
| `ed7da1f` | idle `sharedFile` 的 `CloseLocal` 移出状态锁，失败可重试、cache 保留 |
| `34a57cb` | `unlink`（含 typed/CAS/PathCAS）与 idle close 移出状态锁 |
| `a8e132b` | `rename_entry`（NoReplace/Exchange/双 CAS）移出状态锁，Exchange 单次 close |
| `eda42d9` | inode 路径 `rename` 移出状态锁，源 `Sync` 保持到提交 |
| `fa15c61` | Authority 根目录 `authority-engine.json` 目录所有权门禁（weighted/paired 双向拒绝） |
| `280d33e` | `Authority.RaftFSMHooks()`：HashiCorp Raft 驱动既有状态机、持久水位、幂等/快照/恢复 |
| `f0cc6cc` | mutual-TLS `raft.StreamLayer`，cluster/group/generation/epoch/成员证书指纹绑定 |
| `492b1c6` | 修正异步 cancel frame 的测试时序假设（不改变 best-effort 取消语义） |
| `9820b76` | 当前 HEAD 1M（namespace cardinality）资格报告 |
| `5ec57cb`/`916459d` | 旧单 Writer vs 分布式 c=1 真实测量（非正式资格）与宿主重叠披露 |

## 3. 接口（分布式）

向后兼容的可选接口：`RenameEntryCAS`/`UnlinkEntryCAS`/`UnlinkEntryPathCAS`（`EntryVersion`
token + 可选 ancestry）、`PutImmutable`/`GetImmutable`/`ReadRange`、writer-lease
`Acquire/Renew/Release/Revoke/FenceAll/Validate`（Authority `writer-lease` domain）、
`AuthoritySnapshotImage`（`CPFSAIM1`）、`Authority.RaftFSMHooks()`、
`hashicorpraft.Options.SecureTransport`。原 Native/Afero/FUSE/NBD API 不变。

## 4. 共识与多 Writer

- 生产仍是仓库既有加权 Raft（单 Raft group），namespace/placement/writer-lease 同属 Authority；
  HashiCorp adapter 已具备 engine 目录门禁、FSM hooks、认证传输，但**未接生产**，
  缺 migration manifest 与切换演练。
- 线性化点：元数据变更在 core 事务内提交；lease admission 与元数据提交共用 Authority gate，
  新 term 先 `FenceAll` 再开放服务；旧 writer 的 `direct.commit` 因 admission 失败而无法发布。
- 同文件不同范围由 lease 窗口并行，重叠范围确定性拒绝；Append 偏移在 Authority 内原子分配。
- 单机锁边界：`open`/`create_data`/`remove`/`unlink`/`rename_entry`/`rename`/link/xattr/
  handle-data 已移出 `Server.mu`；`direct.begin/append/commit`、session close 与 Store/Raft
  提交仍保留原门禁（见 ISSUES）。

## 5. Lease / Fencing

持久 writer lease 存在 Authority 日志中，含 namespace/file/writer/session/handle/range/
epoch/fence；精确撤销与选择器撤销都在同一 `Transact` prepare 内完成，无 TOCTOU。
时钟使用 ratchet（wall + monotonic），后向校时不复活旧 lease；新 leader `FenceAll` 推进
generation 并清空旧 token。详见 `docs/multiwriter-lease-validation.md`。

## 6. RAID/EC、压缩、去重

- Array 的所有布局共用“不可变分片 + 提交记录”，不存在原位 partial stripe 更新；跨实例
  修改用 immutable 锁对象 fail closed。八布局真实多进程矩阵（`9c9b16d`）86 对象、
  117,747,172 B 全 SHA 读回、丢成员 fail closed、repair 中读写、EC FUSE+direct 重叠。
- 压缩/去重矩阵（`d23299d`）：raw/gzip/zstd 各一次，两 FUSE 客户端重复写后对象数/字节不变，
  删除首引用后另一挂载完整读回。
- 边界：无 generation/epoch 的在线 takeover、物理盘/掉电、跨机 S3、旧 Writer/Afero 互操作。

## 7. 缓存一致性

strict（TTL=0）双 FUSE 矩阵 49/49 required checks PASS：旧 FD 的外部写/truncate/扩展、
rename/unlink/同名重建、双 writer append、不同/重叠窗口、完整 SHA 与稳定 stat。
正 TTL 与内核租约可叠加近 2×TTL；本地 cached FUSE、Afero/NBD 跨导出页失效未实现。

## 8. 持久化等级（实际语义）

1. **Local Accepted**：数据/元数据进入本进程缓存，可丢。
2. **Local Durable**：本地文件 `fsync`，可经崩溃恢复；`fsync local` 对应此级。
3. **Backend Durable**：RF3 Data 持久 receipt + placement publish + 元数据提交，`fsync backend`
   与有 writeback 时的 `compactfs sync` 等待此级。
4. **Array Protected**：RAID/EC 分片与提交记录齐备，可在一/两个成员丢失时降级读。

API 成功不等于物理介质/易失缓存掉电；Native 块层 `fsync EIO` 与 `drop_writes` 已有真实
loop/dm/ext4 证据，仍不等同物理市电掉电或 torn write。

## 9. 故障与崩溃恢复（证据边界）

- 真实：Meta SIGKILL/重选、全链路断网恢复、authority-only 丢失、RF3 repair、open-handle
  rename/unlink、VM guest 硬复位、Native checkpoint 目录 fsync EIO/`drop_writes`、Array
  SIGKILL owner marker。
- 未证：物理掉电/宿主重启/torn write/控制器缓存、Authority/Raft WAL 的块层四格真实矩阵、
  跨物理机任意分区、RAID/EC 节点在线故障、旧 Writer 全组合。

## 10. 百万级基准（真实）

`709218d` clean detached、53m47s、`success=true`：seed 429.873 files/s、lookup
3,559.473 ops/s、stat 1,761.788 ops/s、list 72,250 entries/s（c=32/32/32/1），全部零失败；
1M 是命名空间基数（零字节文件），不是 1M 字节或 1M 数据对象。旧单 Writer 对比 1 轮
1k/10k 测得 current write 55/54 ops/s、open 749/704、stat 1247/1304，legacy 高 1–3 个数量级；
该对比被正式 verifier 拒绝（要求 3 轮 × 3 规模 + 固定 commit），只作瓶颈定位，不作正式资格。

## 11. 未完成项（真实阻塞/待办）

1. HashiCorp 生产切换：migration manifest、成员变更、证书签发/轮换/吊销、完整切换演练。
2. 旧单 Writer 正式 3×3 资格：需要约 9.5 小时安静窗口；现 verifier 固定轮次/规模/commit。
3. 物理掉电/torn write、跨物理机分区、RAID/EC 在线故障与多主机共享块盘 fencing。
4. direct/session 路径的全局门禁与写吞吐（profile 显示 RF3 + 单 Raft group 是主瓶颈）。
5. `/data1` 仍是活动负载为主：round f 回收 7.66 GiB/21,211 inode 后剩余 2.12 TB 由
   `datanext2-s3-2t`（1.20 TB）与 `tiered-vgpu`（838 GB）占据，需要业务决策才能继续下降。

## 12. 部署与运维

单机：`cpfs setup/new/mkfs/mount`，默认 `~/.compactfs/config.toml`。
集群：1 Gateway + 独立 Auth + 3 Meta voter（加权 Raft）+ 3 RF3 Data；严格 Meta 需
`RequireDurableLeases`；新 term 自动 `FenceAll`。诊断用 `cpfs stat`/Unix socket 或显式
`--pprof-listen`（仅回环）。升级前备份 Authority journal/snapshot 与 namespace DB；
引擎目录有 `authority-engine.json` 门禁，混用 HashiCorp 状态会被拒绝。
见 `docs/weighted-deployment.md`、`docs/distributed-operations.md`、`docs/multiwriter-environment.md`。

2026-12-01 Update: HEAD `849b8c44` adds local first-start seed rollback quarantine routing and initializing seed state readback. The live three-process normal/race regression passes on disk4 (0.690s/1.914s). These changes narrow local failure handling only; production HashiCorp conversion, operator drain/fence/rollback qualification, weighted WAL/native conversion, cross-host networking and physical power loss remain unfinished.
## 2026-12-04 state8 路径绑定增量

当前 state8 初始化转换的 `ConfigSHA256` 摘要已升级为版本 2，绑定恢复和回滚会使用的静态路径及 per-member Authority destination/quarantine/target-state maps。状态缺少 `ConfigDigestVersion=2` 或当前配置摘要不一致时，在读取 source、发起 RPC、发布 artifact 或写 activation intent 前返回 `ErrMigrationRolloutState`。旧 state1..7 保持兼容；本改动之前写出的旧 state8 没有可安全推导的路径绑定，明确拒绝并要求重新准备，不静默迁移或重绑。见 [HashiCorp state8 路径绑定](hashicorp-transition-path-binding-20261204.md)。
2026-12-04 Update: `direct.publish_commit_close_batch` now reuses the inode-sorted file lock order for reverse unlock, removing a local copy/sort. Full normal/race/vet/pure-build gates pass; no new performance matrix or end-to-end throughput claim.

2026-12-04 HashiCorp mTLS `CPFS-RFT1` now exact-matches peer Authority incarnation before Raft handoff; foreign-generation same-CA peers fail closed. Real socket and three-process same-host regressions pass; cross-host, power-loss and production default-engine qualification remain open. See [record](hashicorp-transport-incarnation-binding-20261204.md).

2026-12-04 HashiCorp 首启 transition leader hint 现在在 proof/capture 前精确校验 `Consensus=hashicorp-raft`；错误 engine fail closed。该项仍是本机 rollout 前置证据，不扩大为跨机、operator fence、掉电或默认 engine 切换资格。见 [记录](hashicorp-transition-leader-consensus-gate-20261204.md)。

2026-12-04 HashiCorp offline target-state transfer now rejects both cross-tree inventory overlaps before reads/materialization, with no-file-creation regressions. This closes local evidence/state path mixing only; it does not add cross-directory atomicity, WAL/native conversion or serving qualification. See [record](hashicorp-state-transfer-inventory-isolation-20261204.md).

2026-12-04 state8 rollback now rejects partial per-member activation release/Complete artifacts in destination or quarantine before proof/commands/rename. This closes a local crash-resume window only; started fenced rollback, operator fencing, cross-host and power-loss remain open. See [record](hashicorp-transition-partial-activation-rollback-20261204.md).

2026-12-04 HEAD `1b728f7a` revalidated real Authority netns/veth majority loss, fence leader kill and pre-lease read admission normal/race. Evidence remains same-host only; cross-host and power-loss are not claimed. See [record](authority-hashicorp-netns-current-1b728f7a.md).

2026-12-04 HEAD `1b728f7a` product Meta HashiCorp netns/veth gate passed with three Meta + three Data real processes, stale-writer fencing and native admission checks. Same-host only; cross-host, power-loss and formal performance remain unqualified. See [record](meta-hashicorp-netns-product-current-1b728f7a.md).
2026-12-04 增量：state8 rollback preflight 现在同时检查 destination/quarantine 每成员 activation attempt、release、Complete；孤立或部分 attempt 在 proof/外部命令/quarantine rename 前返回 `ErrMigrationRolloutState`。这是本机回滚安全边界，started fenced rollback、operator drain/fence、跨机、掉电与正式性能仍未闭合。详见 [记录](hashicorp-transition-orphan-activation-attempt-20261204.md)。
2026-12-04 增量：MigrationRollout 在 weighted/HashiCorp source 的 PhaseFence/PhaseStart 复读 durable MigrationFence，并绑定完整 source cut/IDs/destination；清 fence 后 stale evidence 不再启动 target。该修复仅闭合本机双写窗口，operator drain/fence、跨机、掉电、正式性能仍未闭合。详见 [记录](migration-rollout-current-source-fence-20261204.md)。
2026-12-04 增量：无 conversion receipt 的 weighted→HashiCorp rollout 首步复用 membership SourceFenceID，修复随机 state ID 与预装 durable fence 不一致导致的合法流程断路。完整 operator、跨机、掉电和正式性能仍未闭合。详见 [记录](migration-rollout-source-fence-id-20261204.md)。
2026-12-04 增量：whole-target collector 现在绑定同一 leader 两次采集的 SeedHistory/SeedTree，漂移在 ProofSet seal 前拒绝；跨成员本地 LogsSHA/FSM/snapshot 仍按契约独立验证。整体切换、operator drain、跨机、掉电和正式性能仍未闭合。详见 [记录](hashicorp-whole-leader-window-history-20261204.md)。

2026-12-04 增量：MigrationRollout 新增 state v9 source-capture bridge。`LoadMigrationSourceCapture` 与 source-side validator 在首次状态前绑定真实 weighted capture、Authority manifest、membership、native migration ID 和 durable fence；状态持久化 capture SHA，后续 Status/Step/Rollback 复读 artifact 并拒绝替换。CLI/TOML 已接线，真实 weighted fixture normal/race 与完整 cmd/cluster、cmd/server/full repo/vet/pure build 通过。该步仅覆盖 legacy unscoped weighted→HashiCorp，明确不覆盖 owner drain、conversion receipt/first-start/state8 consumer、WAL/native conversion、跨物理机、掉电或正式性能资格。详见 [bridge record](migration-rollout-source-capture-bridge-20261204.md)。

2026-12-04 v10 增量：legacy unscoped weighted→HashiCorp 可同时消费 source capture 与 conversion receipt；交叉校验 source fence、source cut、Authority/native ID、image SHA/bytes，native manifest/domain 仍由 receipt 单独证明。first-start/state8/scoped 不复用，完整 operator/WAL/native/跨机/掉电仍未完成。

2026-12-04 增量：在当前 HEAD `5788e80a` 实跑 Authority HashiCorp 三 namespace/veth 多数派与 fence leader-kill，normal 17.494s、race 19.459s；覆盖无多数派拒写、替代选主、旧 leader 重连拒写、切分区 fence 继承和 fresh quorum clear。日志 SHA 与 disk4 隔离根已记录。该证据仅同宿主 kernel 网络，不宣称跨物理机、掉电、完整 operator/WAL-native rollout 或正式性能资格。
2026-12-04 增量：离线 `migration-authority-seed prepare` 可选消费 `--source-capture`，在任一目标成员目录写入前绑定 exact source manifest/fence/native ID 及 CPFSAIM1 image SHA/bytes/content；真实 CLI normal/race 覆盖正例、image 漂移和缺失 membership 负例。该 gate 仍不执行 WAL/native conversion、Node.Start、operator drain、原子 fence→target-start、跨机、掉电或正式性能资格。详见 [记录](hashicorp-seed-source-capture-20261204.md)。
2026-12-04 增量：离线 Authority migration executor 对已存在 destination 的 source/destination flock 统一按绝对路径排序，释放早期 source lock 后重取并复核 source，消除反向调用 ABBA；Linux normal/race 回归通过。该项不改变卷格式或 serving/确认边界，不提供跨目录事务、WAL/native、operator、跨机或掉电资格。详见 [记录](migration-executor-lock-order-20261204.md)。
2026-12-05 当前 HEAD `7c931129` 修复 HashiCorp target offline rollback 的 partial quarantine move：完整 member/inventory/path preflight 在首个 rename 前完成，tampered 后续成员保持所有 destination 原位。该步不提供跨目录事务、WAL/native conversion、operator drain/fence、跨机、掉电或正式性能资格。详见 [quarantine preflight](hashicorp-quarantine-preflight-20261205.md)。

2026-12-05 当前 HEAD `28d3016e` 的 RPC HMAC 大帧路径只在超64KiB完整输入时复用有界 metadata scratch，并将预算扫描限制在大帧分支；256KiB reuse sign/verify 约229.7/229.6µs、64/0 B、1/0 alloc。Auth 三进程 HashiCorp netns normal 5.834s、race 4.930s回归通过。该证据仍是局部 micro 与同宿主网络回归，不关闭正式 old/current、跨机、掉电或完整生产切换。详见 [RPC](rpc-frame-authenticator-large-payload-20261205.md) 与 [Auth netns](auth-hashicorp-netns-current-28d3016e.md)。
2026-12-05 RPC frame authentication now bounds oversized metadata streaming with a 1KiB connection-local chunk, preserving exact MAC bytes and the 64KiB retained scratch limit. The 2.25MiB fixture measured 64/0 B/op and 1/0 allocations for reuse signing/verification; this remains microbenchmark evidence and does not close the formal performance gap.
2026-12-05 RPC HMAC streaming fallback 使用连接私有1KiB缓冲分块写超限 metadata；2MiB metadata reuse sign/verify 测得约2.18/2.16ms、64/0 B、1/0 alloc。该项是局部分配修复，不关闭端到端写入差距、正式性能、跨机或掉电资格。详见 [记录](rpc-frame-authenticator-streaming-metadata-20261205.md)。
2026-12-05 `38a55492` closes a scoped MigrationRollout path-integrity defect: explicit HashiCorp member destination/quarantine maps now reject parent/child overlap and destination↔quarantine overlap before any lifecycle or publication side effect. Focused cmd/cluster tests pass. Post-commit real same-host veth/netns regressions also pass: Authority three-gate normal/race 18.707s/23.945s, Auth HashiCorp+weighted 8.986s/10.055s, and Meta HashiCorp 17.014s/20.616s. These are same-host evidence only; production engine switch, WAL/native conversion, operator drain/fence, started rollback atomicity, cross-host, power-loss and formal performance remain OPEN. See [record](migration-rollout-runtime-map-overlap-20261205.md).

2026-12-05 `a4f736b4` closes a scoped seed retry integrity gap: all-present initializing member directories are revalidated against the current CPFSAIM1 artifact payload SHA before idempotent success. The image-A→image-B regression returns `ErrMigrationMismatch` and preserves member/inventory bytes; normal/race focused tests plus full normal/vet/pure-build gates pass. This does not implement WAL/native conversion, serving activation, operator drain/fence, cross-host, power-loss or formal performance qualification. See [record](hashicorp-seed-idempotent-image-binding-20261205.md).

2026-12-05 `aadd0e6f` removes duplicate RPC frame-size admission after a conservative `MaxUint64` sequence/full-signature preflight is attached to queued frames. The writer still signs with the real sequence and performs its existing final write/limit path for unvalidated frames; boundary regression, fs/cluster normal/race and a 0-allocation microbenchmark pass (about 450→225 ns for duplicate versus one admission). This is a local CPU optimization, not an end-to-end Multi-Writer throughput qualification; quorum/Sync/RF3, cross-host and power-loss scope is unchanged. See [record](rpc-frame-size-admission-reuse-20261205.md).

After the RPC source commit, real same-host product veth/netns regressions passed: Auth HashiCorp+weighted normal/race 9.155s/10.032s and Meta HashiCorp three-Meta/three-Data normal/race 15.663s/17.701s, with roots under disk4. They confirm process-level compatibility of the changed path only; no cross-host, power-loss or formal performance claim follows.

Authority's three-gate HashiCorp veth/netns suite also passed after the source commit (normal 26.473s, race 23.348s, disk4-only), covering majority isolation, fenced leader kill and read admission. This remains same-host evidence.
2026-12-05 Auth product netns negative controls now prove more than an error response: after isolating both followers, the rejected mutation leaves `Last/Committed/Applied/HeadHash` exactly unchanged after network restoration. Combined HashiCorp/weighted real-process normal/race passed 6.568s/10.130s on disk4. This remains same-host evidence and does not close operator fencing, WAL/native conversion, cross-host, power-loss or formal performance.
2026-12-06 增量：Auth product netns fixture 已接入既有 empty-cut migration/root-set executor，在三进程启动前为每个 Authority root 发布 canonical migration + target manifest；纯 Go product ELF 的选主、veth 多数派丢失/恢复、stale writer、重启追赶和 authenticated target-stop 实测通过（disk4）。这只闭合 fixture 的 engine-open/target-stop 组装，不闭合 Stop→batch inventory、owner hold/quarantine/End、weighted WAL/native conversion、跨机或掉电。见 `docs/hashicorp-auth-netns-manifest-assembly-20261206.md`。
2026-12-06 增量：Auth product ELF 现完成三成员 authenticated Stop→batch inventory：逐成员 stopped marker 全部到齐后，只做一次显式 state-map Inspect+SHA，再把同一 digest 写入三份 completion；normal/race 均在 disk4 通过。该证据限同宿主、empty-cut 和本地状态检查，不闭合 started-rollback 的 Authority hold/owner drain/quarantine/End、Meta 接线、weighted WAL/native conversion、跨机或掉电。见 `docs/hashicorp-auth-netns-batch-inventory-20261206.md`。
2026-12-06 增量：Meta product netns fixture 现通过既有 empty-cut migration/root-set executor 发布每个 Authority root 的 canonical migration + target manifest；三 Meta+三 Data product ELF normal/race 实测完成选主、veth 多数派丢失/恢复、stale writer 拒绝、重启追赶、native admission、authenticated target-stop，并在全员 stopped 后以一次 Inspect+SHA 发布三份共享 digest completion。该步仍不闭合 started-rollback Authority hold/owner drain/quarantine/End、weighted WAL/native conversion、跨机或掉电。见 `docs/hashicorp-meta-netns-batch-inventory-20261206.md`。
2026-12-06 增量：Meta product ELF 现完成三成员 authenticated Stop→batch inventory：显式 Authority roots 先完成 migration/target staging，逐成员 stopped marker 全部到齐后只做一次 state Inspect+SHA，再把同一 digest 写入三份 completion；normal/race 的三Meta+三Data netns 实测通过。范围限同宿主、empty-cut、本地状态检查，不闭合 owner drain/Authority hold/End/quarantine、weighted WAL/native conversion、跨机或掉电。见 `docs/hashicorp-meta-netns-batch-inventory-20261206.md`。
2026-12-07 Scoped implementation update: started-rollback CLI owner-proof wiring now calls authenticated Authority `operation.proof` per attempt, requires explicit service/evidence/identity/incarnation, and retains exact callback evidence plus canonical owner envelope. This is a fail-closed assembly boundary only; full owner/target lifecycle, End/quarantine, cross-host, power-loss and formal performance remain unqualified. See [record](migration-rollout-cli-owner-proof-live-20261207.md).
2026-12-07 Source commit `ce2a05ca` network evidence: rebuilt ELF SHA-256 `98f69dfd...` passed Meta HashiCorp veth/iptables and Auth product netns normal/race gates on disk4 after census fixes. This remains same-host evidence only; cross-host, power-loss, complete rollback and formal performance remain open. See [record](current-head-netns-census-ce2a05ca-20261207.md).
2026-12-07 Scoped CLI hardening: started-rollback required-input diagnostics use explicit order rather than map iteration. This does not add owner/target lifecycle, cross-host, power-loss or formal performance evidence. See [record](migration-rollout-cli-validation-order-20261207.md).
2026-12-07 Scoped optimization: HashiCorp target inventory avoids repeated static member configuration hashing while retaining per-member read-only validation. No formal performance, WAL conversion, cross-host or power-loss claim follows. See [record](hashicorp-state-inventory-static-digest-20261207.md).
