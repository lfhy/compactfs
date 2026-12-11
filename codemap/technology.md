2026-12-11 Membership plan installation is authorization, not a claim that the Raft configuration has already changed. The secure transport therefore keeps only the immediate removed predecessor from the live plan until `RemoveServer` commits; the temporary table is not persisted and restart enforces the successor set. Leadership transfer is a submitted, non-cancellable handoff observed under a bounded local deadline; target leadership, not an RPC return code, is the success condition. See [record](../docs/hashicorp-membership-transition-transfer-20261211.md).
2026-12-11 Source quorum is an operator-side read over the existing `authority.serving_drain.status_quorum` barrier, not a new consensus protocol. Credentials remain process-local and are excluded from serialized rollout state; production policy fails closed if the callback is omitted. Active drain records are returned but do not invalidate source readiness because a planned cutover may already have drained a member. See [record](../docs/migration-rollout-source-quorum-preflight-20261211.md).


2026-12-11 Migration rollout reuses the production TLS local-material checks before source cutting: every target member must have a CA-backed key pair, a current leaf chain, a SAN covering its configured TLS server name, both server/client EKUs and an exact local pin. Address/loopback policy remains the separate opt-in production gate. See [record](../docs/migration-rollout-target-tls-20261211.md).
2026-12-11 The opt-in HashiCorp production TLS preflight extends the existing address gate with local crypto material only: CA PEM, certificate/key parse, leaf chain, server-name SAN, server/client EKU and exact leaf SHA-256 pin match from the effective plan. It runs before listeners/Authority state. DNS resolution, peer chains, reachability, KMS/HSM and rotation remain outside the gate. See [record](../docs/hashicorp-production-tls-preflight-20261211.md).
2026-12-11 Optional FUSE mount profiling uses a new standard-library-only `utils/pprofserver` listener with explicit runtime routes, loopback normalization, admission stop and handler join. `cmd/mount` starts it after storage open and before kernel mount; `cmd/storage` owns `mount.pprof_*`. The benchmark emits the mount locator only after `os.path.ismount`, and the profile wrapper captures it separately in manifest v3. Profiling is diagnostic only and does not alter storage or consensus semantics. See [record](../docs/writepath-mount-pprof-tooling-20261211.md).

2026-12-11 The opt-in HashiCorp production address preflight uses only `net`, `net/netip`, `net/url`, and the already loaded canonical membership plan. `localhost`/loopback, unspecified, link-local/multicast, scoped and malformed service or transport addresses fail before listener/Authority creation. No name resolution is performed, so no network topologies or cross-host property is inferred. See [record](../docs/hashicorp-production-preflight-20261211.md).
2026-12-10 HashiCorp consensus override performs a read-only plan/bootstrap preflight before listener or Authority publication. `utils/hashicorpraft.ValidateMembershipPlanForBootstrap` exposes the existing canonical plan cluster/group/bootstrap-digest/local-advertise/join validation; `cmd/cluster` additionally requires `join_existing` to carry a plan and plan mode to carry its explicit static bootstrap set. The Raft configuration log remains membership truth, and no plan or engine state is written. See [record](../docs/authority-hashicorp-bootstrap-preflight-20261210.md).
2026-12-10 HashiCorp Authority root-set resume: `PrepareHashiCorpAuthorityRootSet` accepts exact, canonical destination roots and deterministic staging roots left by an interrupted product prepare. It first locks and rereads the stopped weighted source, rejects destination/staging ambiguity and source/target drift, then publishes only missing members. Current-call artifacts stay quarantine-safe; adopted evidence is never deleted. A real 128-member product CLI SIGKILL at 5 roots resumed to 128/128 in 1.46s with unchanged source bytes. Publication remains per-directory, not cross-directory atomic; cross-host, power loss and serving conversion remain OPEN. See [record](../docs/hashicorp-authority-root-set-resume-20261210.md).
HashiCorp leader decommission uses upstream `LeadershipTransferToServer`, not a local membership special case. The wrapper validates the target against the live membership plan and waits for the actual reported leader to change; the successor plan is installed on survivors before its elected leader commits `RemoveServer`. Production Meta/Auth defaults remain weighted. See [record](../docs/hashicorp-live-leader-transfer-20261210.md).
2026-12-09 HashiCorp runtime certificate rotation uses the existing mTLS transport and membership-plan v2: the admin sends a bounded PEM leaf/key over authenticated control RPC, Node atomically swaps the single leaf+hello snapshot, and the CLI checks the returned fingerprint. Replacement leaves must chain to the same RootCAs; plan digest and old+new pin window remain authoritative. No authority journal, Raft wire, snapshot or volume-format change. See [record](../docs/hashicorp-certificate-rotation-operations-20261209.md).

2026-12-09 RAID/EC 双成员真实 dm EIO 四布局：`TestArrayRebuildTwoDeviceEIOFailsClosedAndResumes` 覆盖 raid10、raid50(6,group3)、raid60(8,group4)、ec(k4,m2)，每布局两个独立 loop+dm+ext4 成员依次切 `error`。raid10 `[0,1]` 与 raid50 `[0,1,2]` 读不可用，raid60 `[0,1,2,3]` 由两个 parity 重建读回，EC 从剩余四成员读回；失效组与 EC 全组写 fail closed 零 record，完整组写成功；恢复后同 sidecar `complete/Failed=0`（28/28 raid10/raid50/raid60、24/24 EC），payload/record 全一致。`-count=1` 3.068s、`-count=3` 9.250s、race 4.998s。仅同宿主块设备 EIO，非物理热插拔/短写/撕裂写/跨机/掉电/正式性能。见[记录](../docs/array-rebuild-dm-second-fault-20261209.md)。

2026-12-09 RAID/EC 重建期第二个真实 dm 成员 EIO：`TestArrayRebuildTwoDeviceEIOFailsClosedAndResumes` 在 raid10 与 ec(k4,m2) 上各建两个独立 loop+dm+ext4 成员（唯一 mapper/loop/mount，完整清理）。空替换成员已重建并写入若干对象后暂停，提交6个并发写；成员0切 `error`，首轮 `failed/Failed=1`、`cursor=chunks/dm2-seed-002`、`processed=3/18`；成员1再切 `error`，直接块设备读确认 `EIO`，sidecar 不变。双故障期间 raid10 `[0,1]` 读不可用、其余读回，EC 全读回；raid10 `[0,1]` 写 fail closed 零 record、`[4,5]` 写成功，EC 全写 fail closed。双 EIO 下再次重建必须失败；恢复两成员后同 sidecar `complete/Failed=0`（28/28、24/24），全部 payload/record 一致、重开一致。测试发现并修复 `rebuildInventory` 的 fail-open：整组无可枚举成员时不再缩小 `Total` 发布 complete，而是持久化 failed 并保留上一 cut；新增 Local-fault 回归。`-count=3` 4.881s、race 3.146s、backend 15.175s、全仓 test/vet/pure build PASS。仅同宿主块设备 EIO，非物理热插拔/短写/撕裂写/跨机/掉电/正式性能。见[记录](../docs/array-rebuild-dm-second-fault-20261209.md)。

2026-12-09 删除围栏不阻断 Meta activation identity bind：`activateMetaPlacementIdentity` 先用 generation-only `AdmitSweep` 完成 `BindAuthorityIdentity`，绑定成功后、打开 Files 前再安装完整 `generation.Admit`（含删除围栏）。此前 `b96c6ce8` 让身份绑定走完整发布门禁；启动时 leader 的 online GC 持有围栏并阻塞 Data inventory，其余 Meta 激活持续 `EBUSY: deletion fence is active`，Data 无法注册，真实三进程门禁在 Data `/healthz` 20s 超时。新增 `TestMetaPlacementActivationBindsDuringDeletionFence`；真实三进程 `-count=3` PASS 4.05/3.64/3.14s（10.854s），同 fence 三进程可见、发布 EBUSY、leader SIGKILL/replacement、精确 end、写入恢复与 crash orphan `Deleted=3`。围栏仍拒绝 direct publish/mapping commit/create-with-lease/placement index 发布；跨机、掉电、24h、正式性能 OPEN。见[记录](../docs/deletion-fence-meta-activation-bind-20261209.md)。

2026-12-09 在线 GC 删除 crash 孤儿：同一三进程 timeline 让真实子进程 publish-before-commit 后 SIGKILL；崩溃后与 operator end 后都断言孤儿 object+descriptor 在 Data 根存在（held sweep 与改选未删）；operator end 后 replacement 上再跑真实 GC，自身 begin/end 围栏并 `Deleted=3`（孤儿 + 两次 EBUSY 尝试的 RF3 object），三根孤儿消失、committed 文件全部读回、sweep 后新写成功。Data `ProtectedUntil` 窗口仍是唯一 in-flight 保护。`-count=3` 3.56/2.92/3.14s，race 4.196s。见[记录](../docs/deletion-fence-three-process-20261209.md)。

2026-12-09 围栏跨 leader 改选：three-process 测试在 held fence 上 SIGSTOP 持有 sweep 的 leader，两 voter 选出更高 term 的 replacement；replacement 读到同一 fence、发布 EBUSY；旧 leader SIGCONT 后追平、断言非 leader 并保留围栏，其 GC End 得到硬 `ErrNotLeader` 不会清除；operator 经 replacement 精确 end 后三进程 `fence:null`、写入恢复。`-count=3` 3.47/3.25/3.25s。孤儿 RF3 sweep、跨机、掉电、24h 与正式性能 OPEN。见[记录](../docs/deletion-fence-three-process-20261209.md)。

2026-12-09 删除围栏 End 分类与关停：`EndDeletionFence` 把角色丢失映射为 `ErrNotLeader`、未激活为 `ErrNotReady`，只有 `Pending`/applied cut 不一致才是可重试的 `ErrUnstableCut`；GC 收尾只重试后者。修复前 leader 丢失会把 `ErrNotReady` 重试到 30s cleanup deadline，SIGQUIT 显示 `RPCServer.Close`←`files.Server.Close`←`Authority.Close` 被 GC handler 阻塞，SIGTERM 10s 不退出。两节点 follower、三 voter TCP 与三进程关停测试通过；三进程生命周期由 13s+cleanup error 变为 3.2–3.5s PASS。见[记录](../docs/deletion-fence-end-classification-20261209.md)。

2026-12-09 删除围栏三进程证据：真实产品 ELF 三 weighted Meta + 三 RF3 Data 经自有 relay；写 baseline 后 `SIGSTOP` 一个 Data 卡住 online-GC sweep，使 leader 的复制围栏保持 apply；三个 Meta 的 `deletion_fence.status` 返回同一 id/epoch，新 `direct` create `EBUSY` 不提交；`SIGCONT` 后 GC 完成、精确 End，三进程 `fence:null`，写入恢复。`-count=3` 1.44/1.30/1.49s，race 2.792s；同宿主多进程，fence 期间 leader 隔离/改选、孤儿 RF3 sweep、跨机与掉电 OPEN。见[记录](../docs/deletion-fence-three-process-20261209.md)。

2026-12-09 在线 GC 启动门禁打开：`server meta --maintenance-gc` 不再无条件拒绝；`openNamespaceServices` 用 `replicatedDeletionFenceAvailable`（非空 scope 且 Authority 非 nil）在缺失时启动失败，GC Freeze 用同一判定，运行期 nil Authority 仍 fail closed。发布门禁、Lease/Fencing、RF3、Sync、确认边界不变；三进程分区/leader 隔离与孤儿 sweep 仍 OPEN。见[记录](../docs/online-gc-startup-fence-gate-20261209.md)。

2026-12-09 删除围栏 operator 恢复：新增认证 admin RPC `authority.deletion_fence.status` 与 `authority.deletion_fence.end`（精确 id+epoch，无“清除任意活动围栏”、无 TTL），并由 `compactfs server deletion-fence status|end` 暴露。`EndDeletionFence` 在持有 Authority gate 时先检查已应用身份：错 id/epoch 在提案前返回 conflict，不会进入 Raft 日志；旧实现让错配 end 进入 apply 并导致 weighted 节点以 `metadata commit outcome is indeterminate` 关闭。真实单节点 weighted RPC 与真实 CLI 覆盖非 admin、严格 JSON、错配不变更、精确清除 `fence:null`、幂等重放与无 Authority fail closed；`--maintenance-gc` 仍关闭，三进程分区、孤儿 sweep、跨机与掉电 OPEN。见[记录](../docs/deletion-fence-operator-recovery-20261209.md)。

2026-12-09 GC Freeze 接入复制删除围栏 (W4a)：`Store.GC` 的 Freeze 先 `BeginDeletionFence`，再本地 `Files.Quiesce` 执行 roots/sweep，最后精确 `EndDeletionFence`。End 在任何 sweep/quiesce 结果后都执行，使用独立有界 context，只重试不稳 cut 的 `ErrNotReady`；最终失败报告围栏仍 active、需 operator 显式清除。无 Authority scope 的旧 Meta 路径 fail closed。`--maintenance-gc` 仍关闭，三进程分区与 operator 命令 OPEN。见[记录](../docs/deletion-fence-gc-freeze-20261209.md)。

2026-12-09 删除围栏提交点门禁 (W3)：`metaServiceGeneration.Admit` 在 Authority Transact prepare 内读取复制围栏并返回确定 EBUSY；`Begin`/`End` 持有 Authority gate 保证在途 prepare 先于 begin；placement 索引发布经 `Store.SetAdmission` 在同一 prepare 内被拒，GC prune 使用 generation-only `SetSweepAdmission`（缺失 fail closed）。`Gate` 健康检查不读围栏。真实单节点 weighted Authority 阻塞 prepare 证明顺序、拒绝、精确 end 恢复；三进程分区、`Store.GC` 接线与 `--maintenance-gc` 仍 OPEN。见[记录](../docs/deletion-fence-publication-gate-20261209.md)。

2026-12-09 删除围栏进入快照：CPFSAIM1 v4 / CPFSAUS1 v5 可选携带 `deletion_fence`，旧版本可读且禁止该字段；`InstallSnapshotBase`、`RestoreLocalSnapshot`、HashiCorp equal-index 与 `replaceRaftCut` 在同一持久事务写围栏，恢复不清除本地活动围栏、冲突 fail closed。W3 已接入准入；GC 接线仍未打开。见[记录](../docs/authority-deletion-fence-control-20261209.md)。

2026-12-09 Authority 新增 replication-only 删除围栏控制记录 `compactfs-authority-deletion-fence` v1：`begin`/`end` 不消耗应用 sequence，weighted batch 与 HashiCorp FSM 在同一 Apply 校验并持久化 engine/index/term/payload 摘要，epoch 单调、重放幂等、错配 fail closed；活动围栏下 `captureAppliedImage` 拒绝快照，直到 CPFSAIM1/CPFSAUS1 带版本化围栏字段。准入、GC 接线与 `--maintenance-gc` 仍未打开。见[记录](../docs/authority-deletion-fence-control-20261209.md)。

2026-12-07 HashiCorp started-rollback runtime exposes explicit ParallelStop/ParallelComplete switches. Both are bounded at four workers and preserve the target-owned stopped-marker and shared-inventory durability boundaries; no global lock or TTL is used.

2026-12-07 The weighted backup/restore fixture uses product HTTP health and Authority status as a startup barrier: all Data leases must be live, then one Meta leader term remains stable for 50ms before the first mutation. This is test orchestration, not a distributed lock or performance result. See [record](../docs/raft-backup-readiness-20261207.md).

2026-12-07 `registerNode` continuous failures use one goroutine-local one-second diagnostic budget with suppressed-count reporting; successful lease ACK resets the window. The retry loop, seed order, heartbeat cadence, Authority gate and lease expiry remain unchanged. This is not an end-to-end throughput result. See [`docs/node-registration-retry-log-throttle-20261207.md`](../docs/node-registration-retry-log-throttle-20261207.md).

2026-12-05 whole-transition read recovery reuses the existing cluster RPC and HashiCorp Raft stack: fixed endpoint/request, explicit `CodeUnavailable` only, 32-attempt exponential backoff, and no new dependency or wire/volume/WAL format. Leader-window `LogsSHA256` may change only with equal Through/LogCount/Barriers increments and no application-history change. See [record](../docs/hashicorp-whole-transition-read-window-retry-20261205.md).

2026-12-04 使用既有channel gate的nonblocking select及sync.Mutex.TryLock检测本地争用；这不构成共识。原gate等待可由ctx取消，raw Apply.Lock不能；原网络quorum与持久化仍执行。 见[修复与实测](../docs/authority-migration-quiesce-lock-order-20261204.md)。

2026-12-04 source wrapper v1显式携带CPFSAIM1与membership v2；旧membership v1/manifest/fence/卷字节兼容。按输出及子记录严格限额，32MiB不是内存峰值。纯Go CLI走现有HMAC RPC，输出摘要不携原镜像。 见[实现与实测](../docs/weighted-source-capture-20261204.md)。

2026-12-04 RWMutex writer preference makes recursive RLock unsafe while a writer waits. Files proof now uses a unique immutable per-callback scope and final identity/state recheck; original locking/Sync remains. See [record](../docs/files-quiesce-proof-writer-lock-20261204.md).

2026-12-04 Linux actual coordinator test uses private stdin + close-on-exec extra FD, exact SIGKILL WaitStatus, one Wait owner and joined result reader. Unexpected cleanup uses SIGTERM cancellation before bounded forced cleanup, which must report failure; no process-group product kill. 见[record](../docs/hashicorp-coordinator-process-recovery-20261204.md)。

2026-12-04 state8/proof5 is explicit coordination metadata, preserving old1..7/proof2..4 and volume format. Same-file bounded verification, no-replace publication and exact file/parent Sync repair handle local publication failures; this is not a distributed mutex or multi-directory transaction. 见[record](../docs/hashicorp-rollout-initialization-transition-20261204.md)。

2026-12-04 activation intent采用独立v1 canonical JSON、自SHA与原工件字节，completed raw SHA另于排除CreatedAt的semantic SHA；64MiB aggregate覆盖source payload、raw工件、路径及最终JSON。source payload/凭据不写intent，offline codec不认证外部fence或授serving；旧卷/WAL/snapshot格式不变。 见[实现与实测记录](../docs/hashicorp-activation-transition-intent-20261204.md)。

2026-12-04 whole collector复用当前Go1.25模块、cluster RPC与HashiCorp Raft，无新依赖或卷/WAL/snapshot格式。ProofSet为新显式v1，selfSHA/CRC与离线验证不提供来源认证；quorum/native Sync/RF3/Lease/Fencing保持原边界。 见[实现与实测记录](../docs/hashicorp-whole-initialization-transition-20261204.md)。

2026-12-04 新增局部原文件证据使用 SHA256(relative snapshots/<ID>/<file> + NUL + raw bytes)，复用原 charged reads；旧 ObserveDurableState digest 不变。摘要不是签名，原 source/seed 库存和可信 RPC 全员消费仍需独立绑定，未改变引擎/格式/Sync。 见[实现与真实验证](../docs/hashicorp-initialization-transition-capture-20261204.md)。

2026-12-04 seed-history复用真实HashiCorp持久Barrier、静态mTLS voter配置及owned raftstore/snapshot观察；LogSHA覆盖本地完整raft.Log含Extensions/AppendedAt，非跨成员共识digest或签名，不改retention/Sync。 见[实现与真实回归](../docs/hashicorp-seed-history-verification-20261204.md)。

2026-12-04 注册cohort不改依赖、卷/WAL/snapshot、RPC格式、同步或确认边界；使用原64有界调度器和真实LeaderBarrier，无TTL/成功缓存/linger。固定screen允许C1≤1.15parent且实测一轮1.121565，故不能声称全并发均加速。 见[实现与固定A/B记录](../docs/meta-registration-cohort-20261204.md)。

2026-12-04 不增加依赖，不改卷/WAL/native snapshot。新增两份 canonical bounded local record schema1；activation hold 仍2且 serving protocol2显式；rollout7，capture/member response2，effects wrapper/request/Owner仍1，旧响应字节及严格计数兼容。SHA仅绑定字节，不是签名或分布式权限。 见[实现与实测记录](../docs/hashicorp-serving-authorization-history-20261204.md)。

2026-12-04 Go/module依赖与卷/WAL/snapshot版本不变；member证据v1/LocalOnly以SHA绑定返回簿记而非签名。真实mTLS多进程Meta/Auth为同宿主机制证据，Meta仅owned Data心跳暂停时取得完整frontier；不作跨机/掉电/吞吐结论。 见[接口与实测记录](../docs/hashicorp-member-state-capture-20261204.md)。

2026-12-03 Durable observation uses the existing FileSnapshotStore publisher and an owned os.Root descriptor, bounded regular-file reads with inode/size/modtime rechecks, original CRC64/envelope/image digests and exact static config. Shared raw caps remain65536 records/64MiB; JSON names require valid UTF-8. SHA is an observation digest, not provenance/signature. CPFSAIM1/Raft/volume formats, dependencies and Sync stay unchanged. See [record](../docs/hashicorp-durable-state-verification-20261203.md).

2026-12-03 Online source/journal budgets are mandatory≤65536 records/64MiB and precede decode/copy; native scratch retains existing owner limits. Namespace/placement use full logical fingerprints of reconstructed DBs, Auth uses exact keysets/full typed fixed-schema records to tolerate Gob serialization differences, and writerlease compares complete ordered state including absolute deadlines. SHA binds source/tail/result bytes and is not a native semantic fingerprint or signature; formats and durability boundaries are unchanged. See [record](../docs/hashicorp-online-native-verification-20261203.md).

2026-12-03 Cold replay keeps the existing HashiCorp Raft/bbolt and original native formats. Store.RangeLogs uses mandatory≤65536records/64MiB selected-interval bounds; Authority validates the full journal under its existing1GiB snapshot bound. Auth complete logical comparison decodes every fixed-schema Gob record because process-global Gob type IDs/map order are not stable physical fingerprints; original snapshot and command SHA bindings remain. Full source verification is tracked in the [record](../docs/hashicorp-native-cold-replay-20261203.md).

Linux three-member seed and first-start process regressions now publish and validate each top-level member root with `PrepareHashiCorpAuthorityRootSet` before `PrepareHashiCorpAuthoritySeed`; the seed writes only the child HashiCorp state. This removes hand-written per-member migration/target evidence from the real process path without claiming weighted-WAL/native conversion, cross-directory atomicity, operator fencing, cross-host or power-loss qualification.

2026-11-29 `authority.PrepareHashiCorpAuthoritySeed` 先读取与 manifest 绑定的 source durable `MigrationFence`，再复用 `utils/hashicorpraft.PrepareFreshStaticSnapshot` 为多成员生成目标 fresh state，并以 `HashiCorpAuthoritySeedInventory` 区分 initializing 与已完成 serving inventory；Linux 目录发布使用 `renameat2(RENAME_NOREPLACE)`，inventory 使用原子 no-replace，目录 fsync 和 quarantine 保留失败字节。该 API 是 snapshot baseline seed，不是 weighted WAL/native 转换。

HashiCorp `SecureTransport.Validate` 将本地叶证书 fingerprint 与全部静态 voter pin 一起做唯一性检查；任何成员复用本地证书都会 fail closed，避免证书持有者冒充另一 NodeID。该修复不改变 TLS hello、quorum、WAL 或线格式。

2026-11-27 post-commit proof只是一项本地内存能力，无新依赖、wire、卷版本、CLI/TOML或持久状态；不缓存leader lease。只以同高层操作先前成功proposal为线性化基础，完整cut比较不能单独证明远端无leader。root1368递归Go/module与产品一致，AB生产718输入/实际ELF一致；源码最多9→8读quorum不代表每op命中或吞吐收益。见[实测](../docs/postcommit-quorum-proof-20261127.md)。

2026-11-26 Hashi Raft v1.8.0的AppliedIndex是派发水位，不能替代native完成。Authority针对已激活同代严格backlog分离生命周期Ready，Node.Ready及业务完整前缀准入保持；129真实barriers/120ms回归与netns证据见[记录](../docs/hashicorp-dispatch-readiness-20261126.md)。

基准 `configuration.meta` 的 weight 与 election priority 来源为初始化器生成的 consensus.members，不使用意图常量。oldcmp 的协调器与独立 verifier 固定校验实际等权/优先级；新增 priority 字段为必需，历史误报明确拒绝。见[修复、真实 smoke 与历史勘误](../docs/benchmark-topology-reporting-20261126.md)。

# 技术选型

HashiCorp migration rollout uses canonical target manifest/inventory files plus a bounded canonical
NodeID→state-directory map. The offline preflight rehashes each already materialized member and persists the
target migration ID/digest in rollout state; it never imports or starts WAL and does not provide cross-host or
power-loss qualification. See [rollout target preflight](../docs/authority-rollout-target-preflight-20261125.md).

The explicit HashiCorp state transfer wrapper composes canonical source inventory validation, per-member staging,
NOREPLACE destination-inventory publication, and retryable quarantine rollback. It intentionally leaves the
Authority DB executor and WAL/native import paths separate because member renames are not one cross-directory
transaction. See [state transfer](../docs/authority-hashicorp-state-transfer-20261125.md).

`cpfs server migration-target-state transfer|rollback` is the operator-facing offline entry point for that
wrapper. It reuses the bounded canonical directory-map loader and prints only transfer/rollback result metadata;
it does not start Raft, stop services, fence writers, or claim cross-host/power-loss migration qualification. See
[target-state transfer CLI](../docs/authority-hashicorp-state-transfer-cli-20261125.md).

The durable rollout can also run the same wrapper directly when source inventory/map fields are present: after the
persisted `starting` intent and the external stop/fence, it materializes and revalidates all target members before
starting the target, and rollback quarantines those members before other prepared directories. Idempotent retries use
the existing inventory, while the source inventory SHA-256 is bound to durable rollout state; this remains per-directory
staging with no WAL/native conversion or cross-directory transaction.

集群 WebSocket RPC 的常见帧大小预检在 `fitsFrame` 中使用无分配精确计数，
避免已签名请求/响应入队前重复 `encoding/json.Marshal`；特殊转义字段和非法
RawMessage 使用标准库回退。最终发送仍保留标准 marshal、HMAC、序号和消息上限，
微基准不代表端到端性能资格。

这里记录当前实现及其取舍，版本来自 [go.mod](../go.mod)，变更依赖时同步维护。
端到端性能取决于数据、同步边界和缓存，具体数字引用 `docs/` 原始报告。

Authority 应用 FSM 的已提交 command 使用两阶段本机持久化：`storeCommittedEntry` 把 journal entry/decision 与 `Committed/Pending` 合并写入一次 bbolt transaction，native Apply 成功后第二次 transaction 推进 Applied/domain watermark；失败重开按相同 hash/decision 重放。该路径只省一次 Authority fsync，Raft WAL quorum、业务数据库和 RF3 等确认边界保持不变，见 [Authority committed apply transaction](../docs/authority-apply-transaction-20261124.md)。

## 运行时、协议与配置

| 选择 | 当前版本/实现 | 原因与边界 |
| --- | --- | --- |
| Go | `go 1.25` | 公开包复用、单进程/独立 worker；产品保持 CGO_ENABLED=0 |
| FUSE | `github.com/hanwen/go-fuse/v2 v2.12.1` | 纯 Go 协议适配、并发 direct I/O 和 Linux splice；只留在导出/组装层；快照包含 RawConn poller、inode 小组插入排序、READDIRPLUS 重复 identity registration 跳写、权威 `Nlink==1` 普通文件新 child 首登记跳过 stable-attribute map、已有 child 通过 `RegisterLookupExisting` 在一次 parent/child 锁组中复核 dentry 后直接增加 lookup 引用、compactfs 的 24 项 `RegisterLookupExistingBatch` 窗口及已解析父节点登记路径；批次 miss 回退普通 Lookup，lookup/FORGET 由 bridge 维护；[批处理验证](../docs/metadata-fuse-existing-batch-validation-20261116.md)、[scratch 验证](../docs/metadata-fuse-batch-scratch-validation-20261116.md)、[单链接验证](../docs/metadata-readdirplus-single-link-validation-20261115.md)、[登记验证](../docs/metadata-gofuse-registration-validation-20261115.md)、[已有 child 选择验证](../docs/metadata-readdir-existing-child-registration-fastpath-validation-20261115.md)、[直接 bridge 验证](../docs/metadata-existing-child-bridge-registration-validation-20261115.md)、[父节点验证](../docs/metadata-known-parent-lookup-validation-20261115.md)；[官方候选实测](../docs/metadata-gofuse-validation-20261113.md)、[多FD原型](../docs/metadata-fuse-clone-validation-20261113.md)与[双FD netpoll](../docs/metadata-fuse-clone-netpoll-validation-20261114.md)均未达到迁移门槛 |
| NBD | `export/blk` 自实现 | Unix/TCP、多连接、FLUSH/FUA/TRIM/WRITE_ZEROES；Linux ioctl 挂接，无 nbd-client 依赖 |
| 应用内文件系统 | `github.com/spf13/afero v1.9.5`，`export/afero` 自有适配 | 直接依赖保持既有版本，复用 core；Fs/File 兼容及 NewIOFS 桥接，不需要挂载 |
| 配置与参数 | `github.com/lfhy/flag v1.1.3` | 顶级 conf 统一 TOML/CLI 原语，各命令包复用；原生 ConfigFiles 提供服务分层配置，默认 ~/.compactfs/config.toml |
| 成熟 Raft 适配 | `github.com/hashicorp/raft v1.8.0` + `utils/raftstore` + `utils/hashicorpraft` | 纯 Go bbolt LogStore/StableStore、`hashicorp-raft-v1` 持久身份、静态 voter 和带校验 envelope 的快照，可选 mutual-TLS `SecureTransport`（成员证书钉住 + cluster/group/generation/epoch hello 绑定）；由 Authority 的显式 API 接入既有 FSM，真实三子进程 SIGKILL、TLS 三进程选主/恢复和同 CA 非成员入侵拒绝已通过。生产 Meta/Auth 接受显式 cluster JSON engine/members/TLS pin 并选择 HashiCorp 启动路径，默认仍 weighted；不读取或迁移 weighted journal，也不提供动态成员、证书轮换或离线迁移保证 |
| 系统接口 | `golang.org/x/sys v0.30.0`、标准库 | Linux mmap、FD 传递与设备接口；平台差异通过 build constraints 隔离 |
| worker 通信 | 标准库 HTTP over Unix socket，协议版本 1 | 常驻进程、能力协商和有界二进制 body；Linux 可选 SCM_RIGHTS FD 输入/输出 |
| 运行诊断 | `fs/stat`，标准库 HTTP/pprof over Unix socket | 显式借用 core 的统计、日志与同步；保留0600 socket和原定位算法，服务关闭后join请求才释放引擎 |

worker 是可单独替换的算法进程。进程并发与 GOMAXPROCS 可以独立配置；文件系统不需要
为算法单流调整整个 daemon 的调度。HTTP 编解码 body 与可选 FD 能力由协议协商，
不能把局部 mmap/splice 优化描述成所有路径端到端零复制。

受控 go-fuse 快照还修正 Linux direct mount 的 `noatime/atime` VFS flags 翻译，避免 SDK strict 挂载将 `noatime` 误传 filesystem data 而 EINVAL。选项顺序、未知选项、显式 flags 和默认权限语义保持；普通 FUSE 的真实原失败及普通/race 权限探针见[标准通知验证](../docs/metadata-fuse-standard-entry-validation-20261117.md)，不计为吞吐改善。

Linux direct mount 另支持显式选择兼容的字符设备和 filesystem type。compactfs 的 `--fuse-kernel=cpfs` 通过 `/dev/cpfs` 与 `cpfs` 类型使用外部构建的可选内核模块；默认 `fuse` 仍使用 `/dev/fuse` 和 `fuse.<Name>`，二者可同时加载。该入口只替换 FUSE transport，不改变 FUSE wire、core 语义或持久确认边界；当前 cpfs 模块的真实加载、共存和挂载记录见[内核传输验证](../docs/metadata-fuse-cpfs-kernel-validation-20261117.md)。

独占 FUSE 的 GETATTR 继续使用共享 clock、generic 域和固定 256 槽协议 NodeID stripe。Mount 只对自己组装的具体 `*core.FileSystem` + 标准 `NewNodeFS` 显式交接 RENAME 属性区间；flags=0、同父、权威单链接普通文件、source bridge/core/cache 身份一致、无缓存目标且 core 确认目标缺失时，Node 只标记 parent/source，其余情形 generic 回退。两次只读 Lookup 和额外短锁有成本，不能仅按失效域变小预告吞吐收益。[本轮验证](../docs/metadata-rename-getattr-scope-validation-20261117.md)单列真实挂载资格、失败和性能结论。

该选择保留原独占 writer 契约、通知前的属性域 begin、完整 parent/source prefence，以及 raw 全局 epoch/active 跨过 bridge `MvChild`/`ExchangeChild` 的 Lookup/PLUS 保护。fork 只提供初始化后不变的 `Inode.NodeID()` 读取，不改 stable inode，不 pin lookup/identity 或延长 FORGET。未增加依赖、公共 core/CLI/TOML 选项、跨导出缓存协议或持久确认；Afero/blk、默认 FUSE 和可选 cpfs transport 继续各自原策略。

## 编码、解码与 FPGA

| 算法/能力 | 实现来源 | 选型说明 |
| --- | --- | --- |
| raw/none | 自有 encoder/decoder | 保存原始内容，用于无压缩与压缩收益不足回退 |
| CPU gzip 编码 | Go 标准库 compress/gzip | 标准 gzip 输出；状态池有界，默认命令级别 1 |
| gzip 解码 | 自有固定 Huffman 快速路径；`github.com/klauspost/compress v1.20.1` 通用解码 | 固定/stored 完整块可走快速路径；动态/混合/大块等走通用路径，保留标准格式兼容 |
| LZ4 | `github.com/pierrec/lz4/v4 v4.1.22` | 纯 Go、带校验独立块帧，偏重低 CPU 开销 |
| Zstd | `github.com/klauspost/compress v1.20.1` | 纯 Go 标准帧，可通过 level 在吞吐与比例间选择 |
| MinLZ | `github.com/minio/minlz v1.2.3` | 带校验独立流，状态池有界，可与其他算法对照 |
| FPGA 基础 SDK | `github.com/lfhy/fpga-gzip v0.0.2` | XDMA 用户态事务和适配；失败按策略回退对应 CPU 算法 |
| FPGA 多算法 | `fpga_multialgo` tag + 本地扩展 SDK | 必须匹配镜像/协议/核能力，用临时 modfile 验证，不改全局依赖 |
| 可压缩性预测 | 自有 predictor，默认 deflate 取样 | 默认 128 KiB 样本、0.94 比率阈值；逐 chunk 判断，跳过时保留原字节 |

gzip 固定码快速解码完整验证成员、ISIZE 与 CRC 后才输出；单次快速输出上限 16 MiB，
四个空闲输出槽最多保留 64 MiB。FPGA gzip 当前负责编码，解码仍由 CPU 完成。
实现与测量见[gzip 解码报告](../docs/gzip-decode-20261102.md)。

## 内容寻址、元数据与对象

| 选择 | 当前实现 | 取舍与约束 |
| --- | --- | --- |
| 内容哈希 | `github.com/zeebo/xxh3 v1.1.0` 的 XXH3-128 | 高吞吐非密码学哈希，32 字符小写十六进制，针对原始内容计算 |
| 分块 | raw 窗口默认 FUSE 4 MiB、blk 64 KiB；backend 可选 fixed/FastCDC | CDC 使用跳过 min、归一化 Gear 切分，默认 min/avg/max 约窗口的 1/32、1/8、1/2；边界限定窗口，保持随机写放大有界 |
| 卷格式 | `fs/format` v2 二进制标记，metadata schema v8、codec registry v3，元数据事务校验和原子发布 | 固定 raw 窗口、chunking/CDC 参数、哈希、格式与 codec 注册表版本；实际压缩格式逐 chunk 记录，未知值显式拒绝 |
| 对象键 | chunks/xxh3-128/ab/cd/hash | 分片目录，raw/压缩共用原始内容标识，Ref.Codec 记录实际表示 |
| 引用校验 | chunk.ValidateHash + codec/manifest 校验 | 元数据历史直接校验 digest，普通叶子不构造路径/叶子副本；CDC 完整校验，格式与校验和不变 |
| 元数据 | 自有 Engine + bbolt/Pebble/native（auto 新库默认 bbolt） | 统一事务键空间，bbolt B+tree / Pebble LSM / native AVL+WAL；inode、目录和 chunk 引用保持独立记录，不重写 JSON manifest；旧 `metadata.log` 不自动迁移 |
| 元数据写入 | 容量 512 的异步队列、单 writer、100 µs 收集窗口、每事务最多 256 条 | 命名空间在队列接收后发布，合并小事务避免每个 FUSE 操作承担一次引擎提交 |
| 默认元数据同步 | SyncInterval，50 ms；显式 Sync/文件 fsync 建立确认边界 | 队列尾部屏障等待此前事务再执行 `db.Sync`；`NoFreelistSync` 避免每次提交复制增长的 freelist，异步写失败毒化引擎 |
| backend | 自有 Backend，Local/Memory/Afero/S3/Array/Prefix | Afero 复用现有 v1.9.5 依赖，要求原子 Rename/Sync 与单实例写入；CLI 默认 Local，可选择 S3，支持条件 PUT、校验与分页，无远程元数据协调 |
| S3 SDK | AWS SDK Go v2：core v1.47.5、config v1.33.13、credentials v1.20.13、s3 v1.114.6；smithy-go v1.28.7 | 显式 AK/SK/token 或默认凭据链、SigV4、自定义 endpoint、S3 URI 与 auto/path/virtual 寻址；显式 Content-MD5 避免依赖可选 checksum trailer，单 PUT 上限 5 GiB，非 seek 输入落临时文件而非整对象内存 |
| 文件对象发布 | 原子发布 + 可选 FileImporter/ImmutablePutter | 同盘硬链接复用不可变 inode，跨盘/不支持时流式回退；共享源不可再修改 |

Local 在已有文件系统上执行文件与目录同步，独立 XFS 成员仍使用相同 Local/Array 对象路径，
不新增驱动或 cgo 依赖。已移除的 SPDK 实现与历史对照见[归档](../docs/spdk-archive.md)；
文件 AIO、原生聚合、相同 Array 叶和 FUSE 的历史测量范围不能混用。

单机Local/S3后端没有全局对象GC；集群Data提供需显式启用的有界GC，根包含全部空间当前/历史/备份与有效上传计划。元数据事务、raw clean淘汰和释放引用仍是不同机制。
活动元数据位于本地；CLI 默认启动、每 5 分钟和正常关闭时生成一致 bbolt 快照到 backend，每卷保留 7 份。快照中的 staged 数据上传后才发布，SHA-256 标识快照；显式 compact 回收空闲页，rebuild 校验备份和对象存在性后原子恢复。库用户用 MetadataBackup 显式开启；local fsync 不等待备份。

## 缓存和队列

远端 `files.Client` 可用共享 `option.MetadataCacheConfig` 缓存正属性/Lookup/目录页，nil默认严格。三类共用LRU条目/字节预算和TTL；认证WS长轮询消费Namespace RAM失效，绑定实例/authority epoch/连接代数，断连与RESET清空。显式缓存允许有界陈旧，不改变数据/fsync/多数派确认；[配置与限制](../docs/metadata-client-cache.md)。

RAID/EC 位于编码对象 backend 层，使用 `klauspost/reedsolomon v1.12.4`，无需 cgo。
对象条带与组内镜像/校验复用同一 Backend，superblock 固定布局；SHA-256 校验分片、提交记录及重建全文。在线 rebuild 以外部 `compactfs-array-rebuild-state` v1 记录游标、计数与错误，按可达成员记录并集逐个调用原 Repair；state dir 与成员命名空间分离，raid0 缺成员拒绝，失败停在最后成功游标。
可变对象写和 Repair/Delete 以主成员 parts 空间中的现有 ImmutablePutter 条件创建 per-object 锁，独立进程冲突返回 ErrArrayBusy；锁不进入逻辑枚举或提交格式，崩溃残留 fail-closed。

Array 的私有 spool 用共享池中固定 1 MiB CopyBuffer 逐段复制和计算原 SHA-256，输入只消费一次，错误删除与 Get Close 所有权不变；并发复制各自独占缓冲，不按对象大小驻留。可重读输入的双 SHA 方案未启用。
临时文件承接大对象，有界 stripe 不随备份体积增长；只有所有选定成员持久化成功才确认写入。详见 [backend 指导](../fs/backend/README.md)。

- 公共存储配置使用 fs/option.Config 与有类型的 With*，在 core.New 统一应用；Afero/FUSE/blk 和 CLI 复用，协议参数留在导出层，不新增转发包；运行时资源上限由组装方quiesce后调用core的显式SetResourceLimits调整，卷格式仍固定。
- raw NVMe writer 与后台压缩分阶段运行，默认 cache 数据预算的 80% 给 raw，20% 给编码对象缓存；脏数据 pin 到元数据确认后才解除。
- 解码 RAM 缓存默认 128 MiB、4 并发加载、4 块预取，支持关闭；回填 raw SSD 是可跳过的低优先级工作。
- Afero backend 可通过 AferoOptions 注入 fs/cache 或设置 CacheRoot/CacheBytes；复用有界磁盘缓存与完整流式发布，不使用无容量约束的 afero CacheOnReadFs。默认关闭，实例间不复用热对象；应用内 afero 导出继续由 core.Config 组装三类缓存。
- 进程内任务使用标准库有界池，后台上传保存磁盘任务描述并重试；不使用每次请求 fork 或无限输入缓冲。
- 复用原始缓冲、分片目录 FD 与合并目录同步降低分配和系统调用，但维持稀疏补零、目录持久化和取消语义。
- 同盘 hardlink 使 cache/backend 的逻辑用量与真实物理占用不同；quota 按文件逻辑长度限额。

验证使用 Go 测试/vet、必要的 race/fuzz，以及隔离工作目录下的 fio、mdtest 和完整读回。
race 使用 cgo 只是测试工具要求；产品及正式构建继续保持无 cgo。

持久目录索引为 dentries(parent inode + name → inode)，和 inode 同事务更新。Namespace 另用每目录 AVL 服务 RAM 分页，O(log N+page)，与哈希/链接一起在成功 RAM 发布时更新，Open/Load 校验后重建；每页只持短读锁，不再跨数据库 Range/Barrier。属性页直接使用 AVL 节点携带的 inode 与共享 `directoryAttrs` 有界属性视图，避免每项重复查询 children 和完整属性 map；该视图清空 chunks/xattrs，硬链接共享指针，生产发布/删除经统一 helper 与 snapshot 成对更新。两份 RAM 索引在同一锁下成对发布，snapshot 缺失仍返回分歧错误。ReadDirNames只复制inode/name/不可变Kind，完整页另取属性；core可选接口供本地FUSE使用。FUSE显式开启才READDIRPLUS_AUTO，默认携带属性，使用目录fh和有界回复，Lookup复用已有同inode/type适配器但引用继续由上游登记，Afero仍完整属性分页；首次PLUS请求可用当前目录项计数提示 bridge 预留父 inode child slice/map，容量提示不参与快照且失败回到原登记路径，见[容量验证](../docs/metadata-child-index-reserve-validation-20261115.md)。默认256、最多4096条。跨页不持固定快照，远处cookie seek可有界重扫；每dentry额外常驻索引节点及每inode属性副本，代价与实测见[RAM目录](../docs/metadata-ram.md)及[目录属性指针缓存验证](../docs/metadata-directory-attr-pointer-validation-20261115.md)。

`Namespace.CreateSized` 把普通文件初始大小写入同一条 create 记录，未写范围保持空洞；`CreateSizedAdmitted` 在 mutation 串行内、RAM/名字发布前执行 quota reservation，事务失败由调用方 abort。core `CreateFile` 不再为 size 追加第二次 metadata 事务，`quotaSync` 隔离 create admission/publication 与全局 reconcile；小写 A/B 与未解决的单 weighted Raft/RF3 等待见[profile 报告](../docs/multiwriter-smallwrite-write-profile.md)。

生产 Namespace 的硬链接直接复用多对一 dentry 键值；完整 Snapshot.Dentries 保存所有名字，Nlink 派生而不新增 inode 二进制字段，Parent/Name 为 canonical 名称。schema v8 独立保存三时间，旧 schema 卷明确拒绝，不自动迁移。链接不复制内容、不重复计算 quota；最后 unlink 没有 owner 时才退休 inode；持久 orphan bucket 保留打开 inode、chunks 与最后历史路径，Nlink=0，最后 owner 释放后回收。备份/迁移/引用扫描包含 orphan，重启先恢复 journal 再清理无主 inode，原有同步边界保持。

实验 `fs/meta/pebble` 固定 `github.com/cockroachdb/pebble/v2 v2.1.7`：紧凑 I/D、只用 block cache、MemTable、Bloom、WAL/WriteBatch/Snapshot；默认每次修改同步 WAL，NoSync 另行显式选择。原型不承担现有 chunk 与备份契约。FreeCache v1.2.7、Ristretto/v2 v2.4.2 只在临时 modfile 的静态读取基准中比较，没有加入产品依赖或可变元数据缓存；[数据与边界](../docs/metadata-pebble.md)。

生产 bucket 引擎新增 `meta.PebbleEngine`，沿用 Namespace/chunk schema，与 bbolt 实现相同 Engine 合约；默认 128 MiB block cache、16 MiB MemTable、50 ms WAL 同步间隔。公共交换镜像采用二进制 bbolt 容器，保留全部 bucket；可导入bbolt/Pebble/native。当前 RAM Namespace 仍存在，区别于之前的独立 Pebble Store。

CLI `--metadata-engine`/`--metadata-cache-bytes` 对应 storage/block.storage 的 metadata_engine/metadata_cache_bytes；meta.Open 自动识别文件/目录，拒绝类型错配。metadata export/import/migrate 与 backup/rebuild 共用二进制镜像，不转 JSON，不复制 backend 对象；恢复原子交换且保留旧 native 库，Linux 之外目录安装暂不支持。

- 新卷引导使用现有 lfhy/flag 和 go-toml/v2 序列化，无 TUI/cgo 依赖；配置先同步临时文件、硬链接 NOREPLACE 发布并同步目录。daemon 使用 os/exec re-exec + Unix Setsid，专用 FD 做就绪握手；父进程不打开元数据库。Makefile 安装 cpfs 相对链接，未修改全局 Go 配置。

文件历史使用现有 bbolt/Pebble bucket 扩展与 SHA-256 二进制记录，复用内容寻址 chunk；无新数据库或缓存依赖。保留限制针对记录数/年龄/序列化记录字节，本地backend的历史清理不直接回收物理对象；集群GC将保留的历史引用计入根。

历史选项当前采用逐操作同步 backend 的可靠模式，完整 manifest 记录成本随文件 chunk 数增长；不引入 raw 历史 pin/uploader。默认关闭时保留现有吞吐；开启的小写开销须单独测量，不能套用异步 NVMe fio 指标。

历史 CLI/TOML 继续采用 lfhy/flag；无新增依赖或后台服务。显式维护命令不启动 FPGA，只按各 chunk 的 codec 读取，列表无需后端网络。
## 有界历史日志原语

`fs/cache/writer/journal.go` 使用纯 Go 文件 I/O、CRC32C 和随机 epoch 实现有界追加文件，复用 raw cache 的元数据 owner/flock。Append 与 fsync 分离，调用方预留容量后才能改变内存；消费结果和 epoch 提交成功后才能 Reset。重开拒绝完整记录损坏，仅截断不完整尾帧。core 显式 journal 模式使用它，默认 backend 逐次确认仍保持。

历史记录 CPFSHV07 可表示不可变 base + packed-object 范围增量，按序回放，备份校验两类引用。core 恢复先物化受影响窗口再原子发布新 inode；metadata 的 epoch 和版本同事务提交，消费重试幂等。backend 模式保留严格写历史，journal 模式逐次追加，fsync 本地确认、checkpoint 后远端确认。

本地历史日志使用既有 `github.com/minio/minlz` 的 SuperFast block，raw 可关闭，不与 backend minlz stream/chunk 格式混用。记录自带类型，CRC 覆盖已存内容，先验证 decoded length 和原文预算；复用编码/解码缓冲。原文/物理预算及 stat.history 同时保留，压缩不是放大队列的理由。

## 集群开发协议

2026-11-22 更新：Meta 本机 pending-cut fresh native 启动和运行中 InstallSnapshot 追赶已接线；后者不是活动 Store 替换，而是本地 journal 不覆盖 base 时经精确 `ErrSnapshotRestartRequired` 关闭 Meta 全部资源后受控重开 `Run`。supervisor 只重试 typed 信号，最多三次无进展，更高 generation/index/term 记为进展，每次重开都重新执行 listener、Authority/native install、registration 和 Raft tail replay；非 sentinel 与 SIGTERM 不重试，任一 close 失败也转为普通 fatal error 并禁止重开。placement 原语支持源/目标 local 双身份安装与跨身份 exact-cut restore：仅在私有 staging rebase `format/storage-identity`，restore 使用覆盖对象/卷/marker/applied、仅排除 identity 的逻辑 fingerprint，并在 tail 重放期间保持本地身份。启动侧从 payload 取得 source identity、从现有目标或 Open 将初始化的路径独立取得 local identity，再用 `VerifySnapshotRebase` 复核 final candidate，journal v2 分开持久化 source payload 与 local candidate 的 Bytes/SHA256，旧 v1 journal fail closed。`utils/raft` 另有 manual-only safe WAL compaction：独立 `weighted-raft-compaction-v1` marker、同事务删 `<=verified snapshot S` 前缀、保留 tail、restore+full replay proof 与新格式校验已实现。`fs/cluster/authority` 的 `CompactRaftWAL` 门禁现由默认关闭、admin-only 的 `authority.raft.compact-wal` 与 `cpfs server raft compact-wal` 显式暴露；只允许当前 active leader 在 fresh ReadBarrier、逐域 native watermark 重验和进程内 verified proof 均满足时调用 Raft primitive，并在完成后复核 leader/term。启动、恢复、snapshot 创建和自动压缩都不会调用它，成功也不承诺物理文件缩小。

`github.com/coder/websocket v1.8.14` 提供握手、帧和取消，cluster 以有界 JSON 和 HMAC-SHA256 认证控制消息；bulk 使用已有 XXH3-128。标准 net/http 提供明文 HTTP stream、签名 HEAD 预探测，Nginx 可在入口终止 TLS。Data 利用 Local FileImporter 避免第二次完整写入，持久确认仍包含 RF3 实体/descriptor 和元数据。

显式 eventual Home 的离线 bootstrap 使用 `CPFSMSNP`/version 1 确定二进制 record 流；同一 View 的 Home 身份/sequence 与所有 catalog/scope 业务 KV 成对捕获。footer 记录完整字节数/条数，XXH3-128 校验除最终摘要外的完整流，不充当认证。安装剥离复制账本并在新目标持久写入 cursor 与 snapshot receipt，Sync/重开验证后 NOREPLACE 发布；Published 与 Durable 分开表示目录同步失败。该格式独立于 mutation event/batch，遵守 native 单 KV 上限；只支持 namespace 副本库原语，不等同 placement/Auth/Data 协调备份、完整集群备份或提升协议；同代数 RPC 自动重建由 fs/replica 组装，见[完整边界](../docs/distributed-consistency.md)。

独立 `utils/raft` 复用 bbolt/XXH3，实现持久 term/vote/commit、PreVote、冲突尾部修正、严格加权多数、当前 term 提交与新 quorum 读屏障。`fs/cluster/authority` 负责应用 WAL 和 native 水位门禁；weighted 写事务由自身的 quorum proposal 绑定 term，HashiCorp 写事务以 VerifyLeader quorum heartbeat 绑定当前 term，Authority gate 串行化已应用前缀，避免每次 proposal 额外重复写屏障，线性化 View 仍保留各引擎的读 barrier。具体 meta.Engine 适配由 `fs/replica` 拥有。权重直接影响票份额，priority只控制等待；不是标准单票库外包一层角色判断。native edits与应用marker同事务持久，Raft noop不消耗应用seq。一次性离线投票材料启动前持久消费，丢盘节点必须排除自身取得存活多数证据并追齐才能投票。可选本机 snapshot 把 opaque applied payload、term/commit/watermark 与 bbolt anchor 校验后持久，恢复只重放保留 tail；`InspectPendingSnapshot`/Authority pending API 可在 native 打开前只读取得同一校验 cut。v2 `CPFSAUS1` 的完整 journal 可由 `InstallSnapshotBase` 安装到不同 NodeID 的 inactive Authority bbolt：相同 committed prefix 才可替换，ahead/分叉拒绝；旧 inode 先硬链 backup、目录 Sync，再原子 rename 新库并 Sync，target 不出现被移走窗口。`MetaServer.Run` 对已通过 durable Raft anchor/hard state 和 `InspectSnapshotForConfig` 验证、但本机 journal 不可验证的 pending cut 执行关闭临时 Authority、base install、重开和静态 cut 复核，再安装 fresh native；跨 NodeID 只允许走该重写路径，任何身份/cut 未验证均 fail closed。leader 还可把同一已持久 applied snapshot 按 `MaxSnapshotChunkBytes` 有界安装到落后 follower：私有 staging 校验整 payload、原子发布 snapshot/anchor、调用 `RestoreSnapshot` 后从 S+1 重放；重复/丢失 ACK 幂等重试，安装响应不投票且不更新 match/commit。运行中 restore 只有在本地 inspect 失败、独立配置校验成功且 journal prefix 可替换时返回 sentinel；weighted supervisor 关闭资源并重跑完整启动门禁，真实三 Meta + 三 Data 产品子进程已验证追赶和后续选主读回。该路径不是活动 hot swap，也不自动触发 WAL compaction；后者只由默认关闭的 admin-only CLI/RPC 显式调用，沿用 active snapshot、leader、watermark 与 verified-proof 门禁。跨物理机、分区、掉电和在线票权变更仍未验证，见[共识说明](../docs/weighted-raft.md)。`fs/cluster/backup` 独立保存协调镜像，备份不替代共识。压缩仍复用codec/worker并可CPU回退。

`writer-lease` domain 的 version 1 事件保持 acquire/renew/release/fence 兼容；admin 批量/精确撤销使用 version 2，并完整携带已校验 targets。新 reader 接受两种版本，未知 version/op 或错配 fail closed；旧 binary 遇到 v2 revoke 也不能静默跳过，因此回滚需要恢复升级前 Authority journal/备份。选择器撤销在同一个 prepare 内读取 applied map、生成 targets 并提交，和 direct metadata admission 共用 Authority gate。完整 `SnapshotState` 已包含活动 lease、绝对期限、fence/epoch/applied，并只允许恢复到 fresh manager，且自动注册 Authority snapshot participant。Authority `CPFSAUS1` 本机 payload 已校验全局 applied/head/domain watermarks 与逐域长度/XXH3；`MetaServer.Run` 已接通 namespace/placement fresh DB 安装、跨 NodeID Authority base 重建、participant/writerlease 注册和 tail 重放。pending startup 绑定 placement source/local 身份与 candidate 摘要；运行中 InstallSnapshot 通过受控 Meta `Run` 重开恢复，不是活动 Store hot swap。

独立Auth采用已认证Meta到Auth的WebSocket小型RPC，代数状态以独占bbolt保存；角色AK/SK和精确STS继续复用cluster。对等网关以有界HTTP反熵交换成员/服务，不实现Raft；HTTP/WS使用原net/http转发，管理共享key可选、默认可信内网。服务全局、公共、端口实例和显式配置正式使用lfhy/flag v1.1.3的原生ConfigFiles合并，CLI保持最高优先级；表递归合并、数组整体替换，不再维护应用内旧版兼容层或依赖本地replace。

元数据复制适配由fs/replica连接meta.Engine与应用Authority，meta保留同wire的确定批次/原子Apply/marker；本地core不传递依赖共识。空间名称/opaque ID由fs/namespace直接共享。

多用户沿用现有二域WAL：meta.Scope以长度前缀编码bucket，placement.Scope以逻辑key不可出现的NUL前缀编码物理key；view共用数据库、锁、提交器，Close不关闭owner。非默认scope使用descriptor/Job/卷响应v2，ObjectID包含NamespaceID；用户STS以v3绑定OriginAK/revision，旧节点拒绝未知版本，默认v1对象字节保持兼容。多空间manifest v2仍含三镜像，清单覆盖全部catalog与VolumeID/format。在线空间/AK由Auth的类型化bbolt事务管理，静态JSON只首次导入。Meta共享全局缓存/后台许可预算，再按显式预留、weight和每空间上限分配；不是每空间复制一份进程总预算。

Auth身份管理复用bbolt的namespace/credential/revocation typed bucket；事务完成后发布不可变内存快照。Lookup/Issue先经共识读屏障，再查内存并重新核对调用者身份。独立Auth Raft首条完整seed包括退休和撤销前缀，后续管理日志可重建空native DB。严格灾备提高签票代数并永久退休用户AK；离线raft-init生成新GroupID、提高Consensus.Generation和一次性投票材料，服务/admin后续撤销仍需可信对账。

AK撤销表复用bbolt持久化revision floor与disabled墓碑，atomic快照服务热路径；用户票v3绑定具体AK/revision。Meta持有用户操作guard直到最后提交，`--wait`在排空后确认全部配置Data及在线Compute门禁。Data/Compute将feed cursor与签票generation绑定，推进generation时重置cursor但保留旧AK floor/墓碑。

RF3选择先分散region，再按稳定容量/显式weight的weighted rendezvous补齐；FreeBytes只做准入、Draining不承接新副本。repair/rebalance完整读回校验、验新receipt后CAS发布。当前Raft runtime拒绝在线物理GC，跨leader删除fencing尚未实现；底层GC仍要求publication freeze、全空间根及对象/字节/时间预算。备份保护生命周期绑定backend/key/digest，未知发布保守保留，显式reconcile释放确认删除的备份根。

时间戳使用 presence + signed Unix秒 + 纳秒；inode属性更新与单chunk提交保持增量。前台时间票据只负责单进程在途写的mtime/ctime排序，持久记录保存真实时间；journal写记录带旧/新ctime，重放恢复精确时间。默认noatime，不给读取增加metadata事务；显式utimens/Chtimes准确设置atime/mtime并刷新ctime。

- metadata schema v8 在三时间/name后保存symlink target原始字节，mode0777、size为1..4095字节且无NUL；history为CPFSHV07，复制batch v6，files默认/命名空间协议v13/v14。其他kind的target为空，未知schema拒绝。files用显式[]byte/base64控制字段避免JSON破坏非UTF8；target元数据不进入chunk或普通文件payload quota。

- metadata schema v8在symlink target后编码uint32范围的rdev uvarint，kind6/7为字符/块设备；非device的rdev必须0，既有设备号不可改，设备无数据refs/patch。history CPFSHV07、replication batch6、files v13/v14，volume为v2、codec registry为v3。dev/nodev为FUSE客户端内核策略，默认nodev。

- schema v8新增独立xattrs bucket（BE64 inode + raw name → raw value）；live inode不内联属性，历史Entry完整编码追加排序name/value。Namespace以不可变map发布，单值修改只复制map项与新值；stat/目录及首次数据manifest加载省略blob。history07/batch6/files13/14同步拒绝旧格式；属性容量、原始字节及未支持能力见[扩展属性](../docs/xattrs.md)。

可选 `meta.EngineNative` 使用项目自己的纯 Go AVL 索引、顺序事务 WAL 和手动检查点，在线操作不调用 bbolt/Pebble；默认仍 bbolt。批量准备在已发布不可变树之上复用本轮私有节点，进程唯一代数共用高度字段；迭代换代冻结，耗尽回退完整路径复制，WAL 格式不变。每 attempt 复用一个 callback-scoped Tx；ops暂存延迟增长且最多保留64条描述符，先复制到独立frame再清引用，失败整次重做且不跨attempt建池。启动回放也使用单个局部 owner 复用尚未发布的路径，仍逐帧完成校验和解码，不改变文件/目录同步、坏记录拒绝或尾部截断；这只针对启动构树成本。日志格式独立版本化并校验长度、连续序号和记录校验和，schema v8 保持共享。默认 50ms 后台 SyncInterval，Update 不含 fsync；明确 Sync/Close 建立持久边界。异步写队列容量512、100µs窗口最多256回调，Barrier追平不fsync，Sync追平再fsync；没有自动检查点或 RAM 容量限制；检查点串行 writer，原始 KV 与 Namespace 双索引。备份/迁移冷路径仍用 bbolt 二进制镜像，保留未知 bucket；[设计及验证边界](../docs/metadata-native.md)。

Native 的真实块层持久性验证只通过 opt-in Linux 测试命中既有 `syncDirectory` seam：`dm-flakey error_writes` 可证明检查点 rename 后目录 fsync 的 EIO 传播和 fail-closed，`drop_writes` 配合 SIGKILL 与自有 loop/dm/ext4 重建只能证明成功返回的 payload 未持久，不能证明 fsync 失败、目录项删除、物理掉电或 torn write；运行时、WAL 格式与确认边界不变，见[验证](../docs/native-block-fsync-fault-validation-20261123.md)。

Native插入两次关系比较合并成一次 `strings.Compare` 的候选有小幅RAM收益，但完整流水线未过预定耗时门；[筛选报告](../docs/metadata-native-put-compare-validation-20261114.md)保留静态汇编、二进制键/冻结回归、96行和48配对。运行时仍保留原关系比较，未据此改变确认边界或声称真实FUSE/XFS性能。

native 继续使用 pointer queue。按值传递加 writer 固定暂存的候选虽在编译逃逸记录中去掉每次准入的一个 descriptor 对象，实测四个 native 格各少1 alloc/op、约65.5–67B/op，但 hotP1/hotP16/wideP1 未过时间门，只有 wideP16 通过，bbolt四控制通过，联合门仍失败；[报告](../docs/metadata-native-value-queue-validation-20261114.md)及[JSON](../docs/metadata-native-value-queue-validation-20261114.json)保留全部配对。编译记录不等于完整 B/op 收益，候选预计额外固定约28KiB/engine也不等于 RSS；这次是真实队列/Sync组件筛选，无产品 CLI 构建、FUSE/XFS测量或采用。共同回归核对同步拒绝、取消、跨组重试和 fresh 完整键值，不证明内部完成通道自身 exactly-once；三种导出的选项、默认值、运行时与确认边界不变。

保留原pointer channel和逐请求descriptor、仅复用writer指针collector的后续候选也未采用；[报告](../docs/metadata-native-batch-buffer-validation-20261114.md)及[JSON](../docs/metadata-native-batch-buffer-validation-20261114.json)记录native每格少17–18.5B/op而integer allocs不变，四个时间门全失败，bbolt四控制通过。逻辑2KiB暂存不是精确RSS；B/C编译append均does not escape，也不能推断没有运行时扩容分配。全部64行/32配对、完整Sync/普通fresh校验保留，无新FUSE/XFS测量，主线Go与该轮baseline一致。

FUSE 连续 READDIRPLUS 页可通过 core 的 `DirectoryPageReuseProvider` 复用单个目录句柄的 `[]meta.Entry` backing；当前条目和 wire response 已复制后才覆盖，Namespace 仍按原短读锁和 cursor 语义发布。该接口只服务本地 FUSE，Afero/远端与普通 Access 保留原所有权；[验证](../docs/metadata-directory-page-reuse-validation-20261115.md)记录 3 轮真实收益，不能外推为 XFS parity。

已存在键的有界点覆盖发布也未采用：候选在WAL成功后按全局View租约重查，仅无读者时更新value，否则COW；新键/删除/遍历/超256Put回退，并保留公共复制与原WAL流。[筛选报告](../docs/metadata-native-overwrite-validation-20261114.md)及[JSON](../docs/metadata-native-overwrite-validation-20261114.json)记录无显式长View四格时间/−64B门全失败，heldView/bbolt/cycle十控制通过，主线仍原不可变根/COW。共同基准保留真实100k种子、默认队列与立即Sync、普通fresh全验；cycle单位与两次API分开，分配/有限暂存不是RSS或端到端FUSE收益，未新增依赖、选项、格式或确认边界。

其writer独占lazy覆盖暂存的后续候选也未采用；[报告](../docs/metadata-native-overwrite-scratch-validation-20261114.md)及[JSON](../docs/metadata-native-overwrite-scratch-validation-20261114.json)保留四primary时间门失败和十控制通过。后验API+Sync CPU采样显示writer调用路径权重减少、前台仍显著，但不能据此推断锁等待或FUSE收益；主线Go未改，仍使用原COW，没有新增缓存容量、reader协议、配置或持久确认边界。

[当前 native/XFS chmod 对照](../docs/metadata-chmod-through-sync-validation-20261114.md)记录同盘32窗及全部16配对，分列API与连续API→Sync，四轴仍落后。native三目录触发全元数据Sync，XFS逐modified target再三目录同步；调用成本与fresh方式不同，不能换算逐操作持久性或精确等待比例。本轮无新引擎、选项、部署或整体目标达成。

[CPU角色分配筛选](../docs/metadata-cpu-role-validation-20261114.md)中固定helper0–3/daemon4–7未通过四轴5%连续耗时门，wideP16还回退；不采用为默认策略。相同0–7并集仍改变每角色CPU数、缓存与竞争，不能把单pair结果归于单一机制；该诊断未改变Go调度、FUSE协议或存储确认边界。


属性编码继续在 UpdateAttributes 准入前完成；移入 queue callback 的候选在[真实队列与 Sync 筛选](../docs/metadata-attributes-queue-validation-20261114.md)中八格耗时门全部失败，未采用。共同测试保留完整校验、不可变输入、失败及重试契约；共同基准使用 native/bbolt 默认 SyncInterval 和完整100k Namespace，API 至 worker join 后立即 Sync 的总耗时与两个分量分列，验证在其后。baseline 通过公共 Save/Sync、native Compact、关闭和 fresh 全验一次制备各引擎离线模板；工具默认 skip，需显式 `COMPACTFS_ATTR_PREPARE_SEEDS=1`，基准必须指定 `COMPACTFS_ATTR_SEED_TEMPLATE_ROOT`。每次 `io.Copy` 到新文件，不用硬链接、不打开模板、不跨引擎复用；计时外核对 SHA、卷 ID、模板不变、全100k字段及 fresh 重开。未加入额外强制 GC，Go 基准框架自身仍会 GC。报告保留64行与全部配对；这不是新的 FUSE/XFS 或产品 CLI 测量，三种导出的选项、默认值、运行时和确认边界均未改变。

[WAL重复修改诊断](../docs/metadata-wal-shape-validation-20261114.md)显示，保留相同未完成请求预算、只合并连续≤768个单Put请求时，三个轴无近距离重复，hot-P16仅部分存在机会，因此该方向优先级降低。操作序号距离不能还原collector/50ms时间窗口或证明磁盘无瓶颈；其他CIL算法和更大显式预算仍需另测。引擎与持久边界未改。

[Native锁争用诊断](../docs/metadata-mutex-validation-20261114.md)将全局mutationMu的defer Unlock与RAM mu及NativeEngine.Sync区分；两例97–98%只指差分样本累计waiter delay，不是锁持有时长、墙钟或预期吞吐。证据支持当前native单独筛选既有RLock/parent-inode stripe机制，不覆盖旧bbolt负结果，也未采用运行时候选。主线同步边界与锁结构保持原样。

源快照 offer 使用独立保留桶 `replica_snapshot_offer_v1`，每 peer 一条带版本的精确 Info/confirmed 记录；XXH3 用于镜像完整性，安装 ACK 的身份认证由 HMAC 传输负责。快照 ACK 不依赖已被回收的 S 事件，且不能仅凭对端 cursor 或任意 Info 推进源 ACK；该控制桶不进入快照业务镜像。

`ReplicaStore` 的版本化0600 JSON安装 intent 位于交换库之外，只记录固定 Home、引擎、精确 Info、自有候选 job basename 与旧位置/receipt。数据库仍使用 native/bbolt；JSON 只是单条恢复协调记录，不是元数据存储。Linux 使用 RENAME_EXCHANGE，其他平台明确拒绝替换；旧库原地保留，无第二次 rename 窗口。

在线 namespace snapshot 在现有 HMAC WS 上使用有界1MiB分块，不为元数据镜像新增bulk文件协议或TLS实现。独立token/精确offset约束单上传，XXH3验证完整确定流；只有durable install/receipt的精确Info确认源offer。默认1GiB、10分钟总deadline，RPC chunk默认10秒；源所有peers共享一个spoollease，目标每receiver一份upload。配置入口为meta.replication.snapshot_bytes/snapshot_timeout。

- 分布式逻辑定位：placement store `compactfs-clusterstore-v2`，`data-volumes-v1`保存32hex DataVolumeID/namespace/epoch/RF3/封卷与计数；chunk.Ref保存卷ID和编码hash，CDC为`compactfs-cdc-v2`/`CFSCDC02`。内容索引键仍为namespace+rawhash，跨codec命中返回完整旧表示；不同namespace不共用实体。默认卷32MiB/64对象、64分配槽，RAM路由不读内容索引。schema8/history07/batch6/files13/14/registry3拒绝旧格式，不提供隐式迁移。

2026-12-10 Reverse migration operator binding: manifest v2 stores complete weighted `raft.Member` records and source peer/node identity; prepared validation combines the weighted engine marker, converted journal/cut/domain watermarks and `raft.InspectDurableConfig`/config hash. Staging is derived from the journal digest, so a restart sees residue and fails closed instead of silently opening a second conversion. Quarantine is one validated rename and never a delete. Real retained cut 47 passed product prepare+rollback; real 16 MiB prepare SIGKILL passed at 1,900,544 staged bytes.  `server migration-authority-reverse replay-native` now copies a validated genesis to a fresh serving Authority, refuses existing native paths, replays namespace/placement/writerlease to the manifest cut and reopens the durable natives; real retained cut 47 reached 46/45/47 offline with the prepared source left untouched. Real three-Meta/three-Data serving on a retained control-copy reverse cut 57 read back pre-cut and post-closed files byte-for-byte and survived two leader SIGKILL/restart rounds; copied Data gates advanced through the product `InstallAuthorityGate` endpoint. Single-chain composition, cross-host, physical power loss and formal performance remain OPEN.

2026-12-10 HashiCorp reverse genesis（offline primitive）：`fs/cluster/authority/hashicorp_reverse_genesis.go` 读取 stopped `hashicorp-raft` target 的完整 `authority.db`，校验 `last=committed=applied`、journal 1..N 的 previous/hash 链、head hash、domain maxima 与 watermarks，并拒绝 active deletion fence / serving drain。它复制 application journal 到新目录，重写身份/epoch 为 weighted，删除 target 的 migration/deletion/drain/FSM 控制 bucket，写 weighted engine marker，再用既有 `InitializeWeightedRaftFromAuthority` 建全新 weighted Raft 组；不复制 native domain，不启动 serving。新增 v2 `authority-reverse-genesis.json`（cut/control digests/destination identity），native DB 必须为空并由 journal replay 重建；真实 retained target cut 47（namespace46/placement45/writer-lease47）replay PASS 1.54s。跨机、掉电、Data readback、serving 与生产默认仍 OPEN。
2026-12-11 Migration rollout target production preflight reuses `validateHashicorpProductionConsensus` over each effective target product config before source Stop/Fence/Start, with the policy and exact required config map bound in rollout state v13; v1–v12 remain readable. Static non-loopback syntax only, not DNS/reachability/cross-host evidence. See [record](../docs/migration-rollout-target-production-preflight-20261211.md).
