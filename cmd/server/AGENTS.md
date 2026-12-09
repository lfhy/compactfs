2026-12-10 Migration Authority prepare 进程级中断与恢复 scoped PASS：新增 opt-in `TestMetaMigrationAuthorityPrepareInterruptProcess`（`COMPACTFS_MIGRATION_AUTHORITY_INTERRUPT=1`，产品 ELF `27fc58b4...`）。真实 `server migration-authority prepare` 在复制 117,473,280 字节 source 时被 SIGKILL（保留轮已复制 6,127,616 字节，重复轮 1.54–2.72MiB）；source 在 disk4、destination 在 disk2，跨盘复制使 `copy_file_range` 不能在测试观察前完成。source SHA 不变、destination 不存在、staging 只有未发布的隐藏临时文件。盲目重试按既有 staging collision 语义 fail closed 且不改 staging；操作员把 staging 归档为 `.interrupted-<UTC>` 后重跑同一命令成功，`ValidatePreparedAuthorityMigration` 通过；rollback 带同一 manifest SHA 隔离 `authority.db`，重复 rollback fail closed 且 quarantine 字节不变。PASS 20.80s，`-count=3` 38.791s，保留根 disk4 `compactfs-migration-authority-source-2328636289` 与 disk2 `compactfs-migration-authority-destination-359431819`。仅新增测试，无生产代码、wire、卷格式、Sync、RF3、Lease/CAS 变化。自动清理 staging、multi-member 编排中断、migration→HashiCorp 服务→started-rollback→weighted 组合、生产默认、跨机、掉电、24h、K8s/HSM、远程审计与正式性能仍 OPEN。见[记录](../../docs/migration-authority-prepare-interrupt-20261210.md)。

2026-12-10 网络隔离三 gate 在当前 HEAD 复验 scoped PASS：clean `dbf9a2fd`、产品 ELF `47f01ea9...`。`TestMetaHashiCorpIptablesNetworkIsolationNetNS` 8.49s 按 netns 只 DROP Raft 端口：单 follower 隔离多数派继续提交且 follower 不前进；双 follower 隔离后孤立 leader 失去 Active、写不改 cut；旧 leader 在 paused RF3 发布后隔离，replacement 拒绝旧 session/fence、旧 plan ESTALE；恢复重启后 last=committed=applied=52。`TestMetaHashiCorpNetworkIsolationNetNS` veth 18.67s、`TestMetaWeightedNetworkIsolationNetNS` veth 17.74s 复验 follower/majority 丢失与 old-leader replacement/rejoin。证据根 disk4 `compactfs-hashicorp-netns-40359223`、`compactfs-hashicorp-netns-3237007706`、`compactfs-weighted-netns-367990169`。仅同宿主；跨机/掉电/长分区/分区期成员变更/24h OPEN。


2026-12-10 Migration Authority prepare/rollback fail-closed tests scoped PASS：新增 `TestMigrationAuthorityPrepareAndRollbackFailClosed`，用真实源 `authority.db` 与 CLI 执行器覆盖四类操作员失败面：预置 migration staging 冲突时 prepare 失败且 destination 未创建、staging sentinel 与源库字节不变；`--destination-engine` 与已发布 manifest 不一致时零 destination；prepared `authority.db` 两个 meta page 被破坏后 rollback 失败且 destination 仍在、quarantine 未创建；prepared manifest 被追加篡改后 rollback 同样 fail closed。未改生产代码，现有 `ValidatePreparedAuthorityMigration`/rollback 校验已满足这些边界。`cmd/server` 60.153s PASS，focused race 1.096s。仅离线目录/CLI，不是真实迁移→HashiCorp 服务→started-rollback→weighted 组合，也不是跨机/掉电/正式性能。


2026-12-10 Deferred native/WAL product A/B: `--authority-deferred-native-wal` was compared off/on on the same clean ELF at `0ea82fe3` (two 10k×4KiB c8 pairs). Median wall 78.003→77.090 s (about 1.17%), p50 48,652→47,698 us, p99 about 89,007→88,125 us, 0 failures and full readback. The result is near noise, so the flag remains default off; no production default change. See [record](../../docs/writepath-deferred-native-wal-ab-20261210.md).
2026-12-10 Weighted Meta deferred native/WAL journal opt-in: `server meta --authority-deferred-native-wal` (`meta.authority.deferred_native_wal`) is default-off and installs `Authority.EnableDeferredNativeWALJournal` after all weighted native/WAL patterns register and before consensus starts. It merges only Authority local journal entry and applied cut into one bbolt transaction for explicit native range/WAL ranges; native Apply/Sync, WAL stage ownership, Raft quorum, Lease/Fencing/CAS, RF3 and the acknowledgement edge are unchanged. HashiCorp, paired/non-weighted, active or already-started Authority fails startup closed. The product flag exists for measurement; no throughput claim or default change without the same-ELF A/B. See [record](../../docs/authority-deferred-native-wal-journal-20261210.md).
2026-12-10 Direct/session supervisor revalidation at `4ebfedb4`: `TestMetaSupervisorRealFenceReplacementAndClientReconnect` re-passes with the product ELF (`614395c3...`), `-count=3` 2.51/2.50/2.66s (7.680s). It kills the supervisor and requires its owned Meta child to exit, runs real fence/provision scripts, keeps `/healthz` non-200 until release, reauthenticates the existing client through the failover proxy, reads back confirmed bytes, commits a new write, and asserts durable `AuthEpoch=2`/`AuthorityRole=leader` plus `promotion.json`. Same-host loopback only; cross-host, power loss, 24h, K8s/operator and formal performance remain OPEN. See [record](../../docs/direct-session-revalidation-4ebfedb4-20261210.md).
2026-12-09 Product group-commit wiring: `server meta` now exposes default-off `--authority-group-commit-window` (`meta.authority.group_commit.window`, max `100ms`) and `--authority-group-commit-callers` (`2..32`, default `8`). `MetaServer.Run` installs `authority.EnableGroupCommit` after Authority open and before serving; nonzero windows on HashiCorp/paired Authority fail startup closed. The coalescer is scheduling-only, per-command Apply/Sync/confirmation is unchanged, and a pre-proposal `ErrGroupCommitDomainConflict` retries that caller alone against fresh state. Product A/B is still OPEN. See [record](../../docs/writepath-group-commit-wiring-20261209.md).
2026-12-10 Group-commit domain hints: `namespaces.go` binds `CreateLeaseBatchHinted` with `namespace`+`writerlease`; `registerPlacement` uses `TransactBatchHinted` with the conservative `placement`+`namespace`+`writerlease` superset for both publish and exact-proof lanes. This prevents the collector from re-invoking a once-only prepare after a shared-domain refusal. Unhinted callers now receive the definite conflict instead of a retry. See [record](../../docs/multiwriter-authority-group-commit-hints-20261210.md).

2026-12-09 Product K=8 deferred-grant A/B: real three-Meta/three-RF3-Data product processes, `batchcmp` at 1,000 files, one writer process, three paired fresh-cluster rounds on disk4. Control `1c49bf16...` built from `d361b24b` (deferred-grant parent) vs candidate `72d88d60...` from HEAD: K=8 median 228.03→255.22 files/s (+11.92%), p50 34.745→30.853 ms, p99 38.362→35.440 ms; scalar lane flat (109.61→108.21). Every stage zero failures and full readback; RF3 correlation check passed. Same-host loopback diagnostic only; 10k/100k/1M, 32-writer tails, cross-host, power loss and formal performance remain OPEN. See [record](../../docs/writepath-deferred-grants-product-ab-20261209.md).

2026-12-09 Meta membership approval real process lifecycle: `TestMetaHashiCorpMembershipRealProcess` now runs with `CPFS_META_MEMBERSHIP_APPROVAL=1`, injecting a second admin identity before startup and approving every plan/certificate/add/remove through two distinct principals. The real four-Meta/three-RF3-Data product lifecycle still covers add meta-4, online plans r2/r3/r4, remove meta-3, certificate rotation, direct/session fence crash, leader SIGKILL and restart. `-count=3` PASS 28.749s; retained run 8.25s under `/srv/compactfs-xfs/disk4/compactfs-hashicorp-membership-3497624031`, binary SHA `2701df25...`. Same-host loopback only; cross-host, power loss, K8s/operator and HSM/KMS remain OPEN. See [record](../../docs/meta-membership-approval-process-20261209.md).

2026-12-09 Meta membership two-principal approval: `server meta --membership-approval=required` (`meta.membership.approval`) makes `authority.membership.plan|certificate|add|remove` consume a one-use token completed by two distinct admin principals on the same process. `authority.membership.approve` binds action/plan digest/target/evidence; plan requires the canonical plan digest, certificate additionally the leaf SHA-256, add `<id>@<address>`, remove the member id. The store is in-memory, bounded 1,024 pending/tokens, restart-safe by fail-closed re-approval, and has no TTL correctness assumption. Default remains `off`; the new `server membership-approve` CLI prints pending or a token, `server membership-certificate` accepts `--approval-token`. This is a local operator gate, not distributed dual-control, HSM/KMS, remote audit or K8s/operator policy. See [record](../../docs/meta-membership-approval-20261209.md).

2026-12-09 Meta admin audit log: `server meta --audit-log <path>` (`meta.audit.log`) installs a per-process append-only JSONL sink around high-risk admin RPCs. Each audited call fsyncs a `begin` intent before the handler runs and an `end` result after it returns; a failed intent refuses the mutation, while a failed result append reports `unavailable` because the outcome may already have applied. Records carry node, principal, sorted roles, method, request SHA-256, phase, outcome, RPC code and duration; raw requests are never logged because membership-certificate carries a private key. Denied audited attempts are recorded; read-only status/heartbeat methods are skipped. Linux opens with `O_NOFOLLOW` and requires a regular file. Tests cover ordering, intent/result failures, denial, filtering and symlink rejection. This is local audit, not dual approval, remote shipping, tamper-evidence or compliance qualification. See [record](../../docs/meta-admin-audit-20261209.md).

2026-12-09 Batch Auth signing chunking: `authorityBatchIssuerChecked` keeps one fresh generation-bound `view` for a whole prepare batch but splits its raw Auth `IssueBatch` call at `fs/cluster/auth.MaxIssueBatchGrants` (16). K=8 × RF3 = 24 grants therefore become bounded 16+8 signing calls with exactly ordered credentials instead of one over-limit RPC. The local issuer path is unchanged and no wire/volume/Sync/RF3/Lease format changes. `TestAuthorityBatchIssuerChunksRemoteSigningInsideOneFreshView` asserts one view and `[16,8]` chunks. See [record](../../docs/writepath-deferred-generation-grants-20261209.md).

2026-12-09 Four-member migrated HashiCorp started-rollback process lane: `TestMetaMigratedHashiCorpStartedRollbackProcesses` (env `COMPACTFS_META_MIGRATED_STARTED_ROLLBACK=1`) reuses the real migrated three-member target, adds meta-4 through the real admin RPC, cold-restarts all four, then runs prepare/fence/begin, target stop+proof with two coordinator SIGKILL windows, four control copies, four control-only processes, quarantine, End to `closed`, and a full control-root Meta restart with exact fence clear, pre-cut read and new write. Real product ELF normal PASS 10.70s/11.23s, race PASS 52.29s; the immutable target stays three members and the derived plan/live plan carry four. Same-host loopback only; cross-host, power loss, 24h, production K8s/operator and formal performance remain OPEN. See [record](../../docs/migrated-started-rollback-four-member-20261209.md).

2026-12-09 HashiCorp 运行时证书轮换：新增 admin-only `authority.membership.certificate` 与产品 `server membership-certificate` CLI。请求携带 exact live v2 plan、bounded certificate chain 和 private key；handler 先 `tls.X509KeyPair`，Authority 调 `Node.InstallLocalCertificate` 原子替换 server/client/hello 共用的 leaf，返回 active fingerprint。该 RPC 不 leader-gated（每个 voter 自己换证），但仍要求 admin mTLS 身份；私钥不落盘/不记日志，CLI 要求 key 非 group/world 可读且响应指纹必须匹配提交 leaf。`utils/hashicorpraft` 追加 replacement leaf 必须 chain 到现有 RootCAs 的检查。真实四 Meta+三 RF3 Data 产品 ELF：v1 r1→AddVoter meta-4→r2 三 survivor→v2 r3 old+new→逐进程换证→32 KiB 写读→v2 r4 new-only→leader SIGKILL→replacement 写读→原成员用新文件+plan r4 重启追平；`-count=2` PASS 8.53/9.81s。证据 `/srv/compactfs-xfs/disk4/certops-20261209`。同宿主 loopback；跨机/掉电/24h/K8s/双人审批/CA 轮换/正式性能仍 OPEN。见[记录](../../docs/hashicorp-certificate-rotation-operations-20261209.md)。

2026-12-09 `server membership-plan` 新增 `--peer-certificate-sets`：严格、有界的 JSON object 为每个 planned member 提供 old+new fingerprint 数组，选择 v2 builder；与 `--peer-certificates` 互斥，v2 successor 必须继续提供集合文件以保留 overlap window。`TestMembershipPlanCommandPublishesRevisionChain` 覆盖 v1→v2、new-only 收敛、identity 保留与缺失集合拒绝。该步只产 canonical plan，不打开 Raft/不安装 plan；运行时 admin RPC 与真实进程换证仍 OPEN。见[记录](../../docs/hashicorp-certificate-rotation-20261209.md)。

2026-12-09 删除围栏 × Meta activation identity bind（W3 integration fix）：`b96c6ce8` 把 `BindAuthorityIdentity` 放在 `generation.Admit` 之后，而该 admission 包含 active deletion-fence 检查。启动时 leader 的 online GC 先持有围栏并阻塞在 Data inventory，其余 Meta 的激活身份绑定持续 `EBUSY: deletion fence is active`，Data 注册无法形成 quorum，真实三进程 `TestMetaDeletionFenceReplicatesAcrossProcesses` 两次在 Data `/healthz` 20s 超时失败。修复为：身份绑定只使用 generation-only 的 `AdmitSweep`（仍校验 term/activation/incarnation/epoch），绑定成功后、打开 Files 前重新安装完整 `scope.directCommitAdmission`；围栏仍拒绝 direct publish、mapping commit、create-with-lease 与 placement index 发布。新增 `TestMetaPlacementActivationBindsDuringDeletionFence`，并让真实三进程 `-count=3` PASS 4.05/3.64/3.14s（包 10.854s），每轮覆盖同 fence 三进程可见、发布 EBUSY、leader SIGKILL/replacement、精确 end、写入恢复与 crash orphan `Deleted=3`。构建 SHA `05326bc7...`；同宿主多进程，跨机/掉电/24h/正式性能仍 OPEN。见[记录](../../docs/deletion-fence-meta-activation-bind-20261209.md)。

2026-12-09 Real systemd supervisor for the HashiCorp serving-drain lifecycle: setting `CPFS_META_SYSTEMD_SUPERVISOR=1` makes the external-supervisor helper launch every Meta/Data member as a systemd transient unit (`systemd-run --property=Type=exec --collect`) instead of an `os/exec` child. It uses `systemctl kill --signal=KILL` and `systemctl stop`, obtains `MainPID` via `systemctl show`, requires `ppid=1`, and appends unit/MainPID/ppid/InvocationID evidence to `systemd-units.log`. The real three-Meta/three-RF3-Data lifecycle passes `-count=3` 6.87/7.68/5.86s (20.420s): follower-forwarded begin, drain EBUSY, leader SIGKILL, term+1 replacement, same-root catch-up, second SIGKILL, both legal elections, exact End and reactivation write/read. Test-only; no wire/volume/Sync/RF3/Lease change. This is a same-host systemd supervisor, not Kubernetes/operator, dual-control approval/audit, certificate hot rotation, cross-host, power loss or formal performance. See [record](../../docs/authority-hashicorp-systemd-supervisor-20261209.md).

2026-12-09 Direct/session pending publish range across real Meta leader SIGKILL: `TestMetaDirectPublishCommitPendingRangeSurvivesLeaderKill` uses the real product ELF, three weighted Meta and three RF3 Data. A paused writer completes `direct.begin`→`prepare`→three RF3 PUTs with verified receipts but does not call `direct.publish`; both follower relays drop the combined `direct.publish_commit` append that binds the chunk raw hash. The old leader retains placement+namespace+writerlease in its Raft log without quorum, is SIGKILLed, and the replacement discards it while the old session/handle/lease are fenced and a fresh writer commits/reads back on the preserved baseline. Focused PASS 3.49s, `-count=3` 3.29/3.47/3.37s, race 3.70s; cmd/server 52.163s. Test-only; same-host loopback; cross-host, power loss, 24h and formal performance remain OPEN. See [record](../../docs/direct-publish-commit-pending-leader-change-20261209.md).

2026-12-09 Real systemd supervisor for the HashiCorp serving-drain lifecycle: setting `CPFS_META_SYSTEMD_SUPERVISOR=1` makes the external-supervisor helper launch every Meta/Data member as a systemd transient unit (`systemd-run --property=Type=exec --collect`) instead of an `os/exec` child. It uses `systemctl kill --signal=KILL` and `systemctl stop`, obtains `MainPID` via `systemctl show`, requires `ppid=1`, and appends unit/MainPID/ppid/InvocationID evidence to `systemd-units.log`. The real three-Meta/three-RF3-Data lifecycle passes `-count=3` 6.87/7.68/5.86s (20.420s): follower-forwarded begin, drain EBUSY, leader SIGKILL, term+1 replacement, same-root catch-up, second SIGKILL, both legal elections, exact End and reactivation write/read. Test-only; no wire/volume/Sync/RF3/Lease change. This is a same-host systemd supervisor, not Kubernetes/operator, dual-control approval/audit, certificate hot rotation, cross-host, power loss or formal performance. See [record](../../docs/authority-hashicorp-systemd-supervisor-20261209.md).
2026-12-09 Product wiring for writerlease v4 batch release: `openNamespaceServices` injects `FusedReleaseBatch` only when `Authority.RelocatableReleaseBatchReady` returns true (all voters advertise v3+v4). A K-file publish can then carry one writerlease command after `placement×K, namespace×1`; mode fallback stays per-lease v3 then asynchronous cleanup. No client wire, Sync, RF3, lease or volume-format change. `TestMetaRaftNativeRangeWiringBatchWholeFileFusedRelease` now proves the real `MetaServer.Run` K=8 journal: create `namespace×1+writerlease×8`, seven existing volume-accounting placements, final `placement×8+namespace×1+writerlease v4×1`, 26 commands/18 Authority Tx, 8/8 readback, `-count=3`. Crash-prefix and 8/32 A/B remain OPEN. See [record](../../docs/writepath-release-batch-v4-20261209.md).
2026-12-09 `server membership-plan` 新增 `--member-identities`：可选 JSON 数组必须精确覆盖 `--members`，为每个 voter 写入 `peer_node_id`/`incarnation`/`epoch`；plan digest 绑定这些身份，successor 不能丢失或漂移已有身份。`TestMembershipPlanCommandPublishesRevisionChain` 覆盖 r3 身份 plan 与 r4 丢弃身份的拒绝。迁移 target 的四成员冷重启产品演练仍 OPEN；见[记录](../../docs/hashicorp-effective-membership-projection-20261209.md)。
2026-12-09 serving drain server 端 follower forwarding：`cmd/server/meta_serving_drain_forward.go` 让任意 Meta 接收 begin/begin_under_migration/end；follower 按 applied Authority `LeaderID`/`Term` 从静态 `Consensus.Members` 找到唯一 leader endpoint，经内部 `authority.serving_drain.forward` 单次转发（meta role、exact leader/term、无重试），leader 在自身 Files quiesce barrier 执行。显式 `--server` 现为 exact target 直发，省略时保留 discovery。真实 RPC 单测覆盖 begin/end、stale term、admin 直调拒绝；真实产品 HashiCorp 三 Meta + 三 RF3 Data 生命周期 `-count=3` PASS 8.00/7.05/6.37s（三次 follower→leader 转发并完成 SIGKILL/replacement/End/reactivation）。无 Authority/FSM/wire/卷格式/Sync/RF3/Lease 变化；动态成员、生产 supervisor、跨机、掉电、24h、正式性能仍 OPEN。见[记录](../../docs/authority-serving-drain-follower-forwarding-20261209.md)。
2026-12-09 FIX scoped（operator snapshot × started-rollback）：`TestMetaInitializationTransitionProductRolloutProcesses` 现在在 started-rollback 目标停止前真实执行 `server snapshot create`；三进程 HashiCorp 返回 generation=2/index=314/term=4/bytes=83831/SHA-256 `69dd031e…`。随后完整 target-stop 双 SIGKILL、control copies、三 control-only（meta-3 term5）、quarantine、End 到 `closed`，PASS 11.82s。产品控制面修复在 `fs/cluster/authority/raft_fsm.go`：control-only 只接受 application cut 与 journal/fence/control/deletion/serving drains 全一致的更高 Raft index 快照；不写回 stopped root、不推进 watermark。同宿主 loopback，跨机/掉电/24h/正式性能仍 OPEN。见[记录](../../docs/authority-hashicorp-snapshot-control-only-20261209.md)。
2026-12-09 started-rollback owner-proof target_stopped retry（产品链）：`TestMetaInitializationTransitionProductRolloutProcesses` 在真实三 Meta + 三 RF3 Data 产品拓扑完成 target proof、checkpoint 到 `target_stopped` 后，再次执行产品 `server migration-rollout started-rollback-owner-proof`；命令在 Authority writer 已停的情况下成功离线 no-op，retained owner proof SHA 不变、checkpoint 仍 `target_stopped` 且 `ProofSHA256` 不变。日志包含 `owner-proof retry after target_stopped was an offline no-op`，随后完整 control copy/三 control-only/quarantine/End 到 `closed`，`PASS 10.72s`（meta-3 term 5）。仅测试新增，无生产代码/格式变化；同宿主 loopback，不是跨机/掉电/正式性能。见[记录](../../docs/started-rollback-owner-proof-product-retry-20261209.md)。
2026-12-09 serving-drain CLI leader discovery：`server drain begin|end` 未显式 `--server` 时从 `Config.MetaServers` 取种子，先对每个候选发只读 `authority.serving_drain.status`，选最高 term 的唯一 leader，再只向该 endpoint 发一次 mutation；同 term 不同 NodeID 双 leader 返回 `ErrNotReady`，探测错误聚合，不跨成员盲目重放。显式 `--server` 保持 exact target，`status` 保持 contacted 进程 applied 视图。`TestServingDrainCLIFollowsReportedLeaderOnce` 两个真实 RPC server 覆盖 begin/end；cmd/server 50.271s、focused race 1.287s PASS。无 Authority/FSM/drain epoch/Files barrier/Raft/卷格式变化；server 端 forwarding、生产 supervisor、动态成员、>3 成员、跨机/掉电/24h/正式性能仍 OPEN。见[记录](../../docs/authority-serving-drain-leader-discovery-20261209.md)。
2026-12-09 publish range 融合 relocatable release 的产品接线：weighted 时同时注册 `RegisterNativeRange(placement,namespace)` 与 `RegisterNativeRangeWALSuffix([placement,namespace],writerlease.Domain)`，`openNamespaceServices` 注入 `ServerConfig.FusedRelease`；只有 `Authority.RelocatableReleaseReady`（全员 capability barrier）通过才编码 exact v3 release。单文件/K 文件 publish 的最终 range 形状为 `placement×K, namespace×1, writerlease×K`，成功后 Files 用 `dropLeaseCommitted` 抑制重复 release；未就绪/编码失败保持旧路径。`TestMetaRaftNativeRangeWiringScalarWholeFileFusedRelease` 断言产品 `MetaServer.Run` journal 与 64 KiB 读回。未跑 8/32 A/B 前不声明吞吐收益；跨机/掉电/24h/正式性能 OPEN。见[记录](../../docs/writepath-fused-release-publish-20261209.md)。
2026-12-09 Serving-drain response flush on generation retirement: the external-supervisor race EOF was a real product defect, not a test artifact. `Files.ServeHTTP` serves `/v1/control` through the Files-owned `RPCServer`; when the applied drain retired the generation, `Files.Close` canceled every connection immediately and dropped the already-applied begin response. The fix is a scoped `Files.HoldRetirement` barrier: `beginMetaServingDrain` registers it before the proposal, releases it after `cluster.RPCResponseWritten(ctx)` (or connection end), and `Files.Close` waits for outstanding holds under its caller deadline before cancelling RPC. Generic `RPCServer.Close` keeps its immediate semantics, so unrelated Files close/join paths are unchanged. The external-supervisor lifecycle now passes normal `-count=3` 20.206s and race `-count=3` 26.271s; hold tests `-count=5` 0.251s and the `fs/cluster/files` package 120.061s. No wire, volume, consensus, lease or Sync change; a client that disconnects before the write can still lose an ACK, so operators query the applied `status` rather than retrying begin. Production supervisor, cross-host, power loss, 24h retention and formal performance remain OPEN. See [record](../../docs/files-retirement-ack-hold-20261209.md).
2026-12-09 External supervisor for the HashiCorp serving-drain lifecycle: `TestMetaHashiCorpServingDrainExternalProcessLifecycle` can run under an independent test-owned supervisor process (`CPFS_META_HASHICORP_EXTERNAL_SUPERVISOR=1`). The parent test sends JSON `start/kill/restart/shutdown` over stdin/stdout; the helper owns every real product Meta child, sends SIGKILL/SIGTERM and reaps it, while the parent only keeps a PID+`/proc` start-time shadow for health/leader polling. Three real `hashicorp-raft` Meta members (mTLS, per-member peer pins) plus three RF3 Data processes run on disk4. normal `-count=3` PASS 20.049s at that commit. A focused race run then reproduced a product window: the drain was applied and the serving generation retired, but the CLI received `RPC transport: failed to get reader: failed to read frame header: EOF`; the record must not be retried blindly. This helper is not systemd/Kubernetes/operator choreography, and cross-host, power loss, 24h retention and formal performance remain OPEN. See [record](../../docs/authority-hashicorp-external-supervisor-drain-20261209.md).
2026-12-09 Real three-process drain × migration-hold lifecycle: `TestMetaServingDrainUnderMigrationHoldExternalProcessLifecycle` runs three weighted Meta + three RF3 Data product processes on disk4 relays. It covers owner-barrier fence+hold, hold-aware drain on the retired leader, drained-leader SIGKILL, term-2 replacement, same-root restart, a mandatory wait for the restarted member to replicate the replacement’s `Last/Committed/Applied` before the replacement is removed (priority-0 voters may hold the newest tail but never campaign), term-3 drained-leader election with `/healthz` 503, exact drain End that leaves the fence/token and `Active=false`, a fail-closed all-voter hold `End` while the third member is down (hold unchanged), rejoin, token-free hold End, exact `migration-fence clear`, reactivation with health 200, and post-clear plus pre-fence payload readback. `-count=3` PASS 5.11/4.91/4.78s (package 14.811s; one run elected `meta-2` legally), focused race 6.060s. Same-host only; external supervisor, follower forwarding, >3-member rollback, cross-host, power loss, 24h and formal performance remain OPEN. See [record](../../docs/authority-serving-drain-under-migration-20261209.md).
2026-12-09 Product drain under an applied migration hold: `admin_serving_drain.go` adds `authority.serving_drain.begin_under_migration` with a strict `migration_id`+`token` request; the contacted leader resolves the immutable fence/operation/canonical evidence from its applied state and calls `Authority.BeginServingDrainUnderMigration`, while a caller-supplied fence or evidence is rejected. Both admin routers (`isMigrationAdminMethod`, `isServingDrainAdminMethod`) include it, so it stays authenticated and never becomes an ordinary client RPC. `compactfs server drain begin --migration-id --token` requires both flags together (plain empty-object begin is unchanged); wrong hold/id/token map to `conflict` without a drain record. Real weighted Authority + product RPC/CLI E2E: ordinary begin stays `unavailable` on the fenced member, exact hold records the retired-cut drain, repeat begin is `conflict`, exact End clears it; `-count=3` PASS 4.690s/0.658s, race 2.788s/1.383s, `go test ./...`/vet/pure build pass. Three-process supervisor drill, started-rollback composition, >3 members, cross-host and power loss remain OPEN. See [record](../../docs/authority-serving-drain-under-migration-20261209.md).
2026-12-09 Asymmetric iptables partition phases (opt-in `CPFS_IPTABLES_ASYMMETRIC=1`): `TestMetaHashiCorpIptablesNetworkIsolationNetNS` now also drops only the leader's outbound Raft traffic, then only established inbound replies from peers (`-m conntrack --ctstate ESTABLISHED`, because leader-dialed replies use ephemeral ports). Both phases refuse the write with `Committed/Applied/HeadHash` unchanged and recover the cluster after allow; `-count=3` PASS 12.47/12.37/13.40s. The test re-discovers the published leader after each heal instead of assuming no step-down. Same-host only; cross-host, power loss and long partitions remain OPEN. See [record](../../docs/network-isolation-head-570b006f-20261209.md).
2026-12-09 Real network-isolation gates re-verified at HEAD `570b006f` with the product ELF: `TestMetaWeightedNetworkIsolationNetNS` 12.03/11.73/10.63s, `TestMetaHashiCorpNetworkIsolationNetNS` 15.63/19.60/19.46s and `TestMetaHashiCorpIptablesNetworkIsolationNetNS` 8.19/7.80/8.95s, all `-count=3` PASS. Each covers follower isolation + heal, loss-of-majority `Active=false` with refused writes (iptables gate also proves unchanged cut), higher-term replacement and stale-leader rejection. The default-off group-commit capability was not enabled, so this doubles as a regression check for `transactBatchMany`. See [record](../../docs/network-isolation-head-570b006f-20261209.md).
2026-12-09 started-rollback × serving drain 边界：在真实 seeded target 的 `owner_drained` 之后调用产品 `server drain begin` 被确定拒绝（`serving drain begin requires the contacted member to be the active stable leader`），因为 migration fence 已退休 serving generation；`/v1/control` 迁移管理与 target-stop 仍可达，但 `Status.Active=false`。迁移 hold 本身是更强的 replicated serving barrier；要组合 operator drain 必须把 drain 记录并入 fence/hold（或提供 hold 态 begin），不能绕过 `Active`。实验已回退；未修改的 PREPARE+FULL 生命周期在 HEAD 仍 PASS（`meta-3` term 5、`closed`、11.20s）。见[记录](../../docs/started-rollback-serving-drain-boundary-20261209.md)。
2026-12-09 HashiCorp serving-drain 真实三进程生命周期：`TestMetaHashiCorpServingDrainExternalProcessLifecycle` 用真实产品 ELF 起三个 `hashicorp-raft` Meta（mTLS、peer 证书 pin）+ 三个 RF3 Data，在 disk4 隔离根上重放同一 begin→leader SIGKILL→replacement→同根重启并 apply 新 journal→第二 leader SIGKILL→精确 End→写读生命周期。`-count=3` PASS 6.74/7.56/5.61s，且一次运行同时覆盖两种合法选主：drained 成员当选时 self-release 后 health 503→200 并服务，standby 当选时 drained follower 的 applied drain 被精确清除、由 leader 服务新写与历史读回。测试只对 activation 先于本地 Files 发布的 fail-closed `initializing`/`not published` 窗口做有界重试，并明确 follower 不发布 Files generation 是设计行为；不声称外部 supervisor、follower 转发、跨机或掉电。见[记录](../../docs/authority-hashicorp-serving-drain-three-process-20261209.md)。
2026-12-09 Serving-drain 真实三进程生命周期：`TestMetaServingDrainExternalProcessLifecycle` 用真实产品 ELF 起三 Meta + 三 RF3 Data（loopback relay，disk4），完整跑通 begin 于真实 `Files.Quiesce` proof → SIGKILL 原 leader → `meta-2` term 2 replacement → 同根重启原成员并真正 rejoin → 第二 leader SIGKILL → drained 成员 term 3 当选且 health 503、Files 不发布 → 精确 End → activation 恢复 → 新写/读与 baseline/rejoin 数据读回；`-count=3` PASS 5.09/4.65/4.27s。本步修复两个真实缺陷：(a) Files proof 身份 `meta` 与 Authority 成员 `meta-1` 不可字节比较，旧实现使所有真实多 Meta begin 失败；(b) 被 drain 的 leader 永远不可能 Active，旧 `EndServingDrain` 要求 Active 导致它无法 self-release（唯一幸存 leader 时永久不可恢复），现在只允许 contacted leader 在 Ready+stable cut 下精确释放自己的 drain，其他成员仍要求 Active，新增真实单 voter 单元测试。测试编排也修正：journal applied 水位可能仅来自本地旧盘，`waitMetaRuntimeFollowerApplied` 现在要求 `LeaderID` 绑定，并在移除 replacement 前经它提交新 journal 记录、等待重启成员 applied 前进，避免在唯一 campaigner 仍旧 stale 时制造“priority-0 有新 tail 但不竞选”的无 leader 组合。同宿主多进程；跨机、掉电、24h、外部 supervisor、follower drain、正式性能仍 OPEN。见[记录](../../docs/authority-serving-drain-three-process-20261209.md)。

2026-12-09 Serving-drain 产品控制面（W6）：新增 `server drain begin|status|end`。`beginMetaServingDrain` 在真实 `Files.Quiesce` callback 内取 `QuiesceProof`，按 key 做 canonical JSON 后通过 `authority.serving_drain.begin` 记录 live leader 的 node/incarnation/term/activation/applied/head cut；提案用 detached context，避免 admin 连接中断丢失已开始的控制动作。产品 `metaServiceGeneration` 的 Gate/Admit（direct publish、mapping、create-with-lease 共用）读取按 NodeID 分键的 applied drain，active 时确定返回 `EBUSY`+`ErrServingDrained`；已 drain 的 Files generation 会退休，重启后即使 Authority Active 也不再发布，`/healthz` 保持 503，直到精确 node/id/epoch End。`status` 是 contacted process 的应用视图，不是 quorum 线性化读；`end` 错配在提案前 conflict，精确重试才幂等。单 voter weighted Authority + 真实 bolt/Memory Files 与产品 CLI 测试通过；`cmd/server` 54.631s、authority 138.869s。另修复队列里的 migration owner evidence canonicalization。外部 supervisor 三进程 begin→停/重启→replacement status→精确 End→原成员重新 activation、follower 转发、跨机、掉电、24h、正式性能仍 OPEN。见[记录](../../docs/authority-serving-drain-product-20261209.md)。

2026-12-09 真实 netns 改选后重新激活修复：iptables 两 follower 隔离解除后，旧 leader 曾以新 term/activation 重新当选，但 `/healthz` 一直 503 `Meta Files service is not published`，而 `/replicaz` 已是唯一 active leader 且 last=committed=applied。根因是 placement store 仍持有退役代的 publication admission，而 `BindAuthorityIdentity` 本身是 placement commit：它在新 `SetAdmission` 之前执行，被严格 generation gate 以 `ESTALE` 永久拒绝（诊断窗口内 2,716,857 条重复日志），且 `continue` 跳过了 ticker 形成热循环。新增 `activateMetaPlacementIdentity` 先安装新代 publication/sweep admission 再 bind，失败退避 1s；单元测试复现旧 gate 拒绝与新 gate 成功，真实三进程 netns gate `-count=3` PASS 7.71/8.74/8.77s，placement 9.109s、authority 135.788s。无卷格式/Sync/RF3/Lease 变更；跨机、掉电、正式性能仍 OPEN。见[记录](../../docs/meta-reactivation-admission-20261209.md)。

2026-12-09 W5 在线 GC 删除 crash 孤儿：三进程 timeline 先让真实子进程 `direct.begin`→RF3 upload→`direct.publish`（无 namespace mapping）并 SIGKILL；崩溃后与 operator end 后两次断言孤儿 object+descriptor 在三份 Data 根按字节存在（held sweep 与改选没有删除它）。改选后的 replacement 上再跑真实 `authority.maintenance gc`：自身 begin/end 复制围栏、prune 无引用 inventory，`Deleted=3`（崩溃孤儿 + 两次 `EBUSY` 发布尝试留下的 RF3 object），三根均无孤儿、三 Meta `fence:null`，baseline/after/crash baseline 全部读回，sweep 后新写仍提交。孤儿在 GC roots 中无引用，但仍受 Data `ProtectedUntil` 窗口保护；测试的 50ms protection + 1ms grace 只让窗口过期后的对象可见，不是替代共识的 TTL。`-count=3` PASS 3.56/2.92/3.14s，focused race 4.196s。同宿主；无 `--maintenance-gc` 的 netns 保留断言仍是诚实负向；跨机、掉电、24h、正式性能 OPEN。见[记录](../../docs/deletion-fence-three-process-20261209.md)。

2026-12-09 W4b-3 真实三进程围栏跨改选：在 W4b-2 的 held fence 上 `SIGSTOP` 持有 sweep 的 leader（其出站心跳绕过 relay），剩余两 Meta 选出更高 term 的 replacement；replacement 读到同一 id/epoch，新发布被 `EBUSY: deletion fence is active` 拒绝。`SIGCONT` 旧 leader 后追平 replacement 的 applied cut，`/replicaz` 断言角色不是 leader、仍保留同一围栏；旧 leader 的 GC 在 defer 里 `EndDeletionFence` 得到硬 `ErrNotLeader`，不会清除别人的围栏。operator 通过 replacement 精确 end，三进程 `fence:null`，经 replacement 写入/读回成功。`-count=3` PASS 3.47/3.25/3.25s（三个不同 fence ID；一次 old leader=meta-2、replacement=meta-1）。同宿主多进程；孤儿 RF3 sweep (W5)、跨机、掉电、24h retention、正式性能仍 OPEN。见[记录](../../docs/deletion-fence-three-process-20261209.md)。

2026-12-09 删除围栏 End 关停阻塞修复：`EndDeletionFence` 区分角色丢失/未激活/不稳定 cut，`endDeletionFenceWithRetry` 只重试 `ErrUnstableCut`。此前 leader 丢失后 GC 的 defer 会把 `ErrNotReady` 重试到 30s cleanup deadline，SIGQUIT 显示 `RPCServer.Close` ← `files.Server.Close` ← `Authority.Close` 被 GC RPC handler 卡住，SIGTERM 10s 内不退出。新增两 voter/follower 与三 voter TCP 测试（follower end <1s、journal 不动、围栏保持）；三进程测试关停恢复为 3.2–3.5s 正常退出。见[记录](../../docs/deletion-fence-end-classification-20261209.md)。

2026-12-09 W4b-2 真实三进程删除围栏：`TestMetaDeletionFenceReplicatesAcrossProcesses` 用真实产品 ELF 起三 weighted Meta + 三 RF3 Data，全部经过自有 TCP relay；写 baseline 后 `SIGSTOP` 一个 Data，在 leader 上调用认证 `authority.maintenance gc` 让 sweep 卡住、复制围栏保持在 apply 状态；三个 Meta 的 `deletion_fence.status` 返回同一 id/epoch，新 `direct` create 返回 `EBUSY` 且不提交；`SIGCONT` 后 GC 完成并精确 End，三进程均为 `fence:null`，新文件写入/读回成功。`-count=3` 1.44/1.30/1.49s，focused race 2.792s。同宿主多进程证据；fence 期间旧 leader 隔离/改选、孤儿 RF3 sweep、跨机与掉电仍 OPEN。见[记录](../../docs/deletion-fence-three-process-20261209.md)。

2026-12-09 W4b-1 打开 `--maintenance-gc` 启动门禁：不再无条件退出；`replicatedDeletionFenceAvailable` 要求非空且 Authority 非 nil 的 scope，缺失时 Meta 启动直接失败（`this Meta has no Authority scope`），GC Freeze 用同一判定；运行期 `freezeWithDeletionFence` 仍对 nil Authority fail closed。没有 TTL/本地 mutex/本地 quiesce 兜底，发布门禁、Lease/Fencing、RF3、Sync 与确认边界不变。`cmd/server` 52.923s、build 通过。真实三进程分区/leader 隔离与孤儿 sweep 仍 OPEN。见[记录](../../docs/online-gc-startup-fence-gate-20261209.md)。

2026-12-09 W4b-0 operator 删除围栏恢复：新增 admin RPC `authority.deletion_fence.status`/`end` 与产品命令 `compactfs server deletion-fence status|end`（`--id`+`--epoch` 必须来自 status，不接受“清除当前围栏”，无 TTL/自动清除）。`EndDeletionFence` 在 gate 内先核对已应用身份，错配在提案前 conflict，避免错配 apply 关闭 weighted 节点；无 Authority 时 status/end 均 unavailable。真实单节点 weighted RPC 与真实 CLI 覆盖非 admin、严格 JSON、错配不变更、精确清除 `fence:null`、幂等重放；focused `-count=3` 0.843s/0.650s、race 1.387s/1.342s。`--maintenance-gc` 仍拒绝，三进程分区与孤儿 sweep OPEN。见[记录](../../docs/deletion-fence-operator-recovery-20261209.md)。

2026-12-09 W4a 删除围栏 GC Freeze：`Store.GC` 的 Freeze 改为 `BeginDeletionFence` → 本地 `Files.Quiesce` → 精确 `EndDeletionFence`。End 在 sweep/quiesce 任何结果后都执行，使用独立于请求取消的有界 30s context，只对 cut 暂不稳定的 `ErrNotReady` 做 10ms→250ms 重试；最终失败明确报告围栏仍 active、写入冻结、需 operator 显式清除。没有复制 Authority scope 的旧 Meta 路径不再用本地 Quiesce 冒充，直接 fail closed。真实单节点 weighted 测试覆盖顺序、窗口内 EBUSY、成功/失败后的精确清除；`-count=2` 1.360s、race 1.890s。`--maintenance-gc` 仍拒绝启动，三进程分区与 operator 清除命令仍 OPEN。见[记录](../../docs/deletion-fence-gc-freeze-20261209.md)。

2026-12-09 W3 删除围栏提交点门禁：`metaServiceGeneration.Admit` 在原来的 term/activation/incarnation/epoch 检查后读取复制的 `DeletionFenceState`，active 时返回确定 `EBUSY` 包裹 `ErrDeletionFenceActive`；health `Gate` 不读围栏。`BeginDeletionFence`/`EndDeletionFence` 持有 Authority gate 完成提案，保证在途 prepare 先于 begin。placement 索引发布通过 `Store.SetAdmission` 在同一 prepare 内被拒绝；GC prune 走 `SetSweepAdmission`，缺失时 fail closed 回退普通门禁。真实单节点 weighted Authority 测试用阻塞 prepare 证明 begin 等待、随后发布被拒、精确 end 后恢复；placement 标量/批次负向与 fence-active `Store.GC` prune 通过。focused `-count=3` 0.31/0.41/0.32s、race 1.380s、`cmd/server` 54.779s。三进程分区、`Store.GC` begin/end、`--maintenance-gc`、跨机与掉电仍 OPEN。见[记录](../../docs/deletion-fence-publication-gate-20261209.md)。

2026-12-09 `TestMetaHashiCorpNetworkIsolationNetNS` 的 leader-change 段改用 publish-before-commit 子进程崩溃：子进程完成真实 `direct.begin`→RF3 上传→`direct.publish`（无 namespace 映射），fsync 精确 lease/session/handle witness 后 `SIGKILL`；父进程校验 `WaitStatus=SIGKILL` 并只从 durable witness 重建。veth 隔离选出替代 leader 后，旧 session/handle 的 begin/commit/publish_commit 均 `EBADF`、旧 plan `ESTALE`，新 writer 在旧 expiry 前获得同 inode/range（fence 2→3）。在线 GC 仍 fail closed（`--maintenance-gc=true` 使 Meta 以 `Raft online GC requires replicated deletion fencing` 退出），因此断言孤儿 RF3 object+descriptor 在三份 Data 根字节存在且不替换已提交映射，而非测试侧删除。PASS 19.335s、`-count=2` 38.632s、focused race 19.858s，binary `34ad6d23…`。跨机、掉电、24h retention 与正式性能仍 OPEN。见[记录](../../docs/direct-session-crash-leader-change-20261209.md)。

2026-12-09 新增显式 retention 配置：`server meta --maintenance-gc-grace`/`[meta.maintenance].gc_grace`、`--placement-prepare-ttl`/`[meta.placement].prepare_ttl`，以及 `server data --protection-ttl`/`[data].protection_ttl`、`--min-gc-age`/`[data].min_gc_age`。有效值为 0（保持库内 24h/10m 生产默认）或 1ms..24h；GC 客户端 grace 仍只能加长。短值只用于隔离测试/明确恢复窗口，不关闭 Sync/RF3/Lease/Fencing/CAS 或 publication freeze。TOML/CLI/override/负值/过短/过长测试通过，`cmd/server` 55.227s。见[记录](../../docs/retention-config-windows-20261209.md)。

2026-12-08 `TestMetaInitializationTransitionProductRolloutProcesses` 的 started-rollback 全生命周期现在覆盖真实“部分停止 marker”崩溃窗口：先用 `/replicaz` 找到真实 leader，只放行一个非 leader target 完成 target-stop RPC 并写出自己拥有的 stopped marker；另外两个成员的真实 endpoint 指向测试自有监听器（接受认证 dial 后不转发），因此仍是 serving、无 request、无 marker。此时 `SIGKILL` 产品协调者，断言 checkpoint 仍 `owner_drained`、无 target proof、无 completion、只有 victim marker。第二次运行只改写 runtime endpoints（request/intent/completion 不变）→ 已停成员从自己的 marker 恢复且不重拨（旧 endpoint 已死、marker 字节不变），另外两个成员被真实 RPC 停止；三个 marker 齐全后在 inventory/proof 之前再次 `SIGKILL`。第三次运行走离线 stopped-target 恢复重建 completions/inventory/proof，继续 control 复制、三 control-only、proof-bound quarantine、End → `closed`。PASS 13.22s（`-count=2` 22.881s），binary `390c48be…`，post-stop inventory `57a95e38…`。仍 OPEN：跨机、物理掉电、生产 operator drain 与正式性能。见 [记录](../../docs/started-rollback-partial-marker-crash-20261208.md)。

2026-12-08 `TestMetaInitializationTransitionProductRolloutProcesses` 新增 started-rollback 停机崩溃窗口：真实 target-stop RPC 停止三个 Meta target 后，父进程在 `owner_drained` 对真实产品 ELF target-proof 协调者发 `SIGKILL`，断言 `Signaled/SIGKILL`、checkpoint 仍为 `owner_drained`、target proof 未发布。恢复在 live Authority 不可达时改走 stopped-target 离线路径：逐根读取完全相同的 HashiCorp fence、要求 operation token 与全部 stopped marker，offline 重建 inventory/completions/proof，且不再打开 weighted source bbolt；随后完成 control 复制、三 control-only（`meta-2` term 5）、proof-bound quarantine 与 `closed`。PASS 11.18s。跨机、掉电、生产 drain 仍 OPEN。见 [记录](../../docs/started-rollback-target-proof-crash-recovery-20261208.md)。

2026-12-08 `TestMetaMigrationSourceCaptureProcesses` 继续到真实 serving leader SIGKILL：在 served leader 上留一个 published-but-uncommitted writer（真实租约/handle/RF3 object），对本 fixture 的 Meta 产品进程发 `SIGKILL`（断言信号退出与端口释放），替代 leader 在旧 token 过期前完成 FenceAll（fence 2→3），旧 session 的 begin/commit/publish_commit 全部 `EBADF` 且 leases=0，新 session 获得新 handle；重启被 kill 成员并追赶到同一 term 后，pre-cut inode 2/8192、post-cut 4096 与 failover 文件均可读回。PASS 11.18s，`-count=2` 连续 PASS；served `target-meta-1` term 2 → 替代 `target-meta-2` term 3。`assertOldSessionFenced` 必须先于 `assertReplacement`（前者要求 baseline 映射，后者写入替代内容）。跨机、掉电、生产 drain 仍 OPEN。见 [记录](../../docs/hashicorp-serving-leader-kill-20261208.md)。

2026-12-08 `TestMetaMigrationSourceCaptureProcesses` 继续到真实 HashiCorp serving：对激活后的真实三进程 target 用 `CollectHashiCorpInitializationTransition` 收集 whole-transition proof（leader 前后 sandwich + 三成员 local capture + seed/hold/restore/Complete 绑定，6 个 negative case 全部拒绝），`Prepare...ForVerifiedTransition` 持久化 serving release plan，`Resume...` 发布逐成员 authorization；leader 达到 `/healthz` 200 后 direct client 读回 pre-cut `before-source-capture`（inode 2，size 8192）并写入/读回 `after-cut-target.bin`。`-count=2` PASS 8.41s/8.65s，served leader `target-meta-2` term 2，proof `6066a5c8…`，plan `8de0492c…`。测试复用 `pauseMetaMemberCaptureData` 只暂停本 fixture 自己的 target Data；SIGSTOP 后还需等待 in-flight heartbeat 排空（`last==commit==applied` 稳定 250ms）才能固定 capture cut，这是显式测试窗口而非产品 drain。leader SIGKILL、旧 writer 拒绝、生产 drain、跨机与掉电仍 OPEN。见 [记录](../../docs/hashicorp-serving-from-real-source-20261208.md)。

2026-12-08 `TestMetaMigrationSourceCaptureProcesses` 继续到真实 HashiCorp activation：启动三个 target Data（空目录）满足 RF 门禁后，用真实 conversion receipt/seed/restore/state 收集 activation transition intent 并发布逐成员 activation release；真实三进程完成 activation，leader 写出 attempt+complete，三节点 `Active=true, Ready=true`，但业务仍被 serving hold 拒绝（`Meta first-start serving authorization unavailable`，health 503）。PASS 7.56s，leader `target-meta-2` term 2。serving release、pre-cut 读回、post-cut 写、leader SIGKILL、生产 drain、跨机与掉电仍 OPEN。见 [记录](../../docs/hashicorp-activation-from-real-source-20261208.md)。

2026-12-08 `TestMetaMigrationSourceCaptureProcesses` 从真实 capture/receipt 启动三成员 held HashiCorp target：`PrepareHashiCorpAuthorityRootSet`/`Seed`、三份 first-start restore sidecar 与 bundle、activation/serving hold、三份 native root materialize，再以真实 `compactfs meta` + `hashicorp-raft` + mTLS/peer pin 起三进程并选出 leader（PASS 7.68s，term 2）；断言 held 时业务 RPC 与 health 均不服务且 hold digest 一致。未执行 activation/release、未起 target Data，serving、pre-cut readback、post-cut write、leader SIGKILL、旧 writer 拒绝、生产 drain、跨机与掉电仍 OPEN。见 [记录](../../docs/hashicorp-target-from-real-source-20261208.md)。

2026-12-08 `TestMetaMigrationSourceCaptureProcesses` 继续到真实 conversion receipt：停止后原生 plan 复现 fence ID，发布捕获的 membership sidecar，构造真实三成员 TLS target manifest，运行 `PlanHashiCorpAuthorityConversion` 再由 `VerifyHashiCorpAuthorityConversion` 只读复核。PASS 6.36s，receipt 绑定 source fence/Authority/native ID 与 target digest；尚未启动 target HashiCorp 进程。seed/first-start/serving、生产 drain、跨机与掉电仍 OPEN。见 [记录](../../docs/real-source-conversion-receipt-20261208.md)。

2026-12-08 `migration-fence fence` 新增 `--native-preview-file`，`migration-native` 新增 `materialize --capture --domain --output`；Meta 端 `metaNativePreview` 在 `Files.Quiesce` barrier 内哈希 namespace/placement/已物化 writerlease，校验 live cut、domain watermark、capture 来源 digest 后把 preview ID 安装进 fence。fence 文件自带 preview、重复 preview、非空 fence native ID 或缺 preview 服务均 fail closed；preview 失败不留下 fence。真实三进程 capture→preview fence→停止→Authority plan→独占 native plan 同 ID PASS 5.84s；生产 drain、跨机与掉电仍 OPEN。见 [记录](../../docs/native-preview-fence-20261208.md)。

2026-12-08 `server migration-authority-conversion inspect` 上线：复用 plan 的路径参数（不接受 `--created-at`），从磁盘重读 artifact/receipt 与全部 source 证据，比较 payload 与 capture 并重跑 constructor 级绑定与 target 绑定，不写文件。篡改 payload 或 receipt 都被拒绝；focused `-count=3` 5.224s、race 3.023s。真实三进程全链、生产 drain、跨机与掉电仍 OPEN。见 [记录](../../docs/authority-conversion-receipt-cli-20261208.md)。

2026-12-08 新增 `server migration-native plan`：从显式 stopped native domain 文档生成 canonical `prepared` native migration manifest，作为 conversion receipt 的输入。命令对每个 source 取得独占 state lock，因此运行中的 Meta/Auth 持有的 DB 会被拒绝（`owned by another process`），且失败不留下 manifest。重复 name、未知字段、`..` target、错误版本均 fail closed；focused `-count=3` 与 race 通过。真实三进程 capture→plan→conversion→seed→serving、生产 drain 顺序、跨机与掉电仍 OPEN。见 [记录](../../docs/native-migration-plan-cli-20261208.md)。

2026-12-08 新增 `server migration-authority-conversion plan`：离线校验 stopped source、capture、membership、prepared native manifest、target manifest 与 durable fence，发布 CPFSAIM1 image artifact 及 canonical conversion receipt（no-replace；`--created-at` 为精确重试身份）。缺参、native 水位漂移、membership fork、非 `prepared` native phase 均 fail closed 且不写 receipt；单节点真实 weighted/raft fixture 正/负与 race 通过。真实三进程统一生命周期、生产 drain、跨机与掉电仍 OPEN。见 [记录](../../docs/authority-conversion-receipt-cli-20261208.md)。

2026-12-08 新增 `migration_weighted_offline_process_linux_test.go`：真实产品 ELF 三 weighted Meta + 三 RF3 Data，写入并 backend-sync 4 KiB 后按 Data→Meta SIGTERM 做 operator drain；逐成员用导出 planner 生成 hashicorp/v1 manifest，再以真实 `server migration-authority prepare|rollback` 处理三个 stopped Authority 根。断言 destination 仅 `authority.db`+`authority-migration.json`（无 `raft/`/`raft.db`）、digest 可重算、quarantine 原子移动、重复 rollback fail closed、源 `authority.db` 不变；从原根重启 weighted 后读回文件且 cut 不回退。PASS 2.73s、`-count=3` 7.919s、focused race 3.944s，ELF `d2440ac3…`。source plan 仍由导出 planner 生成，不是 live `migration-rollout step`；真实三进程 HashiCorp 消费、生产 supervisor drain、跨机、掉电与正式性能仍 OPEN。见 [记录](../../docs/weighted-offline-migration-rollback-20261208.md)。

2026-12-08 控制复制根保留整个 Authority 根（manifest v2）：初版只复制 `<root>/hashicorp`，而 `--authority-control-only` 启动 Raft 前要从同一根重开 durable journal 与 target manifest，缺根无法恢复 fence/hold。现在复制整个停机 Authority 根；manifest v2 新增 `control_root` 并强制 `destination == control_root/hashicorp`；复制配置改为 `SourceRoots`+`ControlRoots`，要求与 target 成员集精确相等、绝对、无 symlink、源根必须是目录、成员间与源/控制间不重叠；`started-rollback-control` 从 `--hashicorp-authority-destination-dirs` 读源根；End 绑定改为比较 runtime `directory` 与 `control_root`。复制后仍要求 `hashicorp` 聚合 digest 等于 proof 的 post-stop inventory；v1 manifest 明确不兼容，不得改写原停机根补全。focused normal/race 与 cmd 两包通过；真实 target-stop→proof→control→quarantine→control-only→End→`closed` 全链、跨机与掉电仍 OPEN。见 [记录](../../docs/started-rollback-control-copies-20261208.md)。

2026-12-08 `started-rollback-quarantine` 现在与 End 共用 `resolveControlBoundAuthority`：带 `--started-rollback-control-manifest` 时，quarantine 不再要求已停止的原 Authority 端点存活，而是从 `control_members` 复制集群解析唯一 ready leader，并在同一 leader 上按精确 hold 执行；manifest×proof×operation×target 离线绑定与“每成员恰好打开记录复制根”的门禁与 End 共用。缺/多 control member 在任何 RPC 前失败；不带 manifest 的旧路径不变。真实 target-stop→proof→control→quarantine→control-only→End→`closed` 整链仍未联合演练，跨机与掉电仍 OPEN。见 [记录](../../docs/started-rollback-control-end-binding-20261208.md)。

2026-12-08 `started-rollback-end` 现在能把 End 绑定到控制复制集群：新增可选 `control_members`（每成员 `/v1/control` 端点、admin config、复制根目录），旧 runtime 保持 canonical；`--started-rollback-control-manifest` 存在时先做离线绑定校验（manifest×proof×operation×target 的 identity、target digest、重算 proof 摘要、post-stop inventory、成员集），再要求 runtime 成员一一对应且目录等于 manifest 记录，逐成员认证 status 解析唯一 ready leader（同 cluster、hashicorp-raft、同 term/LeaderID、leader 携带精确 hold），最后在该 leader 上回放 Begin 并执行 exact End。真实三进程 control-only 测试新增产品解析断言（三份复制选出 meta-2，term=3，PASS 3.87s）；真实 target-stop→proof→control→quarantine→End→`closed` 整链仍 OPEN，跨机与掉电仍 OPEN。见 [记录](../../docs/started-rollback-control-end-binding-20261208.md)。
2026-12-08 新增 `server migration-rollout started-rollback-control`：在 `target_stopped` checkpoint 之后、quarantine 之前，校验 durable intent、target proof、operation 与全部 stop completion 后，把停止的 Authority 根逐字节复制到显式 control 根，重新 Inspect 控制根要求聚合 digest 与 stop proof 相同，并发布 canonical/no-replace control manifest。原根不写入；目标已存在只接受逐字节相同；不联系 Authority、不启动 Raft。真实三成员 fixture normal/race 与漂移/重叠/覆盖负向通过。真实 target-stop 产品全链、control 集群联合 End 与 `closed`、跨机与掉电仍 OPEN。见 [记录](../../docs/started-rollback-control-copies-20261208.md)。
2026-12-08 `server meta --authority-control-only` 现在是已实现的默认关闭恢复模式：只打开已有 durable fence+held operation 的 Authority，启动 HashiCorp Raft 并提供 authenticated `/v1/control`、`/replicaz`、`/healthz`；不打开 native metadata、placement、Files 或 lease，所有 serving 方法在 Authority 检查前被拒绝。真实单节点 HashiCorp + mTLS 测试验证 held token、serving 拒绝、owner-drain Begin 返回同一 durable hold、exact End 和 End 后重启拒绝（PASS 2.94s，focused race 4.31s）。真实三进程测试从 stopped 根的逐字节复制启动 control-only 集群，三成员全部确认 apply 后才停止 target，任一时刻只有一个 ready leader，拒绝 serving、异 token Begin 与重复 End，原根树摘要不变（PASS 3.24s）。复制根产品化、target-stop RPC→proof→quarantine→`closed` CLI 链、跨机与掉电仍 OPEN。见 [三进程记录](../../docs/meta-authority-control-three-process-20261208.md)。

2026-12-08 Real restart/End rehearsal: after product started-rollback prepare, all Meta target processes can stop and restart from the same roots; the fenced quorum stays inactive and Files/serving RPCs are refused. Meta operation End now uses the exact durable Authority hold when the in-memory owner-drain registry has no operation, but only if no Files service is published and Authority is inactive; active-serving paths remain generation-bound. Product-ELF probe PASS 11.44s (term=5, cut=35). The test still stops by parent Run cancellation, not the target-stop RPC marker; target-proof/quarantine/End-to-`closed`, cross-host and power loss remain OPEN. See [record](../../docs/started-rollback-restarted-fenced-end-20261208.md).

2026-12-08 `authority.migration.fence.begin` 在 serving generation 已退役
（`ErrMigrationOwnerDrainGenerationNotFound`）时改走 `metaDurableFenceBegin`：模板 identity 校验后，从
durable fence+hold 精确读回 fence、operation 与 byte-identical owner evidence；token-only hold 或
不同 identity fail closed。该路径只恢复原始 barrier proof，不重新 drain。真实单节点 weighted
Authority 测试通过；完整 target stop→quarantine→End、跨机、掉电仍 OPEN。见
[记录](../../docs/migration-fence-owner-evidence-durability-20261208.md)。

2026-12-08 Meta `authority.migration.fence.begin` 已绑定 generation registry 的 `BeginWithFence`，并把 callback-scoped owner evidence 透传到 started-rollback prepare；真实产品 ELF 探针 `probe11-kvc9lj` 通过 fence+Begin+owner proof+离线 owner-proof 重放（9.24s）。该探针仍是同宿主 loopback、monolithic target/Authority fixture；target stop→quarantine→End、跨机、掉电与正式性能 OPEN。见 [记录](../../docs/migration-rollout-started-rollback-fenced-begin-20261208.md)。

2026-12-08 Real product-ELF Meta conversion rehearsal: opt-in `TestMetaInitializationTransitionProductRolloutProcesses` (`CPFS_META_ROLLOUT_PRODUCT_BINARY`) keeps the real three-Meta + three-RF3-Data first-start fixture and external lifecycle commands, but every mutating `Step` is a separate `compactfs server migration-rollout step` process. All CLI inputs are materialized (canonical maps plus an admin-only identity file); nine product ELF invocations reach prepared→fencing→starting→target_confirming→release_pending→serving with `driver=product-elf` records. Same-host/loopback only; Auth service, started-rollback CLI lifecycle, cross-host, power loss and formal performance remain OPEN. See [record](../../docs/migration-rollout-product-elf-20261208.md).

2026-12-07 `started-rollback-end` now recovers the crash window between a durable Authority End and the local checkpoint write. A token-absent Status result is accepted only through the exact immutable fence/migration check, then advances `quarantine_partial` (or retained `hold_ended`) to `closed` without replaying Begin/End, owner drain or quarantine. Completed members must exactly equal the target proof set for `quarantine_partial`, `hold_ended` and `closed`. A validated `closed` checkpoint is checked against its target proof and durable rollout state before operation/runtime/credential loading, so post-retirement retries are local and idempotent. This is same-host crash-state recovery; real target-process CLI, cross-host, power-loss and formal performance remain OPEN. See [record](../../docs/migration-rollout-end-crash-recovery-20261207.md).

2026-12-07 Started-rollback operation artifacts now require a 32-character lower-case hex migration ID, 64-character lower-case hex token and 64-character lower-case hex fence digest before any remote call. Focused malformed-identity regressions pass; the complete target-process lifecycle and physical qualifications remain OPEN. See [record](../../docs/migration-rollout-operation-identity-preflight-20261207.md).

2026-12-07 `started-rollback-owner-proof` now rejects an empty durable checkpoint path during CLI preflight, before any Authority status, Begin or Proof RPC. This is local fail-closed input validation; the complete target-process lifecycle, cross-host, power-loss and formal performance remain OPEN. See [record](../../docs/migration-rollout-owner-checkpoint-preflight-20261207.md).

2026-12-07 `started-rollback-target-proof` now checks for a retained target proof before loading target admin clients or Cancel/Wait helpers. It re-enters the exact Authority owner barrier and resumes through completion/inventory/proof validation without another Stop/Wait. Real target-process CLI rehearsal and physical qualification remain OPEN. See [record](../../docs/migration-rollout-target-proof-retained-resume-20261207.md).

2026-12-07 `server migration-rollout started-rollback-end` now checks complete quarantine coverage, executes authenticated End under the exact owner barrier, recovers only token-absent response loss, and persists `hold_ended` then `closed`. See [record](../../docs/migration-rollout-started-rollback-end-20261207.md).

2026-12-07 `server migration-rollout started-rollback-quarantine` now re-enters the active exact-token Authority hold, reloads target/Authority manifests and rollback inventory, quarantines only pending target proof members, and persists `quarantine_partial`; End remains a later explicit stage. See [record](../../docs/migration-rollout-started-rollback-quarantine-20261207.md).

2026-12-07 `server migration-rollout started-rollback-target-proof` now composes explicit target runtime descriptors into a staged Stop/Wait/stopped-marker/inventory action after validating the active owner barrier and owner checkpoint. It writes only the no-replace target proof and `target_stopped` checkpoint; quarantine and Authority End remain later executor stages. See [record](../../docs/migration-rollout-started-rollback-target-proof-20261207.md).

2026-12-07 `server migration-rollout started-rollback-owner-proof` now performs the staged owner-proof hand-off: it validates the target/runtime binding, re-enters an active Authority hold with the exact token, requests authenticated Proof, retains no-replace evidence and owner envelope files, and persists the owner_drained checkpoint. It does not stop targets, quarantine roots, or End the operation. See [record](../../docs/migration-rollout-started-rollback-owner-proof-20261207.md).

2026-12-07 Current HEAD `2ee1c541` Meta HashiCorp veth/iptables product netns normal/race passed (15.811/20.580s and 8.652/12.847s) with rebuilt ELF SHA `d96a9c83...`; majority loss, stale fencing, restart and target-stop inventory remain same-host evidence only. See [record](../../docs/current-head-netns-2ee1c541-20261207.md).

2026-12-07 `server migration-rollout started-rollback-prepare` validates live Authority/target identity, computes the manifest-bound rollback inventory digest and calls authenticated Begin before durable HoldStarted binding. It does not claim owner proof, target stop, quarantine or End. See [record](../../docs/migration-rollout-started-rollback-prepare-20261207.md).

2026-12-07 Test-only Meta netns leader census now scans all reachable `/replicaz` members, retains excluded/unreachable reasons, rejects multiple active-ready leaders, and requires matching non-zero Term/LeaderID before `waitMetaRuntimeLeader*` returns. Focused normal/race census tests pass with opt-in product netns disabled; no production protocol or cross-host/power-loss claim. See [record](../../docs/netns-leader-census-20261207.md).

2026-12-07 `server migration-rollout started-rollback` now requires explicit Authority service, owner evidence path, owner identity and incarnation. The service must match the Authority control endpoint path; each owner-proof callback calls authenticated `operation.proof`, binds fence source identity to those explicit values, materializes callback evidence with no-replace retention, and persists a canonical owner envelope at the supplied owner-proof path. Retries accept only exact bytes; this is CLI wiring/fail-closed evidence only, not a complete product lifecycle, cross-host or power-loss qualification. See [record](../../docs/migration-rollout-cli-owner-proof-live-20261207.md).

2026-12-07 `started-rollback` now canonicalizes each explicit Cancel/Wait executable and binds its SHA-256 while loading the runtime descriptor; every retry rechecks the bound file before `exec`, and missing/replaced helpers fail closed before lifecycle RPCs. This is same-host replacement hardening only, not exec-FD pinning, owner drain, target proof, cross-host or power-loss evidence. See [record](../../docs/migration-rollout-helper-executable-binding-20261207.md).

2026-12-07 The started-rollback CLI now supplies the quarantine adapter's batch callback, avoiding one full manifest/inventory preflight per member while retaining idempotent retry and per-member fallback semantics. This is a local orchestration optimization only; complete lifecycle, cross-host, power-loss and formal performance remain open. See [record](../../docs/migration-rollout-quarantine-batch-20261207.md).

2026-12-07 Current HEAD `bcd210be` Meta HashiCorp product netns/veth gate passed normal 15.769s and race 17.340s with real three Meta/three RF3 Data processes, majority loss, stale fencing, restart and target-stop batch inventory. Same-host only; no cross-host, power-loss or formal performance claim. See [record](../../docs/current-head-network-isolation-bcd210be-20261207.md).

2026-12-07 The complete started-rollback CLI live rehearsal remains blocked by missing durable intent/operation hold, real owner proof, conversion receipt, authenticated Authority End/EndStatus, per-target admin helpers and quarantine roots; existing target-stop fixtures are insufficient and must not be promoted to a full PASS. See [record](../../docs/started-rollback-cli-live-blocker-20261207.md).

2026-12-07 The started-rollback CLI enables bounded parallel target Stop and completion callbacks through the typed runtime builder. Inventory remains one shared read after every stopped marker; completion paths are checked for overlap. This is a local orchestration optimization, not a formal performance or cross-host/power-loss result. See [record](../../docs/migration-rollout-target-parallel-runtime-20261207.md).

2026-12-07 The backup restore readiness fixture uses a 5s Data lease with a 30ms heartbeat so race/full-suite scheduling cannot expire the lease between the final readiness probe and the single first mutation; lease-expiry failover remains outside this test.

2026-12-07 `raft_backup_e2e` 首次 mutation 前要求三 Data `/healthz` 租约存活，再以 `/replicaz` 验证 Meta Leader/Ready/Active/VotingReady、LeaderID/Term，并保持 50ms 稳定窗口；mutation 不重试。该屏障只修复测试启动竞态，不改变生产门禁或确认边界。见 [记录](../../docs/raft-backup-readiness-20261207.md)。

2026-12-07 `registerNode` 的连续失败诊断改为每个注册 goroutine 一个 1 秒窗口并汇总 suppressed 次数；首次失败和恢复后的新失败仍立即记录。RPC seed 顺序、重试等待、lease/Authority gate 和确认边界不变。见 [记录](../../docs/node-registration-retry-log-throttle-20261207.md)。

2026-12-07 Current HEAD product Meta HashiCorp netns and iptables gates were rerun normal/race after CLI assembly changes; real processes, DROP counters, stale writer fencing, restart and convergence passed. Scope remains same-host network evidence.

2026-12-07 Follow-up path hardening rejects symlinked admin credential files referenced inside the runtime descriptor before `cluster.LoadConfig`; the focused normal/race negative covers this escape path.

2026-12-07 Follow-up hardening binds every started-rollback Authority/target admin RPC config `ClusterID` to the loaded target manifest before any dial; mismatches fail closed and are covered by focused normal/race tests.

2026-12-07 `server migration-rollout started-rollback` now has a separate explicit runtime path. It requires canonical operation/owner-proof files, checkpoint/identity/frontier, completion+intent maps and a runtime descriptor containing Authority and every target member's endpoint/admin config/stop request/completion directory/Cancel/Wait argv. It binds the existing runtime builder and quarantine adapter; hook executable identity is rechecked before each invocation. Legacy step/rollback command contracts are unchanged. This is CLI assembly/fail-closed input evidence only; real product three-member execution, cross-host, power-loss and formal performance remain OPEN. See [record](../../docs/migration-rollout-started-rollback-cli-20261207.md).

2026-12-07 Current HEAD `cee6700d` re-ran `TestMetaHashiCorpIptablesNetworkIsolationNetNS` with the built product ELF and namespace-local Raft-port DROP rules under normal and race settings; both passed fencing, stale-write rejection, restart/recovery and convergence. This is same-host iptables evidence only; cross-host, power-loss or formal performance claim is not made. See [record](../../docs/current-head-netns-multiwriter-20261207.md).

2026-12-06 Weighted Meta command assembly now publishes a target-owned stopped marker after the accepted target Run returns cleanly; supervisor recovery can consume it without redialing. This does not add inventory, Authority End/quarantine, serving, cross-host or power-loss evidence. See [record](../../docs/hashicorp-target-stop-stopped-marker-20261206.md).

2026-12-05 `migration-authority-first-start prepare|inspect|rollback` now exposes the offline HashiCorp pre-start plan/checkpoint executor. It binds the source fence/membership and existing member package artifacts, prints immutable prepare results, and quarantines only an unstarted package on rollback. CLI wiring does not start Raft, convert WAL/native state, fence owners, or grant serving; command regression covers dispatch/action validation and the Authority package has real three-member evidence. See [record](../../docs/hashicorp-prestart-package-cli-20261205.md).

2026-12-05 Data response signing reuses a verified secret only when the original request signature and complete transfer identity plus exact target/operation/object scope still match. A changed verified context is rejected; standalone callers still use fresh credential verification. No RF3, Sync or response-proof format change. See [record](../docs/request-auth-context-binding-20261205.md).

2026-12-05 Data authorization now returns the claims from the successful request verification and the response signer reuses its request-scoped derived secret, with a fresh VerifyCredentials fallback for standalone callers. This only removes duplicate token parsing/MAC work inside one HTTP request; revocation, transfer scope, RF3, Sync and response signatures remain unchanged. See [request MAC hot path](../../docs/request-mac-direct-fields-20261205.md).

2026-12-05 HEAD `3f94c946` 真实产品 `TestMetaHashiCorpIptablesNetworkIsolationNetNS` normal 6.846s/race 9.600s 重跑通过；三 Meta+三 RF3 Data、iptables Raft 端口隔离、少数派拒写、旧 writer fencing、重启追赶和 `Last=Committed=Applied=50` 均保留在 disk4。仍是同宿主证据。见[记录](../../docs/meta-iptables-network-isolation-3f94c946-20261205.md)。

2026-12-05 `migration-authority-seed` now rejects action-irrelevant non-empty flags (`prepare --bundle`, rollback source/receipt/image/bundle, sidecar source-fence/membership/capture/image/quarantine) instead of silently ignoring them. See [record](../../docs/migration-authority-seed-action-flags-20261205.md).

2026-12-05 `migration-authority-seed sidecar` now preflights all destination directories, existing sidecars, and bundle before any publication; malformed/drifted inputs fail before writes, while the remaining per-file publication is still non-atomic offline evidence. See [record](../../docs/migration-authority-seed-sidecar-preflight-20261205.md).

2026-12-04 HEAD `616d655a` 重跑 `TestMetaHashiCorpIptablesNetworkIsolationNetNS` 的真实产品 normal/race：三 Meta+三 Data namespace、iptables Raft 端口隔离、少数派拒写、旧 writer fencing、替代选主、恢复收敛均通过；保留根和日志在 disk4。证据仍限同宿主，不外推跨机/掉电/正式性能。见[当前证据](../../docs/meta-iptables-network-isolation-616d655a-20261204.md)。

2026-12-04 aligned Meta node.heartbeat now returns already validated request bytes; only register/generation drift re-encodes after gate ACK. No Authority/lease/Sync/registry semantics change. See [micro-optimization record](../../docs/meta-registration-heartbeat-reuse-20261204.md).

2026-12-04 Meta iptables/netns 证据与 Auth weighted veth stale 窗口分开维护；不把同宿主网络测试外推跨机/掉电。见[记录](../../docs/auth-weighted-live-stale-netns-20261204.md)。

2026-12-04 `TestMetaHashiCorpIptablesNetworkIsolationNetNS` 当前 normal/race 运行三 Meta+三 Data 独立 namespace，按 Raft 端口 DROP 验证少数派、旧 leader/stale writer 和恢复 cut；同宿主证据，weighted Auth stale-live 窗口仍OPEN。见[记录](../../docs/meta-iptables-network-isolation-20261204.md)。

2026-12-04 migration-fence capture-source 需要 request-file/evidence-file，TOML为既有[migration_fence]。输出文件含完整原镜像，0600/no-replace/file+parent Sync；已发布后任何失败保留原件，stdout只摘要。Meta复用实际Files.Quiesce/Proof；真实3weighted Meta/3RF3Data覆盖中间业务后旧cut拒绝及fresh fence。 见[实现与实测](../../docs/weighted-source-capture-20261204.md)。

2026-12-04 Meta state8每次公开Step在owned helper OS进程运行；私有stdin传窄RPC配置、独立FD返回类型检查点。pending和首次serving检查点SIGKILL后真实新PID恢复，原Meta/RF3Data与业务/换主/冷恢复断言保留；Meta源quiesce及grant前缀仍明确fixture。 见[进程恢复与验证](../../docs/hashicorp-coordinator-process-recovery-20261204.md)。

2026-12-04 migration-rollout 新初始化转换显式 bool及source-image目录、intent/proof/plan、member HTTP origins/admin配置；RPC共享meta/auth身份，secret运行时传入。新增公开Step真实Meta/RF3Data lane，Meta源quiesce明确fixture，原opaque lane保持独立。 见[实现与验证范围](../../docs/hashicorp-rollout-initialization-transition-20261204.md)。

2026-12-04 真实三Meta/三RF3Data首启测试通过activation Prepare/Resume固定原清单，再保留旧publisher精确重试与原业务/换主/冷恢复；business负控确认旧历史raw读回拒绝而新intent原字节恢复。不是coordinator/serving whole-proof消费者或繁忙/cross-host/性能资格。 见[实现与实测记录](../../docs/hashicorp-activation-transition-intent-20261204.md)。

2026-12-04 真实Meta3/RF3Data3夹具在原owned-Data STOP/CONT窗口直接认证whole collector，六负控/原seed与首leaderraw锚/零授权检查保留。采集成功不替换旧opaque plan，busy可用性、生产coordinator和正式性能仍OPEN。 见[实现与实测记录](../../docs/hashicorp-whole-initialization-transition-20261204.md)。

2026-12-04 Meta 仅精确放行 capture_init_transition/capture_member_init_transition，保留 Files owner generation 与现有门禁。capture-init-transition/capture-member-transition 只接受新严格 DTO，后者绑定整份原 leader 文件 SHA，未知方法不回退，沿原 no-replace+Sync 证据发布。 见[实现与真实验证](../../docs/hashicorp-initialization-transition-capture-20261204.md)。

2026-12-04 meta_registration_gate.go 只复用64有界调度器执行真实 LeaderBarrier，mutex仅排队；late不得加入已封轮，caller取消不连坐。Run正常及早失败都先cancel+Background join再Authority/native Close。正确性 TestMetaRegistrationGateReal 普通/race实跑；Linux screen默认Skip，显式 CPFS_REGISTRATION_SCREEN=1，CPFS_REGISTRATION_SCREEN_ROOT须新未存在disk2/4目录、CPFS_REGISTRATION_SCREEN_RESULT须已存在自有父目录、CPFS_REGISTRATION_SCREEN_VARIANT=parent|candidate。生产不读这些测试变量。 见[实现与固定A/B记录](../../docs/meta-registration-cohort-20261204.md)。

2026-12-04 migration-rollout 新增 --hashicorp-first-start-serving-history / [cluster.migration_rollout].hashicorp_first_start_serving_history，默认 false，必须显式 hold。v7 只 staging；Meta 真实 fixture 改为 protocol2并核六阶段 history、typed capture/member v2，保留 owned Data 心跳暂停的既有限定。 见[实现与实测记录](../../docs/hashicorp-serving-authorization-history-20261204.md)。

2026-12-04 Meta member捕获不借leader Files owner，仍走exact管理旁路及原认证/缓存撤销。capture-member新增--leader-evidence-file和migration_fence.capture_leader_evidence_file；真实Meta正面采集明确暂停仅自有Data的40ms心跳，三Meta始终运行，立即CONT后保留全RF3/换主/冷恢复；busy失败原证保留，不更改完整frontier判据或心跳配置。 见[接口与实测记录](../../docs/hashicorp-member-state-capture-20261204.md)。

2026-12-04 migration-serving-release 使用 cluster.migration_serving_release TOML、默认 2m whole-operation timeout；prepare 固定 UTC authorized-at，proof<=32MiB、map<=64KiB。resume 不注册新 proof/time/completion/service 参数；输出只含摘要，stdout 错误保留已持久副作用。实际 Meta 夹具通过 CLI prepare/resume 与 API exact retry，不更改原进程/业务断言。 见[执行与验收记录](../../docs/hashicorp-serving-release-plan-20261204.md)。

2026-12-04 新 effects CLI/Meta handler 复用原窗口和 no-replace file/dir Sync 证据发布；实际三 Meta/三 RF3 Data normal/race 覆盖 held 成功、业务 tail 拒绝且无输出文件。 见[实测记录](../../docs/hashicorp-initialization-application-effects-20261204.md)。

2026-12-04 Meta publishes an immutable initialization record only with actual active Files after FenceAll→Bind→openNamespaceServices; capture fixes that pointer and validates generation/life twice within the Authority window. Keep original Files Begin/cached revocation path and active.Store(nil) retirement order. capture-init uses32 MiB source/48 MiB JSON/64 MiB RPC only for this method. See [record](../../docs/hashicorp-product-initialization-capture-20261204.md).

2026-12-04 Gateway follower test now retains its replica endpoint before Gateway/Run startup using the existing listener owner; original bind-conflict race FAIL is retained, production unchanged. Isolated parent+one-test affected normal/race/full/vet/pure build pass on1639 frozen inputs. Pending initialization capture was archived and excluded, then must be restored/requalified. See [record](../../docs/metadata-replica-gateway-listener-20261204.md).

2026-12-03 Opt-in COMPACTFS_META_FIRST_START_SERVING_ROOT runs TestMetaFirstStartServingWeightedToHashiCorpProcesses on an owned disk2/disk4 root. Real3 MetaServer.Run/3 RF3 Data cover source native/fence assembly, v2 held→Complete-still-held→real FenceAll/Bind/service init→explicit fixture-proof grants, original-inode new writer before old lease expiry, backend full readback, graceful failover, minority refusal and cold recovery. Only minority cleanup admits typed io.EOF as an unconfirmed remote close after local join; healthy Close remains nil and survivor/health/cut/recovery checks remain. External proof consumer/operator/physical/performance qualification stays OPEN. See [Meta process record](../../docs/meta-hashicorp-first-start-serving-process-20261203.md).

2026-12-03 Meta installs required first-start admission at bootstrap dispatch, Files RequestAdmission before refresh/resolution/watchers/Other, generation and health, and the entire Data/compute nodes route. Only original authenticated consensus/migration/Data register-heartbeat control bypasses policy; all original distributed gates remain. CLI/TOML `hashicorp-first-start-serving-hold` defaults false and selects staged rollout v6 only. Real v2 MetaServer.Run activation/proof consumer remains unqualified. See [record](../../docs/hashicorp-first-start-serving-hold-20261203.md).

2026-12-03 Weighted Meta registers `namespace→writerlease` with Authority `RegisterNativeWALSuffix` after the real writerlease manager registers its scalar/batch Stage callbacks and before Raft Start. Existing placement→namespace NativeRange remains distinct. Product wiring tests count final range saving2 plus create completion saving1, while preserving backend64KiB readback. HashiCorp/paired and unsupported command shapes keep original behavior; no CLI/TOML flag or volume change. See [record](../../docs/authority-native-wal-suffix-screen-20261203.md).

2026-12-03 `migration-rollout --authority-service meta|auth` / TOML `authority_service` wires one Authority/native bundle, selected service evidence and durable scope into the coordinator. Owned `CPFS_MIGRATION_AUTHORITY_SERVICE` reaches lifecycle commands; `migration-fence` rejects invalid/mismatched nonempty scope before config/dial/RPC for fence/clear/status. Empty scope retains default Meta routing and the legacy two-service contract. The opt-in Meta evidence producer composes actual weighted Authority, Bolt namespace/core/Files and the production adapter; it is not a full RF3/process rollout. See [record](../../docs/migration-rollout-authority-service-20261203.md).

2026-12-03 `server migration-rollout` now accepts first-start restore bundle and initializing seed inventory flags. When both explicit per-member Authority destination/quarantine maps are present, the legacy single Authority destination/quarantine flags may be empty; the coordinator and CLI enforce the same fresh-root condition. This only closes local operator input assembly; weighted-WAL/native conversion, external fencing, cross-directory atomicity, cross-host and power-loss qualification remain open. See [first-start CLI inputs](../../docs/migration-rollout-first-start-cli-20261203.md).

2026-12-02 HEAD `814bfaea` extends the weighted Linux netns product gate: the old leader stays alive through replacement, and after veth restoration an authenticated stale write is rejected without advancing its cut before catch-up. Main normal/race `cmd/server` and full pure-Go gates pass. This remains same-host evidence; cross-host, power-loss, operator fencing and weighted-WAL/native conversion stay open. See [record](../../docs/meta-weighted-netns-stale-leader-20261202.md).

2026-12-02 Added `server migration-authority prepare|rollback` as a strict
operator wrapper around `ExecuteAuthorityMigration` and
`RollbackAuthorityMigration`. It emits the canonical migration manifest and
SHA-256 digest after rereading the published/quarantined directory, uses the
existing no-replace staging/rename boundaries, and reports
`wal_converted:false`. This is an offline Authority directory executor only:
it does not create HashiCorp WAL/state, copy native domains, start Raft, or
claim weighted conversion, cross-host, power-loss or operator-fence evidence.
See [CLI record](../../docs/authority-migration-cli-20261202.md).

2026-12-02 Current weighted Meta veth/netns majority-loss gate at `2225bbc2` passed normal10.889s and race-harness12.520s with three product Meta/three RF3 Data. The still-live old-leader stale-write window is not covered; see [record](../../docs/meta-weighted-netns-current-2225bbc2.md).

2026-12-02 Current product HashiCorp iptables/netns majority-loss gate at `2225bbc2` passed normal8.593s and race-harness9.213s with three Meta namespaces, RF3 Data and gateway. It remains same-host evidence only; see [current gate](../../docs/meta-hashicorp-iptables-netns-current-2225bbc2.md).

2026-12-02 meta_raft registers placement->namespace NativeRange only from immutable weighted identity after namespace/placement registration. The real MetaServer.Run scalar gate counts original stopped journal commands and two saved Authority Tx, including actual cleanup. Do not move this into shared registerPlacement. See [record](../../docs/meta-native-range-wiring-20261202.md).

2026-12-02 Weighted `registerPlacement` installs both the original batch committer and the exact-proof committer from the same opened Authority identity. The proof path calls `TransactBatchWithPostCommitProof`; non-weighted/HashiCorp/paired stores expose neither lane. Existing admission/readiness checks still run per call. See [record](../../docs/files-whole-file-postcommit-proof-20261202.md).

2026-12-02 Meta Files runtime wiring builds `IssueBatchAtGeneration` from per-activation `metaServiceGeneration.check`. The generation check and RF3 ticket signing happen inside one fresh Authority view; canonical begin/prepare hits take a separate fresh Gate, and only the explicit generation-bound capability can skip the middle Gate. Plain external/local batch issuers keep the historical admission. Full tests/vet/build pass. See [record](../../docs/direct-begin-prepare-gate-reuse-20261202.md).

2026-12-02 An opt-in Linux netns/veth gate starts the same product `gw`, three weighted Meta, and three RF3 Data binaries, then invokes `server migration-fence fence|status|clear` and `writerlease` as separate product subprocesses. It validates authenticated mode-0600 evidence and the Files quiesce proof, an unchanged application cut while three voters remain live, explicit file/create/writerlease rejection, stale-cut and wrong-ID refusal, and exact-ID clear followed by a successful backend-synced write. Normal/race harness runs pass on disk4, but this is same-host evidence only and does not cover cross-host, power loss, external operator fencing, Auth migration control, or weighted WAL/native conversion. See [product netns evidence](../../docs/migration-fence-cli-product-netns-20261202.md).
2026-12-02 Namespace Files config optionally binds `CreateLeaseBatch` only from the immutable weighted Authority identity. The callback is the engine's real `TransactBatch`; HashiCorp/paired/non-weighted engines never advertise or emulate it. Every call still enforces leader/readiness/activation, so a follower or unavailable leader fails closed. See [create+lease range](../../docs/files-create-writerlease-range-20261202.md).

2026-12-01 `server migration-fence fence` now validates proof version, quiesced state, exact stable source cut and non-empty JSON before replacing evidence in a complete `MigrationRollout` fencing environment. Bare standalone responses retain compatibility; external operator drain/fence and cross-host/power-loss evidence remain open. See [CLI proof gate](../../docs/migration-fence-cli-proof-gate-20261201.md).

2026-11-30 HashiCorp product netns iptables gate (opt-in) isolates only per-member mTLS Raft ports via an owned token chain; HTTP stays reachable. It proves same-host follower/majority loss, stale leader rejection and catch-up only, not cross-host or power-loss.
2026-11-30 registerPlacement now wires explicit weighted placement PublishBatch through Authority.TransactBatch. Consensus identity is captured at construction; unstarted/follower/inactive does not change installed capability but original admission still rejects. Hashi/paired keep scalar. Real Open/scope/inactive tests and full affected N/R pass; no default Files consumer or throughput claim. See [publication batch](../../docs/placement-publication-batch-20261130.md).

2026-11-30 Raft Meta activation fence reasons use bounded term/Activation audit text. The complete opaque Incarnation remains in the Authority identity and every journal entry; valid long generations must still open Files. `TestMetaRaftLongIncarnationActivation` exercises Run with three Data nodes, authenticated SDK create/backend Sync/full readback, exact generation and stopped-journal fence validation. No Config limit, RPC or volume-format change.

2026-11-29 release+acquire 组装由 `metaNamespaceScope` 在 weighted Meta 激活时捕获同一 Authority、writerlease manager 与 term/Activation；default 与动态 child 从同一 scope 复制可选 callback。HashiCorp/paired 保持 nil及原即时cleanup/scalar，原generation fresh Gate与native commit admission不变。真实认证default/后创建dynamic namespace接线回归覆盖同manager完整token替换与immutable cache epoch、stale native generation拒绝；固定三对同宿主 screen 已通过，c1/c8 +10.7448%/+14.0008%；正式及物理资格仍 OPEN，见[报告](../../docs/files-release-acquire-screen-20261129.md)。

2026-11-29 Corrective current HEAD `11daf32c` plus the fallback fix Meta HashiCorp product netns/veth normal/race passed (15.79s/17.14s) with the ordinary multi-member PeerNodeID fallback restored; static member NodeID remains the Raft identity. Same-host evidence only. See [current Meta/Auth gate](../../docs/meta-auth-hashicorp-netns-current-11daf32c.md).

2026-11-29 Meta HashiCorp product netns now keeps the old leader process alive through replacement, restores its veth, and rejects the first direct stale write before catch-up; normal/race opt-in runs pass. This is same-host evidence only; it does not qualify cross-host, power-loss, operator drain/fence, or WAL/native conversion. See [live stale gate](../../docs/meta-hashicorp-live-stale-netns-20261129.md).

2026-11-29 Meta product HashiCorp netns fixture now uses a per-run token for bridge, namespace and veth names instead of PID-only names. Current product normal/race runs pass after the fix; Meta/RF3/lease/fence behavior is unchanged and remains same-host evidence. See [netns harness record](../../docs/netns-harness-unique-names-20261129.md).

2026-11-29 `migration-rollout step` 通过 `MigrationRollout` 的 durable `starting` resume gate：再次执行 transfer/target start 前复核 Meta/Auth fence evidence，篡改或漂移保持 phase 并 fail closed。该 CLI 仍不执行 operator drain、WAL/native conversion 或跨机/掉电证明，详见 [`migration-rollout-start-resume-fence-revalidation`](../../docs/migration-rollout-start-resume-fence-revalidation-20261129.md)。

2026-11-29 `migration-authority-seed prepare` 通过真实 weighted Authority 正向/负向回归：source 先关闭让公开 planner 读取 durable `raft/`，重开后捕获 membership、安装 fence、发布 CPFSAIM1/target，正向生成 fresh member 与 inventory，缺失 sidecar 在创建 destination 前 fail closed。normal/race 仅是同宿主 CLI 证据，不等价 WAL/native conversion、operator drain/fence、跨机或掉电。见 [`seed CLI e2e`](../../docs/authority-hashicorp-seed-cli-e2e-20261129.md)。

2026-11-29 `migration-rollout` CLI 新增 `hashicorp_source_membership` / `--hashicorp-source-membership`，传给 coordinator 作为 weighted→HashiCorp 的 source membership evidence；缺失或漂移在外部 Stop/Fence 前拒绝，仍不执行服务 drain、WAL/native conversion 或跨机/掉电证明。见 [`migration-rollout-source-membership`](../../docs/migration-rollout-source-membership-20261129.md)。

2026-11-29 新增 `migration-authority-seed prepare`：CLI 只组装现有离线
`PrepareHashiCorpAuthoritySeed`，读取 source/target manifest、成员目录 map、durable fence、CPFSAIM1
image、quarantine 和可选 seed inventory；weighted source 必须传 membership sidecar。它不启动 Raft、
不执行服务 stop/fence、不转换 weighted WAL，详见 [`authority-hashicorp-seed-cli`](../../docs/authority-hashicorp-seed-cli-20261129.md)。

2026-11-29 T 私有 MetaServer.Run wrapper 在原 body 全部 cleanup 后才写诊断 JSON，配置/写出错误不改变原服务返回；它不进入 server 生产组装。

2026-11-28 meta_file_gate为每代Files提供fresh Gate cohort：queued64+active64（至多128），无linger/cache，晚到者下一轮；独立caller取消、all-selected取消round、空间反压、Close seal/join且失败保留owner。meta_raft在FenceAll/Bind后登记owner，失败startup同retirement重试；健康Gate/Admit不改。Stats仅attempts。全QA/772审计及真实race产品netns通过，三对c8+10.3548865741%只属同宿主诊断。 见[实现与实测](../../docs/meta-files-gate-cohort-screen-20261128.md)。

2026-11-28 weighted-only Files AcquireBatch组装候选未采纳：真实三对c8中位4.9902600961%未达原5%，全部接线/close stats已撤回。生产default/child仍原scalar，HashiCorp/paired与格式/Sync未改。 见[筛选记录](../../docs/files-acquire-range-screen-20261128.md)。

2026-11-28 Current product Meta HashiCorp and weighted netns/veth gates passed
normal/race from pure-Go ELF source `1c7050e` (15.665/17.369s and
21.859/23.999s); disk4 work roots, namespaces and owned processes were cleaned.
The `-race` invocation instruments the harness only; the spawned product stays
pure Go. This is same-host Linux evidence and does not prove cross-host,
power-loss, WAL/native conversion or operator drain/fence. See
[`docs/meta-auth-hashicorp-product-netns-current-1c7050e.md`](../../docs/meta-auth-hashicorp-product-netns-current-1c7050e.md).

2026-11-28 `writeMigrationFenceEvidence` now rejects final and ancestor
symlinks before creating the temporary evidence file or renaming it. The
standalone `migration-fence --evidence-file` path therefore cannot redirect
output through a parent symlink; missing components remain valid. Evidence
JSON, authenticated RPC, rollout binding, sync and confirmation boundaries are
unchanged. See [`docs/migration-fence-evidence-path-guard-20261128.md`](../../docs/migration-fence-evidence-path-guard-20261128.md).

2026-11-27 current `8d619a6` HashiCorp Meta netns/veth normal/race 通过（19.377s/25.318s），真实 race product ELF 覆盖三 Meta/三 RF3 Data 的多数派、少数派拒写、替代选主和重启追赶；仅同宿主 Linux，不是跨机、掉电或默认 engine 切换。见 [current gate](../../docs/meta-auth-hashicorp-netns-current-8d619a6.md)。

2026-11-27 current `8d619a6` weighted product netns/veth gate normal/race 通过（29.012s/29.897s），race 使用真实 race product ELF；覆盖 follower/majority loss、minority reject、old leader SIGKILL、replacement 和 restart catch-up。证据只限同宿主 Linux，不是跨机、掉电或默认 engine 切换。见 [current gate](../../docs/meta-weighted-netns-current-8d619a6.md)。

2026-11-27 当前 HEAD Meta HashiCorp netns/veth normal/race 通过（16.772s/16.918s）；三 Meta/Data 真实进程覆盖多数派、少数派拒写、替代选主和旧状态追赶。race 只覆盖 harness/control plane，不能写成 spawned product race；见 [当前门禁](../../docs/meta-auth-hashicorp-netns-current-98b3b9a.md)。

2026-11-27 direct.prepare 同 RPC 读证明候选筛选未采纳：主树保持原 fresh Gate/fresh RF3 与1384/e5a，私有候选仅留disk4；局部轮数变化不作吞吐、事务或生产API结论。见报告 `docs/direct-prepare-read-proof-screen-20261127.md`。

2026-11-27 eventual replica-only 可选私有 listener factory 仅替换原监听点，nil 保持 net.Listen，验证/native打开和 RPC join→receiver/store 关闭顺序不变。runtime 重启 fixture 由父 TCP socket 持续占端口，每次 FileListener duplicate 交真实服务拥有，临时 FD 必关；离线父 socket 不 Accept/不产生 ACK，但可排队 TCP，不能称 endpoint 消失。

2026-11-26 registerNode 完整失败扫描后按 min(heartbeat,1s) 等待，避免30ms heartbeat/500ms lease因固定1s退避放大一次超时。实际单voter Authority ViewBarrier、认证注册RPC与Data HEAD回归必须先观测gate阻塞失败，再取原expiry，区分恢复ACK和无ACK超期拒绝；fixture按所有权停止/join再关闭。原backup E2E403缺AuthCode，不能以独立target PASS宣称已归因。见 [记录](../../docs/node-registration-backoff-20261126.md)。

2026-11-26 Raft Meta 每个 Files runtime 固定捕获 authority Term/Activation，default 与动态 child 共用 fresh ViewBarrier generation Gate；health 从同一 immutable published bundle 取 Files/gate，检查后复核 bundle 未替换。direct native commit 另在 Engine.Transact prepare 中纯 Status 校验固定代际，再原 durable writerlease.Validate，不递归 Authority gate。MetadataCacheEpoch 对该 runtime 固定。仅此 direct 跨代提交窗口新增门禁；generic metadata、兼容 HTTP transfer 与后台写回跨代边界仍待独立处理，CloseLocal/Sync 不包永久 generation guard。

2026-11-26 external Auth批签票：Raft Meta把rawBatch放在同一次fresh Meta ViewBarrier内调用，external返回client.IssueBatch，本地nil复用逐票local signer。Auth升级在先，Meta在后；旧Auth拒绝batch时不自动重试或回退。paired/eventual仍用scalar。详见 [Auth batch](../../docs/auth-grant-batch-20261126.md)。

2026-11-26 `migration-fence fence` 现在读取 rollout 的 fencing 环境：自动选择 Meta/Auth evidence path，并校验 phase 与 migration/authority/native IDs；显式路径和环境路径不一致或身份不匹配时在输出前 fail closed。详见 [rollout binding](../../docs/migration-fence-rollout-binding-20261126.md)。

2026-11-26 current `dac78fe` 的 Meta HashiCorp netns/veth product gate 普通/race 通过（10.086s/11.358s），使用 `/root/compactfs/bin/compactfs` 纯 Go product binary 和 disk4 隔离根；覆盖 veth 多数派、替代选主及旧 leader 重开追赶。race 只覆盖 harness/control plane，不能写成 spawned product binary race；详见 [current gate](../../docs/meta-auth-hashicorp-netns-dac78fe.md)。

2026-11-26 `migration-fence fence --evidence-file` 在 authenticated fence 成功后将同一 JSON response 以 0600 临时文件、文件 fsync、原子 rename 和父目录同步发布；最终 symlink/非 regular 路径 fail closed。该文件只绑定 Meta/Auth quiesce response，不能替代 native drain、跨节点/跨物理机、掉电或生产 rollout 证据，详见 [evidence file](../../docs/migration-fence-evidence-file-20261126.md)。

2026-11-26 `migration-fence --service meta|auth` 现在显式选择 Meta 或 Auth 控制面：Meta 使用 `/v1/control` 和 MetaNodeID，Auth 使用 `/v1/auth/control` 和 RPC NodeID `auth`；Auth 未提供 `--server`/`--gw` 时 fail closed。它只发送 authenticated migration RPC，不停止服务或复制 native/WAL；同宿主路径/身份回归不等于跨节点、跨物理机、掉电或生产 rollout 证据，详见 [Auth migration-fence CLI](../../docs/auth-migration-fence-cli-20261126.md)。

2026-11-26 `migration-fence --fence-file` 复用 bounded stable-FD reader：Linux `O_NOFOLLOW|O_NONBLOCK` 后复核 regular/尺寸，非 Linux 保留最终 symlink 前置拒绝；严格 JSON/duplicate/trailing 校验不变。该步只绑定本机 fence 输入，不证明 operator drain、跨节点 fencing、跨目录、跨物理机或掉电；详见 [fence file FD binding](../../docs/migration-fence-file-fd-binding-20261126.md)。

2026-11-26 `migration-rollout` 与 `migration-target-state` 的 NodeID→state-directory map loader 现在使用 bounded stable-FD reader：Linux `O_NOFOLLOW|O_NONBLOCK` 后复核 regular/尺寸，非 Linux 保留最终 symlink 前置拒绝；canonical/duplicate/trailing JSON 语义不变。该步只绑定本机 operator 输入，不证明服务 drain/fence、跨目录、跨物理机或掉电；详见 [map FD binding](../../docs/migration-target-state-map-fd-binding-20261126.md)。

2026-11-25 新增离线 `migration-target-state transfer|rollback` operator CLI：它读取
`[cluster.migration_target_state]` 或等价 flags 的 canonical target manifest、inventory 和
NodeID→state-directory map，直接调用 Authority target-state transfer/rollback wrapper，并输出 JSON
结果。该命令不启动/停止服务、不执行 fence、不复制 native、不导入 WAL/snapshot；逐目录发布可部分完成，
rollback 只做可重试 quarantine，不能宣称跨目录、跨物理机、掉电或生产切换资格。详见
[CLI 说明](../../docs/authority-hashicorp-state-transfer-cli-20261125.md)。

2026-11-25 新增 `migration-fence` operator CLI：`cpfs server migration-fence fence|clear|status` 以 admin 身份通过 `/v1/control` 调用 `authority.migration.*`；省略 `--server` 使用身份 `meta_server`，`--gw` 可显式选择 Gateway。`fence` 文件限制为 64 KiB 普通非 symlink JSON，并拒绝未知字段、尾随值与重复 key；clear/status 在 Files 退休后仍由 Authority handler 处理。命令不停止服务、不复制 native 目录，不能宣称跨机、掉电或生产 rollout 资格。详见 [CLI 说明](../../docs/migration-fence-cli-20261125.md)。

2026-11-25 Meta weighted/paired control plane 新增 admin-only `authority.migration.fence|clear|status`：fence 在当前 published `Files.Server` 的 `Quiesce` callback 内取得 `QuiesceProof`，再由 Authority 做当前 term quorum barrier、registered native watermark recheck 和 durable fence；响应区分 pre-fence stable cut 与 post-fence diagnostic status。安装后 Files 可被主循环退休，但 clear/status 不依赖 active Files，避免自锁。这只是 Meta 本地 proof；Auth 无等价 native quiesce，不能宣称 Meta/Auth、跨机或掉电迁移完成。见 [Meta migration proof](../../docs/meta-migration-admin-20261125.md)。

2026-12-02 The immutable weighted Authority branch also binds `EntryGateFold.CreateLeaseAdmission` to the same captured `metaServiceGeneration.Admit` used for direct mapping admission. `PublishCommitClose` is enabled only when the placement store supports publication batches. HashiCorp, paired and non-weighted assemblies leave both unset and retain the old entry Gate. No RPC/wire, Authority entry, volume format or Sync boundary changes. See [record](../../docs/files-entry-gate-fold-20261202.md).

# cmd/server：分布式存储服务命令

2026-11-26 Raft Meta 的 default/child namespace `IssueBatch` 复用一次 fresh Authority ViewBarrier 签发一个对象的 RF3 三个独立 grant；callback 只调用 raw local/Auth issuer，禁止从 gate 内递归 Meta Check/Transact/ViewBarrier。失败/取消丢弃整批凭据；paired/eventual 仍走 scalar fallback。该第一阶段在后续external Auth batch中进一步合并成单RPC/单Auth snapshot；Meta gate仍持有到签票结束，性能以真实交错 A/B 为准。详见 [Meta RF3 grant batch](../../docs/meta-rf3-grant-batch-20261126.md)。

2026-11-26 `migration-rollout` CLI/TOML 新增 `meta_quiesce_evidence`、`auth_quiesce_evidence`、
`native_drain_evidence`；operator confirm/rollback command 必须写入这三份 bounded 文件，rollout
会重算 SHA-256 后才接受 proof。它不执行服务 stop/fence/native/WAL 迁移，只收紧证据绑定。

2026-11-26 current `48992ca` `TestMetaHashiCorpNetworkIsolationNetNS` 真实复跑通过
11.991s：三个 Meta/三个 RF3 Data 进程使用自有 namespace/veth，覆盖多数派、少数派拒写、
替代选主和旧 leader 重开追赶；仅是同宿主 Linux 网络证据，不是跨物理机、掉电或生产资格。

2026-11-25 更新：HashiCorp 独立进程 relay gate 现在在旧 leader 终止、新 leader 提交后，使用
原 authority/native state 与原 relay 地址重开旧 Meta，验证启动前 native domain 重建和 committed
tail 追赶；Meta HTTP endpoint 仍仅作直连控制面，结果不代表跨机/掉电资格。

2026-11-25 新增 Linux opt-in `TestMetaHashiCorpNetworkIsolationNetNS`
（`COMPACTFS_META_HASHICORP_NETNS=1`）：真实产品 Meta/Data 进程分别运行在三个自有
network namespace，通过 bridge/veth 进行 mTLS HashiCorp 选主、单 follower 隔离、双 follower
丢多数派、旧 leader 替代与同 state 重开追赶。Data 广播使用 bridge 地址，保证 Meta namespace
内的健康/heartbeat 回连是真实可达路径；证据仍限同机内核网络，不扩展为跨物理机或掉电资格。

2026-11-25 current `87de481` 在 durable target-state rollout 接线后重跑该 product netns gate 10.03s；Authority-only
对应 gate 1.45s。两次均使用 disk4 隔离根和纯 Go 构建，owned namespace/bridge/process 清理完成；只重绑同机 Linux
网络证据，不证明 target-state transfer、跨物理机、掉电或生产迁移。

`server migration-rollout step|rollback` 是 HashiCorp/native 切换的 operator CLI：它只组装
`cmd/cluster.MigrationRollout`，从 CLI 或 `[cluster.migration_rollout]` TOML 读取 state、两套
Authority/native 目录、quarantine、目标 engine/version 与五个 JSON direct argv，HashiCorp 目标另读取
canonical target manifest、state inventory、NodeID→state-directory JSON map 和 target quarantine；可选 source
inventory/map 会在 stop/fence 后由 coordinator 调用 transfer，rollback proof 后调用 target quarantine，输出 durable
phase/done。CLI 会拒绝缺失或非 canonical 的目标输入，rollout 每次恢复都会重新检查成员摘要并绑定 target digest；详见
[`authority-rollout-target-preflight`](../../docs/authority-rollout-target-preflight-20261125.md)。
它不拥有服务进程，也不把现有 `server promote`/`auth promote` 当作 native migration；target/rollback proof、
bundle preflight、旧 writer fence 和跨目录原子性边界由 rollout coordinator 保持。

每空间 runtime 开启 1024 笔 Namespace RAM change journal，提供 files.ReadMetadataChanges；复制 authority 的 incarnation/epoch/term/activation 组成 MetadataCacheEpoch。构造失败关闭已接管资源；journal 仅作异步失效，不改变多数派、同步或备份边界。实际组装回归见 namespace_runtime_test.go，缓存限制见[说明](../../docs/metadata-client-cache.md)。

继承[命令层约定](../AGENTS.md)。`New` 返回真实 `server` 命令；本包拥有
init、meta/data/compress、旧 gateway、promote/supervise、migration-rollout、maintain、backup/namespace-backup。
同一 namespace/authority/native 数据库的所有权集中在本包，不为 nested action 再拆生命周期。

- `command.go` 绑定 flags 并组装；通用配置直接用顶级 `conf`。实际存储参数和构造复用
  `cmd/storage.Profile`，共享 HTTP/WebSocket、gateway 租约、Raft 材料复用 `cmd/cluster`。
  不生产导入 auth/gw 等命令包，不增加命令转发或私有参数镜像。
- `server meta` 的 `[meta.consensus]`/`--consensus-*` 入口由 `cmd/cluster` 共享解析；
  HashiCorp override 在加载角色 JSON 后、打开 listener/Authority 前应用并重新校验，
  默认仍沿用 weighted，缺 TLS/静态成员/pin 或 engine 降级会 fail closed。
- Linux opt-in `TestMetaHashiCorpStartupFailover` (`COMPACTFS_META_HASHICORP_INTEGRATION=1`)
  通过真实三份 `MetaServer.Run`、Gateway/Auth/Data 组装验证 HashiCorp mTLS transport、namespace/placement
  提交、leader 停止重选、无多数派 mutation 拒绝和旧节点恢复；它只证明同机 loopback 命令层接线，不能替代跨物理机网络或掉电资格。
- Linux opt-in `TestMetaHashiCorpNetworkIsolationRealProcess` (`COMPACTFS_META_HASHICORP_PROCESS=1`)
  additionally asserts that the selected follower relay actually receives rejected Raft connection
  attempts while blocked and accepts a new connection after restoration; this strengthens the
  same-host relay evidence without claiming a host firewall or cross-machine partition.
  使用独立 Meta/Data 产品进程和每个 HashiCorp mTLS 成员自有 TCP relay；阻断一个 relay 后多数派继续提交、被隔离
  进程保持存活且不推进，恢复后追赶；再阻断两个 peer relay 验证 active leader 丢失和 mutation 拒绝，最后终止旧 leader
  验证替代者提交。HTTP endpoint 保持直连仅用于状态/业务控制，因此这是同机 Raft transport relay 证据，不是整机网络、跨机或掉电资格。
- Linux opt-in `TestMetaHashiCorpNetworkIsolationNetNS` (`COMPACTFS_META_HASHICORP_NETNS=1`)
  使用真实 bridge/veth 与 named network namespace，不依赖进程内 relay；测试通过 Data bridge advertisement
  让 Meta 从 namespace 内完成三节点健康回连，并验证真实 veth down/up 后的多数派提交、追赶、无多数派拒写、
  replacement election 和旧 state 重开。详见 [Meta HashiCorp netns gate](../../docs/meta-hashicorp-netns-20261125.md)。
- `init.go`、`init_raft.go` 一次生成各角色凭据、可选最多64个 namespace 和每空间1..16组
  AK/SK、独立 Meta/Auth 固定加权成员和0600一次性投票材料。失败清理本次产物、拒覆盖。
- `meta*.go`、`ha.go` 使用 `fs/replica` 组装 namespace/placement 域；外层持 writer 锁，
  注入 Namespace 不重复加锁。Raft 节点注册先做 quorum 和 Data/Compute 持久门禁 ACK，
  RF3就绪后才激活文件服务。新 term/Activation 撤下旧服务再关闭 core；停止 Apply 后才关 native DB。
  weighted Raft Meta 把 `writerlease.revoke|fence|list` 转交 `writerlease.AdminHandler`；
  paired/eventual 等无持久 lease manager 的路径由 `namespaceRegistry` 明确拒绝，不能落到节点注册 handler。
  `server writerlease list|revoke|fence` 只使用 admin 身份加载配置并调用认证 RPC；exact revoke 必须显式携带
  list 观察到的非零 `{id, epoch, fence}`，不自动探测或重试 mutation。`-c` 是应用 TOML，
  `--cluster-config` 是 admin 身份 JSON；selector 使用独立参数，file/range 必须带非空 namespace ID。
- `snapshot.go` 的 `server snapshot create` 只通过 admin 身份调用 `authority.snapshot.create`，wire 请求是严格的
  空 `{}`；成功输出 generation/index/term/commit/applied/bytes/SHA-256，不把描述误当成远端安装、WAL 裁剪或
  可恢复声明。`MetaServer.Run` 按精确 method 把 RPC 交给 `authority.AdminSnapshotHandler`；真实 leader 仍由
  `CreateLocalSnapshot` 的 quorum gate、participant 完整性和持久发布决定，CLI 不做自动重试或覆盖 generation。
- `raft.go` 的 `server raft compact-wal` 只通过 admin 身份调用 `authority.raft.compact-wal`，wire 请求严格为空
  `{}`，成功输出 typed `RaftWALCompaction` JSON。该控制方法默认关闭；Meta 只有显式传入
  `--allow-raft-wal-compaction` 或设置 `[meta.raft] allow_wal_compaction=true` 才暴露，未启用返回 not-found 且
  不调用 compaction。CLI 没有 index/generation/term/boundary 参数；server 继续由 Authority 的 guarded active
  snapshot、leader、read barrier、domain watermark 和 verified proof 决定唯一 cut。启动、恢复和 snapshot 创建
  均不自动调用。
- `meta_snapshot_install.go` 拥有 namespace/placement 共用的 retained-backup 安装事务：完整校验 Authority
  payload 后安装同父目录 fresh candidate，要求 Published/Durable，再以唯一 backup 保留旧 target、NOREPLACE
  发布 candidate 并逐次同步父目录。journal 初始内容先写同目录私有临时文件，执行 write、fsync、close 后才以
  NOREPLACE 原子发布；后续 `prepared -> rolling_back -> rolled_back` 状态更新也以临时文件、fsync 和原子替换
  发布，绝不原地写最终 journal。journal 中的 candidate/backup/failed 必须匹配对应 target 的
  `.<base>.compactfs-(candidate|backup|failed)-<24 hex>` retained-name 形状，篡改路径或截断 JSON 均拒绝。
  发布或最终验证失败时，拒绝的 target 移到新的 failed sibling（不删除），原 backup 以 NOREPLACE 恢复为
  target；`rolling_back` 在移动任何 target 前持久化，恢复完成后再持久化 `rolled_back`，只有全部 rename 和
  父目录 sync 成功后才删除 journal。即使 target 已恢复、backup/candidate 已消失而 journal 尚存，下一次启动也能
  完成清理并从 fresh candidate 重装；旧版无 phase 的同类残留只按此保守路径清理，绝不把未验证 target 当作安装成功。
  无 journal 且现有 target 已通过完整 payload/cut 复核时不创建 candidate 或新 backup，重复 pending 启动幂等；
  任何已有 backup 均保留。
  target 空白/根路径、symlink/类型不符、损坏 payload、未验证 candidate 和 journal/文件系统矛盾均 fail
  closed；swap 只支持 Linux `renameat2(RENAME_NOREPLACE)`，其他平台在修改目标前明确 unsupported，备份
  永不自动删除。candidate 在 journal 发布前验证/发布失败时没有独立所有权证明，当前不自动清理并作为 ISSUE
  保留；生产 snapshot 上限覆盖一百万 placement 对象，`MaxBytes` 仍为 Authority 1GiB 总限。
- `meta_snapshot_startup.go`/`meta_raft.go` 的 weighted Meta 顺序固定为：先把 metadata/index/authority 统一为
  Abs+Clean，并拒绝 authority 与 metadata/index 相等或任一方为另一方 ancestor 的路径；在读取 pending cut 前
  完成 listener、Advertise、InstallBootstrap 和 RuntimeConfig；临时 Authority 打开后先用
  `PendingWeightedSnapshot` 和独立 `InspectSnapshotForConfig` 验证 durable v2 cut，再尝试 `InspectLocalSnapshot`。
  只有 durable Raft anchor/hard state 与独立 `InspectSnapshotForConfig` 完整验证通过后，本机 journal 不可验证才
  关闭临时 Authority、调用 `InstallSnapshotBase` 重建 destination NodeID 的 base、重开并逐字段核对安装后的 cut，
  之后才处理 native 域。跨 NodeID 只允许走这条 base 重写路径；payload、Raft cut 或身份任一未验证均 fail closed。
  namespace 用 `meta.CheckNamespaceSnapshot` 绑定 applied/Bytes/SHA256。显式 `consensus.engine=hashicorp-raft`
  仍先完成全部 namespace/placement/writerlease participant 注册并调用 HashiCorp 激活回调；HashiCorp 自己恢复
  其快照/WAL，weighted pending-cut 安装门禁不被绕过。placement 从已认证/已提交 payload 的
  只读 `CheckSnapshot` 取得 source `format/storage-identity`，从现有 final target 或缺失时 Open 将初始化的
  `clusterstore/v1:`+规范化 final path 独立取得 local identity；`InstallSnapshot` 显式接收 source/local 双身份，
  最终 target 由 `VerifySnapshotRebase` 重新绑定完整源 Bytes/SHA256、local identity、applied 与仅排除 identity 的
  逻辑 fingerprint。journal v2 分开保存 source payload 与 rebase 后 local candidate 的 Bytes/SHA256，exact-cut 和
  crash retry 都按 candidate 元数据复核，不能把 source 物理摘要当成 local 文件摘要；旧 v1 journal 严格拒绝。
  writerlease 在真实临时 Authority + `writerlease.Manager.RestoreSnapshot` 上复用生产
  decoder/validator，不接受仅 `{version,applied}`。两域都先安装并验证 fresh candidate，再各自备份旧 target、原子
  发布和 sync 父目录；所有替换完成后才 `meta.Open`、`clusterstore.Open` 和注册 domain/participant。跨域失败可能
  保留已完成的单域替换，但不会打开新句柄，下次启动按 journal 重试。
- namespace 由 `replica.NewEngine` 自动注册 state machine、watermark 和 snapshot participant；placement 注册
  `store.Apply`/AppliedSequence/participant；`writerlease.New` 必须最后注册。全部完成后只调用一次
  `StartWeightedRaft`，不覆盖其默认 `RestoreLocalSnapshot`，因此 target 在 Start 前恰为 candidate cut，同步 Raft
  tail 再从该 cut 重放。跨 NodeID placement participant 必须携带可信 source identity，让 source-authored tail 在
  local identity pin 下应用。启动前 durable pending snapshot 走上述安装门禁；运行中 InstallSnapshot 若因本地
  Authority journal 不覆盖 base 而命中精确 `ErrSnapshotRestartRequired`，`MetaServer.Run` 必须先关闭 Raft、
  native Services/Store、HTTP listener、transport、Authority 和路径锁，再返回携带 cut 的 typed error。weighted
  入口只对该类型错误做 200 ms 起指数退避、最多三次无进展的 `MetaServer.Run` 重试；更高 generation/index/term
  视为进展，非 sentinel 不重试，ctx/SIGTERM 保持正常退出。每次重试都重新绑定 listener 并重跑 pending inspect、
  Authority base/native install、participant 注册和 Raft restore/tail replay，不能复用未关闭的活动资源。只有全部
  cleanup defer 成功才返回 sentinel；`namespaceServices.Close` 即使 file service 先失败也继续关闭 native runtimes，
  任一 runtime/Authority/HTTP/transport close 失败都会转成普通 blocked error，禁止 supervisor 重开。
- `namespaces.go`、`accounts.go`、`resources.go` 保持共享根 DB、独立 scope/core/cache/codec，
  可信在线 catalog 的资源构造成功后才发布，改名保留 ID。撤销 ACK 用冻结的同一游标；
  先停止全部文件服务，再关各 core 和共享 DB。`storage.ForNamespace` 只借用外层资源。
- `backup*.go`、`namespace_backup.go`、`roots.go` 在 quiesce 和统一 authority barrier
  捕获协调镜像，上传在屏障外；保护根和生命周期持久化，未知发布结果保守保留。
  单空间恢复保留其他租户及当前/选中保护根并集，保留WAL前缀、追加有界替换记录。
- `data_auth.go` 属于数据传输签名和回执验证，不是独立 Auth 服务。
  对象范围及 wire 复用 `fs/cluster/data`、`fs/cluster`，不复制协议 schema。
- `http_lifecycle.go` 仅组装 Data/Compute：关闭准入、取消 BaseContext、停止并等待注册，
  有界 Shutdown/Close 连接后仍 join 全部已进入 handler，最后关 inventory/codec/设备/锁。
  不用普通 WebSocket listener helper替代这个资源安全边界。
- `pprof.go` 仅为显式配置的 `server meta|data` 提供独立诊断 listener，默认关闭；
  `--pprof-listen`/`[meta|data].pprof_listen` 只接受字面 `127.0.0.0/8` 或 `::1`，
  在 bind 前和取得实际 listener 后双重拒绝非回环。路由白名单只含 `/debug/pprof/`、
  `cmdline`、`profile`、`symbol`、`trace` 与六个命名剖面，不进入业务/health mux；
  context 取消和 `Command.Run` 退出均 Shutdown、等待 handler 并合并关闭错误。
  端口 0 的实际地址写 stderr，测试通过真实 net/http listener 覆盖，不新增 compress/gateway 入口。
- `node_failover.go` 只重试幂等 register/heartbeat；不能用于重放存储写入。
  `failover.go` supervisor须实际 fence/provision、fresh standby全重放及门禁ACK，不能用发现替代选举。
- `meta_eventual_*.go` 通过显式 `--meta-consistency eventual` 选择 HomeEngine/后台 sender 或 typed MetadataReplicaServer，先于默认 Raft 分发。一个 Home 包含共享 namespace DB 的全部 scope/catalog，Data 仍 RF3。MetadataState 在 Namespace.ViewPublished 内采样 Home.Position；读热路径不加该屏障。复制专用副本不打开 core/placement、不进入默认文件路由，以目标 replica ID 向 Gateway 注册固定 follower 路径。后台只按完整 peer 集合 ACK 有界回收；先关闭文件服务/排空 core，再停止并 join sender、retention 和诊断 Status，最后关闭 Home/native DB。诊断准入与 Close 同锁避免 Wait/Add 竞态。新模式不隐式提升副本，不把缺快照的丢盘副本当成已恢复。
- `meta_eventual_accounts_test.go` 通过真实独立 Auth 管理/身份 RPC 和文件 RPC 验证多空间、多AK共享、同路径隔离及在线新增空间；整个 Home 流重放后，重开全部 scope 对比完整 snapshot/VolumeID 和 catalog。它验证元数据隔离及复制，不替代三份 Data 的跨机冗余或挂载吞吐测试。

验证：`CGO_ENABLED=0 GOWORK=off go test ./cmd/server`；生命周期/并发变更追加 race。
真实进程测试从仓库根定位二进制，`CPFS_COMPUTE_BINARY`显式指定真实产品，不冒充进程验证。
Meta leader 切换后的现有正文读取用 2 秒单次、8 秒总限的有界重试等待 Data 路由重新就绪；写入仍只尝试一次，
不得用重试掩盖写入失败或损坏。
`CPFS_SUPERVISOR_BINARY`启用真实fence/replacement进程回归；paired场景必须显式生成paired测试材料，
不能在默认Raft init后假定存在meta-a/meta-b。Compute持久门禁的独立换代阶段使用受认证的后继控制面，
由生产注册handler实际安装门禁并取得ACK后发租约；不得让新代数节点向旧Meta注册成功。
`CPFS_META_RESTART_BINARY`以同一产品二进制启动真实`1 Meta + 3 Data`子进程，验证admin
`server snapshot create`后SIGKILL Meta、仅删除Authority bbolt、保留Raft snapshot/WAL并以同一
NodeID/端口重启；测试核对base/tail读回、新probe提交、`.authority.db.backup-*`的`Last=0`、端口释放和
子进程归属。`CPFS_META_RESTART_WORK_ROOT`选择隔离父目录，失败保留日志并`t.Log`，
`CPFS_META_RESTART_KEEP=1`保留成功现场。该子进程回归只覆盖本机Self NodeID base install；跨NodeID另有
进程内真实bbolt/weighted Raft组装测试，但不是多Meta子进程证明。`TestMetaRuntimeSnapshotInstallAutoRestartRealProcess`
同样由`CPFS_META_RESTART_BINARY`启用，真实启动3 Meta + 3 Data、SIGKILL落后follower、由leader创建snapshot并写tail，
再启动follower以触发运行中InstallSnapshot；要求同产品PID内的typed restart、Authority/native backup、精确payload
SHA与tail重放。第三个Meta为priority 0不参选，停掉原leader后由恢复follower当选并读回全部文件，最终核对端口和
Authority锁释放。`TestMetaRuntimeSnapshotNetworkIsolationRealProcess`用每个Meta自有的双向TCP relay阻断一个存活
follower，验证同PID重开、精确snapshot SHA与tail追赶；随后`SIGSTOP`整个旧leader，由另外两个voter提交replacement，
`SIGCONT`后确认旧leader追赶且最终当选读回全部文件。它是loopback relay加进程暂停，不是单relay leader隔离或跨主机
网络分区。两个测试都不覆盖真实掉电/
torn write、跨物理机、活动native hot swap或WAL compaction。详见
[快照验证](../../docs/raft-snapshot-validation.md)。

`metaPartitionRelay` 的 backend 拨号在释放 relay 状态锁后执行；重新取得锁时会复核 `blocked/closed`，避免慢拨号
阻塞故障注入控制面或关闭路径。该优化只作用于 Linux opt-in 测试夹具，不改变产品网络、共识或确认边界。

- eventual 在线恢复由 `meta_eventual_snapshot.go` 拥有单份源 spool lease，维护 serial→Files.Quiesce→Home capture 顺序，不反向取 services.mu；捕获释放全部门禁后才传输。StopCaptures 封闭/cancel/join在 services.Close 前，delivery.Close 后才关闭 reader/spool，最后 Home；constructor失败同序回收。目标先 OpenReplicaStore 恢复 intent 再创建receiver，绑定同一稳定引擎，RPC MaxCallDuration覆盖配置snapshot时限；flags/TOML在meta.replication统一绑定snapshot_bytes/snapshot_timeout。

- `meta/promote` 的 `--data-volume-bytes/objects/slots` 统一绑定 `[meta.data_volume]`，默认32MiB/64/64；初始化验证8MiB..1TiB、1..10000对象、1..4096槽，Store按其MaxObjectBytes再检查。strict和eventual Home都使用相同placement配置；维护单轮预算至少容纳一个配置中的完整卷，不分批切换卷内路由。三种export共用files.Client/core，不另设DataVolume参数。见[逻辑卷与去重](../../docs/data-volume.md)。
2026-11-26 current `8bddbdf` Meta HashiCorp product netns/veth gate normal/race 13.080s/10.970s 通过，三 Meta/三 Data 真实进程覆盖 veth 多数派丢失、拒写、替代选主和旧状态追赶；race harness 启动的 product binary 为纯 Go。证据仍限同宿主 Linux，详见 [current gate](../../docs/meta-auth-hashicorp-netns-8bddbdf.md)。
# 2026-11-26 migration-fence evidence envelope

When the complete rollout fencing environment is present, `migration-fence fence --evidence-file` keeps its bare `MigrationAdminResult` on stdout and durably writes a canonical v1 `MigrationFenceEvidence` wrapper with service kind, fencing phase, IDs and destination. Without that environment it retains the standalone bare response file format. The wrapper prevents Meta/Auth evidence swapping and stale replay; it does not create native drain, cross-host, power-loss or production cutover evidence. See [rollout evidence envelope](../../docs/migration-rollout-evidence-envelope-20261126.md).

2026-11-26 `TestMetaHashiCorpNetworkIsolationNetNS` 在少数派恢复后新增 paused writer：真实
raw RPC 完成 `direct.begin/prepare`、三个独立 RF3 PUT（响应与 durable receipt 均校验）及 publish，
保留未 commit 的 namespace mapping 和完整 durable lease。旧 leader veth 隔离后 SIGKILL，替代者必须
在旧 `Expires` 前以 fresh admin List 证明 Fence 严格增长、旧 record 消失，并立即允许同 inode/range
的新 writer 取得更高 Fence、提交并读回；旧 published plan 用 replacement 的有效 handle 提交必须 ESTALE。
该 ESTALE 只证明新服务拒绝旧本地 plan，不能单独作为 native Manager.Validate 的证据；durable fencing
依靠 List generation/token 与新 admission 的联合断言。完整前后 List 留在自有测试目录，不记录 STS 密钥。
Authority.Active 可早于 Files publication；replacement 必须先通过产品 health，随后只取一次 List，
不得以轮询 Fence 或等待 TTL 放宽断言。纯 Go 与实际 race 产品+harness通过，跳过后续 FenceAll 的
隔离负控失败；详见[回归及证据](../../docs/hashicorp-paused-writer-netns-20261126.md)。此回归仍只覆盖
同宿主真实产品进程、namespace/veth 和 SIGKILL，不替代跨物理机或掉电资格。

2026-11-26 HashiCorp netns 回归在原 failover/重开追赶后另建 `native-admission/` 证据目录，
以不同文件和 payload 保留原 RPC/session/handle/local plan，使用现有 admin exact-generation fence。
Fence 前后 `direct.lookup` 必须仍返回原已发布完整 ref；原 handle commit 必须 ESTALE 且包含
`writerlease.ErrStale` 原因，随后核对 mapping version/ref/size、Authority namespace apply watermark 和完整基线正文
不变，再 lookup 证明原计划尚在并显式 abort。该阶段不以 missing-handle errno 冒充 native admission，
也不要求未 abort 的 RAM plan 立即允许同范围 begin；产品无测试专用接口。该独立证据仍限同宿主产品进程。

详见 [同live plan native admission证据](../../docs/hashicorp-native-admission-netns-20261126.md)。

2026-11-26 代际 guard 的证据和限制见 [Meta Files generation](../../docs/meta-files-generation-20261126.md)：新进入请求与 direct mapping prepare 绑定同一服务，不能据此宣称 generic/HTTP/background 或脏 owner 退役已闭合。

2026-11-27 `meta_weighted_network_netns_linux_test.go` 复用 `productNetNS` 和真实 product subprocess，显式 `COMPACTFS_META_WEIGHTED_NETNS=1` 才运行；Data 仍在宿主 gateway 地址，Meta veth down 是实际同宿主隔离。测试覆盖 weighted majority/loss/re-election/rejoin，不宣称跨物理机或掉电。
2026-11-28 `loadHashiCorpTargetStateDirectories` now rejects final and existing ancestor symlinks before the bounded stable-FD read; the Linux regression rejects a canonical map under a redirected parent. This is local operator-input hardening and preserves map JSON, engine, transfer, fencing, cross-host and power-loss boundaries. See [`docs/server-migration-target-state-path-guards-20261128.md`](../../docs/server-migration-target-state-path-guards-20261128.md).
2026-11-28 `b461404` weighted Meta/RF3 product netns normal/race 已重新实测（21.663s/30.408s），同宿主 Linux veth 证据通过；不覆盖跨机、掉电、默认 HashiCorp engine 或 native/WAL migration。见 [`docs/meta-auth-hashicorp-netns-current-b461404.md`](../../docs/meta-auth-hashicorp-netns-current-b461404.md)。
2026-11-30 `migration-authority-seed prepare` 新增可选 `--conversion-receipt`，把 canonical receipt 传入 Authority fresh-seed 的写入前证据校验；不启动 Raft，不把 initializing seed inventory 当 serving 证明。见 [seed receipt](../../docs/authority-hashicorp-seed-conversion-receipt-20261130.md)。
2026-11-30 `migration-rollout` 新增可选 `--hashicorp-conversion-receipt` / `hashicorp_conversion_receipt`，仅允许 HashiCorp destination；rollout state 绑定 receipt digest，starting 由 controller 调用 evidence promotion helper。
2026-11-30 新增 `migration-authority-evidence promote` / `cluster.migration_authority_evidence`：加载 bound receipt/target，检查每个实际 member 的 completed marker、非空 raft.db 和 snapshot digest，成功后才发布固定 Authority evidence；不启动进程、不解释 WAL。
2026-11-30 evidence promote 重试若已有 inventory 会先按其原始时间戳复核全部 member bytes，再复用同一 canonical inventory；仅缺失时生成新 timestamp，避免 no-replace 重试伪失败。

2026-11-30 `server migration-rollout` 新增 `--hashicorp-authority-destination-dirs` / `hashicorp_authority_destination_dirs` canonical JSON map，传递逐成员 Authority runtime 根目录；它只在 receipt 路径生效并拒绝非 HashiCorp destination。见 [`docs/migration-rollout-hashicorp-runtime-map-20261130.md`](../../docs/migration-rollout-hashicorp-runtime-map-20261130.md)。

2026-11-30 `server migration-rollout` 新增 `--hashicorp-authority-quarantine-dirs` / `hashicorp_authority_quarantine_dirs`，为每个 receipt runtime 提供显式回滚 quarantine 根目录，并做 canonical bounded-map 解析。

2026-11-30 `migration-authority-seed rollback` 接入 fresh initializing seed quarantine：要求 target manifest、seed inventory、成员目录 map 和 quarantine，调用 Authority 的无删除/可重试逐成员 rename；不启动 Raft、不发布 receipt、不接受 completed inventory。见 [`docs/authority-hashicorp-seed-rollback-cli-20261130.md`](../../docs/authority-hashicorp-seed-rollback-cli-20261130.md)。

2026-12-03 新增 `migration-authority-root-set prepare|rollback`：prepare 读取
canonical target/map 并调用 fresh-root staging，rollback 读取 per-member quarantine
map 并调用 exactly-one/no-delete root rollback。两者输出 target/migration digest 和
`wal_converted:false`，不启动 Raft、不转换 WAL/native、不宣称跨目录原子或跨机/掉电。
见 [`docs/hashicorp-authority-root-set-cli-20261203.md`](../../docs/hashicorp-authority-root-set-cli-20261203.md)。

2026-12-04 HEAD `1b728f7a` product ELF `TestMetaHashiCorpNetworkIsolationNetNS` passed in three Linux netns/veth Meta + three Data processes (16.486s, binary SHA recorded). Scope remains same-host product evidence; cross-host, power-loss and formal performance are open. See [current product evidence](../../docs/meta-hashicorp-netns-product-current-1b728f7a.md).

2026-12-04 `server migration-rollout` 新增 `--hashicorp-source-capture` 与 `cluster.migration_rollout.hashicorp_source_capture`，传入 v9 source-capture bridge；CLI 同步拒绝非 HashiCorp、scoped、receipt/first-start 组合。见 [bridge record](../../docs/migration-rollout-source-capture-bridge-20261204.md)。

2026-12-04 source-capture CLI/TOML 可与 legacy conversion receipt 同时传入，coordinator 选择 v10；first-start/state8 与 scoped 组合仍由 CLI/rollout 拒绝。
2026-12-04 `migration-authority-seed prepare` 新增 `--source-capture` / TOML `source_capture`，把可选 source capture 传给离线 seed executor；真实 CLI seed fixture normal/race 已覆盖有效 artifact、image 漂移和缺失 membership。只做输入绑定，不能宣称 serving、WAL/native、跨机、掉电或正式性能。见 [记录](../../docs/hashicorp-seed-source-capture-20261204.md)。
2026-12-05 `migration-rollout` CLI now permits `--hashicorp-source-capture` only with the fully scoped first-start/state8 transition (hold/history, receipt and transition flag); v9/v10 remain legacy unscoped. This assembles versioned evidence only and does not perform operator drain/fence, WAL/native conversion or serving authorization. See [record](../../docs/migration-rollout-source-capture-firststart-20261205.md).
2026-12-05 `migration-authority-first-start` accepts optional `--source-capture` and passes it into the Authority pre-start plan v2 evidence chain; empty remains v1-compatible. CLI still only assembles offline inputs and cannot start Raft, convert WAL/native state, fence or grant serving. See [record](../../docs/hashicorp-prestart-source-capture-20261205.md).
2026-12-05 新增 `migration-authority-target-status`：按 target manifest 的精确成员集合，使用既有 authenticated `authority.migration.status` 空请求逐成员只读读回，绑定 HashiCorp identity/term/frontier/Ready/VotingReady，默认要求唯一 leader Active（followers 正常 Active=false，可显式 false 观察 serving hold），输出有界 canonical typed JSON；不启动 Raft、不转 WAL/native、不授 fence/serving，也不替代跨机/掉电证据。见 [target status readback](../../docs/hashicorp-target-status-readback-20261205.md)。
2026-12-05 `migration-authority-target-status` checks the output writer byte count and returns `io.ErrShortWrite` on truncation, preserving fail-closed canonical evidence output. RPC and target-status semantics are unchanged; this remains read-only same-host observation.
2026-12-05 Meta's authenticated migration-admin allowlist now includes exact Authority operation-hold begin/end methods; malformed/unknown names stay outside the bypass and Authority retains all quorum/capability checks. See [record](../../docs/authority-operation-hold-product-route-20261205.md).
2026-12-06 `migration-authority-seed sidecar` preflights the bundle parent before publishing member sidecars, so a regular-file or unusable parent fails before partial sidecar publication. The probe does not remove the cross-directory race or claim atomic publication; existing no-replace/fsync semantics remain.
2026-12-06 `migration-authority-first-start prepare|inspect` optionally publishes/validates the versioned `HashiCorpMaterializationCheckpoint` through `--materialization-checkpoint` and returns it in the JSON result. Rollback rejects that option to avoid stale readiness markers; the CLI remains offline and does not open Raft, fence, or grant serving. See [record](../../docs/hashicorp-prestart-materialization-cli-20261206.md).
2026-12-06 Current HEAD `ac0e1e8d` reran `TestMetaHashiCorpIptablesNetworkIsolationNetNS` normal/race (8.480s/9.886s) with three real Meta processes and namespace-local Raft-port DROP rules. Same-host product network evidence only; target lifecycle, cross-host, power-loss and weighted WAL/native conversion remain OPEN. See [record](../../docs/current-head-netns-multiwriter-20261206.md).
2026-12-06 Current HEAD weighted Meta netns/veth comparison `TestMetaWeightedNetworkIsolationNetNS` passes normal/race 11.110s/12.535s with the built product binary. This remains same-host majority/replacement evidence only; cross-host, power-loss and production rollout remain OPEN.
2026-12-06 Meta migration admin accepts an optional target-stop handler and returns unavailable when the supervisor is not assembled. The route does not cancel Meta `Run` or infer stopped/readback state. See [record](../../docs/hashicorp-target-stop-product-route-20261206.md).
2026-12-06 `MetaServer.TargetStopHandler` is exported for external supervisor assembly; `Run` passes it to the migration-admin seam while nil remains unavailable. No self-cancel, wait, stop/readback or serving behavior is added. See [record](../../docs/hashicorp-target-stop-handler-injection-20261206.md).
2026-12-06 `MetaServer.TargetStopHandler` is passed to migration-admin routing when supplied. The field is caller-owned and has no default lifecycle behavior; Stop/Wait/readback remain external supervisor responsibilities. See [record](../../docs/hashicorp-target-stop-handler-injection-20261206.md).
2026-12-06 Weighted/HashiCorp Meta command assembly now wraps each `MetaServer.Run` attempt with `RunWithHashiCorpTargetStop`: accepted requests enqueue a bounded stop signal and a parent watcher cancels the child context before command-level wait. No Authority End/quarantine/inventory/serving claim is added. See [record](../../docs/hashicorp-target-stop-product-lifecycle-20261206.md).
2026-12-06 `MetaServer.Run` also accepts the bounded `TargetStopAccepted` callback. When no direct handler is supplied, it binds that callback to the exact `paths.Authority/hashicorp-target-stop-intent.json` and `cfg.ReplicaID` through `cmd/cluster.BuildHashiCorpTargetStopHandler`; nil remains unavailable and no cancel/Wait is performed in RPC. See [record](../../docs/hashicorp-target-stop-handler-builder-20261206.md).
2026-12-06 Meta CLI restart assembly now uses the response-aware target-stop bridge, so accepted RPC delivery is queued before the parent watcher cancels Run. This closes only the WebSocket EOF ordering race; target completion, inventory/readback and Authority End/quarantine remain caller-owned.
2026-12-06 The opt-in HashiCorp Meta netns/veth gate now publishes a strict target-stop intent, sends an authenticated `authority.hashicorp.target.stop` RPC to an owned Meta process, validates `accepted`, and observes the target process return through `RunWithHashiCorpTargetStop`. This is same-host product lifecycle evidence only; completion marker, inventory/readback, Authority hold/quarantine, cross-host and power-loss qualification remain open.
2026-12-06 Meta HashiCorp/veth, weighted/veth and HashiCorp/iptables netns gates now assert every transport-isolated follower remains alive before the no-majority mutation check. This prevents a crashed subprocess from being mistaken for a network cut; scope remains same-host test evidence, not cross-host, power-loss or production rollout. See [record](../../docs/meta-netns-liveness-guard-20261206.md).
2026-12-06 Meta product HashiCorp netns startup now stages canonical migration and per-member target manifests through `PrepareHashiCorpAuthorityRootSet`; the target-stop fixture loads the staged target instead of hardcoding identity, then the product gate runs strict three-member Stop→batch inventory. Real three-Meta+three-Data normal/race runs passed same-host election/isolation/stale-writer/restart/target-stop/inventory; owner hold/quarantine/End, weighted conversion, cross-host and power-loss remain open. See [record](../../docs/hashicorp-meta-netns-batch-inventory-20261206.md).
2026-12-07 `MetaServer.Run` now owns the channel-based generation registry: Files activation registers an exact generation Quiesce callback before publication, retirement calls `Retire` before clearing active/closing owners, and Meta operation Begin/End routes through the registry. This is same-host lifecycle/route evidence; target lifecycle, quarantine, cross-host and power-loss remain open. See [record](../../docs/meta-owner-drain-registry-20261207.md).

2026-12-06 Meta product HashiCorp netns now stages canonical migration/target manifests per explicit Authority root and runs a three-member authenticated Stop→batch inventory after the existing veth quorum/stale-writer/restart gate. One strict state Inspect+SHA feeds all completion markers; normal/race product runs pass. Owner drain, Authority hold/End/quarantine, weighted conversion, cross-host and power-loss remain open. See [record](../../docs/hashicorp-meta-netns-batch-inventory-20261206.md).
2026-12-07 Started-rollback runtime descriptors must carry full Authority and target control endpoints, exactly `/v1/control` or `/v1/auth/control`; the loader rejects origin-only and unknown paths before admin credential loading. See [record](../../docs/migration-rollout-runtime-control-endpoint-20261207.md).

2026-12-07 Current HEAD product Meta HashiCorp netns and iptables gates were rerun normal/race after CLI assembly changes; real processes, DROP counters, stale writer fencing, restart and convergence passed. Scope remains same-host network evidence.
2026-12-07 Meta owner-drain generations now expose the authenticated
operation-proof route through the retained Files QuiesceProof callback. The
operation/fence/evidence tuple is validated before returning; status and
helper exit codes remain insufficient for rollback proof.
2026-12-07 Source commit `ce2a05ca` Meta HashiCorp veth/iptables product gates passed with rebuilt ELF SHA-256 `98f69dfd...` (normal 20.239s/26.930s, race 26.963s/9.179s) on disk4. This remains same-host network evidence; cross-host, power-loss, complete rollback and formal performance remain open. See [evidence](../../docs/current-head-netns-census-ce2a05ca-20261207.md).
2026-12-07 `started-rollback` required-input diagnostics now use an explicit stable order rather than Go map iteration; repeated empty validation reports `state` first. This is CLI input hardening only and does not qualify the product lifecycle, cross-host, power-loss or formal performance. See [record](../../docs/migration-rollout-cli-validation-order-20261207.md).
2026-12-09 Started-rollback control re-checks the v2 stable target-state projection: `started-rollback-control` requires `intent.TargetStableStateDigest` and every reloaded completion's `TargetStateStableSHA256` to match before whole-root control copies, in addition to the existing full post-stop inventory equality. No volume/wire/FSM change; the full product v2 lifecycle, cross-host and power loss remain OPEN. See [record](../../docs/started-rollback-stable-projection-20261209.md).
2026-12-09 PASS scoped（started-rollback post-`closed` full-Meta serving）：真实产品 ELF 生命周期在 checkpoint `closed` 后停止三个 control-only，使用 quarantine 前已验证的 control 根按同一 identity/Raft 地址启动三个 full Meta，等待同一 applied cut/held leader；再启动三 RF3 Data，真实 CLI exact `migration-fence clear`，等 Meta/Data health，读回 pre-cut `authorized-first-start.bin`/`source-native-marker`，写读 16KiB 新文件，并确认 ended operation/fence 均不存在。PASS 12.53s，leader meta-2 term6 cut39，binary SHA `c8a8eefd...`。原 stopped roots 保持 quarantine 且逐字节不变；这是 control 工作根恢复，不是 quarantine 重写。同宿主 loopback；跨机/掉电/24h/正式性能 OPEN。见 [记录](../../docs/started-rollback-post-closed-serving-20261209.md)。
2026-12-09 Dynamic membership × direct/session fencing product gate: after a real AddVoter makes meta-4 the fourth HashiCorp voter, the test holds a real direct writerlease (committed baseline inode, published 4096-byte RF3 object, uncommitted namespace mapping, Fence=1/Epoch=6), SIGKILLs the current leader, and sends the old session/handle to the replacement. `direct.begin`, `direct.commit` and `direct.publish_commit` fail `EBADF`, the old lease list is empty, the old plan commit is `ESTALE`, and the replacement acquires the same inode/range at Fence=2 with mapping readback. The old leader restarts and catches up; the test then installs plan r2 online, removes meta-3, SIGKILLs another leader and writes/reads on the 3-voter set. `-count=3` PASS 7.77/9.49/7.40s (24.680s), binary `534a98d4...`, disk4. Test-only; cross-host, power loss, 24h, production supervisor and formal performance remain OPEN. See [record](../../docs/hashicorp-membership-direct-session-fencing-20261209.md).
2026-12-09 HashiCorp online membership plan install: admin-only `authority.membership.plan` accepts a canonical `MembershipPlan` and calls the contacted process's `InstallHashiCorpMembershipPlan`; unlike add/remove it is not gated on active quorum leadership, because every voter must stage the plan locally. The real product four-Meta/three-RF3-Data gate now installs plan revision 2 on meta-1/meta-2/meta-4 without restarts, stops the then-current leader meta-3, removes it through the Raft configuration log, writes/reads 32 KiB, SIGKILLs the next leader, and verifies replacement writes plus old-leader catch-up (PASS 5.72s, binary `534a98d4...`). The initial follower call rejected by the old leader-only gate remains documented as a negative. Existing-member certificate hot rotation, new-member snapshot/restore, cross-host, power loss, 24h, production supervisor and formal performance remain OPEN. See [record](../../docs/hashicorp-membership-online-plan-install-20261209.md).
2026-12-09 Admin-only control RPCs authority.membership.config|add|remove expose HashiCorp AddVoter/RemoveServer; AddVoter/RemoveServer still commit through the upstream configuration log and return the committed voter set. Real four-process product gate: plan r1 bootstrap 3, join + AddVoter meta-4, rolling plan r2, RemoveServer meta-3, leader SIGKILL, continued writes (PASS 5.66s, disk4). Offline `server membership-plan` CLI implemented; online pin rotation, cross-host and power loss remain OPEN.
2026-12-09 PASS scoped（started-rollback full lifecycle at HEAD 901a964e）：真实产品 ELF 三 Meta+三 RF3 Data 在 HashiCorp membership 接线后复跑完整链：fence/begin cut35 owner_drained、operator snapshot g2 i327 t4、单 target stop + SIGKILL、marker 恢复 + 第二次 SIGKILL、offline proof 重建、三 control-only meta-1 term5、quarantine、End 到 closed；post-closed full Meta meta-3 term6 cut39 读回 pre-cut 两文件并写读 16KiB，ended token 不存在。PASS 12.86s，binary SHA 6a24318f...，root /srv/compactfs-xfs/disk4/meta-sr-full-Dh8Bec/…。同宿主 loopback；跨机/掉电/24h/生产 supervisor/>3 成员/正式性能 OPEN。见 docs/started-rollback-current-head-901a964e-20261209.md。
2026-12-09 FEATURE scoped（control-only 管理审计）：`runMetaAuthorityControl` 现在在 `--audit-log` 非空时安装与常规 Meta 相同的 JSONL audit handler，覆盖 recovery-only 的 migration Begin/End/stop 等受审计 RPC；此前 control-only 模式静默忽略该 flag。`TestMetaAuthorityControlOnlyServesExactFencedEnd` 以真实单 voter HashiCorp Authority + 认证 RPC 要求成功的 exact operation End 落盘 `end/ok`。无卷格式/wire/Sync/Lease 变化；本地追加文件仍不是远程/防篡改审计。见 [记录](../../docs/meta-admin-audit-20261209.md)。
2026-12-09 PASS scoped（real source-capture → started-rollback full lifecycle）：`TestMetaMigrationSourceCaptureProcesses` 新增 opt-in 全链：真实 weighted capture/conversion/fresh-seed 三 target serving 之后直接完成 cut48 Begin、operator snapshot、target-stop RPC × 2 次 coordinator SIGKILL 窗口、offline owner-proof no-op、whole-root control copies、3 control-only term4、quarantine、End closed、full Meta term5 cut52 restart、exact fence clear、pre-cut 读回与新写。`-count=1` 9.08s、`-count=2` 10.72/10.92s，audit 48/50，ELF `d977b29c...`。test fixture 同时修正 fresh fenced identity、显式 pre-cut reads、post-closed Data 启动顺序与有界 read retry。同宿主 loopback；跨机/掉电/24h/K8s operator/>3 成员/正式性能 OPEN。见 [记录](../../docs/started-rollback-source-capture-full-20261209.md)。
2026-12-09 PASS scoped（source-capture started-rollback × real systemd）：同一 fixture 在 `CPFS_META_SYSTEMD_SUPERVISOR=1` 下让 initial 3 Meta+3 Data、SIGKILL 后 target-meta 重启、3 control-only、post-closed 3 Meta+3 Data 全部成为真实 systemd transient unit。`systemd-units.log` 16 次 start，全部 `ppid=1` 且 invocation 唯一；`-count=1` PASS 11.97s，runtime success/audit 50，ELF `d977b29c...`。测试 helper 的 SIGKILL 支持 external unit；非 systemd helper lane PASS 11.98s。同宿主 service manager，不是 K8s/operator、跨机或物理掉电。见 [记录](../../docs/started-rollback-source-capture-full-20261209.md)。
2026-12-09 PASS scoped（HashiCorp production combination × systemd）：`TestMetaHashiCorpMembershipRealProcess` 在真实四 Meta+三 RF3 Data 产品 ELF 上组合 `--membership-approval=required`、每 Meta `--audit-log`、plan r1 bootstrap/AddVoter、直接 writer lease 换主 fencing、审批 token 换主/重启拒绝、online plan r2+RemoveServer、v2 证书 r3/r4 逐进程轮换与再次 leader SIGKILL/重启。全部进程为 systemd transient unit，10 次 start 全 `ppid=1`；`-count=1` PASS 11.20s，audit `end/ok`：approve30/plan9/add1/remove1/certificate3，ELF `d977b29c...`，root `hashicorp-membership-sysd-20261209a/compactfs-hashicorp-membership-2586742517`。审批仍是进程内存储，审计仍是本地 JSONL；K8s/operator、HSM/KMS、远程审计、跨机/掉电/24h/正式性能 OPEN。见 [记录](../../docs/hashicorp-production-combination-systemd-20261209.md)。
2026-12-10 DIAGNOSTICS scoped（写路径 block/mutex 归因）：`server meta|data` 新增默认关闭的 `--pprof-block` 与 `--pprof-mutex`（TOML `pprof_block`/`pprof_mutex`），仅能与既有显式回环 `--pprof-listen` 同用；启用后分别在诊断生命周期内调用 `runtime.SetBlockProfileRate(1)` 与 `SetMutexProfileFraction(1)`，关闭时撤销/恢复。默认关闭、缺监听即失败，避免把高开销采样带入生产。它只扩展回环诊断端点，不改变 RPC、Sync、RF3、Lease/Fencing、卷格式或确认边界。见 [运行时采样记录](../../docs/pprof-runtime-sampling-20261210.md)。
