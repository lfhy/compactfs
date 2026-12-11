2026-12-11 HashiCorp production address preflight: raft-backed `auth` exposes the shared default-off `--consensus-production-preflight` / `[auth.consensus].production_preflight` option. It runs before listeners or Authority publication and rejects loopback/unspecified/ambiguous service, bind, advertise, static-member and effective-plan voter addresses; DNS is not resolved. No auth, Raft, FSM, wire, volume, Sync or fencing behavior changed. Production default/cross-host/power loss/K8s/HSM/remote audit/24h remain OPEN. See [record](../../docs/hashicorp-production-preflight-20261211.md).
2026-12-07 Current HEAD `2ee1c541` Auth HashiCorp product netns normal/race passed (6.485/6.536s) with rebuilt ELF SHA `d96a9c83...`; evidence covers same-host quorum/recovery and target-stop inventory only. See [record](../../docs/current-head-netns-2ee1c541-20261207.md).

2026-12-07 Current HEAD `bcd210be` Auth HashiCorp product-ELF netns gate passed normal 4.798s and race 7.015s with majority loss, stale-writer rejection and three-member target-stop batch inventory. Same-host Linux evidence only; cross-host, power-loss and complete rollback lifecycle remain open. See [record](../../docs/current-head-network-isolation-bcd210be-20261207.md).

2026-12-07 Current HEAD `cee6700d` re-ran `TestAuthHashiCorpNetworkIsolationProductNetNS` with the built product ELF in three owned namespaces/veths under normal and race settings; both passed stale-writer rejection, restart/recovery and target-stop batch inventory. This remains same-host evidence; cross-host, power-loss and owner hold/End are not claimed. See [record](../../docs/current-head-netns-multiwriter-20261207.md).

2026-12-06 Auth product netns now runs a manifest-bound three-member Stop→batch inventory after authenticated target stop: all target-owned stopped markers are present before one explicit state map inspection and aggregate SHA is reused for each completion. Normal/race product-ELF runs pass; owner hold/quarantine/End, weighted conversion, cross-host and power-loss remain open. See [record](../../docs/hashicorp-auth-netns-batch-inventory-20261206.md).

2026-12-06 Auth HashiCorp product netns startup now goes through the existing empty-cut migration assembly (`PlanAuthorityMigrationTo` plus `PrepareHashiCorpAuthorityRootSet`) and passes the real product-ELF election/isolation/stale-writer/restart/target-stop gate. This closes the target-only manifest startup blocker for the fixture only; Stop→batch inventory, weighted conversion, owner hold/quarantine/End, cross-host and power-loss remain open. See [record](../../docs/hashicorp-auth-netns-manifest-assembly-20261206.md).

2026-12-06 Auth command assembly now publishes a target-owned stopped marker after the accepted target Run returns cleanly. It remains a same-target lifecycle boundary; inventory, Authority End/quarantine, serving, cross-host and power-loss remain open. See [record](../../docs/hashicorp-target-stop-stopped-marker-20261206.md).

2026-12-05 当前 HEAD `d54fde02` 的 Auth HashiCorp 与 weighted 三进程 netns/veth 多数派回归重新通过，normal 分别 5.820s/3.266s；覆盖少数派拒写、水位不变、替代选主、恢复追赶及 stale writer 拒绝。证据限同宿主 Linux，不外推跨机、掉电、operator drain/fence 或正式性能。见[记录](../../docs/auth-netns-minority-cut-d54fde02-20261205.md)。

2026-12-04 `TestAuthMigrationSourceCheckpointProcesses` 改用 `ValidateCheckpointAgainstStoppedSource`，真实三Auth在fresh fence后Stop/Wait并逐源比较capture cut、原DB与checkpoint；该API不证明进程已停或授予serving。见[记录](../../docs/auth-checkpoint-stopped-source-preflight-20261204.md)。

2026-12-04 weighted Auth netns 测试保留旧 leader 进程并隔离 veth，在 replacement commit 后恢复连接验证首个 stale mutation 拒绝及水位边界；随后仍执行原重启追赶。仅同宿主证据，跨机/掉电和完整迁移仍OPEN。见[记录](../../docs/auth-weighted-live-stale-netns-20261204.md)。

2026-12-04 新增migration-source checkpoint，lfhy/flag绑定[auth.migration_source] credentials/capture_file/out/timeout与CLI覆盖；敏感原件输入bounded stable fd，stdout仅五字段摘要。新三Auth实际流程用真实native计划ID绑定fence，Stop/Wait后经原executor/bundle；完整source operator仍OPEN。 见[实现与实测](../../docs/auth-authority-source-checkpoint-20261204.md)。

2026-12-04 weighted/paired Auth路由精确新增capture_source，复用原native quiesce和迁移control context，weighted-only producer拒绝其他engine。真实3weighted Auth与生产CLI覆盖目录变更/原cut拒绝/fresh fence/停后AtSource；仅串行小夹具，Auth quiesce持native applyMu再进Authority的并发锁序风险未复现也未排除，须另验。 见[实现与实测](../../docs/weighted-source-capture-20261204.md)。

2026-12-04 Auth state8每次公开Step在独立owned coordinator进程运行，pending/首次serving边界精确SIGKILL/Wait；source实际adapter和目标令牌/撤销/换主/冷恢复保持。stdin凭据不进日志/文件，产品进程始终由父测试拥有。 见[进程恢复与验证](../../docs/hashicorp-coordinator-process-recovery-20261204.md)。

2026-12-04 新 opt-in Auth公开Step回归复用原产品业务/换主/冷恢复断言；source使用实际weighted/native helper与真实Auth adapter，native drain及单leader grant前缀仍明确fixture，不称完整source operator迁移。 见[实现与验证范围](../../docs/hashicorp-rollout-initialization-transition-20261204.md)。

2026-12-04 真实三Auth首启测试新增activation intent及released/business/reelected/cold原字节恢复，保留原业务/令牌/撤销/换主/冷恢复断言。旧raw-readback只作business负控；生产CLI和旧coordinator状态不变，完整迁移消费者仍OPEN。 见[实现与实测记录](../../docs/hashicorp-activation-transition-intent-20261204.md)。

2026-12-04 真实Auth3夹具在原held窗口直接认证whole collector；来源认证只在RPC采集时成立，离线strict codec不授许可。新proof独立保存，原opaque plan、签名代数/撤销、业务、换主和冷恢复断言保留。 见[实现与实测记录](../../docs/hashicorp-whole-initialization-transition-20261204.md)。

2026-12-04 Auth 新增 exact leader/member 初始化联合 RPC，沿当前 native admin 再认证、immutable product owner 与原纯 member life observer；不在观察回调重入 Gate/Quiesce/Authority。新 protocol2 无授权尝试要求仅属于新接口。 见[实现与真实验证](../../docs/hashicorp-initialization-transition-capture-20261204.md)。

2026-12-04 真实首启 fixture 显式使用 serving protocol2，核原 seed bootstrap/origin/intent 在 partial→business→resume→换主/冷恢复不变，并检查 typed capture/member response v2；opaque proof 仍是 operator fixture，不能称整体迁移资格。 见[实现与实测记录](../../docs/hashicorp-serving-authorization-history-20261204.md)。

2026-12-04 实际Auth Run注册exact member admin RPC，observer用当前native不可变身份快照，拒绝physical/过期/撤销/版本漂移。Follower无需Bootstrap owner/Complete；旧capture-init/effects仍按原leader语义。真实三进程固定原leader锚及采集前后零grant/不激活断言。 见[接口与实测记录](../../docs/hashicorp-member-state-capture-20261204.md)。

2026-12-04 实际三 Auth 首启夹具先准备持久全员 plan，只向 leader 发布原单成员精确 grant，真实业务后 Resume，重选主及冷恢复后再次核对原 plan/三份 grant 字节。proof 明示 operator fixture，不称全员转换证明验证；保留原签名代数、撤销、少数派拒绝和资源回收断言。 见[执行与验收记录](../../docs/hashicorp-serving-release-plan-20261204.md)。

2026-12-04 新 effects handler 复用同一 immutable owner 与窗口内当前 native admin 重认证，不 Quiesce；实际三 Auth normal/race 保留 grant 存在时零应用 tail 成功和业务后拒绝。 见[实测记录](../../docs/hashicorp-initialization-application-effects-20261204.md)。

2026-12-04 Auth native snapshot fixture releases final parent listener copies after all runtime 3→5→6/revocation/digest assertions and before original 8s serial stop/join. Original integrated race join FAIL is retained; logs/source support a backlog path without a failure-time stack. Isolated parent plus 8 test lines normal/race/full/vet/purebuild pass on 1650 frozen inputs; production unchanged, pending effects feature excluded and needs requalification. See [record](../../docs/auth-native-final-listener-release-20261204.md).

2026-12-04 Auth publishes initialization owner after actual ReplicationSeed/Bootstrap, revokes before Drain and checks native signing generation separately from Raft term. Exact capture admin RPC uses same window native snapshot reauthentication; never wrap it in Quiesce or reenter Gate/applyMu. See [record](../../docs/hashicorp-product-initialization-capture-20261204.md).

2026-12-03 Native process cold restore now keeps the full verified Authority/native cut while a follower lacks quorum; it no longer expects Authority to rewind beneath ahead native state. The conflicting-marker negative requires the precise full-content startup rejection and preserves complete before/after native checkpoint equality; runtime snapshot→tail/revocation/readback assertions remain. Initial main-gate FAILs are retained separately from final tests. See [cold replay](../../docs/hashicorp-native-cold-replay-20261203.md).

2026-12-03 Opt-in `COMPACTFS_AUTH_FIRST_START_SERVING_ROOT` runs `TestAuthFirstStartServingWeightedToHashiCorpProcesses` on owned disk2/disk4. Three real AuthServer.Run voters initialize under v2 business hold; actual Complete still refuses business until explicit operator grants. Normal6.344s/race13.321s cover token/signing generation, native revoked key, exact catalog, graceful-stop failover, minority refusal and recovery without rewriting grants. Source checkpoint uses a verified copy for fence-only reopen; external proof-set digest is a fixture. The initial missing-replica-identity FAIL is retained. No full coordinator/Meta/physical/performance qualification. See [record](../../docs/auth-hashicorp-first-start-serving-process-20261203.md).

2026-12-03 Auth product RPC/health composes first-start serving policy with original Authority.Check. Only the authenticated migration quiesce closure carries a private context marker to bypass policy; the original fresh Authority/fence gate still runs. Real weighted singleton/native/authenticated-RPC regressions cover held ordinary admission and control reachability/fresh-gate rejection. External proof-set contents and actual v2 AuthServer.Run three-process startup remain unqualified. See [record](../../docs/hashicorp-first-start-serving-hold-20261203.md).

2026-12-03 Opt-in `TestMigrationAuthorityServiceRealAuthEvidence` consumes the original Meta producer artifact, proves the actual Auth adapter rejects that foreign cut, then produces its own canonical fence and retry evidence from real weighted/native Auth. Run Meta producer, Auth producer, then cmd/cluster consumer on a fresh private disk2/disk4 root; the artifacts are no-replace and source bytes stay unchanged. This is same-host API composition, not a full operator/network migration. See [record](../../docs/migration-rollout-authority-service-20261203.md).

2026-12-03 `authMigrationAdmin` uses Auth's explicit Authority-migration quiesce path so an already durable canonical fence can be retried through the real Auth barrier. Ordinary Quiesce/lookup/mutation gates stay fenced; Authority's existing exact-fence, fresh quorum/cut/native checks remain authoritative. Real weighted singleton/native tests cover initial+retry, wrong ID/role/cancellation, unstarted consensus and follower rejection; this is same-process handler evidence, not a new network/rollout qualification. See [record](../../docs/auth-migration-fence-retry-20261203.md).

2026-12-03 `TestAuthNativeSnapshotWeightedToHashiCorpProcesses` now stages both normal and negative-control top-level Auth roots with `PrepareHashiCorpAuthorityRootSet` and validates them before `PrepareHashiCorpAuthoritySeed`; manual migration/target file copying is gone. Normal 5.313s and race 36.079s passed; evidence remains same-host and does not close operator rollout, weighted-WAL/native conversion, cross-host or power loss.

2026-11-30 registerAuthAuthority registers the real Auth SnapshotParticipant with Apply/Watermark before starting weighted or HashiCorp. Default Linux process tests cover public manifests, native digest/revocation, snapshot2/tail3, conflicting marker/missing-tail preflight and held-inbound runtime3→5→6; full normal/race pass with owned disk4 data. Still not full Auth CLI rollout/cross-host/power-loss. See [record](../../docs/auth-native-authority-snapshot-20261130.md).

2026-11-29 Corrective current HEAD `11daf32c` plus the fallback fix Auth HashiCorp product netns/veth normal/race passed (4.28s/4.92s) after restoring the ordinary multi-member `raft:<GroupID>` fallback; the earlier over-strict missing-manifest guard caused a retained 45.57s no-leader regression. Same-host evidence only. See [current Meta/Auth gate](../../docs/meta-auth-hashicorp-netns-current-11daf32c.md).

2026-11-29 Auth HashiCorp product netns now keeps the old leader alive through replacement; after veth restoration its first direct `CreateNamespace` is rejected and `Last/Committed/Applied` cannot pass the replacement cut before catch-up. Normal/race opt-in passed on disk4 (4.28s/4.92s). This remains same-host evidence only; cross-host, power-loss, operator drain/fence and WAL/native conversion remain open. See [live stale gate](../../docs/auth-hashicorp-live-stale-netns-20261129.md).
2026-11-29 Auth product netns harness now gives each bridge/namespace/veth set a short per-run token, so interrupted PID-named objects cannot collide with the next normal/race run. AuthServer, HashiCorp mTLS, quorum and recovery behavior are unchanged; see [netns harness record](../../docs/netns-harness-unique-names-20261129.md).

2026-11-28 新增 `TestAuthWeightedNetworkIsolationNetNS`：三个真实 weighted `AuthServer` 子进程运行于自有 Linux netns/veth，验证 follower 隔离多数派提交、无多数拒写、替代选主和重启追赶；normal/race 2.861s/3.862s，资源清理完成。证据限同宿主 Linux，默认 weighted 配置、WAL/Sync/Apply 和卷格式未改。见 [weighted Auth netns gate](../../docs/auth-weighted-netns-20261128.md)。

2026-11-27 current `8d619a6` Auth HashiCorp netns/veth normal/race 通过（5.371s/7.160s），真实 race product ELF 覆盖三 AuthServer 多数派、少数派拒写、替代选主与重启追赶；仅同宿主 Linux，不是跨机、掉电或生产切换。见 [current gate](../../docs/meta-auth-hashicorp-netns-current-8d619a6.md)。

2026-11-27 当前 HEAD Auth HashiCorp netns/veth normal/race 通过（5.786s/7.374s），三真实 AuthServer 进程覆盖多数派、少数派拒写、替代选主和重启追赶；仅同宿主 Linux，不是跨机/掉电/生产切换。见 [当前门禁](../../docs/meta-auth-hashicorp-netns-current-98b3b9a.md)。

2026-11-26 current `dac78fe` 的 Auth HashiCorp netns/veth gate 普通/race 均通过（6.704s/6.766s），覆盖真实三进程多数派、少数派拒写、替代选主与 state 追赶；disk4 和 owned namespace/process 清理完成。该证据只限同宿主 Linux，不扩展到跨物理机、掉电或生产 rollout，详见 [current gate](../../docs/meta-auth-hashicorp-netns-dac78fe.md)。

2026-11-25 Auth weighted/HashiCorp/paired command 现在把 admin-only `authority.migration.fence|clear|status` 接到 `AdminMigrationHandlerWithQuiesce`；handler 在 fence 前持有 `fs/cluster/auth.Server.Quiesce`，返回 Auth 本地 generation/sequence evidence，再由 Authority 完成 quorum/native-watermark fence。clear/status 仍可在服务退休后调用；本地 proof 不构成完整 Meta/Auth、跨物理机或掉电 target proof。见 [Auth migration fence](../../docs/auth-migration-admin-20261125.md) 与 [Auth quiesce proof](../../docs/auth-quiesce-proof-20261125.md)。

2026-11-26 新增 opt-in `TestAuthHashiCorpNetworkIsolationNetNS`：三个真实 `AuthServer` 子进程分别运行在自有 named netns/veth，覆盖单 follower 隔离时多数派提交、双 follower 丢多数派拒写、替代选主、旧 state 重启及 `Last/Committed/Applied/HeadHash` 追赶；普通/race 均已复跑。它只证明同宿主 Linux 网络，不替代跨物理机、掉电或生产 rollout，详见 [Auth HashiCorp netns gate](../../docs/auth-hashicorp-netns-20261126.md)。

# cmd/auth：独立认证命令

继承[命令层约定](../AGENTS.md)。`New` 返回真实 `auth` 命令，拥有启动、namespace/key
管理、离线 backup、promote 和 raft-init；不导入 server/gw 等真实命令包。
配置直接使用顶级 `conf`，共享传输、服务租约及 Raft 材料使用 `cmd/cluster`。

- `command.go` 绑定服务配置并选择实际单机/paired/固定加权运行时；`raft.go` 的
  `AuthServer`持有具体运行参数。默认仍为 weighted；显式 cluster JSON 的
  `consensus.engine=hashicorp-raft` 会先加载 pinned mutual-TLS，再启动 HashiCorp
  Authority。HTTP/复制接口先就绪，首条日志提交完整typed seed。
- `auth` 的 `[auth.consensus]`/`--consensus-*` 入口与 Meta 共享；override 在读取角色
  JSON 后、监听和 Authority.Open 前应用完整校验，不能把已有 HashiCorp 身份降级为
  weighted，也不会绕过 marker/TLS 门禁。
  普通Lookup/Issue/Admin必须经过quorum屏障，发现租约发布当前物理ID/role/term及独立generation。
- 持久身份库、不可变内存快照、身份变更与单调撤销feed属于 `fs/cluster/auth`。
  Auth领导term不改变STS签票代数。停机保持HTTP结束→Drain RPC→停止Raft Apply→关闭DB。
- `ha.go`、`checkpoint.go`保留真实fencing和同native marker的完整DB+WAL检查点；
  fresh follower同代复制不得用旧JSON复活退休AK。取消/冲突/失败不激活新主，整目录原子拒覆盖。
- `manage.go` 只组装已授权管理RPC和输出。SK只保存到0600且拒覆盖的--out；列表不含SK。
  admin轮换先保存新配置，--wait用新身份等Meta向配置Data及在线Compute安装持久撤销门禁。
- 离线backup restore只写新DB，要求新epoch/incarnation，默认永久退休全部client/reader AK，
  保留审计及配额，新用户必须CreateKey。native marker归0，记录RecoverySourceSequence。
  服务/admin恢复后仍需最新可信配置或撤销日志对账并轮换管理密钥；旧进程及旧WAL必须fence。
- `raft_recovery.go`只绑定Auth可用参数，再交共享材料builder；不接受Meta的--journal。
  不把恢复材料生成、网关发现或优先级误当成在线改成员/法定多数授权。
- Linux 下显式设置 `COMPACTFS_AUTH_HASHICORP_INTEGRATION=1` 可运行
  `TestAuthHashiCorpStartupFailover`：三个 AuthServer 通过真实 TCP/mTLS HashiCorp
  transport 启动，提交 typed seed 与 namespace，验证 leader 停止后的重选、无多数派拒绝
  和旧节点恢复。它是同机命令层 gate，不替代跨物理机网络或掉电验收；默认不启用。

验证：`CGO_ENABLED=0 GOWORK=off go test ./cmd/auth`；并发/取消/关闭和HA变更追加race。
2026-12-05 Auth HashiCorp/weighted and paired HA migration-admin dispatch now includes exact `authority.migration.operation.begin/end` methods; the closed allowlist preserves admin/quorum admission and does not implement started rollback or owner drain. See [record](../../docs/authority-operation-hold-product-route-20261205.md).
2026-11-26 current `8bddbdf` Auth HashiCorp netns/veth gate normal/race 5.937s/7.625s 通过；真实三进程、veth 多数派/少数派和恢复证据只限同宿主 Linux，未覆盖跨机、掉电或生产切换。详见 [current gate](../../docs/meta-auth-hashicorp-netns-8bddbdf.md)。
2026-11-28 Current HEAD `800a2e1` weighted and explicit HashiCorp Auth real three-process veth/netns gates pass normal/race (2.686s/8.229s and 4.691s/6.802s) with owned resource cleanup. Scope is same-host Linux majority/no-majority/replacement/catch-up evidence only; it is not cross-host, power-loss, operator-fence, WAL/native-conversion or production-engine-switch evidence. See [`../../docs/auth-current-netns-800a2e1.md`](../../docs/auth-current-netns-800a2e1.md).
2026-12-05 The HashiCorp and weighted Auth product netns minority negative controls now bind the exact `Last/Committed/Applied/HeadHash` cut before and after a rejected no-majority mutation, after restoring the veths. Combined real three-process normal/race passed 6.568s/10.130s on disk4; this strengthens same-host evidence only and does not qualify cross-host, power-loss, operator fencing, WAL/native conversion or formal performance. See [minority cut record](../../docs/auth-netns-minority-cut-20261205.md).
2026-12-06 Current HEAD `ac0e1e8d` reran `TestAuthHashiCorpNetworkIsolationNetNS` normal/race (4.011s/6.139s) with three real AuthServer processes in owned netns/veth. Same-host network evidence only; cross-host, power-loss, owner drain/fence and production rollout remain OPEN. See [record](../../docs/current-head-netns-multiwriter-20261206.md).
2026-12-06 Current HEAD weighted Auth netns/veth comparison `TestAuthWeightedNetworkIsolationNetNS` passes normal/race 3.472s/4.681s. Same-host majority/replacement evidence only; cross-host, power-loss and production rollout remain OPEN.
2026-12-06 Auth migration admin accepts an optional target-stop handler; the Auth RPC server classifies the target-stop method as admin migration traffic before its normal metadata-role path. Missing supervisor wiring fails closed. See [record](../../docs/hashicorp-target-stop-product-route-20261206.md).
2026-12-06 Follow-up real Auth product netns manifest-start attempt was rejected before election because the Authority migration manifest was missing; target manifest alone is insufficient. No completion PASS. See [record](../../docs/hashicorp-target-inventory-auth-peer-identity-20261206.md).

2026-12-06 Real Auth product netns Stop→batch inventory attempt reached strict local Inspect but failed closed because ordinary runtime `raft:<GroupID>` peer identity conflicts with unique target-manifest `PeerNodeID` validation. No completion evidence was published; resolve the versioned identity binding before rerun. See [record](../../docs/hashicorp-target-inventory-auth-peer-identity-20261206.md).

2026-12-06 `AuthServer.TargetStopHandler` is exported for external supervisor assembly; `Run` passes it to the migration-admin seam while nil remains unavailable. No self-cancel, wait, stop/readback or serving behavior is added. See [record](../../docs/hashicorp-target-stop-handler-injection-20261206.md).
2026-12-06 `AuthServer.TargetStopHandler` is an optional injected route seam. Nil remains unavailable and `Run` does not self-cancel or wait from the RPC path. See [record](../../docs/hashicorp-target-stop-handler-injection-20261206.md).
2026-12-06 Raft Auth command assembly wraps `AuthServer.Run` with `RunWithHashiCorpTargetStop`; the accepted callback only enqueues a bounded signal and the parent watcher cancels the child Run context. Operation End, quarantine, inventory and serving remain open. See [record](../../docs/hashicorp-target-stop-product-lifecycle-20261206.md).
2026-12-06 The opt-in Auth HashiCorp netns subprocess helper also runs `AuthServer` through the same bounded target-stop lifecycle bridge, so its real process cleanup path exercises the wrapper; no target-stop RPC is claimed by that gate.
2026-12-06 `AuthServer.Run` also accepts the bounded `TargetStopAccepted` callback and binds it to the exact Authority directory marker plus `cfg.ReplicaID` through `cmd/cluster.BuildHashiCorpTargetStopHandler`; nil remains unavailable and lifecycle Stop/Wait stays external. See [record](../../docs/hashicorp-target-stop-handler-builder-20261206.md).
2026-12-06 The opt-in HashiCorp Auth netns/veth gate now publishes a strict target-stop intent, sends an authenticated `authority.hashicorp.target.stop` RPC to an owned product process, validates `accepted`, and verifies the target subprocess returns through `RunWithHashiCorpTargetStop`. The helper waits on both its control pipe and Run completion so accepted cancellation cannot be masked by stdin; this remains same-host lifecycle evidence only, without completion marker, inventory, Authority hold/quarantine, cross-host or power-loss qualification.
2026-12-06 Scope correction: `startAuthHashiCorpNetNSProcess` launches the test ELF helper `TestAuthHashiCorpNetworkProcessHelper`, which calls the real `AuthServer.Run`; this gate is not `compactfs auth` CLI/product-ELF evidence. Keep its result scoped to AuthServer.Run lifecycle and same-host networking until a separate product-ELF gate is run. See [record](../../docs/auth-netns-scope-correction-20261206.md).
2026-12-07 Test-only Auth netns leader census now decodes the existing `/replicaz` role/readiness/active/term/node/leader fields, records excluded/unreachable members, rejects multiple active-ready leaders, and requires matching non-zero Term/LeaderID before the waiter returns. Focused normal/race census tests pass with opt-in product netns disabled; no production protocol or cross-host/power-loss claim. See [record](../../docs/netns-leader-census-20261207.md).

2026-12-07 `AuthServer.Run` now owns a life-scoped `MigrationOwnerDrainSession` and injects its Begin/End callbacks through the strict Authority migration admin route. Auth's mutation/apply barrier remains held from authenticated operation Begin through successful End; parent shutdown releases the local barrier without claiming distributed End. This closes only the Auth owner-barrier boundary; target Stop/inventory, quarantine, Meta generation ownership, cross-host and power-loss rollout remain open. See [record](../../docs/auth-owner-drain-operation-session-20261207.md).
2026-12-06 `TestAuthHashiCorpNetworkIsolationProductNetNS` adds an opt-in product boundary: it launches an externally built pure-Go `compactfs auth` ELF in each owned namespace, while reusing the real Auth quorum, stale-writer, recovery and authenticated target-stop assertions. The binary path is explicit and isolated; no default test or cross-host/power-loss claim changes. Exact rerun evidence is bound after commit.
2026-12-06 Current HEAD `ad6544f2` product-ELF Auth CLI netns rerun passed normal 5.362s and race 8.821s on disk4. Normal/race ELF SHA-256 are recorded in [the bound evidence](../../docs/current-head-auth-product-netns-ad6544f2-20261206.md). Scope is same-host quorum/recovery/target-stop lifecycle only; Authority End/quarantine, cross-host, power-loss and formal performance remain OPEN.
2026-12-06 Product-ELF Auth gate now drives `HashiCorpTargetStopSupervisor` after authenticated acceptance: the injected lifecycle bridge returns the classified already-stopping sentinel, waits for the CLI process, and persists the completion marker. It still does not collect target inventory or end/quarantine the Authority operation; exact post-change rerun is required.
2026-12-06 Auth CLI assembly uses the response-aware target-stop bridge: the accepted callback observes `RPCResponseQueued` before Run cancellation, preventing the product listener from closing its WebSocket before the authenticated Accepted response is delivered. This is an RPC/lifecycle ordering fix; completion/inventory and Authority End/quarantine remain external.
2026-12-06 Current HEAD `656f63fc` response-aware Auth product netns rerun passed normal/race 4.456s/10.502s on disk4; binary hashes and commands are bound in [the evidence](../../docs/current-head-auth-response-aware-netns-656f63fc-20261206.md). The prior race EOF is absent. Scope remains same-host lifecycle evidence; target inventory, Authority End/quarantine, cross-host, power-loss and formal performance remain OPEN.
2026-12-06 Auth weighted/HashiCorp netns gates now assert isolated processes remain alive after their veth is down and HTTP is unreachable, preventing a crashed subprocess from being mistaken for network isolation. This is test-correctness evidence only and remains same-host; cross-host, power-loss and production lifecycle stay OPEN. See [record](../../docs/auth-netns-liveness-guard-20261206.md).
2026-12-07 `TestAuthServerRunOwnsMigrationOperationSession` now starts the real weighted `AuthServer.Run` and drives authenticated Fence→operation Begin→Status→End RPCs through its life-scoped session (normal 1.03s; race five runs 7.42s). Scope is same-host single-process lifecycle only; Meta retirement, target inventory/quarantine, cross-host and power-loss remain open.
2026-12-07 Auth owner-drain sessions now expose the authenticated
`authority.migration.operation.proof` route. It samples the existing
callback-scoped Auth QuiesceProof while the operation barrier is held and
rejects detached/ended sessions; it does not grant serving or rollback
authority.
2026-12-07 Source commit `ce2a05ca` Auth HashiCorp product netns gate passed with rebuilt ELF SHA-256 `98f69dfd...` (normal 6.313s, race 9.290s) on disk4; scope is same-host majority/stale/restart/target-stop evidence only. See [evidence](../../docs/current-head-netns-census-ce2a05ca-20261207.md).
