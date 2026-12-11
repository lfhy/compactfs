2026-12-11 Migration rollout target TLS preflight: the existing HashiCorp target-runtime preflight now reuses the local-material identity check before Stop/Fence/Start or started-rollback actions. For every effective target config it requires a CA-backed key pair, current leaf chain, server-name SAN, serverAuth+clientAuth EKU and exact local leaf pin. The check runs while the source is untouched; address/loopback policy stays opt-in. Real-CA/leaf static and plan-positive fixtures plus wrong-SAN, expired, missing-clientAuth and untrusted-CA negatives pass. See [record](../docs/migration-rollout-target-tls-20261211.md).
2026-12-11 HashiCorp production TLS preflight: the shared `--consensus-production-preflight` gate now also proves the local HashiCorp mTLS identity before any listener or Authority state: CA PEM, key pair, leaf chain to the CA, server-name SAN, server/client EKU, and exact local leaf SHA-256 against the effective plan pin (or static pin map when no plan exists). Plan pins are authoritative. DNS stays unresolved; peer certificates, reachability, KMS/HSM and rotation remain external. Positive real-CA/leaf and wrong-pin/wrong-SAN/expired negatives pass, full `cmd/cluster` 53.113s passes, and a built `server meta` probe exited 1 on a missing CA before metadata/placement/Authority creation or listening. See [record](../docs/hashicorp-production-tls-preflight-20261211.md).
2026-12-10 HashiCorp target runtime preflight: `server migration-rollout` accepts an exact member-to-cluster-config map and a required policy. The rollout assembles every effective target Authority identity before Stop/Fence/Start and before started-rollback Authority Status/Begin, binding role/replica/cluster/group/generation/epoch, destination manifest, live membership plan, explicit hashicorp-raft and the effective mTLS pin set. Rollout state v12 durably binds the canonical map digest without rewriting old v1-v11 reads; a real over-constrained v12 validator failure was retained, fixed before commit, then four-member PASS 10.89s and six-member PASS 17.28s completed. Production remains weighted; cross-host, power loss, operator/K8s, 24h and formal performance remain OPEN. See [record](../docs/hashicorp-target-runtime-preflight-20261210.md).
2026-12-10 `server migration-authority recover-staging` exposes the safe operator archive action for an interrupted offline prepare. It requires the same source/destination/engine/version inputs plus an explicit `--staging-quarantine`; rollback-only flags are rejected. The command revalidates and moves only incomplete or exact-validation-failing deterministic staging, never deletes residue or publishes the destination, and leaves normal prepare/rollback semantics unchanged. The real product SIGKILL lane passes retained 1.61s and `-count=3` 4.627s. Multi-member orchestration, production default, cross-host, power loss, 24h and formal performance remain OPEN. See [record](../docs/migration-authority-prepare-interrupt-20261210.md).
2026-12-10 `cmd/cluster` HashiCorp bootstrap preflight: `ApplyConsensusOverride` now loads and validates the canonical membership plan against the explicit static bootstrap set and local/join identity before returning to `cmd/server`/`cmd/auth`. Join without a plan, plan without bootstrap context, missing plan and plan/bootstrap drift fail closed before listener or Authority publication. Focused package gates `cmd/cluster` 46.950s and `utils/hashicorpraft` 14.645s pass; default weighted and all wire/volume/Sync/RF3/Lease/Fencing/CAS boundaries are unchanged. Cross-host, power loss, K8s/operator, HSM/KMS, remote audit, 24h and formal performance remain OPEN. See [record](../docs/authority-hashicorp-bootstrap-preflight-20261210.md).
2026-12-09 Four-member migrated HashiCorp started-rollback: `cmd/cluster` now binds started-rollback actions to a version-2 effective target derived from the immutable three-member `hashicorp-target.json` plus the byte-exact live membership plan; `cmd/server` exposes the opt-in real product lifecycle and `cmd/server` tests drive AddVoter meta-4, four-process cold restart, target stop+proof with two SIGKILL windows, four control copies, quarantine, End and post-closed readback. Real product ELF normal PASS 10.70s/11.23s, race 52.29s. Same-host loopback only; cross-host, power loss, 24h, production K8s/operator and formal performance remain OPEN. See [record](../docs/migrated-started-rollback-four-member-20261209.md).

2026-12-09 `server deletion-fence status|end` 上线：status 读取已应用删除围栏，end 只接受从 status 读到的精确 `--id`+`--epoch`，不接受“清除任意活动围栏”，也没有 TTL/自动清除。非 admin 在拨号前拒绝，缺参/零 epoch/位置参数拒绝，end 后仍 active 则命令失败。权威端 `EndDeletionFence` 先核对已应用身份再提案，错配不会进入 Raft 日志。真实单节点 weighted + 真实 CLI 通过；三进程分区与在线 GC 启用仍 OPEN。见[记录](../docs/deletion-fence-operator-recovery-20261209.md)。

2026-12-09 Meta 在线 GC 的 Freeze 现在先提交复制删除围栏，再执行本地 Files.Quiesce，最后精确 end；任何 sweep/quiesce 结果都会尝试 end，失败明确要求 operator 清除，不用 TTL 或本地 mutex。无 Authority scope 的路径 fail closed。真实单节点 weighted 顺序/失败/race 通过；`--maintenance-gc` 仍关闭。见[记录](../docs/deletion-fence-gc-freeze-20261209.md)。

2026-12-09 Meta 产品世代把复制删除围栏接入发布门禁：`metaServiceGeneration.Admit` 在 Authority Transact prepare 内返回确定 EBUSY，`AdmitSweep` 仅供 GC pruning；`RegisterPlacement` 的 store 在每次产品 activation 重装普通/sweep admission，文件名空间与动态 namespace 共享。真实单节点 weighted Authority 的阻塞 prepare 证明 begin 与发布同序；placement 索引标量/批次被拒且无半提交。三进程分区、在线 GC 接线与启动门禁仍 OPEN。见[记录](../docs/deletion-fence-publication-gate-20261209.md)。

2026-12-07 Added explicit `started-rollback-end` finalization: it requires every target member in `quarantine_partial`, calls authenticated End inside the owner barrier, recovers token-absent response loss, and persists hold_ended/closed. See [record](../docs/migration-rollout-started-rollback-end-20261207.md).

2026-12-07 Added explicit `started-rollback-quarantine` assembly: it requires active target proof/operation, submits only pending members to the manifest/inventory-bound quarantine adapter, and persists `quarantine_partial` without Authority End. See [record](../docs/migration-rollout-started-rollback-quarantine-20261207.md).

2026-12-07 Added explicit `started-rollback-target-proof` assembly: it requires an active owner-drained checkpoint, runs the manifest-bound target Stop/Wait/inventory boundary, checks each completion against the durable inventory digest, and retains target proof plus target_stopped without quarantine or End. See [record](../docs/migration-rollout-started-rollback-target-proof-20261207.md).

2026-12-07 Added explicit `started-rollback-owner-proof` assembly: it re-enters the authenticated owner barrier with the durable operation token, requests live Proof, retains callback evidence plus a canonical owner envelope, and persists the owner_drained checkpoint without calling End. Full target/quarantine lifecycle and physical qualifications remain open. See [record](../docs/migration-rollout-started-rollback-owner-proof-20261207.md).

2026-12-07 Added explicit `started-rollback-prepare` assembly for the product-owned operation/intent hand-off; it authenticates Authority status/Begin and binds the inventory digest into durable HoldStarted state without starting target rollback work. See [record](../docs/migration-rollout-started-rollback-prepare-20261207.md).

2026-12-07 Started-rollback Authority owner-drain re-entry now performs authenticated status plus exact-token Begin replay for an active durable hold, so Meta/Auth can rebuild a local owner barrier after coordinator restart. See [record](../docs/migration-authority-owner-reentry-20261207.md).

2026-12-07 Test-only Meta/Auth network leader census scans reachable `/replicaz` members, rejects multiple active-ready leaders or Term/LeaderID mismatch, and retains excluded/unreachable reasons. Focused normal/race census tests pass with opt-in netns disabled; no production protocol or cross-host/power-loss/performance qualification. See [record](../docs/netns-leader-census-20261207.md).

2026-12-04 Auth source checkpoint流程增加停止源 artifact preflight，绑定认证capture与exact-generation本地读回；仍不替代外部operator fence/Stop/Wait。见[记录](../docs/auth-checkpoint-stopped-source-preflight-20261204.md)。

2026-12-04 Meta registration heartbeat fast path preserves validated JSON bytes when authority gate is already current; gate update and registration paths remain canonical. This saves one marshal allocation per aligned heartbeat only. See [record](../docs/meta-registration-heartbeat-reuse-20261204.md).

2026-12-04 Auth weighted netns 实际产品测试补齐 live-stale leader 窗口，normal/race 通过；不改变命令/默认 engine。见[记录](../docs/auth-weighted-live-stale-netns-20261204.md)。

2026-12-04 cmd/server Meta HashiCorp iptables/netns opt-in 门禁在当前 ELF normal/race 实测通过；只记录真实进程/端口资源，不改变命令协议或默认 engine。见[记录](../docs/meta-iptables-network-isolation-20261204.md)。

2026-12-04 auth migration-source checkpoint为实际离线命令，直接组合conf与公开native API；原capture/RPC/fence/native planner/executor各自保有职责，不引入命令互相导入或默认engine切换。 见[实现与实测](../docs/auth-authority-source-checkpoint-20261204.md)。

2026-12-04 Meta/Auth 精确组装 authority.migration.capture_source 与原产品 quiesce；server CLI只拥有认证调用与敏感文件持久发布，不拥有跨产品drain/serving授权。命令包仍不互相导入，真实Run回归保留所有Stop/Wait。 见[实现与实测](../docs/weighted-source-capture-20261204.md)。

2026-12-04 实际Meta/Auth coordinator回归改为独立OShelper，测试父进程继续拥有产品启动/Wait与lifecycle事件，协调器PID与产品/源/外部命令分开计数；命令包不互相导入。 见[进程恢复与验证](../docs/hashicorp-coordinator-process-recovery-20261204.md)。

2026-12-04 显式初始化转换接线归 cmd/cluster，CLI/TOML 归 cmd/server；真实 Meta/Auth 公开 Step 回归各在原产品包，命令包不互相导入。新配置不改默认引擎或确认边界。 见[实现与验证范围](../docs/hashicorp-rollout-initialization-transition-20261204.md)。

2026-12-04 实际Meta/Auth首启测试新增固定activation intent→exact release，保留原转换发布断言及业务/换主/冷恢复并精确重试。命令生产配置、rollout状态1..7与原coordinator读回门禁保持；state8完整接线仍OPEN。 见[实现与实测记录](../docs/hashicorp-activation-transition-intent-20261204.md)。

2026-12-04 真实Meta/Auth夹具在原held窗口调用authority whole collector；命令包不互相导入，无新增CLI/TOML，旧opaque plan保持独立fixture。后续coordinator必须自己认证采集并持久固定intent/proof/plan，不能信Confirm stdout/selfSHA。 见[实现与实测记录](../docs/hashicorp-whole-initialization-transition-20261204.md)。

2026-12-04 新增两个 exact 初始化联合采集 RPC 的产品组装与 server migration-fence 两 action；共享严格编解码归 authority，各产品当前 owner/native 认证留原包，命令包不互相导入。 见[实现与真实验证](../docs/hashicorp-initialization-transition-capture-20261204.md)。

2026-12-04 HashiCorp Meta 注册采用独立 Run-lifetime barrier cohort，先于 Active可用且跨 Files generation存活；退出先cancel并完整join，再关闭 Authority/native。没有新产品参数或共享共识缓存，weighted路径保持直接调用。 见[实现与固定A/B记录](../docs/meta-registration-cohort-20261204.md)。

2026-12-04 migration-rollout 的 serving-history 显式选项写 state7，恢复不能增删该策略。真实 Meta/Auth 同宿主 fixture 核六阶段 history，并验证 capture/member v2；生产默认 engine 与原 quorum/租约路径保持。 见[实现与实测记录](../docs/hashicorp-serving-authorization-history-20261204.md)。

2026-12-04 新增server migration-fence capture-member，实际Meta/Auth分别接Run life与native auth纯读observer；CLI固定原v1 leader文件原字节SHA和application cut，不自动生成全员proof或授权。 见[接口与实测记录](../docs/hashicorp-member-state-capture-20261204.md)。

2026-12-04 server migration-serving-release prepare|resume 提供本地 operator 入口；prepare 参数必须固定，resume 只消费原计划与完整 canonical root map。不得把此 CLI 写成自动 proof 验证、Raft 决议或 coordinator v6 serving 接线。 见[执行与验收记录](../docs/hashicorp-serving-release-plan-20261204.md)。

2026-12-04 Meta/Auth 显式接线 exact effects RPC；capture-init-effects CLI 严格校验 nested/outer digest 和 source/request 绑定，失败不回退 v1。 见[实测记录](../docs/hashicorp-initialization-application-effects-20261204.md)。

2026-12-04 Auth native snapshot fixture releases final parent listener copies after all runtime 3→5→6/revocation/digest assertions and before original 8s serial stop/join. Original integrated race join FAIL is retained; logs/source support a backlog path without a failure-time stack. Isolated parent plus 8 test lines normal/race/full/vet/purebuild pass on 1650 frozen inputs; production unchanged, pending effects feature excluded and needs requalification. See [record](../docs/auth-native-final-listener-release-20261204.md).

2026-12-04 server migration-fence capture-init dispatches the exact new admin RPC for Meta/Auth with bounded local metadata and source bytes, strict response bindings and independent no-replace mode 0600 evidence publication. CLI grants no serving authority. See [record](../docs/hashicorp-product-initialization-capture-20261204.md).

2026-12-04 Gateway follower test now retains its replica endpoint before Gateway/Run startup using the existing listener owner; original bind-conflict race FAIL is retained, production unchanged. Isolated parent+one-test affected normal/race/full/vet/pure build pass on1639 frozen inputs. Pending initialization capture was archived and excluded, then must be restored/requalified. See [record](../docs/metadata-replica-gateway-listener-20261204.md).

2026-12-03 Meta first-start Linux opt-in process qualification uses the real server/Data Run composition and unchanged production gates on core28adcad7. It is a test-only addition; Complete remains separate from Files readiness and external ProofSet validation remains unimplemented. See [Meta process record](../docs/meta-hashicorp-first-start-serving-process-20261203.md).

2026-12-03 Auth native process regressions retain the complete verified Authority/native cut during cold snapshot startup. Update old rewind-only expectations to full retained Last/Committed/Applied/head/domain/native equality, preserving minority/readiness/runtime-snapshot assertions and exact corruption refusal. This test compatibility adjustment adds no CLI or production composition change. See [cold replay](../docs/hashicorp-native-cold-replay-20261203.md).

2026-12-03 Auth command-layer v2 first-start mechanism now has actual three-AuthServer.Run normal/race process evidence. Original mTLS/native/activation/Gates run without substitution; weighted source is an Authority/native helper, and external transition digest is explicitly a fixture. Full operator rollout and actual v2 Meta startup remain OPEN. See [record](../docs/auth-hashicorp-first-start-serving-process-20261203.md).

2026-12-03 First-start serving is a separate explicit policy: rollout v6 stages every v2 member hold before Start; Meta/Auth enforce it before business effects and retain their original consensus/generation gates. Legacy state cannot silently upgrade; v6 cannot accept legacy proof as service authorization. Operator proof-set consumer and started-target fenced rollback remain OPEN. See [record](../docs/hashicorp-first-start-serving-hold-20261203.md).

2026-12-03 Native migration accepts the actual Authority XXH3-128 32-lowercase-hex HeadHash and retains legacy64. SHA256 digests stay strict64, empty-cut rules/stable watermarks/exact source-cut comparison remain; no format or confirmation-boundary change. See [record](../docs/native-migration-headhash-20261203.md).

2026-12-03 The rollout command layer binds receipt-backed state creation and forward resume to the durable source fence identity; source mismatch fails before external argv while historical status/rollback remain readable. Tests separate real source fence/membership identity from synthetic conversion payloads. See [record](../docs/migration-rollout-source-fence-id-20261203.md).

2026-12-03 MigrationRollout initializes new IDs in the 32-lowercase-hex form accepted by the actual Authority fence and activation hold APIs. Existing persisted IDs remain unchanged and readable; receipt-backed source-fence reuse is documented separately. See [record](../docs/migration-rollout-fence-id-20261203.md).

2026-12-03 Auth's real weighted-source→three-HashiCorp native snapshot process regression now uses `PrepareHashiCorpAuthorityRootSet` for both normal and wrong-native-generation roots before seed materialization; the child processes consume canonical roots instead of test-local manifest copies. It remains same-host evidence and does not qualify CLI rollout, WAL/native conversion, cross-host or power loss.

2026-12-02 Weighted Meta assembly registers the explicit placement->namespace native range after both native domains and snapshot participants exist, before writerlease/consensus. Shared registerPlacement, HashiCorp and paired remain unchanged. No CLI/TOML or confirmation-boundary change; see [record](../docs/meta-native-range-wiring-20261202.md).

2026-12-01 Command rollout target confirmation now waits for a valid leader-only HashiCorp first-start completion marker after hold release; existing drift fails immediately and missing completion keeps the state target_confirming until timeout. This does not claim all followers activated or production conversion. See ../docs/migration-rollout-first-start-completion-gate-20261201.md.

2026-11-30 `cmd/cluster` adds the opt-in MigrationRollout v4 fresh HashiCorp first-start evidence path. It binds sidecar/seed files before lifecycle commands, promotes completed evidence only after all members complete, and releases per-runtime activation afterward; weighted/native conversion and production qualification remain open. See [`migration-rollout-first-start-preflight`](../docs/migration-rollout-first-start-preflight-20261130.md).

2026-11-30 Meta registerPlacement installs BatchCommitFunc only from the Open-validated weighted Consensus identity at construction. Do not derive capability from live Ready/Role or ErrNotReady, and do not scalar-fallback unknown ranges. No CLI/TOML change. See [publication batch](../docs/placement-publication-batch-20261130.md).

2026-11-30 Auth weighted/HashiCorp shared registration adds native snapshot participant before consensus starts. Real same-host source→three-member snapshot/tail/runtime restore tests supplement existing commands; no new CLI/TOML or volume format. See [record](../docs/auth-native-authority-snapshot-20261130.md).

2026-11-30 Meta Raft activation bounds only fence audit text, not configured Incarnation. Real Meta/Data SDK regression covers readiness/backend Sync/full readback and exact stopped journal generation; see [record](../docs/meta-long-incarnation-activation-20261130.md).

2026-11-29 weighted Meta assembly supplies the same lease manager's AcquireAfterRelease callback to default and dynamic namespace services. Existing generation Gate/native admission remain; no new CLI/TOML or export parameter. See [record](../docs/files-release-acquire-screen-20261129.md).

2026-11-29 Command-layer HashiCorp identity correction: ordinary multi-member runtimes keep shared `raft:<GroupID>` application identity while static member NodeID is the Raft identity; target manifests still bind migrated members. Current Auth/Meta product netns gates pass at `11daf32c` plus the fallback fix; see `../docs/meta-auth-hashicorp-netns-current-11daf32c.md`.

2026-11-29 私有weighted组装的PiggybackScalarCommit=true随候选筛选拒绝，未进入主树；无新CLI/TOML/API。共享组装和Hashi路径保持，候选QA/固定A-B不授主树性能资格。 见[拒绝记录](../docs/raft-commit-piggyback-screen-20261129.md)。

2026-11-28 weighted Meta的Files准入通过私有coordinator收集既有并发请求，真正Gate前封闭成员；health仍独立fresh Gate。root显式拥有cancel/join/retry生命周期，无新flag/TOML/RPC/格式。真实三对诊断通过，不能外推物理资格。 见[实现与实测](../docs/meta-files-gate-cohort-screen-20261128.md)。

2026-11-28 weighted Meta到Files AcquireBatch接线候选因真实三对筛选未达原5%而撤回；命令层无新callback/关闭统计/配置。当前仍8986159 scalar Files组装，候选仅留disk4。 见[筛选记录](../docs/files-acquire-range-screen-20261128.md)。

2026-11-28 `MigrationRollout` 的 `stopping` 恢复路径复用 HashiCorp source member 全量 preflight，已知目录失配不再重跑 Stop；Stop/fence、WAL/native、跨机和掉电边界未改变。见 [stopping-resume preflight](../docs/migration-rollout-stop-resume-preflight-20261128.md)。

2026-11-28 weighted Raft commit probe 的本地 bbolt range-read 优化保持完整性校验和确认边界；命令层不新增配置或协议，端到端性能仍需独立资格。见 [commit range read](../docs/raft-commit-range-read-20261128.md)。

2026-11-28 `cmd/auth` 新增 opt-in weighted AuthServer 三进程 netns/veth gate，normal/race 真实运行通过并清理 owned disk4 资源；只证明同宿主网络多数派/恢复，不外推跨机、掉电或 HashiCorp WAL/native conversion。见 [weighted Auth netns](../docs/auth-weighted-netns-20261128.md)。

2026-11-27 direct.prepare 同 RPC 读证明候选筛选未采纳：主树保持原 fresh Gate/fresh RF3 与1384/e5a，私有候选仅留disk4；局部轮数变化不作吞吐、事务或生产API结论。见报告 `docs/direct-prepare-read-proof-screen-20261127.md`。

2026-11-27 server eventual replica-only 的可选私有listener factory只替换原监听点，nil原路；fixture先bind父socket再分配Home，逐Run拥有duplicate，先stop/join再关native与父socket。没有CLI/存储选项/分布式协议变更。 见[端口所有权修复](../docs/metadata-replica-listener-ownership-20261127.md)。

2026-11-26 server 的 Data/Compute 注册循环将整轮失败退避限制为 min(heartbeat,1s)，默认行为保持；合法 ACK、node generation 与 lease 过期拒绝不变，文件写不隐式重试。见 [短租约回归](../docs/node-registration-backoff-20261126.md)。

2026-11-26 server migration-fence 可直接消费 rollout coordinator 的 fencing 环境并绑定三类 migration ID；命令层仍只负责 authenticated response/evidence，不拥有 native drain 或服务生命周期。

2026-11-26 current HEAD 已复跑 Auth/Meta 产品 netns/veth 多数派门禁；命令层真实进程与 veth 故障通过，但它仍不替代 operator stop/fence/start/rollback、跨物理机网络或掉电证据。

2026-11-26 server migration-fence 可将成功的 Meta/Auth fence response 原子写入 operator evidence 文件；命令层只负责 authenticated RPC 和本地持久发布，不拥有 native drain 或跨机 rollout 生命周期。

2026-11-26 server migration-fence 新增 `--service meta|auth`：Auth 路由由 cluster 共享 helper 规范化 `/v1/auth/control` 并使用 NodeID `auth`，Meta 默认行为不变；仅是 authenticated operator RPC 接线，不负责服务生命周期或跨机迁移。

# cmd：入口与命令组件

继承[根开发约定](../AGENTS.md)。根包只提供 `Main`：从实际 MountFlags schema 准备全局参数、注册各命令包并声明别名，不执行具体命令。

- 每个顶级子命令拥有自己的包和真实 `Command.Init/Run`：mount、setup、service、umount、array、history、blk、worker、quota、format、backup、compact、rebuild、metadata、config、stat、log、sync，以及 server、auth、gw。别名 new/mkfs、unmount、usage/stats、cfg 在根注册，不另建转发包。
- [storage](storage/AGENTS.md) 只拥有 Profile、参数 schema、backend/metadata/codec 和本地/远程 export 的真实组装；[cluster](cluster/AGENTS.md)（包名 clusterruntime）只拥有分布式命令共享的传输、Raft 与恢复材料组装。两个组件包都不注册或执行命令。
- [automount](automount/AGENTS.md) 拥有跨命令共用的 cron 发布与参数保存；[control](control/AGENTS.md) 拥有诊断 HTTP 请求和结果渲染。
- mount/blk 的本地诊断服务由 storage.Export 显式组装 fs/stat：先于 FUSE Mount 或 NBD serve 启动，挂载和诊断均成功后才发布就绪。Export.Close 先 stop/join 诊断再关闭引擎；远程 Export 不创建本地诊断 socket。核心和导出适配器不隐式监听；control 复用 stat.SocketPath，不复制地址算法。
- 公共路径/单位/URL、全局 -gw 与服务配置、私密发布归顶级 [conf](../conf/AGENTS.md)。依赖单向：命令→所需组件→conf/公开存储包；命令包不相互导入，不回导根 cmd。
- 共享组件保留真实配置与生命周期职责，不能把命令藏到共享包再增加 New/Run 转发层；参数由 github.com/lfhy/flag 的实际 schema 统一解析，不镜像旗标列表。
- `Main` 的别名与全局入口测试留根；白盒测试随真实职责迁移，跨命令回归用公开命令入口，不导出测试专用私有状态。

验证：`CGO_ENABLED=0 GOWORK=off go test ./cmd/...`；涉及并发或关闭，追加 `CGO_ENABLED=1 GOWORK=off go test -race ./cmd/...`。
2026-12-05 `cmd/cluster` 的 started rollback intent 只做 durable state/fence/token binding；旧 rollback 与 Step fail closed，后续 owner drain/target executor 仍由具体组件接线。见 [记录](../docs/migration-rollout-started-rollback-intent-20261205.md)。
2026-12-05 `cmd/cluster` 的 `MigrationStartedRollbackProof` 提供严格 canonical owner/target proof 输入及 source-fence/token 只读绑定；不执行 owner drain、target stop/readback、quarantine 或 End。见 [记录](../docs/migration-rollout-started-rollback-proof-20261205.md)。
2026-12-01 MigrationRollout first-start completion now has a second target readback after the leader-only activation marker. The original proof predates release; digest or static identity/bootstrap/snapshot drift keeps the phase `target_confirming`. See [readback recheck](../docs/migration-rollout-first-start-readback-recheck-20261201.md).
2026-12-04 state8 初始化转换的 ConfigDigest v2 绑定恢复/回滚静态路径与 per-member maps；旧无版本 state8 在读写前 fail closed，旧 state1..7 不变。见 `../docs/hashicorp-transition-path-binding-20261204.md`。
2026-12-07 `server migration-rollout started-rollback` now fetches authenticated owner proof per attempt and materializes explicit owner evidence/envelope paths with fence source identity binding. This remains fail-closed CLI evidence wiring; complete lifecycle and physical qualifications remain open. See [record](../docs/migration-rollout-cli-owner-proof-live-20261207.md).
2026-12-07 Source commit `ce2a05ca` re-ran the Meta/Auth HashiCorp same-host netns/veth/iptables product gates on disk4 with the rebuilt ELF; all six normal/race gates passed after the census correction. Cross-host, power-loss and formal performance remain unqualified. See [evidence](../docs/current-head-netns-census-ce2a05ca-20261207.md).
2026-12-07 `cmd/server` started-rollback required-input errors now have deterministic order; no production lifecycle or protocol behavior changed. See [record](../docs/migration-rollout-cli-validation-order-20261207.md).
2026-12-07 Authority target inventory callers now receive the same read-only static configuration digest reuse; command wiring and persistence boundaries are unchanged. See [record](../docs/hashicorp-state-inventory-static-digest-20261207.md).
2026-12-11 Migration-rollout target production-address gate: `server migration-rollout` now supports default-off `--hashicorp-target-production-preflight`. It requires the exact target runtime-config map and validates every effective member with the same non-loopback Meta/consensus address gate before Stop, Fence, Start or started-rollback, then binds the policy in rollout state v13 so later invocations cannot weaken it. Versions 1–12 remain readable; v12 cannot carry or acquire the v13 policy. No wire/volume/Sync/RF3/Lease/Fence/CAS change. Cross-host reachability, power loss, operator/K8s, 24h and formal performance remain OPEN. See [record](../docs/migration-rollout-target-production-preflight-20261211.md).
