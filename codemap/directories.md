2026-12-11 Membership transfer CLI error path: `cmd/server/membership.go` owns the new classification between typed server `cluster.RPCError` and untyped transport ambiguity. Typed errors stay definitive; only live-context lost responses enter `recoverMembershipTransfer`, which still validates the operator plan and target leader through the read-only `authority.membership.observe`. No new package, dependency, RPC, persisted record or volume format. See [record](../docs/hashicorp-membership-transfer-error-classification-20261211.md).

2026-12-11 Membership transition/transfer adds no directory: `cmd/server/membership.go` owns the product CLI, `cmd/server/meta_authority_membership.go` owns the observe RPC and pre-stepdown transfer response, `cmd/server/meta_raft.go` owns the narrow leader gate, and `utils/hashicorpraft/transport.go` owns the temporary removed-predecessor transport table. `utils/hashicorpraft/node.go` owns bounded handoff observation. No package, dependency, wire or volume format changed. See [record](../docs/hashicorp-membership-transition-transfer-20261211.md).

2026-12-11 Migration rollout target TLS checks add no directory: `cmd/cluster/consensus_override.go` exposes the reusable local identity validator and `cmd/cluster/migration_rollout_target_runtime.go` calls it for every effective target config before source Stop/Fence/Start. No package, dependency, RPC, wire or volume format changed. See [record](../docs/migration-rollout-target-tls-20261211.md).
2026-12-11 Systemd supervisor restart coverage stays in `cmd/server`: `hashicorp_supervisor_systemd_process_linux_test.go` reuses the existing external systemd fixture, and `meta_external_supervisor_process_test.go` gains an optional property list for tests that need a service-manager restart policy. Default transient-unit behavior is unchanged. No package, directory, product listener, RPC, dependency, wire or volume format changed. See [record](../docs/hashicorp-supervisor-systemd-restart-20261211.md).

2026-12-11 Three-voter HashiCorp supervision adds only a Linux process gate in `cmd/server` (`hashicorp_voter_supervisor_process_linux_test.go`); it reuses the production `supervise-hashicorp` command, existing owned-port/process fixtures and `metaRestartProcess`. No package, directory, product listener, RPC, dependency, wire or volume format changed. See [record](../docs/hashicorp-three-voter-supervisor-20261211.md).

2026-12-11 Optional mount diagnostics add `utils/pprofserver` as a standard-library-only subpackage and wire it from `cmd/mount`; `cmd/storage` owns the `mount.pprof_*` schema. `scripts/benchmark-multiwriter.py` emits the mount locator after readiness and `scripts/profile-multiwriter.py` owns the separate capture set/manifest v3. No storage/core, wire, RPC or volume dependency was added. See [record](../docs/writepath-mount-pprof-tooling-20261211.md).

2026-12-11 HashiCorp production address preflight adds no directory: the shared flag and read-only validation remain in `cmd/cluster/consensus_override.go`, with Meta/Auth TOML parsing already owned by `cmd/server` and `cmd/auth`. No RPC, wire or volume format was added. See [record](../docs/hashicorp-production-preflight-20261211.md).
2026-12-11 HashiCorp Meta process supervision stays inside `cmd/server`: `hashicorp_supervisor.go` owns the `supervise-hashicorp` CLI, one `server meta` child, configuration preflight and bounded restart policy; `command.go` only registers and dispatches it. No package, directory, RPC, wire or volume format was added. See [record](../docs/hashicorp-meta-supervisor-20261211.md).

2026-12-10 Direct/session process fixtures keep shared owned-port allocation and readiness-client lifecycle in existing `cmd/server` test helpers (`backup_e2e_test.go`); no package, directory, product listener, dependency or wire format changed. See [record](../docs/direct-session-port-claim-500-20261210.md).
2026-12-10 HashiCorp bootstrap preflight stays in existing layers: `cmd/cluster/consensus_override.go` consumes the plan file before command assembly, and `utils/hashicorpraft/membership.go` exposes the side-effect-free plan/bootstrap validator. No new package, directory, dependency, RPC, wire or volume format. See [record](../docs/authority-hashicorp-bootstrap-preflight-20261210.md).
2026-12-10 HashiCorp live-leader transfer stays in the existing layers: `utils/hashicorpraft/node.go` owns the upstream leadership-transfer wrapper, `fs/cluster/authority/hashicorp_authority.go` exposes it, and `cmd/server` owns the approved admin RPC/audit/process gate. No package, RPC namespace, dependency, volume or wire format was added. See [record](../docs/hashicorp-live-leader-transfer-20261210.md).
2026-12-10 Started-rollback→reverse lifecycle tests stay in `cmd/server` (`migration_started_rollback_reverse_process_linux_test.go` plus a return-shape change in the existing full-lifecycle helper). No new package, directory, dependency, RPC, wire or volume format; the reverse operator and native replay reuse `fs/cluster/authority` and the existing product commands. See [record](../docs/started-rollback-reverse-lifecycle-20261210.md).

2026-12-09 Admin audit stays inside `cmd/server`: `meta_audit.go` owns the JSONL sink and dispatcher wrapper, `meta_audit_linux.go`/`meta_audit_other.go` own `O_NOFOLLOW` and portable open, and `command.go`/`meta_raft.go` own the `meta.audit.log` flag and startup/close order. No new package, RPC, wire or volume format. See [record](../docs/meta-admin-audit-20261209.md).

2026-12-09 Deferred generation grants stay in existing layers: `fs/cluster/files/direct_deferred_grants.go` owns the bounded collector and `direct.go` splits `buildGrants` from signing; `direct_prepare_operation.go` and `direct_begin_prepare_batch.go` wire the server-side collector; `cmd/server/data_auth.go` chunks raw Auth signing at the existing 16-grant bound. No new package, directory, dependency, wire field or volume format. See [record](../docs/writepath-deferred-generation-grants-20261209.md).

2026-12-09 Runtime certificate rotation stays in existing layers: `utils/hashicorpraft` owns fingerprint/trust/atomic swap, `fs/cluster/authority` exposes the local Authority method, and `cmd/server` adds the admin handler plus `membership-certificate` CLI. No new package, directory, dependency, RPC namespace or volume/wire format. See [record](../docs/hashicorp-certificate-rotation-operations-20261209.md).

2026-12-09 Certificate-rotation plan authoring extends only `cmd/server/membership_plan.go`: the new optional `--peer-certificate-sets` reads one bounded JSON map and calls the existing `utils/hashicorpraft.BuildMembershipPlanWithCertificateSets`. No new package, directory, dependency, RPC or volume/wire format; runtime certificate installation is still a separate OPEN step. See [record](../docs/hashicorp-certificate-rotation-20261209.md).

2026-12-09 HashiCorp mTLS certificate rotation stays in `utils/hashicorpraft` (`membership.go`, `transport.go`, `node.go`, three rotation/plan test files and a small process-helper extension in `cluster_linux_test.go`); `cmd/cluster/raft.go` only adapts v2 plan pin sets at startup. No new package, directory, wire field or volume format. See [record](../docs/hashicorp-certificate-rotation-20261209.md).

2026-12-09 `fs/cluster/placement/prepare_batch.go` owns the cold-slot `PrimePrepareVolumes` capacity prime and its tests; `fs/cluster/files/direct_begin_prepare_batch.go` calls it before the per-item loop, with `fs/cluster/files/direct_begin_prepare_prime_test.go` covering the real three-voter/three-RF3-Local geometry. No new package, wire field or volume format; every file's scalar Prepare/lease/fence/CAS and publication ownership remain. See [record](../docs/writepath-placement-prepare-prime-20261209.md).

2026-12-04 现有fs/cluster/auth/authority_checkpoint.go拥有离线原native还原；cmd/auth/migration_source_checkpoint*.go拥有命令/平台稳定FD输入/单元及三产品回归。没有新包或目录，原native planner/executor仍在cmd/cluster。 见[实现与实测](../docs/auth-authority-source-checkpoint-20261204.md)。

2026-12-04 fs/cluster/authority新增migration_quiesce_lock.go及本地争用回归，migration_fence/weighted_authority/migration_source_capture接入；Auth新增实际native HashiCorp回归。没有新包、公共方法、RPC或格式版本。 见[修复与实测](../docs/authority-migration-quiesce-lock-order-20261204.md)。

2026-12-04 authority/migration_source_capture{,_codec}.go与admin_migration_source_capture.go拥有联合capture/严格codec/admin handler；cmd/server/migration_source_capture.go拥有CLI私有发布，Meta/Auth各自实际Run源回归保留生命周期证据。 见[实现与实测](../docs/weighted-source-capture-20261204.md)。

2026-12-04 fs/cluster/files adds quiesce_proof_namespace_writer_test.go and quiesce_proof_scope_test.go; scope ownership lives in existing server/direct/proof files, no new package. See [record](../docs/files-quiesce-proof-writer-lock-20261204.md).

2026-12-04 cmd/server and cmd/auth test helpers each add initialization_transition_coordinator_process_linux_test.go; existing rollout test wrapper owns stages/runtime recording. No new package or production dependency. 见[record](../docs/hashicorp-coordinator-process-recovery-20261204.md)。

2026-12-04 migration_rollout_transition*.go adds the real versioned consumer in cmd/cluster; cmd/server migration_rollout adds explicit CLI/TOML; existing Meta/Auth process suites gain independent opt-in public-Step lanes. No new directory/dependency. 见[record](../docs/hashicorp-rollout-initialization-transition-20261204.md)。

2026-12-04 fs/cluster/authority/hashicorp_first_start_activation_transition{,_capture,_codec}.go拥有固定激活intent/codec/原字节恢复；hashicorp_activation_transition_independent_test.go覆盖局部失败与绑定，cmd/server与cmd/auth的activation_transition_process_linux_test.go覆盖实际产品恢复。没有新增目录、RPC或CLI。 见[实现与实测记录](../docs/hashicorp-activation-transition-intent-20261204.md)。

2026-12-04 本步无新增目录：authority 持有 initialization_transition_capture/codec/admin，utils/hashicorpraft 持有 raw snapshot-tree 观察；cmd/server 与 cmd/auth 保留产品组装和真实回归，server 持有共享控制 CLI。 见[实现与真实验证](../docs/hashicorp-initialization-transition-capture-20261204.md)。

2026-12-04 fs/cluster/authority/hashicorp_seed_history_verification.go拥有新本地API、版本化摘要及专用错误，hashicorp_durable_verification.go只接私有hook；独立Linux真实seed测试单独文件，无新目录或RPC。 见[实现与真实回归](../docs/hashicorp-seed-history-verification-20261204.md)。

2026-12-04 cmd/server新增meta_registration_gate.go及真实native/WAL正确性测试、opt-in registration_cohort_screen_linux_test.go；无新目录/公共接口。接线仅meta_raft.go，benchmark使用与parent相同的观测test并冻结完整有效输入。 见[实现与固定A/B记录](../docs/meta-registration-cohort-20261204.md)。

2026-12-04 authority/hashicorp_first_start_serving_history.go 拥有本地 origin/intent/Read；既有 capture/member codec 增加显式 response2。cmd/cluster 与 cmd/server 接 state7/flag/TOML；新独立 history/codec/coordinator/CLI 测试无新增分层目录。 见[实现与实测记录](../docs/hashicorp-serving-authorization-history-20261204.md)。

2026-12-04 authority新增hashicorp_member_capture{,_codec}.go与admin_member_state_capture.go；server新增meta_member_capture.go/migration_member_capture.go，auth新增member_capture.go。原native/durable/static-chain helper显式区分member profile和旧leader profile，无新目录/模块/依赖。 见[接口与实测记录](../docs/hashicorp-member-state-capture-20261204.md)。

2026-12-04 fs/cluster/authority/hashicorp_first_start_serving_release{,_io}.go 实现计划与持久化；cmd/server/migration_serving_release.go 注册本地 prepare/resume。独立 I/O 故障测试在 authority，真实 Meta/Auth 部分发布恢复在既有产品进程测试；无新目录。 见[执行与验收记录](../docs/hashicorp-serving-release-plan-20261204.md)。

2026-12-04 新文件归 fs/cluster/authority、auth、placement、writerlease、fs/meta 和 fs/replica；已有 cmd/auth/server 接线，没有目录/依赖/格式迁移。 见[实测记录](../docs/hashicorp-initialization-application-effects-20261204.md)。

2026-12-04 Auth native snapshot fixture releases final parent listener copies after all runtime 3→5→6/revocation/digest assertions and before original 8s serial stop/join. Original integrated race join FAIL is retained; logs/source support a backlog path without a failure-time stack. Isolated parent plus 8 test lines normal/race/full/vet/purebuild pass on 1650 frozen inputs; production unchanged, pending effects feature excluded and needs requalification. See [record](../docs/auth-native-final-listener-release-20261204.md).

2026-12-04 New initialization capture implementation belongs to fs/cluster/authority (core/admin), fs/cluster/auth (current native identity accessor), cmd/auth (actual owner/dispatch) and cmd/server (actual Meta owner/sharedCLI). New tests stay beside owners; no new directories or Files/accounts/nsmap API. See [record](../docs/hashicorp-product-initialization-capture-20261204.md).

2026-12-03 utils/hashicorpraft/durable_observation.go owns strict bounded snapshot inventory/readers and Node directory lifecycle; fs/cluster/authority/hashicorp_durable_verification.go consumes it in the native verifier window. Existing native callbacks are reused; no packages or dependencies move. See [record](../docs/hashicorp-durable-state-verification-20261203.md).

2026-12-03 authority/hashicorp_native_verification.go owns the actual online verifier and versioned local result; local_snapshot.go owns optional Verify and NativeSnapshotReplay. Native callbacks live in fs/replica/engine_snapshot_verify.go, placement/snapshot_verify.go, writerlease/snapshot_verify.go and auth/authority_snapshot_verify.go. Existing cold private reconstruction helpers are shared; package/dependency boundaries remain. See [record](../docs/hashicorp-online-native-verification-20261203.md).

2026-12-03 cmd/server/first_start_serving_process_linux_test.go owns opt-in real Meta/Data subprocess orchestration and complete first-start native/product/failover/minority/cold-recovery assertions. Test configuration and credentials remain in owned artifacts; no new production package, option or protocol. See [record](../docs/meta-hashicorp-first-start-serving-process-20261203.md).

2026-12-03 Native cold recovery adds authority/snapshot_startup_replay.go and its actual cold/control/crash regressions, replica/engine_snapshot_startup.go, Auth full typed snapshot-tail comparison, placement/lease consumers, raftstore/range_logs.go and hashicorpraft startup_replay/capture_position callback scopes. Existing package ownership and dependency direction remain; no new directory or protocol. See [record](../docs/hashicorp-native-cold-replay-20261203.md).

2026-12-02 `cmd/server/migration_authority.go` exposes strict prepare/rollback
argv for the existing offline Authority directory executor. It rereads the
published or quarantined manifest and emits a canonical manifest SHA-256;
there is no WAL conversion, Raft start, or native-domain copy. See
[CLI record](../docs/authority-migration-cli-20261202.md).

2026-12-01 `fs/cluster/files/direct_publish_commit.go` adds the combined publication helper and optional `preparedDirectFile` capability; `fs/core/external.go` owns `PreparedExternalCommit`; `fs/meta/prepared_modification.go` owns the namespace reservation/prepared plan; placement keeps the batch planner. No new command directory or volume format.

2026-12-01 `fs/cluster/authority/hashicorp_netns_linux_test.go` owns the current real netns/veth majority and read-admission harness; evidence is bound to `520495a0` and remains same-host-only. See [record](../docs/authority-hashicorp-netns-current-520495a0.md).

2026-12-01 `cmd/cluster/migration_rollout.go` owns the post-release first-start completion gate; canonical marker validation remains in `fs/cluster/authority`. See [completion-gate record](../docs/migration-rollout-first-start-completion-gate-20261201.md).


2026-12-01 `fs/cluster/authority/hashicorp_first_start_activation.go` now owns versioned hold/release/attempt/completion markers plus sidecar and receipt identity checks; `hashicorp_authority.go` selects strict cut or static post-cut proof per local activation state. This remains runtime metadata gating with no volume/WAL format change. See [record](../docs/hashicorp-first-start-activation-complete-20261201.md).

2026-11-30 `fs/cluster/files/direct_publish_batch.go` contains the Files client/server page protocol and lifecycle helpers; focused boundary/transport/three-voter tests live beside it. No new volume format or command directory was added.

2026-11-30 Placement adds publish_batch.go plus planning/lifecycle/network regressions; cmd/server adds real opened-engine batch registration tests. Existing Apply/Sync and directory layering remain; public batch API is not yet consumed by default Files/exports. See [publication batch](../docs/placement-publication-batch-20261130.md).

2026-12-01 `fs/cluster/authority/hashicorp_authority.go` selects the conversion receipt readback phase from the durable first-start bootstrap marker; `hashicorp_seed_process_linux_test.go` covers post-cut append, member cold reopen and failover. No new format or package boundary.

2026-11-30 `fs/cluster/authority/hashicorp_first_start_activation.go` owns the versioned per-runtime first-start activation hold/release markers consumed by `StartHashiCorpRaft`; it is metadata gating, not a WAL or volume-format layer. Rollout wiring is in `cmd/cluster/migration_rollout.go`.

2026-11-30 `fs/cluster/authority/hashicorp_authority.go` owns the first-activation conversion cut readback and its post-success latch; `hashicorp_conversion_evidence.go`/receipt validation remains the static evidence layer. See [cut readback](../docs/hashicorp-conversion-cut-readback-20261130.md).

# 具体目录与代码入口

[base-padded FUSE/XFS 布局筛选](../docs/metadata-fuse-layout-screen-20261116.md)及[JSON](../docs/metadata-fuse-layout-screen-20261116.json)是外部冻结 ELF 的 mutation screen 证据：CREATE 局部约 +4.4%–+5.2%，UNLINK/RENAME 混合，XFS 差距仍在；padding 和统一 inode component 均未进入生产 FUSE。它不新增 `fs/meta` API、格式或导出依赖，原始 report/audit/build provenance 留在 `/data1`。

模块：`github.com/lfhy/compactfs`。以下列出全部受维护目录；根目录与每个分层目录均有
`AGENTS.md`。测试放在实现旁的 `*_test.go`，不额外创建一套测试业务包。

```text
compactfs/
├── AGENTS.md
├── main.go
├── go.mod / go.sum / LICENSE / README.md / .gitignore
├── conf/
├── cmd/
│   ├── mount/
│   ├── setup/
│   ├── service/
│   ├── umount/
│   ├── array/
│   ├── history/
│   ├── blk/
│   ├── worker/
│   ├── quota/
│   ├── format/
│   ├── backup/
│   ├── compact/
│   ├── rebuild/
│   ├── metadata/
│   ├── config/
│   ├── stat/
│   ├── log/
│   ├── sync/
│   ├── server/
│   ├── auth/
│   ├── gw/
│   ├── storage/
│   ├── cluster/
│   ├── automount/
│   └── control/
├── export/
│   ├── fuse/
│   ├── blk/
│   └── afero/
├── fs/
│   ├── core/
│   ├── stat/
│   ├── cluster/            (RPC、身份、STS与Registry基础包)
│   │   ├── auth/
│   │   ├── authority/
│   │   ├── placement/
│   │   ├── files/
│   │   ├── backup/
│   │   ├── data/
│   │   └── gateway/
│   ├── option/
│   ├── replica/
│   ├── namespace/
│   ├── meta/
│   │   └── pebble/  (独立实验 Store)
│   ├── chunk/
│   ├── format/
│   ├── backend/
│   ├── cache/
│   │   ├── reader/
│   │   └── writer/
│   └── quota/
├── codec/
│   ├── cluster/
│   ├── encoder/
│   ├── decoder/
│   └── worker/
├── utils/
│   └── raft/
├── scripts/
├── examples/
│   └── afero/
├── third_party/
│   └── go-fuse/            (受控公开依赖快照)
│       ├── fs/             (inode、child、identity 与 Node bridge)
│       └── fuse/           (设备、挂载与 FUSE 协议实现)
├── docs/
└── codemap/
    ├── AGENTS.md / README.md
    ├── directories.md
    ├── architecture.md
    ├── flows.md
    └── technology.md
```

## 各层职责和指南

`third_party/go-fuse/fs/` 的 inode 与 Node bridge 维护见[指南](../third_party/go-fuse/fs/AGENTS.md)，`third_party/go-fuse/fuse/` 的挂载与协议维护见[指南](../third_party/go-fuse/fuse/AGENTS.md)。Linux direct mount 把独立 `noatime/atime` 选项转为 VFS flags，普通 SDK strict 挂载与私有内核实验的资格分开记录。

| 目录 | 当前职责 | 开发指南 |
| --- | --- | --- |
| 根目录 | 入口、模块、MIT 许可与全局维护规则 | [AGENTS](../AGENTS.md) |
| `cmd/` | 公开Main、全局解析与真实命令注册 | [AGENTS](../cmd/AGENTS.md) |
| `conf/` | 路径/单位/URL、全局与分层配置、私密文件发布，不导入命令包 | [AGENTS](../conf/AGENTS.md) |
| `cmd/mount/` | FUSE挂载、daemon与就绪通知 | [AGENTS](../cmd/mount/AGENTS.md) |
| `cmd/setup/` | 新卷和配置引导，new/mkfs别名 | [AGENTS](../cmd/setup/AGENTS.md) |
| `cmd/service/` | 当前用户开机挂载任务管理 | [AGENTS](../cmd/service/AGENTS.md) |
| `cmd/umount/` | 同步并卸载，unmount别名 | [AGENTS](../cmd/umount/AGENTS.md) |
| `cmd/array/` | 离线阵列修复、残留 owner-lock 诊断/条件清理与条件后端能力探测 | [AGENTS](../cmd/array/AGENTS.md) |
| `cmd/history/` | 历史版本查看、检查点和恢复 | [AGENTS](../cmd/history/AGENTS.md) |
| `cmd/blk/` | NBD服务、挂接和设备所有权 | [AGENTS](../cmd/blk/AGENTS.md) |
| `cmd/worker/` | 独立算法进程 | [AGENTS](../cmd/worker/AGENTS.md) |
| `cmd/quota/` | 容量/压缩比和逻辑配额，usage/stats别名 | [AGENTS](../cmd/quota/AGENTS.md) |
| `cmd/format/` | 卷格式和codec清单 | [AGENTS](../cmd/format/AGENTS.md) |
| `cmd/backup/` | 离线元数据备份 | [AGENTS](../cmd/backup/AGENTS.md) |
| `cmd/compact/` | 离线元数据空间回收 | [AGENTS](../cmd/compact/AGENTS.md) |
| `cmd/rebuild/` | 离线元数据重建 | [AGENTS](../cmd/rebuild/AGENTS.md) |
| `cmd/metadata/` | 元数据导出、导入与迁移 | [AGENTS](../cmd/metadata/AGENTS.md) |
| `cmd/config/` | CLI配置查看和修改，cfg别名 | [AGENTS](../cmd/config/AGENTS.md) |
| `cmd/stat/` | 挂载统计展示 | [AGENTS](../cmd/stat/AGENTS.md) |
| `cmd/log/` | 挂载事件展示 | [AGENTS](../cmd/log/AGENTS.md) |
| `cmd/sync/` | 等待后台提交完成 | [AGENTS](../cmd/sync/AGENTS.md) |
| `cmd/server/` | Meta/Data/Compute进程和集群维护 | [AGENTS](../cmd/server/AGENTS.md) |
| `cmd/auth/` | 独立Auth进程与账号/恢复管理 | [AGENTS](../cmd/auth/AGENTS.md) |
| `cmd/gw/` | 对等网关进程和join | [AGENTS](../cmd/gw/AGENTS.md) |
| `cmd/storage/` | 共享Profile、schema与存储/codec实际组装，不注册命令 | [AGENTS](../cmd/storage/AGENTS.md) |
| `cmd/cluster/` | 共享HTTP/WS、网关注册和Raft材料组装，不注册命令 | [AGENTS](../cmd/cluster/AGENTS.md) |
| `cmd/automount/` | 共享crontab开机挂载实际实现 | [AGENTS](../cmd/automount/AGENTS.md) |
| `cmd/control/` | 共享挂载控制接口HTTP客户端与统计展示 | [AGENTS](../cmd/control/AGENTS.md) |
| `export/` | 导出协议分组，本身不是 Go 包 | [AGENTS](../export/AGENTS.md) |
| `export/fuse/` | FUSE 节点、挂载和读回复 | [AGENTS](../export/fuse/AGENTS.md) |
| `export/blk/` | NBD 协议、稀疏卷、客户端和 Linux 挂接 | [AGENTS](../export/blk/AGENTS.md) |
| `export/afero/` | 应用内 afero.Fs/File、路径、打开标志与共享句柄 | [AGENTS](../export/afero/AGENTS.md) |
| `fs/` | 文件系统存储分组，本身不是 Go 包 | [AGENTS](../fs/AGENTS.md) |
| `fs/cluster/` | 集群组件父目录及真实RPC/身份/STS/Registry基础包；不回导子包 | [AGENTS](../fs/cluster/AGENTS.md)、[公开包索引](../fs/cluster/README.md) |
| `fs/cluster/gateway/` | 对等网关成员、服务租约、跨入口HTTP/WS路由 | [AGENTS](../fs/cluster/gateway/AGENTS.md) |
| `fs/cluster/auth/` | 类型化账号/空间/AK库、内存快照、精确STS、撤销feed及严格灾备 | [AGENTS](../fs/cluster/auth/AGENTS.md) |
| `fs/cluster/data/` | HTTP immutable对象、入口竞速与流式forward；单入口GET走校验后直通，双入口继续竞速与损坏重试；普通PUT保持descriptor-first，并仅在首条inventory保护不足时追加第二次同步提交 | [AGENTS](../fs/cluster/data/AGENTS.md) |
| `fs/cluster/placement/` | 容量权重RF3、DataVolume内存路由/整卷CAS迁移、内容去重、fresh snapshot 安装及显式GC | [AGENTS](../fs/cluster/placement/AGENTS.md) |
| `fs/cluster/files/` | 共享文件RPC、直连版本租约、批量读STS与远程core.Access | [AGENTS](../fs/cluster/files/AGENTS.md)、[协议说明](../fs/cluster/files/README.md) |
| `fs/cluster/writerlease/` | Meta Authority 中的持久范围 Writer Lease、epoch、FenceAll、admin 精确/选择撤销与 WAL 重放 | [AGENTS](../fs/cluster/writerlease/AGENTS.md) |
| `fs/cluster/authority/` | 统一应用WAL、Raft状态机适配、quorum门禁、admin snapshot/WAL控制面及离线恢复材料 | [AGENTS](../fs/cluster/authority/AGENTS.md) |
| `fs/cluster/backup/` | 协调三库与单scope备份、独立manifest、当前全库保留的单空间恢复 | [AGENTS](../fs/cluster/backup/AGENTS.md) |
| `fs/core/` | 共享文件引擎、队列、读取、统计快照和日志ring | [AGENTS](../fs/core/AGENTS.md) |
| `fs/stat/` | 显式Unix HTTP诊断服务、socket路径、pprof与请求生命周期 | [AGENTS](../fs/stat/AGENTS.md)、[API](../fs/stat/README.md) |
| `fs/option/` | 导出共用的 Config 与 With* 存储选项 | [AGENTS](../fs/option/AGENTS.md) |
| `fs/meta/` | 命名空间、生产引擎、确定复制批次与镜像交换，包名 `meta` | [AGENTS](../fs/meta/AGENTS.md) |
| `fs/replica/` | strict Authority 适配与 eventual HomeEngine、HMAC 后台投递及生命周期 | [AGENTS](../fs/replica/AGENTS.md) |
| `fs/namespace/` | 共享空间展示名与 opaque ID 纯规则，无存储/认证依赖 | [AGENTS](../fs/namespace/AGENTS.md) |
| `fs/meta/pebble` | 独立有界 inode/dentry 元数据原型，尚未连接 chunk/导出 | [指南](../fs/meta/pebble/AGENTS.md)、[报告](../docs/metadata-pebble.md) |
| `fs/chunk/` | 分块标识、去重、表示选择与对象提交 | [AGENTS](../fs/chunk/AGENTS.md) |
| `fs/format/` | 版本化卷格式标记与严格二进制解析 | [AGENTS](../fs/format/AGENTS.md) |
| `fs/backend/` | 对象契约、Local/Memory/Afero/S3 和 RAID/EC 阵列 | [AGENTS](../fs/backend/AGENTS.md) |
| `fs/cache/` | 编码对象的 SSD 读缓存 | [AGENTS](../fs/cache/AGENTS.md) |
| `fs/cache/reader/` | 解码内存缓存、加载合并与预取 | [AGENTS](../fs/cache/reader/AGENTS.md) |
| `fs/cache/writer/` | 持久 raw 缓存、pin、恢复和 clean 淘汰 | [AGENTS](../fs/cache/writer/AGENTS.md) |
| `fs/quota/` | 实时逻辑额度和用量分析 | [AGENTS](../fs/quota/AGENTS.md) |
| `codec/` | 编解码组合、预测、FPGA 调度与回退 | [AGENTS](../codec/AGENTS.md) |
| `codec/cluster/` | 有界远程压缩、网络/队列成本调度、证明校验和 CPU 回退 | [AGENTS](../codec/cluster/AGENTS.md) |
| `codec/encoder/` | 独立的纯 Go 编码接口与实现 | [AGENTS](../codec/encoder/AGENTS.md) |
| `codec/decoder/` | 独立的纯 Go 解码接口与实现 | [AGENTS](../codec/decoder/AGENTS.md) |
| `codec/worker/` | 独立算法进程、Unix 协议及监督 | [AGENTS](../codec/worker/AGENTS.md) |
| `utils/` | 标准库任务池、持久化与不可变文件视图 | [AGENTS](../utils/AGENTS.md) |
| `utils/raft/` | 独立固定成员加权共识、持久WAL、有界离线初始化、恢复态重建、snapshot 安装/追赶及 manual-only 安全前缀回收 | [AGENTS](../utils/raft/AGENTS.md) |
| `utils/raftstore/` | HashiCorp Raft 的纯 Go bbolt LogStore/StableStore 原语；尚未接入生产引擎 | [AGENTS](../utils/raftstore/AGENTS.md) |
| `utils/hashicorpraft/` | 版本化 HashiCorp Raft 静态成员适配器、持久身份/快照 envelope、可选 mutual-TLS 认证 transport 与真实多进程故障测试；由 `fs/cluster/authority` 的显式 opt-in API 接线，生产 Meta/Auth 默认仍 weighted | [AGENTS](../utils/hashicorpraft/AGENTS.md) |
| `scripts/` | 构建、fio/恢复验证与性能采样 | [AGENTS](../scripts/AGENTS.md) |
| `examples/` | 使用公开 API 的可运行接入程序 | [AGENTS](../examples/AGENTS.md) |
| `examples/afero/` | 本地持久化、gzip、备份与 Afero 读写示例 | [AGENTS](../examples/afero/AGENTS.md) |
| `third_party/` | 保留公开模块与许可证的受控依赖快照 | [AGENTS](../third_party/AGENTS.md) |
| `third_party/go-fuse/` | 公开 go-fuse 兼容快照与最小补丁边界 | [AGENTS](../third_party/go-fuse/AGENTS.md) |
| `third_party/go-fuse/fs/` | inode/identity/child、lookup/FORGET 与标准 Node bridge；只读协议 NodeID getter | [AGENTS](../third_party/go-fuse/fs/AGENTS.md) |
| `third_party/go-fuse/fuse/` | 设备、请求/通知与 direct/fusermount 挂载 | [AGENTS](../third_party/go-fuse/fuse/AGENTS.md) |
| `docs/` | 用户说明、实测报告与历史 JSON | [AGENTS](../docs/AGENTS.md) |
| `codemap/` | 当前目录、架构、流程和技术选型 | [AGENTS](AGENTS.md) |

## 核心文件索引

| 找什么 | 从哪里进入 |
| --- | --- |
| 程序入口、命令分发 | [main.go](../main.go)、[cmd/commands.go](../cmd/commands.go) |
| 公共配置与命令全局参数 | [conf](../conf/AGENTS.md)、[全局预处理](../conf/global.go)、[服务配置](../conf/service.go) |
| mount/setup/service共用挂载校验 | [实际共享schema](../cmd/storage/mount.go)、[挂载命令](../cmd/mount/command.go) |
| mount/blk 共用存储与诊断组装 | [cmd/storage/storage.go](../cmd/storage/storage.go)、[Export](../cmd/storage/export.go)、`utils/state_lock_*.go` |
| 算法进程启动参数、预测参数 | [cmd/worker/worker.go](../cmd/worker/worker.go)、[cmd/storage/prediction.go](../cmd/storage/prediction.go) |
| 块导出、自动挂接和设备别名 | [cmd/blk/blk.go](../cmd/blk/blk.go)、`cmd/blk/blk_device*.go` |
| stat/log/sync 客户端 | [stat](../cmd/stat/)、[log](../cmd/log/)、[sync](../cmd/sync/)、[共享控制客户端](../cmd/control/control.go) |
| crontab 开机挂载与同步卸载 | [cmd/service/service.go](../cmd/service/service.go)、[cmd/umount/unmount.go](../cmd/umount/unmount.go)、`cmd/umount/unmount_*.go`；[使用说明](../docs/setup.md#开机自动挂载) |
| 独占 FUSE 的 RENAME 属性域、bridge 全局区间及真实协议 ID | [rename_scope.go](../export/fuse/rename_scope.go)、[coherence](../export/fuse/metadata_coherence.go)、[NodeID getter](../third_party/go-fuse/fs/inode.go)、[验证](../docs/metadata-rename-getattr-scope-validation-20261117.md) |
| FUSE 属主、权限掩码与内核 DAC | [cmd/storage/fuse.go](../cmd/storage/fuse.go)、[export/fuse/permissions.go](../export/fuse/permissions.go)、[权限说明](../docs/fuse-permissions.md) |
| 卷格式持久化、校验与 codec 清单 | [fs/meta/format.go](../fs/meta/format.go)、[fs/format/format.go](../fs/format/format.go)、[cmd/format/format.go](../cmd/format/format.go) |
| 共享导出访问接口与块几何持久化 | [access.go](../fs/core/access.go)、[block_geometry.go](../fs/core/block_geometry.go) |
| 独立 Auth / 对等 Gateway / 分层配置 | [Auth入口](../cmd/auth/command.go)、[Gateway入口](../cmd/gw/command.go)、[全局入口](../conf/global.go)、[配置层次](../conf/service.go)、[部署说明](../docs/gateway-auth.md) |
| 可选多用户隔离与多 AK/SK | [runtime 组装](../cmd/server/namespaces.go)、[metadata scope](../fs/meta/scope.go)、[placement scope](../fs/cluster/placement/scope.go)、[使用与隔离边界](../docs/namespace-multiuser.md) |
| 在线账号、资源预算与撤销ACK | [Auth管理](../cmd/auth/manage.go)、[Auth身份库](../fs/cluster/auth/store.go)、[Meta账号同步](../cmd/server/accounts.go)、[预算](../cmd/server/resources.go)、[撤销门禁](../fs/cluster/revocation.go) |
| Meta/Auth加权共识与重建 | [MetaServer](../cmd/server/meta_raft.go)、[运行中安装受控重启](../cmd/server/meta_restart.go)、[AuthServer](../cmd/auth/raft.go)、[authority适配](../fs/cluster/authority/weighted_authority.go)、[加权协议](../utils/raft/protocol.go)、[安全空盘恢复](../utils/raft/recovery.go)、[部署](../docs/weighted-deployment.md) |
| Meta离线新组与完整日志恢复 | [genesis](../fs/cluster/authority/weighted_genesis.go)、[恢复材料命令](../cmd/server/raft_recovery.go)、[完整及单空间回归](../cmd/server/raft_backup_e2e_test.go)、[恢复指南](../docs/weighted-meta-recovery.md) |
| DataVolume逻辑定位与去重 | [卷表与精确表示](../fs/cluster/placement/volumes.go)、[分配与发布](../fs/cluster/placement/transaction.go)、[客户端批量探测](../fs/cluster/files/direct_client.go)、[设计与限制](../docs/data-volume.md) |
| Data修复、迁移、GC与备份保护 | [维护CLI/循环](../cmd/server/maintenance.go)、[全空间根](../cmd/server/roots.go)、[备份生命周期](../cmd/server/backup_protection.go)、[单空间备份CLI](../cmd/server/namespace_backup.go) |
| 集群命令与部署 | [cmd/server/command.go](../cmd/server/command.go)、[admin Raft compaction](../cmd/server/raft.go)、[协调备份](../cmd/server/backup.go)、[Raft部署](../docs/weighted-deployment.md)、[两机仅网关公开与显式 Multi-Writer 回归](../scripts/verify-weighted-cluster.py)、[跨机基础证据](../docs/weighted-crosshost-validation-20261109.md)、[两机 Multi-Writer 运行契约](../docs/multiwriter-crosshost-validation.md) |
| 核心配置、创建和关闭 | [fs/core/filesystem.go](../fs/core/filesystem.go) |
| 公共配置、可重用选项及各导出对照 | [fs/option/config.go](../fs/option/config.go)、[option.go](../fs/option/option.go)、[README](../fs/option/README.md)、[跨导出验证](../fs/option/export_test.go) |
| 文件句柄、Stat/SetAttr/Truncate/CloseLocal 与读取结果所有权 | [handle.go](../fs/core/handle.go)、[file.go](../fs/core/file.go)、[result.go](../fs/core/result.go) |
| Unix 路径 socket/FIFO 的零数据元数据与 FUSE Mknod | [meta/store.go](../fs/meta/store.go)、[core/access.go](../fs/core/access.go)、[fuse/node.go](../export/fuse/node.go)、[运行边界](../docs/setup.md#unix-路径-socket-与-fifo) |
| 硬链接、完整目录项表、打开删除生命周期及最终退休 | [meta/links.go](../fs/meta/links.go)、[core/links.go](../fs/core/links.go)、[meta/orphan.go](../fs/meta/orphan.go)、[core/orphan.go](../fs/core/orphan.go)、[fuse/node.go](../export/fuse/node.go)、[Afero Link](../export/afero/fs.go)、[使用说明](../docs/setup.md#硬链接) |
| raw 聚合、落盘与异步后台提交 | [staging.go](../fs/core/staging.go)、[staging_raw.go](../fs/core/staging_raw.go)、[staging_queue.go](../fs/core/staging_queue.go) |
| 非 raw 写回路径、缓冲与范围初始化 | [writeback.go](../fs/core/writeback.go)、[append_tail.go](../fs/core/append_tail.go)、[raw_pool.go](../fs/core/raw_pool.go)、`fs/core/raw_alloc_*.go` |
| 读取、预取和 raw 回填 | [read.go](../fs/core/read.go)、[raw_refill.go](../fs/core/raw_refill.go) |
| 属性、错误与统计/日志ring | [attributes.go](../fs/core/attributes.go)、[errors.go](../fs/core/errors.go)、[diagnostics.go](../fs/core/diagnostics.go) |
| 可选逻辑/物理容量查询、配额与 FUSE Statfs | [core/statfs.go](../fs/core/statfs.go)、[fuse/statfs.go](../export/fuse/statfs.go)、[共享配置](../fs/option/config.go) |
| 诊断socket、HTTP/pprof与关闭join | [fs/stat/server.go](../fs/stat/server.go)、[SDK与所有权](../fs/stat/README.md)、[Meta/Data独立回环pprof](../cmd/server/pprof.go)、[运行边界](../docs/distributed-operations.md#显式回环-pprof-诊断) |
| 原子替换重命名与目标配额/引用退休 | [fs/core/rename.go](../fs/core/rename.go)、[Namespace.RenameReplace](../fs/meta/store.go) |
| 确定元数据复制与 Authority 组装 | [replica.Engine](../fs/replica/engine.go)、[批次与持久 marker](../fs/meta/replication.go)、[共享空间规则](../fs/namespace/identity.go) |
| 最终一致 Home 与后台复制 | [HomeEngine](../fs/replica/home.go)、[outbox/Apply](../fs/meta/eventual.go)、[离线 snapshot](../fs/meta/eventual_snapshot.go)、[持久快照签发/ACK](../fs/meta/eventual_snapshot_ack.go)、[可恢复副本库](../fs/replica/replica_store.go)、[在线快照协议](../fs/replica/eventual_snapshot_rpc.go)、[源捕获协调](../cmd/server/meta_eventual_snapshot.go)、[HMAC sender/receiver](../fs/replica/eventual_rpc.go)、[Meta 运行时](../cmd/server/meta_eventual_home.go)、[双机 Gateway 回归工具](../scripts/verify-eventual-cluster.py) |
| Eventual 性能基准 | [本地提交](../fs/replica/eventual_home_bench_test.go)、[逐事件复制与延迟](../fs/replica/eventual_rpc_bench_test.go)、[loopback Gateway 对照](../fs/replica/eventual_gateway_bench_test.go)、[快照阶段](../fs/replica/eventual_snapshot_bench_test.go)；不代表 FUSE/XFS 或跨机网络吞吐 |
| 可选 RAM 元数据变更记录与原子属性 cursor | [meta/change.go](../fs/meta/change.go)、[分页 snapshot](../fs/meta/directory.go)、[契约与一致性边界](../docs/metadata-changes.md) |
| 远端客户端元数据缓存与无ACK失效 | [files/metadata_cache.go](../fs/cluster/files/metadata_cache.go)、[长轮询](../fs/cluster/files/metadata_changes.go)、[共享策略](../fs/option/metadata_cache.go)、[配置与限制](../docs/metadata-client-cache.md) |
| Namespace 有序 RAM 目录页 | [meta/directory_index.go](../fs/meta/directory_index.go)、[目录读取](../fs/meta/directory.go)、[内存与持久边界](../docs/metadata-ram.md) |
| FUSE 自适应PLUS与紧凑名字页 | [core可选接口](../fs/core/directory.go)、[目录句柄](../export/fuse/directory.go)、[raw协议](../export/fuse/raw.go)、[模式/复用测试](../export/fuse/metadata_cache_test.go) |
| 元数据契约、bbolt/日志和内存实现 | [engine.go](../fs/meta/engine.go)、[bolt.go](../fs/meta/bolt.go)、[log.go](../fs/meta/log.go)、[memory.go](../fs/meta/memory.go) |
| 元数据快照、备份调度、compact/rebuild | [fs/meta/backup.go](../fs/meta/backup.go)、[maintenance.go](../fs/meta/maintenance.go)、[core/backup.go](../fs/core/backup.go)、[backup](../cmd/backup/)、[compact](../cmd/compact/)、[rebuild](../cmd/rebuild/)、[共享schema](../cmd/storage/metadata.go) |
| 有界目录页、bbolt Seek、READDIRPLUS 句柄 | [meta/directory.go](../fs/meta/directory.go)、[fuse/directory.go](../export/fuse/directory.go)、[afero/file.go](../export/afero/file.go) |
| inode/目录/chunk 事务、属性专用更新、打洞 | [fs/meta/store.go](../fs/meta/store.go)、[attributes.go](../fs/meta/attributes.go)、[punch.go](../fs/meta/punch.go) |
| hash、Ref、固定窗口、FastCDC 和二进制子块列表 | [fs/chunk/chunk.go](../fs/chunk/chunk.go)、[cdc.go](../fs/chunk/cdc.go)、[manifest.go](../fs/chunk/manifest.go) |
| 去重、编码、重试、表示识别、codec 注册表 | [fs/chunk/store.go](../fs/chunk/store.go)、[codecs.go](../fs/chunk/codecs.go) |
| 不可变文件输入、raw 范围/流读取、输出池 | `fs/chunk/file*.go`、[range.go](../fs/chunk/range.go)、[raw_read.go](../fs/chunk/raw_read.go)、[output_pool.go](../fs/chunk/output_pool.go) |
| 解码缓存回复借用和在途容量预算 | [borrowed_read.go](../fs/core/borrowed_read.go)、[read.go](../fs/core/read.go)、[FUSE 回复](../export/fuse/handle.go) |
| Backend 与可选文件能力、本地原子发布 | [backend.go](../fs/backend/backend.go)、[local.go](../fs/backend/local.go)、`fs/backend/import_*.go` |
| Owner marker 的 acquisition lease、只读诊断、opaque 条件清理与 S3 条件能力探测 | [owner.go](../fs/backend/owner.go)、[Linux flock/NOFOLLOW](../fs/backend/owner_linux.go)、[owner tests](../fs/backend/owner_test.go) |
| 物理文件系统空间、Prefix 转发与 RAID0 去重 | [space.go](../fs/backend/space.go)、[本地采样](../fs/backend/space_statfs.go)、[Linux 单位](../fs/backend/space_linux.go)、[macOS 单位](../fs/backend/space_darwin.go)、[其他平台](../fs/backend/space_other.go) |
| 混合存储 RAID/EC、分片校验及修复 | [array.go](../fs/backend/array.go)、[array_object.go](../fs/backend/array_object.go)、[故障测试](../fs/backend/array_test.go) |
| Afero 对象适配、可选缓存与所有权 | [afero.go](../fs/backend/afero.go)、[缓存边界测试](../fs/backend/afero_cache_test.go)、[README](../fs/backend/README.md) |
| S3 请求、条件发布与有界上传准备 | [s3.go](../fs/backend/s3.go)、[s3_test.go](../fs/backend/s3_test.go) |
| Array 成员配置与命名空间验证 | [array_config.go](../fs/backend/array_config.go)、[边界测试](../fs/backend/array_config_test.go) |
| CLI 后端选择与共享配置 | [cmd/storage/backend.go](../cmd/storage/backend.go)、[配置与重开测试](../cmd/storage/backend_test.go) |
| 编码缓存、解码缓存、raw 缓存 | [cache.go](../fs/cache/cache.go)、[reader/cache.go](../fs/cache/reader/cache.go)、[writer/store.go](../fs/cache/writer/store.go) |
| 分片目录 FD、合并目录同步 | [fs/cache/writer/directory.go](../fs/cache/writer/directory.go) |
| 配额增长/释放、用量与压缩比 | [state.go](../fs/quota/state.go)、[usage.go](../fs/quota/usage.go) |
| Codec 接口、CPU 组合、压缩预测 | [codec.go](../codec/codec.go)、[cpu.go](../codec/cpu.go)、[prediction.go](../codec/prediction.go) |
| FPGA 事务、多核和扩展 SDK | [fpga.go](../codec/fpga.go)、[fpga_group.go](../codec/fpga_group.go)、`codec/multifpga*.go` |
| 编码与解码、gzip 快速路径 | [encoder.go](../codec/encoder/encoder.go)、[decoder.go](../codec/decoder/decoder.go)、[gzip_fixed.go](../codec/decoder/gzip_fixed.go) |
| worker HTTP、FD、进程与租借 | `codec/worker/{client,server,file,result,process,device_lock}.go`，平台差异见同目录 `*_linux.go`/`*_other.go` |
| 写入目标 EOF 与 chunk 窗口整数边界 | [write_range.go](../fs/core/write_range.go)、[真实状态与重开回归](../fs/core/write_range_test.go)、[各导出契约](../docs/write-range.md) |
| FUSE 挂载、命名空间和读回复 | [mount.go](../export/fuse/mount.go)、[node.go](../export/fuse/node.go)、[handle.go](../export/fuse/handle.go)、`read_*.go` |
| FUSE child 安装、lookup 引用和失败创建 | [Node 回调](../export/fuse/node.go)、[真实 bridge 回归](../export/fuse/child_ownership_test.go)、[所有权与验证](../docs/fuse-child-ownership.md) |
| FUSE SEEK_DATA/SEEK_HOLE 的 EOF 边界 | [handle.go](../export/fuse/handle.go)、[回调测试](../export/fuse/seek_test.go)、[Linux 挂载测试](../export/fuse/seek_mount_linux_test.go)、[保守 extent 说明](../docs/fuse-seek.md) |
| NBD 传输、持久卷与内核挂接 | [server.go](../export/blk/server.go)、[volume.go](../export/blk/volume.go)、[attach_linux.go](../export/blk/attach_linux.go) |
| 应用内 afero 接口与所有权 | [export/afero/fs.go](../export/afero/fs.go)、[file.go](../export/afero/file.go)、[path.go](../export/afero/path.go)、[info.go](../export/afero/info.go) |
| 可运行的 Afero 接入与同卷 FUSE 切换 | [examples/afero/main.go](../examples/afero/main.go)、[使用指导](../export/afero/README.md) |
| 任务池与目录持久化 | [pool.go](../utils/pool.go)、[durable.go](../utils/durable.go) |
| chunk/历史校验的只读文件视图 | [file_bytes_linux.go](../utils/file_bytes_linux.go)、[file_bytes.go](../utils/file_bytes.go) |

## 构建和验证工具

| 文件 | 用途 |
| --- | --- |
| [build-fpga-worker.sh](../scripts/build-fpga-worker.sh) | 临时 modfile 构建本地扩展 SDK worker |
| [benchmark-sdk.py](../scripts/benchmark-sdk.py) | 共享挂载、fio、校验与结果工具 |
| [profile-storage.go](../scripts/profile-storage.go)、[diagnose-storage.py](../scripts/diagnose-storage.py) | 新目录 dat/idx 追加重放；native/core/FUSE、Local/Array、错位/同步批次对照，完整校验与独立 profile；默认小规模功能验证 |
| [verify-xfstests.py](../scripts/verify-xfstests.py)、[xfstests-mount.go](../scripts/xfstests-mount.go)、[mount adapter](../scripts/xfstests-mount-adapter.py) | 逐例自有 plain-FUSE SDK 卷与重挂；显式数字脚本选择或完整 suite 枚举，两者均可只读列出，attempt/resume 与进程收尾，环境阻断单列；默认无 scratch，显式 `--scratch` 初始化第二独立 FUSE 卷并由 adapter 复挂，双卷分代留证和收尾。见 [runner](../docs/xfstests-runner.md)与[重挂契约](../docs/xfstests-remount-harness.md) |
| [xfstests-mount-adapter.py](../scripts/xfstests-mount-adapter.py) | 私有 mount namespace 的 mount.fuse 接口；registry 精确绑定自有卷、helper SHA 与目标，普通卸载后重开原卷，逐代证据和 check PGID 归属；未知选项明确失败，详见[重挂边界](../docs/xfstests-remount-harness.md) |
| [benchmark-backend.go](../scripts/benchmark-backend.go) | Local 不可变对象持久化吞吐及完整读回校验 |
| [benchmark-array-backend.go](../scripts/benchmark-array-backend.go) | Local 与独立 Local Array 成员的不可变提交、完整对象校验、运行参数和设备计数；spool 位置显式记录 |
| [benchmark-array-fuse.py](../scripts/benchmark-array-fuse.py) | Local/Array 新卷内核 FUSE、backend fsync、重挂 CRC 读回；记录成员与 spool、二进制、进程 CPU/RSS 和设备计数，不格式化设备 |
| [benchmark-fpga.py](../scripts/benchmark-fpga.py) | FPGA codec 对照基准 |
| [benchmark-fpga-dma.go](../scripts/benchmark-fpga-dma.go) | 独立 DMA 数据路径诊断工具，不是产品入口 |
| [benchmark-block.py](../scripts/benchmark-block.py) | 新建 NBD 卷、文件系统与读写/元数据验证 |
| [benchmark-read.py](../scripts/benchmark-read.py) | 隔离 compactfs 缓存的重复读回对照 |
| [benchmark-overwrite.py](../scripts/benchmark-overwrite.py) | 覆盖写与完整性验证 |
| [benchmark-refill.py](../scripts/benchmark-refill.py) | raw 回填对照 |
| [profile-cache.py](../scripts/profile-cache.py) | 缓存写入 CPU/磁盘字节与后端读回分析 |
| [profile-multiwriter.py](../scripts/profile-multiwriter.py)、[unit tests](../scripts/profile-multiwriter_test.py) | 包装真实 multiwriter benchmark，默认 smoke + 回环 pprof；heap/allocs/goroutine/mutex/block 从就绪开始，CPU 默认就绪开始，显式 `--cpu-trigger first-data-write` 等待严格 stage-start JSON 后再采 leader Meta/选定 Data；no-replace 保存完整日志与 manifest v2 `cpu_schedule`，缺 marker、失败/空/不完整剖面明确非成功；采样只作诊断、不改 benchmark 判定，静态测试不启动集群。见[触发边界](../docs/multiwriter-pprof-trigger.md) |
| [verify-writeback-recovery.py](../scripts/verify-writeback-recovery.py) | 原始写回恢复验证 |
| [verify-refill-recovery.py](../scripts/verify-refill-recovery.py) | 回填后的恢复验证 |
| [verify-native-block-fsync.py](../scripts/verify-native-block-fsync.py)、[unit tests](../scripts/verify-native-block-fsync_test.py) | 在 disk4 私有 mount namespace 中拥有唯一 backing/loop/dm-flakey/ext4；`error_writes` 验证 Native checkpoint 目录 fsync EIO、poison 与冷重开，`drop_writes` + SIGKILL + 自有块栈重建验证成功返回的 payload 未持久；不声称物理掉电、fsync 失败、目录项删除或 torn write。见[验证边界](../docs/native-block-fsync-fault-validation-20261123.md) |
| [verify-vm-powerloss.py](../scripts/verify-vm-powerloss.py)、[Go helper](../scripts/verify-vm-powerloss-client.go)、[unit tests](../scripts/verify-vm-powerloss_test.py) | 一次性 qcow2 VM + 临时 NoCloud/SSH：真实 Native+Local 确认写后以启动时 starttime/完整发布 argv 复核 QEMU，远端原子重复核对并直接 SIGKILL；同一 overlay dev/inode 冷重启，统一非 root workload UID 执行产品 format 和正文/元数据/rename/二次重开校验；至少 3 轮，含 source/build/host/guest SHA、PID、UID、checks、失败、finalization 和 cleanup。只因 guest VM 进程硬复位，不证明物理掉电、宿主重启、torn write 或控制器缓存丢失；见[验证边界](../docs/vm-powerloss-validation.md) |
| [verify-nbd-e2e.py](../scripts/verify-nbd-e2e.py)、[unit tests](../scripts/verify-nbd-e2e_test.py) | 真实空闲 `/dev/nbdN` + 私有 mount namespace + 干净纯 Go 产品块卷 + ext4：四进程写、fsync/syncfs/FLUSH/fstrim、卸载停服、禁 cache 冷重挂、`e2fsck -fn` 与完整 SHA-256；设备初始/终态空闲、服务 PID/starttime/PGID/完整 argv/kernel attachment 均在终止边界复核。当前仅 16 项无设备测试，真实设备阶段未执行；不证明多主机块盘 fencing、物理掉电或吞吐。见[验证边界](../docs/nbd-real-device-validation.md) |

使用说明分别见 [卷格式](../docs/format.md)、[worker](../docs/worker.md)、[writeback](../docs/writeback.md)、
[read](../docs/read.md)、[block](../docs/block.md)、[应用内 afero](../export/afero/README.md)、[compressibility](../docs/compressibility.md)。
元数据、数据 I/O 与编解码的指标入口见[性能总览](../docs/performance.md)。历史性能与算法实验保存在 `docs/` 的日期报告及配对 JSON；五盘 XFS 与 Array RAID0 的分层结果见 [xfs-array-raid0-performance](../docs/xfs-array-raid0-performance-20261111.md)。目录迁移记录见 [layout](../docs/layout.md)。

`bin/`、`*.test`、运行缓存、profile 和大数据目录不属于源码树。相邻的 FPGA SDK、
固件源码及其他独立项目不纳入此仓库，也不通过上级 `go.work` 拼接。

元数据源码研究、实际 FUSE/XFS 基线及复现工具见 [metadata-performance](../docs/metadata-performance.md)、
[benchmark-metadata.go](../scripts/benchmark-metadata.go) 与 [benchmark-metadata.py](../scripts/benchmark-metadata.py)。
Go helper 的 stat/lookup 路径集在计时前生成，计数按 worker 汇总；`-latency=false` 可去掉逐项时钟，`-repeats N` 为串行目录提供完整重复遍历及逐 pass 成员校验。`-query-pattern sequential` 以全局操作序号循环路径集，operations=files 可完整预热；默认 random 仍为原固定种子的有放回序列，JSON 记录模式。各动作应使用独立目标并分开保存预热/测量，工具不清缓存，FUSE 重挂首遍和 XFS seed 后热缓存不构成公平冷态。新的工具口径不能与历史吞吐直接混比。
Python runner 的 `--relative-paths` 默认关闭；启用后仅非 seed 的 Go helper 动作以 fixture 为 cwd、传 `-root .`，排除计时内不同父路径形状。整体报告与每行保存 `path_mode`，每行用绝对 `fixture_directory` 绑定目标；seed 和 ls-ln 保持 absolute。该选项不改变预热、缓存或同步策略，relative/absolute 结果分开记录。

[完整预热对照](../docs/metadata-warm-matched-xfs-validation-20261116.md)保留同盘、同CPU、逐动作预热的当前本地独占缓存结果及逐项零RPC计数；目录格子超过XFS不等于全部stat/命名修改达标，也不覆盖冷态或远端强一致。
[独立 fixture 小热集 stat](../docs/metadata-hot1024-fresh-validation-20261116.md)及[JSON](../docs/metadata-hot1024-fresh-validation-20261116.json)追加P1/P16各六对新树/新卷的24窗，原权限/TTL及相同相对路径下仍差约7%。软件CPU-clock诊断与正式吞吐分开，保留profile外围1次LOOKUP、lost/栈解析质量、普通重挂字段校验和race不重叠审计，不把hooks占比当全部差距或引擎吞吐。

[Namespace 统一 inode 与锁布局筛选](../docs/metadata-inode-record-screen-20261116.md)及[JSON](../docs/metadata-inode-record-screen-20261116.json)仅记录外部源码/共同测试与四方 component 证据，不增加产品包或公共接口。私有稳定 record、目录借用和 padding 均未采用，`fs/meta/store.go` 仍使用原 snapshot/directoryAttrs；公开 Snapshot、格式和确认边界不变。retained、GC 计数、配对波动及真实布局诊断不能外推成 FUSE/XFS 收益；统一 inode 未进 FUSE，base-padded 独立导出筛选另行记录，不属于本轮 component 证据。

FUSE 目录实现：`directory.go` 提供分页游标，`raw.go` 处理有界 READDIR/PLUS 回复及部分消费，`directory_mount_linux_test.go` 进行可选真实挂载回归。raw 将 Get/Set/Remove xattr 交给上游 inode bridge，`xattr.go` 实现属性、名单及权限边界；持久值由共享 core/meta 管理，见[扩展属性](../docs/xattrs.md)。[旧能力应答验证](../docs/xfstests-xattr-capability-20261112.md)保留未实现阶段的原始证据。

生产元数据选择与交换：`fs/meta/open.go` 选择本地 bbolt/Pebble/native，`pebble.go` 实现通用 bucket 事务，`transfer.go` 提供公共二进制快照和双向导入/迁移/恢复；`install_linux.go` 原子安装并保留替换前数据库。`namespace_install.go`/`bolt_precheck.go` 提供带精确长度/摘要、完整多空间校验、mmap 前页面预检及 Published/Durable 结果的 fresh namespace 安装；独立研究 Store 仍位于 meta/pebble。

`fs/option.WithMetadata` 配置 bbolt/Pebble/native；core/filesystem.go 负责所创建数据库的失败清理与幂等 Close，metadata_test.go 验证资源所有权；跨导出 engine/CDC/恢复验证在 fs/option/export_test.go。

命令引擎统一配置在 cmd/storage/metadata_engine.go；cmd/metadata 负责离线 export/import/migrate 和双路径所有权锁，cmd/backup、cmd/compact、cmd/rebuild 分别拥有实际维护控制流。cmd/metadata/metadata_transfer_test.go 验证 CDC/gzip 数据跨引擎转换、恢复和锁边界。

生产引擎 SIGKILL 回归：fs/meta/engine_crash_linux_test.go；真实 FUSE 双引擎目录分页：export/fuse/directory_mount_linux_test.go；完整命令验证工具：scripts/verify-metadata-transfer.py。实测见 docs/verification-metadata-engines-20261104.md 与 JSON。

根 Makefile 提供纯 Go build/test/install，安装 cpfs 相对符号链接。cmd/setup/setup.go 实现 setup/new/mkfs 新卷引导；cmd/mount/daemon.go 和平台文件管理完整参数 re-exec 与 readiness FD。使用说明见 docs/setup.md、docs/storage-arrays.md。

`scripts/verify-arrays.py` 在新隔离目录验证全部布局的真实后台 FUSE 挂载、数据校验、按组容错丢成员、离线修复和 backend 元数据重建；docs/storage-arrays-validation-20261104.md/.json 保存证据。

`scripts/verify-arrays-multiwriter.py` 与 `scripts/array-multiwriter-evidence.go` 使用独立子进程和真实 Local 成员验证 RAID/EC 同 key 条件锁、记录/tombstone 确认窗口、成员丢失与 Repair、压缩去重及 EC FUSE 操作重叠；`21a1616` 后写确认窗口的双 live record 必须 fail closed，适配 runner 用显式停写 `authorize-record` helper 选择权威副本，需从当前 HEAD 重跑而不能沿用历史 Repair 统一记录结论。隔离卷、原始证据和限制见[审计](../docs/array-multiwriter-concurrency-audit-766eae3.md)。

文件历史的二进制版本、inode/路径分页索引及原子新 inode 恢复由 [fs/meta/history.go](../fs/meta/history.go) 实现；备份检查在 maintenance.go 中同时包含历史引用。使用与边界见 [文件历史](../docs/history.md)。

[core/history_tree.go](../fs/core/history_tree.go) 提供共享时间选择、递归恢复预览与执行、目录分页 checkpoint；CLI 以卷内路径调用，SDK 对 Afero/FUSE/blk 共用，全部是停止导出后的维护 API。

共享逐次历史入口为 [fs/option](../fs/option/option.go) 与 [core/history.go](../fs/core/history.go)，覆盖 Handle/File 的写、属性、删除、Rename 和 Discard；blk 的原始几何通过 meta.RestoreOrigin 验证。跨导出备份恢复测试见 fs/option/history_export_test.go。

历史命令与统一 retention 参数在 [cmd/history/history.go](../cmd/history/history.go)；cmd/storage/storage.go 为 mount/blk 绑定各自 history TOML，cmd/setup/setup.go 引导生成。说明见 docs/history.md。

历史实机验证脚本为 [verify-history.py](../scripts/verify-history.py)，证据见 [history-validation](../docs/history-validation-20261104.md) 及 JSON。

可选 journal、按路径递归查询/时间恢复及新旧版本控制的实测入口为 [history-performance-20261105](../docs/history-performance-20261105.md)，配对 JSON 保留 15 份原始运行报告与序列化样本，不改写旧报告。

[core/history_journal.go](../fs/core/history_journal.go) 协调有界增量日志、fsync、打包和恢复；[writer/journal.go](../fs/cache/writer/journal.go) 负责 CRC 帧和原子 epoch，metadata active/committed 标记防止错缓存与重复消费；[history_delta.go](../fs/core/history_delta.go) 在离线恢复时只物化受修改窗口。

原生元数据引擎的 `fs/meta/native*.go` 自行维护 AVL 索引、版本化事务 WAL 和检查点；`engine_compare_bench_test.go` 分层测量同 schema 的 Engine/Namespace，不替代内核 FUSE 对照。设计、内存/日志限制和备份桥接见[原生元数据](../docs/metadata-native.md)。

[CREATE 可见帧诊断](../docs/metadata-create-visible-wal-diagnostic-20261114.md)及[JSON](../docs/metadata-create-visible-wal-diagnostic-20261114.json)由外部工具复用 native header/decode/CRC/key 与 schema 校验，只读六份既有 WAL。工具与夹具不进入产品目录，原帧占用不等于完整prepare批次，不改变索引、日志或确认边界。

[CREATE前台等待诊断](../docs/metadata-create-wall-trace-diagnostic-20261114.md)及[JSON](../docs/metadata-create-wall-trace-diagnostic-20261114.json)只在外部树给meta、fs/stat及复制的官方go-fuse加region/请求标记和采集启停；仓库包依赖、协议及运行时未改。真实同父目录短窗的daemon锁/准入与请求阶段分开，诊断开销、正常重开和原始失败完整保留，不把daemon观察写成kernel因果或XFS达标。

[CREATE客户端内核等待诊断](../docs/metadata-create-client-wait-diagnostic-20261114.md)及[JSON](../docs/metadata-create-client-wait-diagnostic-20261114.json)保持产品Go与依赖不变，外部perf父采集器和helper门控观察真实内核rwsem/FUSE等待。四窗524288次创建、8普通代和独立文本复算另证；保留宽窗、线程累计、禁用sideband和解析更正，不把诊断工具加入产品包或改变持久边界。

[父目录布局对照](../docs/metadata-parent-geometry-diagnostic-20261114.md)及[JSON](../docs/metadata-parent-geometry-diagnostic-20261114.json)用外部共同helper覆盖seed/create/全父sync/fullverify，仓库包和依赖不变。保留八窗2097152创建、8普通native代、XFS短窗/波动和实际flags，不将布局敏感性当作native单点因果或性能采用。

[CREATE属性租约范围筛选](../docs/metadata-getattr-scope-validation-20261114.md)及[JSON](../docs/metadata-getattr-scope-validation-20261114.json)仅在外部FUSE树验证固定stripe与generic区间，父notify及Lookup/PLUS保持原规则。split请求/吞吐有收益但shared首对违反回退门槛，该 R4 步骤没有合入运行时或独立测试；保留全仓、真实scoped late-wire及八窗完整重开证据，不改变依赖、卷格式或生产挂载。

`export/fuse/metadata_coherence.go` 用共享 clock 和固定 256 槽 parent 协议 NodeID stripe 检查 GETATTR；具体 core 的 raw CREATE 使用 parent 域；`rename_scope.go` 仅在 Mount 证明具体 core 与标准 NewNodeFS 组装、同父单链接普通文件且目标确实不存在时选择 parent/source 域，其余 RENAME 与修改继续 generic。Node 平衡属性域，raw 的全局区间跨过 bridge MvChild/ExchangeChild，Lookup/PLUS 保留全局规则。`raw.go` 接入 stamp/校验，fork 的只读 `Inode.NodeID()` 提供初始化后不变的协议号且不 pin lookup/identity。不新增包、option、inode 引用或跨导出设置；原 parent/source prefence 与失败平衡不变。[RENAME 验证](../docs/metadata-rename-getattr-scope-validation-20261117.md)与原独占契约共同限定范围，默认 FUSE/可选 cpfs transport 和 core/Afero/blk 策略保持。[统一时钟验证](../docs/metadata-getattr-clock-validation-20261114.md)及[JSON](../docs/metadata-getattr-clock-validation-20261114.json)记录采用的 R5 与独立同轮 XFS 对照，R4 上段负结果保留，整体目标未达。

[当前 native chmod profile](../docs/metadata-native-chmod-profile-20261114.md)及[JSON](../docs/metadata-native-chmod-profile-20261114.json)定位 `node.go` 可选字段取址变量的分配；本步只有诊断证据，没有移动该变量或改变core/meta。原EINTR cohort、独立helper控制后的3840万成功和采样/完整重开分别绑定，不将诊断脚本作为产品包或采样份额作为优化收益。

`export/fuse/metadata_setattr_fields_test.go` 与 `metadata_setattr_fields_bench_test.go` 提供双方共同的属性所有权/字段语义回归与 callback 分配基准；[后续筛选](../docs/metadata-setattr-fields-validation-20261114.md)及[JSON](../docs/metadata-setattr-fields-validation-20261114.json)保留 screen 提升与正式单线程回退。运行时候选未采用，`node.go`、core/meta、缓存与确认边界保持原实现；没有新增包或选项。

`fs/meta/native_context_test.go` 验证同 attempt 内连续 async 与同步间隔后的 context 切换、取消 Cause/Deadline 屏蔽、失败整次重试及 nested Range 冻结；回调内核对值与独立 prepared frame，不允许跨回调保留 Tx/context。

`fs/meta/native_prepare_create_bench_test.go` 用实际Create的3Put/4Put回调测量准备阶段，`native_prepare_early_test.go` 验证小批次冻结与失败整次重做；[提前启用owner实测](../docs/metadata-native-early-owner-validation-20261113.md)保留RAM通过但真实FUSE门槛失败的结果，运行时策略未更改。

`fs/meta/attributes_owned_value_test.go` 与 `native_prepare_attributes_bench_test.go` 提供实际属性回调的延迟/重试/复制契约测试，以及准备和完整编码/发布/准备的12格公共控制。独立期望、公共 Put 压紧种子和 retained-cap 参照都在计时外；[所有权筛选](../docs/metadata-native-owned-value-validation-20261114.md)记录紧凑候选的三个耗时门槛失败，主线未新增私有交付、编码器或 option，三种导出仍沿原 core/meta 路径。

[双 FD netpoll 筛选](../docs/metadata-fuse-clone-netpoll-validation-20261114.md)及[JSON](../docs/metadata-fuse-clone-netpoll-validation-20261114.json)仅在外部SDK/RAM工具比较官方、双阻塞与双非阻塞路径；18窗全部完成但采用门失败。保留字段、取消、FD/epoll、普通Serve收尾和原工具失败，未新增产品包、依赖、option或确认边界，无新XFS/持久化验收。

`fs/meta/native_commit_encode_bench_test.go` 进一步测实际commitUpdates的RAM准备/编码/CRC/假Write/发布，核对原逻辑及实际frame；[原帧内WAL合并筛选](../docs/metadata-native-wal-coalescing-validation-20261113.md)保留编码字节减少但耗时失败的12格/36配对。未采用候选编码器，无新的真实FUSE/XFS测量。

`fs/meta/native_overwrite_test.go` 维护公共旧View/点查询/遍历冻结、失败与重放契约；`attributes_queue_bench_test.go` 原八格外增加四格held-View控制，同一公共租约跨立即Sync、计时外完整旧seed验证；`native_overwrite_bench_test.go` 新增真实Create→Unlink P1/P16循环，按cycle计量并另记2N API，最终完整100k seed/allocator/dentries/orphans及fresh字段校验。commit假Write重复fixture也由公共View固定，只代表COW控制。[有界覆盖发布筛选](../docs/metadata-native-overwrite-validation-20261114.md)及[JSON](../docs/metadata-native-overwrite-validation-20261114.json)记录14格112行/56配对，四primary时间/分配门全失败而十控制通过；主线不增加候选native_overwrite运行时或租约计数，无新FUSE/XFS、option或确认边界变化。

[覆盖暂存复用筛选](../docs/metadata-native-overwrite-scratch-validation-20261114.md)及[JSON](../docs/metadata-native-overwrite-scratch-validation-20261114.json)记录后续writer-owned scratch的14格与后验CPU诊断；四primary时间门失败，运行时、私有资源测试与benchmark采样overlay均未进入主线。主线只新增报告索引，原正式与后验profile/完整fresh及资源边界分开；未构建候选产品或运行挂载对照。

[当前 native/XFS 连续同步对照](../docs/metadata-chmod-through-sync-validation-20261114.md)及[JSON](../docs/metadata-chmod-through-sync-validation-20261114.json)保存后续baseline真实挂载32窗、四轴16配对与完整字段/fresh校验；外部helper/runner及实际退出、独立复算、资源守卫按路径和SHA绑定。工具与运行数据不纳入源码，API成功数与协议SETATTR次数分开；没有候选运行时或生产更新。

[CPU角色分配筛选](../docs/metadata-cpu-role-validation-20261114.md)及[JSON](../docs/metadata-cpu-role-validation-20261114.json)绑定外部taskset/线程采样工具、Q4资格和S8全部四对；四个连续耗时门未通过，4+4策略未采用。两阶段的实际退出、完整字段/fresh和全部PID/SID清理分别核验；主线未引入CPU绑定接口、依赖或默认策略。


`fs/core/handle_lifecycle_bench_test.go` 测共享 Handle 的打开/释放、别名重叠及读写控制；[延迟清单验证](../docs/metadata-handle-lazy-validation-20261114.md)及[JSON](../docs/metadata-handle-lazy-validation-20261114.json)保留 RAM 分配下降但真实 CREATE/UNLINK 采用门槛失败的结果。主线只增加共同基准，Handle 仍内嵌 Entry，未引入候选指针或改变锁与后台任务生命周期。

`fs/meta/native_compare_keys_test.go` 以真实事务覆盖原始字节排序、替换、旧View和遍历冻结；[插入单次比较筛选](../docs/metadata-native-put-compare-validation-20261114.md)保留12格96行及48配对。四项耗时门失败，主线只加共同回归，native树、WAL、队列及三种导出路径未变。

`fs/meta/native_queue_batch_reuse_test.go` 通过真实公共队列验证先 Put 后拒绝的回滚、多次同步失败/取消后的重试、300/5/257组与同步尾，以及普通 fresh 重开的完整键值集；只核公共完成和回调次数，不扩大为内部 done channel 的 exactly-once 证明。[按值队列筛选](../docs/metadata-native-value-queue-validation-20261114.md)及[JSON](../docs/metadata-native-value-queue-validation-20261114.json)保留三个 native 耗时失败、wideP16 正收益和四个 bbolt 控制通过的全部配对。主线仅增加共同回归，仍使用 pointer queue，三种导出没有新选项、默认值或运行时变化。后续[仅复用指针collector的筛选](../docs/metadata-native-batch-buffer-validation-20261114.md)及[JSON](../docs/metadata-native-batch-buffer-validation-20261114.json)沿用共同回归，native四格时间门全失败，主线Go未改，未进入FUSE/XFS。

`fs/meta/attributes_deferred_test.go` 保留校验、延迟所有权、失败重试与 metadata-only 回调的共同契约；`attributes_queue_bench_test.go` 测真实100k Namespace 的 native/bbolt 队列及紧接 worker join 的 Sync，`attributes_queue_seed_test.go` 提供默认 skip 的显式 baseline 模板工具。基准要求 `COMPACTFS_ATTR_SEED_TEMPLATE_ROOT`，每次普通复制已关闭的同引擎模板到独占卷，禁止硬链接，计时外核对全100k字段、模板不变与 fresh 重开。Go 框架自身仍会 GC，API/Sync 分量和实际代数分别记录；[筛选报告](../docs/metadata-attributes-queue-validation-20261114.md)保留64行及全部配对，八格耗时门失败，回调内编码未采用，三种导出无新 option/default/runtime 变化。

[WAL重复修改诊断](../docs/metadata-wal-shape-validation-20261114.md)及[JSON](../docs/metadata-wal-shape-validation-20261114.json)绑定外部overlay解析器、11项合成资格、四卷只读扫描与资源收据。工具及日志不纳入源码；2560万次chmod完整覆盖与操作距离分布不代替FUSE/XFS测试，没有运行时候选或新增包。

[Native锁争用诊断](../docs/metadata-mutex-validation-20261114.md)及[JSON](../docs/metadata-mutex-validation-20261114.json)绑定临时main/stat overlay与collector、16叶工具资格及race、真实挂载资格和固定两例profile。工具/ELF/profile留在外部测试目录；主线未新增包或接口，全部差分与full/fresh及资源证据分别保留。
2026-12-01 `cmd/cluster/migration_rollout.go` owns the post-activation readback recheck while `fs/cluster/authority` remains the canonical target inventory reader. See [record](../docs/migration-rollout-first-start-readback-recheck-20261201.md).

2026-12-10 `cmd/server/migration_authority_reverse.go` owns the operator CLI and strict member parsing; `fs/cluster/authority/hashicorp_reverse_genesis.go` owns bounded source reading, manifest validation, deterministic staging and quarantine. No new package or dependency direction; the command still imports Authority and does not expose a serving switch.

2026-12-10 HashiCorp reverse genesis stays inside `fs/cluster/authority`: the new offline primitive and its v2 manifest live beside the existing migration manifest, weighted genesis and snapshot-image code. No new package, directory, dependency, RPC namespace or volume format; native DBs are deliberately not produced.
2026-12-11 `cmd/cluster/migration_rollout*.go` now owns the v13 target production-address policy: exact required runtime-config map, shared non-loopback target address validation before source-cutting actions, and durable anti-weakening binding. `cmd/server/migration_rollout.go` exposes the default-off flag. Cross-host/reachability/24h/formal performance remain OPEN; see [record](../docs/migration-rollout-target-production-preflight-20261211.md).
2026-12-15 `fs/cluster/files/fast_write.go` owns the local-export one-round-trip HTTP body path; `fs/cluster/auth.go` owns static identity request MAC helpers; `cmd/server/local_export.go` enables the capability only for the local RAID0 export. Distributed direct/placement paths do not use it. See [record](../docs/writepath-http-fast-local-write-20261215.md).

- 独占卷维护由 [fs/core/local_reclaim.go](../fs/core/local_reclaim.go) 管理生命周期，[fs/meta/live_chunks.go](../fs/meta/live_chunks.go) 检查当前固定块引用，入口与约束见[选项](../fs/option/README.md#独占目录中的已退休块)。
