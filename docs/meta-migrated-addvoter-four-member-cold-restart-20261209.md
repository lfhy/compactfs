# Migrated three-member HashiCorp target: online AddVoter and four-process cold restart (2026-12-09)

本记录闭合 OPEN 行：真实迁移三成员 HashiCorp target 在线 `AddVoter` meta-4，
空根 meta-4 通过权威 `InstallSnapshot` 首次安装 native participant，随后四个真实
产品进程全部干净停止并冷重启，最终以四成员配置完成写读。

这是同宿主 loopback 的进程级证据，不是 started-rollback、跨机、物理掉电、
24h retention 或正式性能资格。所有测试数据位于
`/srv/compactfs-xfs/disk4/compactfs-addvoter4-20261209q26/`，未写 `/data1`。

## 场景与断言

复用 `cmd/server/first_start_serving_process_linux_test.go` 的真实迁移 fixture：

- 从 weighted source 生成真实 `hashicorp-target.json`、conversion receipt、
  seed sidecar、三个 RF3 Data 和三个真实 `compactfs server meta` 进程；
  target manifest 与 receipt 始终是不可变三成员。
- 新增 opt-in `COMPACTFS_META_MIGRATED_ADD_VOTER=1`。开启时用产品
  `server membership-plan --member-identities` 生成 revision 1 plan：
  bootstrap 为 meta-1..3，planned set 为 meta-1..4；每个成员都带
  `PeerNodeID`/`Incarnation`/`Epoch`，并绑定四份 mTLS pin。
- meta-1..3 从真实迁移 roots 以 `--hashicorp-membership-plan <plan>` 启动；
  空根 meta-4 以 `--hashicorp-join-existing` 和同一 plan 启动。
- 到达 active serving 后，经真实 authenticated admin RPC
  `authority.membership.add` 加入 meta-4；Raft configuration log 提交
  committed membership=4，随后写读 32 KiB payload。
- 四个进程通过关闭 stdin 让真实 `MetaServer.Run`/supervisor 干净退出（不是
  SIGKILL），再以同一 plan 冷启动四个进程。meta-4 已有时，`JoinExisting`
  仍用于声明“非 bootstrap 成员、等待/读取已持久状态”，不会重新 bootstrap
  集群；plan、engine identity 和 Raft 地址保持完全一致。
- 冷重启后等待四成员 quorum、唯一 leader 和 applied cut 收敛，验证
  committed membership=4，写读新 32 KiB payload 并读回 warm payload；随后
  再次干净停止，离线检查四份 native 文件。

真实的四个 clean-stop 进程断言：

- 四份 placement `StorageIdentity` 相同（迁移 source identity）；
- 每份 namespace `backend_identity` 存在且等于本成员 placement identity；
- 每份 namespace/placement applied 与 cold leader 的三个 native domain
  watermark 完全一致；
- meta-4 没有获得不可变 `hashicorp-target.json`，三个迁移成员仍保持三成员
  target manifest 与原 `TargetDigest`；
- meta-4 产品日志出现
  `compactfs Meta runtime snapshot restart attempt=...`，证明空根新成员确实
  先收到 durable `InstallSnapshot`，由 typed restart 重新打开，而不是在运行中
  替换 native engine。

## 实现

### 1. index=1 bootstrap log prune（独立 commit）

`utils/hashicorpraft/bootstrap.go`/`node.go`：导入的迁移 target 在 index 1
同时发布 snapshot 和 bootstrap configuration log。snapshot 已验证携带完整应用
base image；若保留 index-1 configuration log，空 joiner 可能从 index 2 开始
重放后续命令而从未安装 base image。现在只在以下条件全部成立时删除
index-1 log：

- snapshot index=1 且 snapshot configuration index=1；
- snapshot configuration 与 `Options.Members` bootstrap 完全一致；
- 原有 marker/configuration/identity 校验全部通过。

删除后 upstream 必须先向空 joiner `InstallSnapshot`，再发送更高 index 的
entries。普通（非导入）bootstrap 保留 index-1 log，不改变一般 compaction。
`TestStartPrunesIndexOneBootstrapLogAfterImportedSnapshot` 覆盖该前置条件。

### 2. Fresh native snapshot bootstrap（fail closed）

- `SnapshotParticipant` 新增可选 `Fresh(ctx, domain) (bool, error)`。
  placement、namespace、writerlease 三个产品 participant 均实现：
  - 先校验 domain version/name、payload 大小和 canonical payload；
  - placement 校验 `appliedSequence==0` 并独立 `CheckSnapshot`；
  - namespace 校验 native replicated sequence==0 和完整 logical fingerprint；
  - writerlease 解码完整 `SnapshotState`，校验 watermark/epoch/fence/lease
    不变量且本地 state 为空；
  - 任何解析错误、payload 漂移或本地非空都返回 false/error，绝不请求重启。
- HashiCorp FSM 的 runtime `InstallSnapshot` 只有在 Authority durable cut 仍为
  空（`Last/Committed/Applied==0`、`HeadHash==""`）且全部 native participant
  独立证明 fresh 时，才持久化精确
  `SnapshotRestartState{generation,index,term,commit,applied,payload SHA,
  source,destination}` 并返回 `ErrSnapshotRestartRequired`。否则走原 exact
  restore/普通 fail-closed 路径。没有 TTL、进程内锁或“跳过校验”分支。
- 重启后 `prepareHashiCorpMetaSnapshotStartup` 在打开 Raft 之前读取 durable
  pending snapshot，并独立校验：
  - adapter envelope、upstream index/term、CPFSAIM1 校验和；
  - cluster/incarnation/epoch/group/generation；
  - 必须且只能包含 namespace、placement、writerlease 三个 domain，各自
    version/applied/bytes/SHA 精确；
  - final native target 只能不存在、是 exact retry journal、或可证明为空
    （bbolt 零 bucket）；非空/低 watermark/格式不符一律 fail closed。
- 安装通过 `InstallFreshNamespace`/`InstallSnapshot` 的 canonical candidate +
  retained-backup 事务完成，安装后再次读回并校验 identity/fingerprint，然后
  才允许 `Node.Start`。本次没有新增卷格式或 snapshot 格式版本；复用既有
  `snapshotInstallJournal`、`LocalSnapshotInfo` 与 `backend_identity` 字段。

### 3. Migrated namespace backend identity

迁移 target 的 native placement 保留 source storage identity。新 voter 必须
采用同一 identity，不能按本机路径重建一个不同的 local identity；否则首次
service open 会因 namespace `backend_identity` 与 placement/volume 不一致而
fail closed。启动安装前读取 namespace payload 的 binding：

- binding 存在时必须精确等于 placement source identity，任何漂移拒绝；
- legacy image 没有 binding 时允许在安装候选上一次性写入 local identity；
- rebase 只接受“原值等于 source”或“原值缺失”，其他字节保持逐条校验。

`RebaseBackendIdentity` 的 drift 负例和 `namespaceSnapshotBackendIdentity`
的 legacy/绑定/损坏 payload 测试覆盖该边界。

## 命令与结果

```sh
cd /root/compactfs-addvoter4
COMPACTFS_META_MIGRATED_ADD_VOTER=1 \
COMPACTFS_META_FIRST_START_SERVING_ROOT=/srv/compactfs-xfs/disk4/compactfs-addvoter4-20261209q26 \
  go test ./cmd/server -run '^TestMetaMigratedHashiCorpAddVoterColdRestartProcesses$' \
  -count=1 -v -timeout 30m
```

最近一次在最终提交树上运行 q27：`PASS 6.11s`，warm add + 写读
`462.842249ms`，四进程 clean stop + 冷启动到四成员写读
`1.770004536s`，cold leader `meta-1`。同一提交树的 q26 也 PASS 6.50s
（warm 469.022134ms、cold 1.869415798s、cold leader meta-3），plan digest
`3d096d6e9fb83a01813d9e11cb530846406c88f26c3ee69c9e69205b4d5028b5`。

保留证据：

`/srv/compactfs-xfs/disk4/compactfs-addvoter4-20261209q27/meta-first-start-serving-3848051247/migrated-addvoter-cold-restart-evidence.json`

证据 JSON 明确标记 `same_host_loopback=true`、`started_rollback=false`、
`cross_host=false`、`power_loss=false`、`formal_performance=false`，并保存
target/bootstrap/plan/initial/added/cold membership、warm/cold payload SHA、
两个阶段 durations、四成员 Status、cold leader、target manifest 成员数、
clean-stop 标志和 `meta4_snapshot_restart_observed=true`。

Focused 验证：

- `go test ./cmd/server -run 'TestNamespaceSnapshotBackendIdentityReadsOptionalBinding|TestValidateFreshHashiCorpBackendIdentity' -count=1`
  PASS 0.021s；`-race` PASS 1.092s。
- `go test ./utils/hashicorpraft -run 'TestStartPrunesIndexOneBootstrapLogAfterImportedSnapshot|TestInspectPendingSnapshotValidatesOrFailsClosed' -count=1`
  PASS 0.203s；`-race` PASS 1.231s。
- `go test ./fs/meta ./fs/cluster/writerlease -run 'TestInspectBoltFileEmpty|TestRebaseBackendIdentityRequiresExactSource|TestManagerFreshValidatesImageAndEmptyState' -count=1`
  PASS 0.020s / 0.009s。
- `go build ./...` PASS。

## 仍 OPEN

- 本记录只覆盖同宿主 loopback 的真实产品进程和 clean stop；不是
  started-rollback 四成员组合、跨机网络、物理掉电、进程 SIGKILL/崩溃前缀或
  24h retention。
- 生产 supervisor/审批审计、证书热轮换、>3 成员、正式性能仍 OPEN。
- 本测试的 meta-4 冷重启继续携带 `--hashicorp-join-existing`；该标志在本产品中
  表示“非 bootstrap 成员，已有持久状态时读取/等待现有 leader”，不是每次重新
  自举。若未来要求无 join 标志的 restart 语义，需要单独设计并验证 adapter
  marker 兼容性，不能在本测试中放宽 identity 校验。

