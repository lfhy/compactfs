# Authority 删除围栏控制记录（2026-12-09）

本步新增 **replication-only 的删除围栏控制记录**，为在线 GC 的 publication freeze
提供第一个可复用原语。它还没有接入提交点准入、快照镜像或 `--maintenance-gc`；
这三点必须在后续独立提交里完成，否则启用 GC 仍不安全。

## 为什么单独做控制记录

`fs/cluster/placement/gc.go` 的 `GCOptions.Freeze` 现在由
`services.Files.Quiesce` 提供（`cmd/server/namespaces.go:448`）。该 barrier 是
进程内状态（`fs/cluster/files/quiesce.go`），只能阻止本进程的 mutation，无法证明
分区中的另一个 Meta 停止发布。要把它升级为分布式围栏，围栏本身必须是共识日志里
的有序记录，并且在每个成员的 `Apply` 后可见。

`fs/replica/engine.go:82` 在 `Authority.Transact` 的 prepare 内执行
`meta.CommitAdmission`，因此“围栏生效”与“mapping/placement 提交”共享同一个顺序点。
当前 `cmd/server/meta_service_generation.go:47` 的 `Admit` 只比较本地 generation，
看不到任何删除围栏状态；这正是后续 W3 要补的点。

## 协议

- format：`compactfs-authority-deletion-fence`，version 1。
- 命令：`begin`（携带完整 fence）与 `end`（携带精确 `id` + `epoch`）。
- fence 字段：`epoch`（跨 begin/end 单调递增）、`id`（43 字符 base64url）、
  `owner_activation`（发起冻结的 serving activation）、`min_age`（0..7d）、
  `started`（UTC）。
- 持久记录：`authority-deletion-fence-v1` bucket 的 `current`（活动 fence）与
  `last`（最近一次 begin/end）。记录绑定 engine/version、Raft index/term 与 payload
  SHA-256，并采用严格 canonical JSON（未知字段、重复键、尾随数据均拒绝）。
- 不消耗应用 journal sequence：控制记录与 `Entry` 分离，`Last`/`Applied` 不变；
  weighted batch 在解码普通 entry 之前识别它。

## 已实现的语义

- 同一 begin 重放幂等；不同 fence 在活动期间返回 `ErrDeletionFenced`，不会抢占。
- `end` 必须匹配活动 `id`/`epoch`；清除后重复同一 end 幂等，其它身份返回
  `ErrDeletionFenceNotFound`。
- 新 begin 的 epoch 必须大于 `last` 记录，跨清除继续递增。
- `Apply` 在 weighted 与 HashiCorp FSM 两条路径都使用同一个解码/校验/落盘函数；
  HashiCorp apply 把 Raft watermark 写入同一 bbolt 事务。
- 旧日志重放：begin 要求当前 durable fence 与命令身份一致；end 要求当前已清除且
  `last` 记录是同一 end。
- 崩溃恢复：状态在 `Open` 时从 bucket 重载；损坏或版本未知的记录 fail closed。
- 快照：`CPFSAIM1` v4 与 `CPFSAUS1` v5 携带 `deletion_fence`；恢复只安装、不清除
  本地活动围栏，快照与本地冲突时 fail closed。

## 明确未完成

- `metaServiceGeneration.Admit` 尚未检查围栏（W3）。
- `Store.GC` 尚未 begin/end 围栏，`--maintenance-gc` 仍按原样拒绝启动（W4）。
- 崩溃后“围栏是否自动清除”的产品策略尚未决定（W4，需要真实多进程测试）。
- 跨成员分区、跨物理机、物理掉电仍未验证。

## 验证

```text
CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/authority/ -run TestDeletionFence -count=2
  ok 3.065s   （codec/状态机/损坏记录/weighted dispatch/真实单节点 HashiCorp 生命周期）

CGO_ENABLED=1 GOWORK=off go test -race ./fs/cluster/authority/ -run TestDeletionFence -count=1
  ok 2.923s

CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/authority/ -count=1
  ok 137.934s
```

测试中的 HashiCorp 生命周期使用真实单节点 Raft（propose→apply→带围栏快照→end），
但仍是同宿主进程；不是三节点、跨机或掉电证据。

## W2：快照版本（已完成）

- `SnapshotImageVersion` 升到 4：带 `deletion_fence` 的 CPFSAIM1 必须是 v4；
  v1–v3 携带该字段一律拒绝。只在有围栏时使用 v4，仅含 migration fence
  owner evidence 的镜像仍是 v3。
- `CPFSAUS1` 新增 v5：带 `deletion_fence` 时使用 v5；v1–v4 携带该字段拒绝。
  两种镜像都保留旧版本可读与 canonical 重编码校验。
- 捕获：活动围栏写入镜像；`captureAppliedImage` 的临时“禁止快照”安全闸已移除。
- 恢复：`InstallSnapshotBase`、`RestoreLocalSnapshot`、HashiCorp equal-index 与
  `replaceRaftCut` 都在恢复 cut 的同一事务/同一锁内写入围栏 bucket。恢复**不清除**
  本地活动围栏：镜像没有围栏时保留本地状态（安全方向），镜像围栏与本地不同则
  `ErrDeletionFenceMismatch`。
- 明确未完成：`Admit` 仍未检查围栏（W3）；`Store.GC` 未接线、`--maintenance-gc`
  仍拒绝启动（W4）。

W2 验证：

```text
CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/authority/ -run TestDeletionFence -count=1
  ok 1.463s
CGO_ENABLED=1 GOWORK=off go test -race ./fs/cluster/authority/ -run TestDeletionFence -count=1
  ok 2.978s
CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/authority/ -count=1
  ok 136.039s
```

其中 `TestDeletionFenceWeightedSnapshotBaseInstall` 从真实 active weighted 节点捕获
CPFSAUS1 v5，经 `InstallSnapshotBase` 安装到全新目录，再 `Open` 从 durable bucket
读回同一围栏；`TestDeletionFenceSnapshotVersionBinding` 证明把字段塞进 v1 头会被
版本规则拒绝（校验和已重算）。

