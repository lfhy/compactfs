# Serving drain control record（2026-12-09）

本记录只完成 W6 的复制控制记录与快照兼容层，不声称 operator drain 已产品化。

## 动机

`server drain` 需要一条所有成员可见、快照可恢复、按成员保留的“停止服务”记录：
进程停止后重启不得偷偷恢复服务，operator 也只能按精确身份清除。迁移围栏不能复用：
它作用于整个 Authority，会让其余成员一起拒绝写入，适合迁移而不适合滚动停一个成员。

## 记录

- 命令格式 `compactfs-authority-serving-drain` v1，`begin`（完整记录）与 `end`（精确
  `node_id`+`id`+`epoch`）。
- bucket `authority-serving-drain-v1`：`active/<node>` 保存活动记录，`last/<node>` 保存
  该成员最后一次控制记录；记录绑定 engine/index/term/payload 摘要。
- `servingDrainIDPattern`、epoch 按成员单调、begin/end 幂等、错配 fail closed。同一成员
  已有不同活动记录返回 `ErrServingDrained`；精确 end 重复返回成功。
- 记录绑定 `incarnation`、`consensus_epoch`、`term`、`activation`、`applied`、`head_hash`
  与可选 canonical owner evidence（`MigrationFenceEvidenceMaxBytes` 上限）。
- `Authority.ServingDrains()` / `ServingDrain(node)` 暴露本地已应用视图。
- `BeginServingDrain` 目前只允许 **leader 自停**：它在一个稳定 active cut 上采样本进程
  身份并提案。follower 的 quiesce 证明与 leader 提案需要额外转发协议，未实现前显式
  `ErrNotReady`，不用进程内状态冒充。

## 分发与快照

- weighted `applyWeightedBatch` 与 HashiCorp FSM 在普通 journal entry 解码前识别该格式，
  控制记录不消耗应用 sequence；HashiCorp 旧日志重放校验 durable 状态。
- CPFSAIM1 升 v5，CPFSAUS1 升 v6：仅当活动 drain 集合非空时选用新版本；旧版本仍可读，
  且 v1–v4/v1–v5 携带该字段会显式拒绝。v5/v6 带空集合同样拒绝。
- `InstallSnapshotBase`、`RestoreLocalSnapshot`、HashiCorp equal-index 与 `replaceRaftCut`
  在同一事务内替换 active 集合；`last/<node>` epoch 记录保留，供后续 begin 单调性校验。
  快照后的 retained tail replay 仍负责镜像之后的控制记录。

## 验证

```text
go test ./fs/cluster/authority -run ServingDrain -count=1 -v
  6 tests PASS, 0.351s

go test ./fs/cluster/authority -count=1
  ok 138.569s

go test ./fs/cluster/placement ./fs/replica -count=1
  placement 10.030s, replica 17.305s

CGO_ENABLED=0 GOWORK=off go build ./...
  PASS
```

覆盖：格式/未知字段/重复键/非 canonical/证据边界；按成员独立 begin/end、重复 begin、
错配 end 不变更、epoch 下限跨重启；CPFSAIM1 v5 round-trip、v5 缺字段拒绝、旧版本携带
字段拒绝；真实 weighted `applyWeightedBatch` 不消耗 sequence；真实 active weighted 节点
捕获 v6 → `InstallSnapshotBase` 新目录 → 重开读回同一 drain。

## 未闭合

- follower drain 的 owner barrier + leader 转发/原子提案；
- product `server drain begin|status|end`、本地 Quiesce→backend drain→owner proof 接线；
- activation / Files publish 在本地 NodeID 存在活动 drain 时 fail closed；
- 外部 supervisor 停进程、重启拒绝服务、operator 精确 end 后恢复服务的真实三进程生命周期；
- 跨物理机、掉电与正式性能资格。
