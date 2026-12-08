# RAID/EC 重建 sidecar v2 格式（2026-12-09）

## 目的

在线重建需要表达“运维人员明确声明某成员不可用”的策略，否则当前实现只能把任何
不可读成员当作失败关闭。v2 sidecar 先把这项策略和待修复证据持久化，保证恢复后的
同一 state directory 不会丢失声明；真正跳过声明成员的 tolerant rebuild 放在下一条
独立提交中实现。

## 格式

`compactfs-array-rebuild-state` 仍是外部 sidecar，不进入卷格式、superblock、
CPFSAO01、part key 或写确认边界。

v2 在 v1 字段之外增加：

| 字段 | 含义 |
|---|---|
| `unavailable_members` | 运维显式声明不可用的成员 ID；排序、去重、非空、无首尾空白 |
| `pending_repairs` | `{key, members}` 列表；表示该对象仅在可用副本上完成，指定成员仍需收敛 |

`arrayRebuildPendingRepair` 以 key 排序且唯一；每个 pending repair 至少有一个成员，
成员列表与 `unavailable_members` 使用同一规范化和校验规则。

## 兼容与拒绝

- `version=1` 的 sidecar 继续可读；`ReadRebuildStatus` 返回 v1 状态。
- 对 v1 状态续跑时，新状态以 v2 发布，并保留既有 cursor；这是单向迁移。
- v1 状态如果携带任一 v2 字段，加载时明确失败，不静默丢弃证据。
- v2 状态必须通过成员 ID 和 pending repair 的排序/唯一性/规范格式校验。
- `publishArrayRebuildState` 只接受当前版本，避免旧代码用低版本覆盖 v2 证据。
- 未知版本继续拒绝。

## 测试

`CGO_ENABLED=0 GOWORK=off go test ./fs/backend -run 'TestArrayRebuild' -count=1`
PASS 0.228s。

新增/调整：

- `TestArrayRebuildReadsV1StateAndMigratesOnResume`：v1 可读，续跑发布 v2 并保留 cursor。
- `TestArrayRebuildStateV2PersistsAvailabilityEvidence`：v2 声明和 pending repair 原子持久化。
- `TestArrayRebuildRejectsV2EvidenceInV1State`：v1 携带 v2 字段明确拒绝。
- `TestArrayRebuildRejectsUnavailableMembersUntilImplemented`：显式声明在 tolerant
  rebuild 尚未实现时返回明确错误，不产生半实现语义。
- unknown-version 测试改用 `arrayRebuildStateVersion+1`。

`CGO_ENABLED=0 GOWORK=off go test ./fs/backend -count=1` PASS 12.577s。

`cmd/array` 的 SIGKILL 游标测试原先把状态头硬编码为 `version=1`，v2 发布后会被误判为
“没有 rebuilding 状态”；现在接受 v1/v2 两个已支持版本。`TestArrayRebuildSIGKILLResumesFromDurableCursor`
`-count=3` PASS 5.943s，`cmd/array` 全包 PASS 2.628s。该回归也说明外部读取者必须按
显式版本解析，不能假定 sidecar 永远是 v1。

## 边界

- 本步只建立版本化格式、迁移与拒绝规则，不改变 `RunRebuild` 的修复行为。
- 显式传入 `UnavailableMembers` 仍然 fail closed，直到下一条提交实现 tolerant rebuild。
- 不开放 degraded write，不改变 Sync、RF3、Lease/Fencing 或卷格式。
- 同宿主真实 Local 目录测试；不是物理热插拔、EIO、torn write、掉电或跨机证据。

