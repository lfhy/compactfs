# Started Rollback End: Authority End 与本地 checkpoint 之间的崩溃恢复

## 问题

`server migration-rollout started-rollback-end` 在 `quarantine_partial`
阶段先读取 Authority `Status`。此前如果 Authority 已经持久移除 operation token，
但 coordinator 在写入本地 `hold_ended` checkpoint 之前崩溃，下一次执行会看到
`status.operation == null`，随后以“requires an active Authority operation”失败。
Authority 端没有可重放的 End，本地 checkpoint 又仍停在 `quarantine_partial`，
因此该合法恢复窗口无法闭合。

这不是进程内响应丢失：同一进程内的 End 响应丢失已有 token-absent 恢复路径。
本次修复的是 **Authority 成功提交 End 之后、本地 phase checkpoint 落盘之前** 的
真实持久化窗口。

## 修复

- `quarantine_partial` 和 `hold_ended` 统一经过纯分类边界：
  - `status.Operation != nil` 时只接受 exact operation 的 `Begin` 响应；
  - `status.Operation == nil` 时只接受 `ValidateMigrationOperationEndResult`，
    即 migration ID 相同、token 已消失且 immutable base-fence SHA-256 完全不变。
- token-absent 合法状态直接调用 `PersistStartedRollbackEndCheckpoint`，从
  `quarantine_partial` 持久推进 `hold_ended → closed`；不重新调用 `Begin` 或
  `End`，不 re-drain owner，也不重复 Stop/quarantine。
- `hold_ended` 恢复也改用同一个 exact End-result 校验，替换原先较松的
  `operation == nil && token == ""` 结构检查。
- 最终化前要求 checkpoint 的 completed member set 与 target proof 成员集
  **完全相等**：未知成员、重复成员、额外成员和缺失成员都在 Authority 状态分支前
  fail closed，而不是仅检查“已删除集合为空”。

## 回归

`cmd/server` 的分类回归覆盖：

- active exact operation 进入正常 End 路径；
- token-absent exact base fence 进入恢复路径，包括 `quarantine_partial` 和
  `hold_ended`；
- `hold_ended` 遇到 active operation 失败；
- token-absent 但 source head/base digest 漂移失败；
- completed member set 的完整、缺失、额外和重复负向。

`cmd/cluster` 的 owner-proof 集成回归从 `quarantine_partial` 直接消费
token-absent End result，验证 checkpoint 一次推进到 `closed`、durable intent
记录 `HoldEnded`，并验证 closed 重试幂等。

```text
CGO_ENABLED=0 GOWORK=off go test ./cmd/cluster -run 'TestPrepareStartedRollbackOwnerProofRetainsExactEvidence' -count=1
ok  github.com/lfhy/compactfs/cmd/cluster

CGO_ENABLED=0 GOWORK=off go test ./cmd/server -run 'TestClassifyStartedRollbackEndStatusRecoversExactEndedOperation|TestValidateStartedRollbackEndQuarantineMembersRequiresExactSet' -count=1
ok  github.com/lfhy/compactfs/cmd/server
```

## 边界

该修复只覆盖同宿主 coordinator/checkpoint 与已认证 Authority Status 之间的恢复
状态机。它不证明跨物理机、物理掉电、完整三成员产品 CLI 演练或正式性能资格；
这些项目仍保持 OPEN。
