# Started-rollback owner-proof 在 target_stopped 后的终端重试（2026-12-09）

## 问题

`server migration-authority started-rollback-owner-proof` 在 `target_stopped`
之后重跑时，CLI 先调用 `RecoverStartedRollbackOwnerProof`。此前该函数要求
checkpoint 的 `ProofKind == owner`，而 `target_stopped` 及之后的 checkpoint
按格式必须携带 `ProofKind == target`，因此合法的终端重试被误判为
`checkpoint proof kind "target_stop" is not owner drain`。

## 修复

`cmd/cluster/migration_rollout_started_rollback_owner_recover.go`：

- checkpoint 仍是 `owner_drained` 时，继续要求 owner proof kind，并校验
  owner proof 的 canonical digest 与 `checkpoint.ProofSHA256` 相等。
- checkpoint 已到 `target_stopped` 或更后阶段时，把 owner-proof 动作视为
  已完成的终端重试：仍加载并校验 retained owner proof（kind/owner、intent
  身份字段、evidence digest），但不再要求它与已被 target proof 取代的
  checkpoint digest 相同。
- 低于 `owner_drained` 的 checkpoint 仍 fail closed；缺失 owner proof 仍返回
  `ok=false`，不会伪造一个终端成功。

没有修改 checkpoint 格式、intent 字段、proof 序列化或任何卷格式。

## 验证

新增 `TestRecoverStartedRollbackOwnerProofValidatesRetainedArtifacts` 的终端分支：
owner checkpoint 被替换为合法的 `target_stopped`/target-proof checkpoint 后，
recovery 返回 `ok=true` 且 owner proof token 不变；改坏 owner evidence 的负例
仍然失败。

```bash
CGO_ENABLED=0 GOWORK=off go test ./cmd/cluster -run TestRecoverStartedRollbackOwnerProof -count=1
```

这是同宿主单元级 terminal-retry 证据；完整 `target_stopped → control copies →
quarantine → End → closed` 产品进程链仍由既有 full-process 测试覆盖，跨机、
掉电和正式性能仍未闭合。
