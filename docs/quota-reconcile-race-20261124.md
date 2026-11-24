# Quota：Grow 与陈旧 Reconcile 的丢失更新修复（2026-11-24）

## 问题

`fs/core` 的普通写路径先 `quota.Grow(inode, newSize)` 记账，再提交命名空间事务；
`reconcileQuota` 则对 `namespace.Snapshot()` 做全量替换。若 snapshot 在 Grow 之后、
提交之前构建，扫描结果不含新 size；旧实现用这份 snapshot 覆盖 `sizes`，会把已接受的
增长改小（`used` 下降），造成暂时甚至持续的配额低计。反向窗口同样存在：扫描期间新建/
删除的 inode 会被陈旧 views 覆盖。

## 修复

`fs/quota.State` 增加单调 `epoch`，在每次记账变更（`BeginCreate`、`AbortCreate`、
`CommitCreate`、`Grow`、`Set`、`Remove`、成功 reconcile）时前进。core 的 replicated
路径改为：

```go
for attempt := 0; attempt < 3; attempt++ {
    epoch := quota.Epoch()
    snapshot := namespace.Snapshot()
    if quota.ReconcileIfUnchanged(snapshot, epoch) {
        return
    }
}
```

`ReconcileIfUnchanged` 在 epoch 已变化时拒绝发布，保留当前用量（可能暂时多计，保守）。
`reconcileLocked` 对同一 inode 取 `max(snapshot.Size, current.Size)`：namespace 提交前
的 Grow 不会被落后 snapshot 改小；`Set`/`Remove` 已在记账层先行更新，所以截断和删除
仍能使 usage 下降，下一次 reconcile 收敛。`Reconcile`（无条件）保留给已经排除并发
记账变更的调用方与旧测试。

不变式：

1. 一个成功的 `Grow` 产生的 `used` 增量，不会被任何 snapshot 覆盖丢失。
2. 发布 snapshot 时 `epoch` 必须与捕获时相同；否则该 snapshot 不反映并发变更。
3. 允许暂时 over-count（拒绝继续增长），不允许 under-count（接受超限写入）。
4. `BeginCreate` 的预占在 `CommitCreate` 之前对 reconcile 不可见释放；`CommitCreate`
   使 epoch 前进，使“创建前构建的 snapshot”失效。

## 回归

`fs/quota/state_test.go`：

- `TestReconcileIfUnchangedRejectsSnapshotTakenBeforeGrow`：Grow 之后用旧 snapshot 发布被拒绝，usage 保持新值。
- `TestReconcileIfUnchangedRejectsSnapshotMissingConcurrentCreate`：BeginCreate 之后旧 snapshot 被拒绝。
- `TestReconcileIfUnchangedAppliesQuietSnapshotOnce`：无并发变更时可发布，同一 epoch 不能二次发布。
- `TestUnconditionalReconcileDropsConcurrentlyCreatedFile`：负控——无条件 Reconcile 会把并发创建的 50 B 释放为 0；`ReconcileIfUnchanged` 保留 50 B。
- `TestConcurrentGrowIsNeverLostByStaleReconcile`：8 writer × 200 次 Grow 与持续 reconcile 并发，usage 单调不降，最终等于 `8×200`。

命令（worktree `fix/quota-reconcile-race`）：

```text
CGO_ENABLED=0 GOWORK=off go test ./fs/quota -count=5      ok
CGO_ENABLED=1 GOWORK=off go test -race ./fs/quota -count=5 ok
CGO_ENABLED=0 GOWORK=off go test ./fs/quota ./fs/core      ok
```

## 边界

- 只修复进程内 quota 记账与 snapshot 的覆盖顺序；不改变持久化格式，也不改变
  `quotaSync` 对 create admission/publication 的门禁。
- 多进程同时写同一 volume 时，quota 仍由单一 core 实例记账；跨节点配额共识不在本步。
- 暂时 over-count 是有意的保守行为；若长时间无 reconcile，可能拒绝本可允许的写入。

