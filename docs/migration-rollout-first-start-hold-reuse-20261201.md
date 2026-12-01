# First-start activation hold 复用与重试修复（2026-12-01）

## 问题

fresh HashiCorp first-start rollout 在 `target_prepared` 阶段发布 per-member
`hashicorp-first-start-activation-hold.json`，最终 `finalizeHashiCorpFirstStart`
再发布对应的 release。此前两处都用调用方手里的 `state.UpdatedAt` 重新构造 hold：

- `materializeHashiCorpTargetManifest` 用 `state.UpdatedAt` 作为 `CreatedAt`；
- `finalizeHashiCorpFirstStart` 再次用同一个 `state.UpdatedAt` 重建 hold。

持久状态写入时只更新了 `writeMigrationRolloutState` 内部副本的 `UpdatedAt`，调用方
持有的 state 是旧的。只要 rollout 在第二次状态写入之后才 finalize（正常都会如此），
重建的 hold 就与已发布的 hold 字节不同；`PublishHashiCorpFirstStartActivationRelease`
要求两者逐字节一致，因此会返回 `ErrMigrationMismatch`，目标永远到不了 `serving`。
崩溃后重启也一样：读到的 state 更新，重建出的 `CreatedAt` 与已有 hold 不同。

同一窗口内如果部分成员已发布 hold、另一部分未发布，重试还会用新时间戳去补发，
导致各成员 hold 互相不一致，release 无从匹配。

## 修复

- 新增 `loadHashiCorpFirstStartHoldSet`：读取每个成员已存在的 hold，要求
  1. 是普通文件、非 symlink；
  2. 字段绑定当前 rollout migration、Authority migration、target ID/digest、
     first-start bundle 和 seed inventory 摘要；
  3. 所有已存在成员持有逐字节相同的 canonical hold。
- `materializeHashiCorpTargetManifest` 先尝试加载现有 hold：只要有一个成员已有，
  就用它补齐其余成员，不再生成新时间戳；只有全体都不存在时才以当前时间构造。
- `finalizeHashiCorpFirstStart` 不再由 state 重建 hold，而是加载并校验已发布的
  hold，使用它的 `CreatedAt` 作为 release 的稳定时间；缺失 hold 直接
  `ErrMigrationRolloutState` fail closed，不会凭空发布 release。

hold/release 的磁盘格式、路径、字段和 no-replace 语义均未变化；没有修改
weighted WAL/native 转换、Node.Start、Authority 快照或卷格式。

## 测试

- `TestMigrationRolloutFirstStartMaterializesOnlyTargetManifest` 扩展为：
  1. 发布 hold 后把 `state.UpdatedAt` 推进 1 秒；
  2. 删除一个成员的 hold，模拟部分发布后崩溃；
  3. 重试必须成功，且补齐的文件与首次 hold **逐字节相同**；
  4. 把 bundle 摘要改错后重试必须 `ErrMigrationRolloutState`。
- 新增 `TestMigrationRolloutFirstStartHoldSetFailsClosedOnDrift`：两个成员 hold 的
  `CreatedAt` 不同必须 `ErrMigrationRolloutState`；`state.UpdatedAt` 推进不影响
  合法 hold 的加载。
- `CGO_ENABLED=0 GOWORK=off go test ./cmd/cluster -count=1` 通过（4.042 s）。

这是本地 coordinator 生命周期证据，不是 product-ELF rollout、跨机或掉电资格；
rollout 的其它 blocker（start 后回滚、stop/fence resume 的 sidecar 预检）仍 OPEN。

