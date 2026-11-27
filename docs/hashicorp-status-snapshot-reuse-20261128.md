# HashiCorp leader status snapshot reuse（2026-11-28）

`hashicorpTransact` 现在直接执行 `VerifyLeader`，再使用其后的单次 `Node.Status` 观察检查 leader、term 和 Ready。原先在 quorum 验证前先读一次状态、验证后又读一次；验证前的读只做预检，不能提供写证明。`hashicorpView` 同样复用刚完成 `VerifyLeader`/`ReadBarrier` 后的 status 做 Authority 投影。

这只是本地状态锁读的减少。`VerifyLeader`、读屏障、`ProposeInTerm` 的 expected term、Authority gate、FSM Apply、native Sync、错误映射和最终 `a.Status()` 复核都保持；状态变化仍 fail closed。`decorate` 的公开内部调用仍从 `Node.Status` 读取，只有已经完成相应共识检查的调用点使用 `decorateStatus`。

验证：`CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/authority -count=1` 和 `CGO_ENABLED=1 GOWORK=off go test -race ./fs/cluster/authority -count=1` 均通过，新增 `TestHashiCorpDecorateStatusUsesCapturedRaftStatus` 覆盖快照投影。该步没有改变默认 weighted engine，也没有跨物理机、掉电或性能资格结论；HashiCorp 默认切换、migration executor/rollback 和正式 A/B 仍开放。
