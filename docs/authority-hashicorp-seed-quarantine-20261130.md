# HashiCorp fresh-seed quarantine (2026-11-30)

新增 `RollbackHashiCorpAuthoritySeedState` 与 `QuarantineHashiCorpAuthoritySeedState`，用于 fresh HashiCorp seed 尚未完成 `Node.Start` 时的失败回收。API 先加载并校验 versioned initializing seed inventory，再逐成员检查 target identity、`bootstrap-state.json` 的 `initializing` marker、组件 digest 和目录身份；每个成员必须恰好存在于 destination 或 quarantine 一侧。rename 使用逐目录、同步父目录的可重试流程，绝不删除状态。

它只接受 `compactfs-hashicorp-authority-seed` inventory，completed target inventory 会在加载阶段拒绝；它不发布 receipt/target evidence，不启动 Raft，不放宽 Authority receipt gate，也不把 initializing state 当作 serving。跨目录 rename 仍不是原子事务，调用方必须保留失败后的 quarantine 证据。

验证：Authority 包正常测试通过（63.646s），`CGO_ENABLED=1 GOWORK=off go test -race ./fs/cluster/authority -count=1` 通过（99.530s）；新增回归覆盖第一次 rename 后重试、幂等重试和 completed inventory 拒绝。测试数据只在 `/srv/compactfs-xfs/disk4/` 临时目录，无 `/data1`、服务停止、跨机或掉电结论。
