# HashiCorp state8 partial activation rollback guard（2026-12-04）

state8 的 Resume 顺序是逐成员发布 activation release/Complete，然后才把 `ActivationReleased` 写入 rollout state。进程若在这两个阶段之间退出，durable state 仍可能是 `target`，全局 intent/proof/plan/complete 也可能不存在。

旧 `rejectPreexistingInitializationTransition` 只检查四个全局文件，遗漏 destination/quarantine map 内的 per-member activation release 和 Complete。现在 rollback preflight 对两个 map 都检查这两类文件；任一存在、损坏或不可读都返回 `ErrMigrationRolloutState`，在 rollback proof、外部命令和 quarantine rename 之前停止。现有 state8 `release_pending`/`serve`/started fenced rollback 门禁保持不变。

测试用真实临时 fresh-root fixture 覆盖 destination/quarantine 的 release/Complete 四种部分发布窗口，确认拒绝且 artifact 字节不变。该修复只收敛本机 crash-resume rollback 边界，不实现 started fenced rollback、operator drain/fence、跨目录原子性、跨物理机或掉电资格。
