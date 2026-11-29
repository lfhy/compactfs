# MigrationRollout starting 恢复的 fence 证据复核（2026-11-29）

`MigrationRollout` 在 `fencing` 阶段完成后会先持久化 `starting` intent，再执行目标 transfer 和 `Start`。旧路径在进程崩溃、随后从 durable `starting` intent 恢复时只复核 bundle 与 source membership；Meta/Auth fence evidence 如果在 Fence 后被替换，恢复路径仍可能继续 materialize 或启动目标。

现在 `starting` resume 在任何 transfer、target materialize 或 `Start` 之前重新调用 `validateFenceEvidence`，要求 Meta/Auth evidence 仍绑定当前 rollout、Authority source cut、migration IDs、durable fence 和 quiesced 状态。缺失、篡改或 source-cut 漂移都会 fail closed，durable phase 保持 `starting`，不会发出目标启动命令。

回归 `TestMigrationRolloutRevalidatesFenceEvidenceOnStartingResume` 先把 fixture 推进到持久 `starting`，篡改 Meta evidence 后确认下一次 `Step` 返回 `ErrMigrationRolloutProof`，状态不变且 command log 没有 target start。`CGO_ENABLED=0 GOWORK=off go test ./cmd/cluster -count=1` 与对应 `-race` 均通过。

这是本机 durable crash-resume 的 fail-closed 修复；它不证明 live operator drain/fence、weighted WAL/native conversion、跨物理机网络或物理掉电恢复，也不改变卷格式、共识确认边界或性能资格。
