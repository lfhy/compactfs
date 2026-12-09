# 删除围栏 × Meta activation identity bind（2026-12-09）

基线 worktree：`/root/compactfs-deletion-fence`，HEAD `b79a1609`。本记录只描述一个在
验收现有删除围栏时发现的 **W3 集成回归**；W1/W2/W3 的控制记录、快照版本与提交点门禁
已在本基线之前提交，见文末清单。

## 问题

`b96c6ce8` 把 `activateMetaPlacementIdentity` 的身份绑定移到了新的 generation 准入之后：

```go
store.SetAdmission(clusterstore.AdmissionFunc(scope.directCommitAdmission))
store.SetSweepAdmission(generation.AdmitSweep)
return store.BindAuthorityIdentity(ctx)
```

`scope.directCommitAdmission` 就是 `metaServiceGeneration.Admit`，其中包含删除围栏检查。
`BindAuthorityIdentity` 本身是一个 placement commit，不是文件发布。启动时如果
`--maintenance-gc=true` 的 leader 先开始 sweep，围栏会保持 active；由于 Data 还没有完成
注册，sweep 卡在 inventory，而其余 Meta 的激活身份绑定持续得到：

```text
device or resource busy: deletion fence is active: <id> epoch 1
```

其余 Meta 无法激活，Data 注册持续返回 `Meta is not quorum leader`，形成启动期死锁。
修复前真实三进程门禁 `TestMetaDeletionFenceReplicatesAcrossProcesses` 两次均约 22–23s
超时失败（Data `/healthz` 20s timeout）；日志与目录保留在
`/srv/compactfs-xfs/disk4/compactfs-fence-processes-875563074` 和
`/srv/compactfs-xfs/disk4/compactfs-fence-processes-1661268415`。

## 修复

`activateMetaPlacementIdentity` 在身份绑定阶段只安装 generation 检查（`AdmitSweep`），
绑定成功后再安装完整 publication admission，之后才打开 Files 服务：

```go
store.SetAdmission(clusterstore.AdmissionFunc(generation.AdmitSweep))
store.SetSweepAdmission(generation.AdmitSweep)
if err := store.BindAuthorityIdentity(ctx); err != nil {
    return err
}
store.SetAdmission(clusterstore.AdmissionFunc(scope.directCommitAdmission))
return nil
```

因此：

- 身份绑定仍受当前 term/activation/incarnation/epoch 的 generation 检查，退役的
  generation 不能借旧门禁永久卡住新 activation；
- 删除围栏仍拒绝所有文件发布（direct publish、mapping commit、create-with-lease 和
  placement index 发布）；只有非发布的身份绑定被豁免；
- Files 服务打开前完整 publication admission 已恢复，围栏期间不会有数据提交穿透。

## 验证

新增 `TestMetaPlacementActivationBindsDuringDeletionFence`：真实 placement store 的
`BindAuthorityIdentity` 在 active 删除围栏下必须成功，随后同一 store 的普通
`BindAuthorityIdentity` 必须返回 `EBUSY` + `authority.ErrDeletionFenceActive`，证明完整
门禁已经被重新安装。原有 `TestMetaPlacementActivationBindsUnderNewGenerationAdmission`
继续通过。

真实产品三进程 `TestMetaDeletionFenceReplicatesAcrossProcesses` 在修复后 `-count=3`
PASS 4.05s / 3.64s / 3.14s（包 10.854s），每次均覆盖三个 Meta 读到同一 fence、fence
期间 direct publication `EBUSY`、leader SIGKILL 后 replacement 保持同一 fence、精确
operator end、写入恢复，以及真实 online GC 删除 crash orphan（`Deleted=3`）且 committed
mapping 全部读回。构建二进制 SHA-256：
`05326bc78409803592fe9b1f3ca69aae7a5d373ba6d786a48fd810e771caaaf1`。

重复验收还暴露了该进程门禁测试自身的两处竞态，而非产品围栏失败：admin control
WebSocket 首次建连偶发 EOF；GC RPC 返回后立即读取三个成员的 applied fence 会撞上正常
复制滞后。测试已改为 admin 建连最多 3 次有界重试、每轮 GC 重新解析当前 leader 并新建
连接、fence 清除按成员做 25s 有界收敛检查；对围栏是否最终清除、孤儿是否删除、写入是否
恢复的断言均未放宽。加固后同一二进制 `-count=10` PASS（包 32.424s），加固前的 `-count=5`
曾各出现一次建连 EOF 与 follower 滞后误报，失败目录保留在 disk4 供审查。

普通/race 与全仓库门禁结果见本提交的 `.agents/note/CURRENT.md` 条目；结论仅为同宿主
多进程证据。跨物理机、物理掉电、24h retention、正式性能仍 OPEN。

## 既有 W1/W2/W3 提交（b79a1609 的祖先）

- W1：`68396261 feat(authority): replicate deletion-fence control records`
  （另有 `dd39cde5 test(authority): prove deletion-fence replays advance the durable hook`）
- W2：`56a62017 feat(authority): carry deletion fences in snapshots`
- W3：`ef3de7c0 feat(authority): gate publications on the replicated deletion fence`
- W4/W5 后续：`6029dd91`、`67298c27`、`250bb9b4`、`4ef9cf6b`、`d832802a`

本提交不修改 W1/W2 的 wire、bucket、快照版本或 FSM 语义；只修正 W3 门禁对 Meta 激活
身份绑定的过度覆盖。
