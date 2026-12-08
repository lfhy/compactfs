# started-rollback：停 target、同根重启 fenced quorum 与 End（2026-12-08）

## 结论

在源 `e29e3af1` 的工作树上（最终产品 ELF `fc1df3af73559555…`；同一测试路径在
`51561407d4c97960` 上也已通过），真实三 Meta + 三 RF3 Data
进程完成 `prepare → owner_drained` 后，父测试进程停止全部 target，并用同一 root/specs
重启三 Meta。重启后的 fenced quorum 保持 `Active=false`，Files `/healthz` 与
`/nodes/probe` 拒绝，serving RPC 拒绝；authenticated exact-token End 成功释放 hold。
测试 11.44s PASS，`term=5`，fence cut=35；race 测试二进制同路径 PASS 28.87s。

这次修复的是重启路径上的两个真实产品缺口：

1. **旧 HashiCorp snapshot 合法落后于 active migration fence。**
   `prepared` 之后 durable fence+token 是新的，但最近一个 HashiCorp snapshot 可能早于
   fence install。冷启动原先在 `validateSnapshotFenceRestore` 直接拒绝。
   现在仅在 `hashicorpStartupReplay && snapshot.AppliedIndex < durable FSM index` 时，
   先独立校验 snapshot image，再由 `startupReplayContext` 用 retained Raft tail 证明
   control 链精确到达 durable terminal fence/control；runtime `InstallSnapshot`、
   equal/newer snapshot 和错误 control 链仍走原严格路径并 fail closed。
2. **End 不能依赖已随旧进程消失的内存 generation/operation 表。**
   Meta 的 `ownerDrainRegistry` 在重启后为空，原先 `End` 返回
   `migration owner drain operation is not retained`。现在仅当 registry 没有 exact
   operation、没有已发布 Files service、且 Authority 自身 `Active=false` 时，
   允许把 exact token 交给 `Authority.EndMigrationOperation`；该调用仍由 Authority
   校验 migration ID、token、fence digest 和 quorum。active/Files-published 状态仍拒绝
   绕过 owner-drain generation。

## 复现命令

```bash
base=/srv/compactfs-xfs/disk4/probe-restart-$(date +%s)-$RANDOM
mkdir -p "$base"

CPFS_META_ROLLOUT_PRODUCT_BINARY=/root/compactfs/bin/compactfs \
COMPACTFS_META_INITIALIZATION_ROLLOUT_ROOT="$base" \
COMPACTFS_META_STARTED_ROLLBACK_PREPARE=1 \
COMPACTFS_META_STARTED_ROLLBACK_RESTART_END=1 \
CGO_ENABLED=0 GOWORK=off go test ./cmd/server \
  -run '^TestMetaInitializationTransitionProductRolloutProcesses$' \
  -count=1 -v
```

保留证据根：

```text
/srv/compactfs-xfs/disk4/probe-final-restart-1796706616694-1996/
  meta-initialization-rollout-1978015764/
```

关键记录：

- `started-rollback-restart-control.json`
- `started-rollback-operation.json`
- `started-rollback-checkpoint.json`
- `rollout-state.json`

## 覆盖范围

已覆盖：

- 真实同宿主、多进程；
- 真实产品 ELF 的 first-start→HashiCorp、prepare、owner proof；
- 父进程取消全部 target 的 Run；
- 相同 state roots/specs 的 fenced Meta quorum 冷重启；
- stale snapshot + active fence install 的 retained-tail 恢复；
- Files/health/node 与普通 serving RPC 的拒绝；
- authenticated End、token 释放与 post-End fence 保留。

尚未覆盖，不得外推：

- 通过真实 target-stop RPC 发布 stopped marker；
- `started-rollback-target-proof` / completion / intent inventory；
- `started-rollback-quarantine`；
- End 后 `closed` checkpoint；
- 跨物理机、物理掉电、正式性能。

## 单元/回归证据

- `fs/cluster/authority`：
  `TestSnapshotStartupControlRuntimeRetainsActiveFenceFromStaleSnapshot`
  覆盖 stale snapshot→active install，要求 native restore 使用 retained-tail scope，
  且重启后仍拒绝新 commit。
- 原有 `TestSnapshotStartupControlRuntimeColdOpenRetainsVerifiedClear` 与
  `TestSnapshotStartupControlRuntimeRejectsContradictoryDurableEvidence` 继续覆盖
  install→clear 和 8 类漂移/矛盾证据。
- `cmd/server`：
  `TestMetaDurableFenceBeginResumesCommittedEvidence` 追加 registry 丢失后的 inactive
  exact End 路由；active service 路径没有放宽。

## 决策文档修订

[`started-rollback-control-plane-topology-20261208.md`](started-rollback-control-plane-topology-20261208.md)
中新增的 `--authority-control-only` 模式仍是**未实现的可选方案**，不是本次事实。
本次证明的是同根重启现有 Meta 进程即可保持 fenced Authority quorum；完整
target-proof→quarantine→End 仍需后续接线。
