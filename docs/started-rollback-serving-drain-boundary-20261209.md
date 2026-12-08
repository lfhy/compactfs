# Serving drain 与 started-rollback 的边界（2026-12-09）

## 尝试

在真实三进程 seeded target 的 started-rollback 全生命周期里，于
`owner_drained` checkpoint 之后、发布 target-stop intent 之前，用真实产品 CLI
`server drain begin` 对 live target leader 施加 serving drain，期望在迁移前显式关闭
客户端写入，再由 target-stop → proof → control copies → control-only →
quarantine → End → `closed` 完成回滚。

## 实际结果（失败封闭，不是测试缺陷）

```text
started-rollback-drain-begin failed: exit status 1
unavailable: metadata authority requires recovery and activation:
serving drain begin requires the contacted member to be the active stable leader
```

`BeginServingDrain` 要求 contacted member 是 `Active && Ready` 的 stable leader
（见 `fs/cluster/authority/serving_drain.go`）。而 started-rollback 的 migration
fence/owner drain 已经把 target 的 serving generation 退休：Authority 仍能提供
`/v1/control` 的迁移管理与 target-stop（`metaServingControlBypass`），但
`Status.Active` 为 false。因此此时不允许再记录 serving drain。

## 结论

1. 迁移 hold 本身就是比 serving drain **更强**的 replicated serving barrier：它退休
   serving generation、拒绝业务准入，并保留迁移控制面。
2. 若要在迁移前使用产品 drain，只能在 `prepare` 之前执行；但 `prepare` 的 owner
   capture 依赖真实 serving Files 的 quiesce barrier。二者当前不能简单地“先 drain
   再 prepare”串起来。
3. 要让 operator drain 与 started-rollback 组合，需要产品级协议：把 drain 记录并入
   migration fence/operation，或在 hold 状态下提供显式的 serving-drain begin。不能
   用单元调用或直接改 Authority 状态绕过 `Active` 检查来伪造。
4. 本步没有修改产品代码；回退该实验后，未修改的
   `TestMetaInitializationTransitionProductRolloutProcesses` 在
   `COMPACTFS_META_STARTED_ROLLBACK_PREPARE=1` +
   `COMPACTFS_META_STARTED_ROLLBACK_FULL=1` 下仍 PASS（见下）。

## 复跑

```bash
COMPACTFS_META_STARTED_ROLLBACK_PREPARE=1 \
COMPACTFS_META_STARTED_ROLLBACK_FULL=1 \
COMPACTFS_META_INITIALIZATION_ROLLOUT_ROOT=/srv/compactfs-xfs/disk4/startrb-head \
CPFS_META_ROLLOUT_PRODUCT_BINARY=/root/compactfs/bin/compactfs \
GOWORK=off go test ./cmd/server \
  -run '^TestMetaInitializationTransitionProductRolloutProcesses$' \
  -count=1 -v -timeout 20m
```

实测 PASS 11.20s（真实产品 ELF，`leader=meta-3 term=5 checkpoint=closed`）。范围仍是
同宿主真实产品进程，不是跨机或掉电资格。

## 仍 OPEN

- operator drain 与 migration hold 的统一协议（drain record 进入 fence 或 hold 期间
  的显式 begin）；
- 三成员以上 started-rollback 编舞；
- 跨物理机、物理掉电、24h retention 与正式性能。

