# cb5a13b0 product-ELF started-rollback prepare 复跑（2026-12-08）

## 结论

在新提交 `cb5a13b0`（`test(authority): kill the v3 fence hold at its commit boundary`）上，用当前
纯 Go 构建的产品 ELF 重新跑通了 Meta first-start→HashiCorp 转换 + started-rollback prepare +
offline owner-proof 重放的真实多进程 lane。

```bash
CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/compactfs .   # SHA256 前缀 51561407d4c97960
CPFS_META_ROLLOUT_PRODUCT_BINARY=$PWD/bin/compactfs \
COMPACTFS_META_INITIALIZATION_ROLLOUT_ROOT=<disk4 隔离根> \
COMPACTFS_META_STARTED_ROLLBACK_PREPARE=1 \
CGO_ENABLED=0 GOWORK=off go test ./cmd/server \
  -run '^TestMetaInitializationTransitionProductRolloutProcesses$' -count=1 -v
```

结果：`--- PASS: TestMetaInitializationTransitionProductRolloutProcesses (9.85s)`。

| 观测 | 值 |
| --- | --- |
| started-rollback prepare | `operation=aaaaaaaa…`、`cut=35`、`term=4`、`checkpoint=owner_drained`、`proof=8cb801b756fd270b…f545f` |
| 转换 phase | prepared → stop → fence → 真实外部 Start → activation → authenticated whole-target → release_pending → serving |
| 工件根 | `/srv/compactfs-xfs/disk4/probe-cb5a13b0-*/meta-initialization-rollout-*` |

prepare 之后，同一 helper 用 `started-rollback-owner-proof` 离线重放 retained evidence，并断言
checkpoint 未被改写；这次复跑把它绑定到了 `cb5a13b0`。

## 边界

- 同宿主、loopback；source quiesce 与 native drain 仍是显式 fixture，不是生产 operator drain；
- 未执行 target stop→quarantine→End：本 fixture 的 target 进程同时拥有 Authority，停掉全部
  target 会移除 End 所需的 quorum。该阻塞仍以“非 monolithic Authority/target 进程布局”为
  前置条件，不用合成 proof 或跳过 inventory 绕过；
- 跨物理机、物理掉电、正式性能资格仍 OPEN。

