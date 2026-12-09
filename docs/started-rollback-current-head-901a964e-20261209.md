# Started-rollback full lifecycle at HEAD `901a964e`（2026-12-09）

本记录只复跑现有真实产品链，不新增实现。目的：确认 HashiCorp 计划内成员变更
接线（`6c1f34ee`、`b1ebf2b0`、`901a964e`）后 started-rollback 生命周期没有回归。

## 运行

```bash
root=$(mktemp -d /srv/compactfs-xfs/disk4/meta-sr-full-XXXXXX)
COMPACTFS_META_STARTED_ROLLBACK_PREPARE=1 \
COMPACTFS_META_STARTED_ROLLBACK_FULL=1 \
CPFS_META_ROLLOUT_PRODUCT_BINARY=/root/compactfs/bin/compactfs \
COMPACTFS_META_INITIALIZATION_ROLLOUT_ROOT=$root \
CGO_ENABLED=0 GOWORK=off go test ./cmd/server \
  -run '^TestMetaInitializationTransitionProductRolloutProcesses$' -count=1 -v
```

产品 ELF SHA-256 `6a24318fa77174b1af820a3598b14cda8cec443bef1aaae39b63318da93aa410`，
HEAD `901a964e`，隔离根
`/srv/compactfs-xfs/disk4/meta-sr-full-Dh8Bec/meta-initialization-rollout-527120687`。

## 结果

`PASS 12.86s`，真实三 Meta + 三 RF3 Data 进程：

- started-rollback fence/begin：operation `aaaa…`，cut 35，checkpoint `owner_drained`；
- operator snapshot generation 2、index 327、term 4、83539 bytes；
- 只让一个非 leader target 完成 target-stop，随后 `SIGKILL` coordinator，checkpoint
  保持 `owner_drained`；
- 恢复运行从目标自有 stopped marker 恢复该成员、停止两个 held target，在 target
  proof 前第二次 `SIGKILL`；
- 第三次离线重建 completions/inventory/target proof；`owner-proof` 重试为 offline
  no-op；
- 三个 control-only 从整根 control copies 选出 `meta-1` term 5；
- control-bound quarantine 移动三个 stopped roots，`started-rollback-end` 到 `closed`；
- post-`closed` 从 control 根启动 full Meta，leader `meta-3` term 6 cut 39，pre-cut
  两文件读回、16KiB 新文件写入读回，ended operation token 不存在。

## 边界

同宿主 loopback。不是跨物理机、物理掉电、24h retention、生产 supervisor 审批、
>3 成员或正式性能资格。物理与跨机仍是 OPEN。

