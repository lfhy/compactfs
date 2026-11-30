# HashiCorp target materialize/restart/failover/rollback rehearsal（2026-11-30）

在 `/srv/compactfs-xfs/disk4/authority-target-rehearsal-20261130` 隔离目录运行：

```bash
COMPACTFS_AUTHORITY_TARGET_REHEARSAL_ROOT=/srv/compactfs-xfs/disk4/authority-target-rehearsal-20261130 \
GOWORK=off CGO_ENABLED=0 go test ./fs/cluster/authority \
  -run '^TestHashiCorpTargetStateMaterializeRestartFailoverRollback$' -count=1 -v
```

结果：`PASS`，0.921s。相同流程在
`/srv/compactfs-xfs/disk4/authority-target-rehearsal-20261130-race` 用
`CGO_ENABLED=1 go test -race` 通过，2.439s。测试覆盖 stopped source 的多成员
HashiCorp state materialize、目标启动读回、leader SIGKILL 后重新选主、post-run
inventory 和 rollback quarantine。

这是同一宿主 Linux loopback/mTLS helper 的 target-state rehearsal；它不证明
weighted WAL 转换、native participant transaction、operator drain/fence、跨物理机
网络或物理掉电。运行目录在 disk4，未触碰 `/data1` 或用户服务。
