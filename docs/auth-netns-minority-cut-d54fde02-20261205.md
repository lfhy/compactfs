# Auth HashiCorp/weighted netns majority-loss evidence at d54fde02（2026-12-05）

本轮在当前 `d54fde02`（仅文档提交前的源码状态）重新运行 Auth 的两组真实 Linux network namespace/veth 多数派测试，数据根均在 `/srv/compactfs-xfs/disk4`，没有操作 `/data1`、用户服务或另一 worktree。

## 实测结果

```text
COMPACTFS_AUTH_HASHICORP_NETNS=1 \
CPFS_AUTH_HASHICORP_NETNS_WORK_ROOT=/srv/compactfs-xfs/disk4 \
CGO_ENABLED=0 GOWORK=off go test ./cmd/auth \
  -run '^TestAuthHashiCorpNetworkIsolationNetNS$' -count=1 -v
PASS 5.820s

COMPACTFS_AUTH_WEIGHTED_NETNS=1 \
CPFS_AUTH_WEIGHTED_NETNS_WORK_ROOT=/srv/compactfs-xfs/disk4 \
CGO_ENABLED=0 GOWORK=off go test ./cmd/auth \
  -run '^TestAuthWeightedNetworkIsolationNetNS$' -count=1 -v
PASS 3.266s
```

HashiCorp 测试覆盖 follower veth 隔离、无多数派拒写、replacement 选主、恢复追赶和旧 live writer mutation 拒绝；拒绝前后 `Last/Committed/Applied/HeadHash` 保持不变。weighted 测试覆盖相同多数派拒写、replacement commit、恢复和 stale writer 拒绝；拒绝前后水位与 head 也保持不变。测试输出中的 `Candidate`/非 active leader 错误是预期的旧 writer fail-closed 结果。

这是同一宿主 Linux kernel 的 netns/veth 证据，不是跨物理机网络分区、物理掉电、operator drain/fence、WAL/native conversion 或正式性能资格。后续仍需 race 绑定记录和生产 rollout executor/started rollback。
