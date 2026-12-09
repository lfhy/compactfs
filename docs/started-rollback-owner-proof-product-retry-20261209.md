# Started-rollback owner-proof retry：真实产品链 target_stopped 后离线 no-op（2026-12-09）

本记录把已完成提交 `08ee2cdf` 的 owner-proof 终端重试语义接到真实产品 CLI 生命周期，
而不是只停留在单元测试。测试本身只新增断言，不改变生产路径。

## 1. 真实运行

构建当前 HEAD 产品 ELF，运行：

```bash
CPFS_META_ROLLOUT_PRODUCT_BINARY=/root/compactfs/bin/compactfs \
COMPACTFS_META_STARTED_ROLLBACK_PREPARE=1 \
COMPACTFS_META_STARTED_ROLLBACK_FULL=1 \
COMPACTFS_META_INITIALIZATION_ROLLOUT_ROOT=/srv/compactfs-xfs/disk4/... \
CGO_ENABLED=0 GOWORK=off go test ./cmd/server \
  -run TestMetaInitializationTransitionProductRolloutProcesses -count=1 -v
```

同一真实三 Meta + 三 RF3 Data 产品拓扑完成：

- prepare/fence/begin，checkpoint `owner_drained`，真实 target-stop 且一个成员先停；
- coordinator SIGKILL，恢复时从该成员自己的 stopped marker 继续，不重拨已停成员；
- 三个 stopped marker 齐全后、target proof 之前再 SIGKILL，第三次离线重建
  completions/inventory/target proof，checkpoint 到 `target_stopped`；
- 三个 control-only 产品进程从完整 stopped root 复制启动，选举 term 5；
- control-bound quarantine 移动三个 stopped root，最终 checkpoint `closed`。

本次新增的断言位于 `target_stopped` 之后、target proof 之前：再次调用产品
`server migration-rollout started-rollback-owner-proof`，要求：

1. 命令成功退出（此时 Authority writer 已停，若尝试 redial 必然失败）；
2. retained owner-proof 文件 SHA-256 不变；
3. checkpoint 仍是 `target_stopped`，`ProofSHA256` 与 target proof 完全一致。

运行日志明确打印 `owner-proof retry after target_stopped was an offline no-op`，随后完整链
`PASS 10.72s`：`meta-3` term 5、checkpoint `closed`。

## 2. 边界

- 这是同宿主 loopback 多进程 + 真实产品 ELF 证据，不是跨物理机、物理掉电或正式性能资格。
- 不改变 checkpoint/intent/proof 格式、Authority Raft、Files 或卷格式。
- 仍未闭合：生产 supervisor 组合、跨机、掉电、24h 与正式性能。

