# HashiCorp native domain restart recovery

2026-11-25 修复了 HashiCorp Authority 在没有可用 native snapshot 时的真实重启卡死。
此前 `authority.db` 的 FSM 水位会让 `raft_fsm.go` 跳过已经应用的旧 Raft 前缀，但
`writerlease.Manager` 的状态只存在进程内；旧进程留下 `Committed=19, Applied=18,
Pending=true` 后，新进程的空 writerlease 状态收到 sequence 19 fence，因 epoch 不连续而
拒绝，后续 tail 也无法应用。失败工件中的 Authority watermark 为 index 86/sequence 18，
HashiCorp log 仍保留 sequence 19 及之后的 tail，证明不是数据被删除。

`StartHashiCorpRaft` 现在在打开上游 Raft 之前，按 Authority committed journal 顺序读取各
native domain watermark，只重放每个域缺失的前缀；已持久化的 namespace/placement marker
可以跳过，fresh writerlease 会重建完整状态。若 Authority 仍有 committed tail，tail 通过
`applyEntryTx` 应用并同时修复 `Applied/Pending`；最后重新校验所有已注册 domain watermark。
正常同状态重启若 `Last=Committed=Applied` 且所有已注册 native watermark 与 Authority watermark 对齐，
现在只读取一次 committed head 并做一次 watermark 校验，不再逐条开启 bbolt 读事务；任一 watermark 落后、
存在 committed tail 或 head 校验失败仍走完整顺序重建。这不改变 journal、Raft WAL、卷格式或确认边界，
也不把失败的 native Apply 转成成功。

回归覆盖：

```bash
CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/authority \
  -run '^TestHashiCorpNativeReconcileRebuildsFreshDomainsAndPendingTail$' -count=1
CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/compactfs .
COMPACTFS_META_HASHICORP_PROCESS=1 \
CPFS_META_RESTART_BINARY=$PWD/bin/compactfs \
CPFS_META_HASHICORP_PROCESS_WORK_ROOT=/srv/compactfs-xfs/disk4 \
CGO_ENABLED=0 GOWORK=off go test ./cmd/server \
  -run '^TestMetaHashiCorpNetworkIsolationRealProcess$' -count=1 -v
```

本轮独立进程 gate 实测通过：三份 Meta/三份 Data、每成员 mTLS relay，单 follower 隔离、
双 peer 无多数派、旧 leader 终止后新 leader 选举，以及同一 authority/native state、同一
relay 地址重启旧 Meta 并追赶 committed tail。该结果仍是同机 loopback transport 证据，
不覆盖跨物理机、整机网络、物理掉电、native snapshot/migration 或正式性能资格。
