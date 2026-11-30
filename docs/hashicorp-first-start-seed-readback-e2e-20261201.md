# HashiCorp 首启 seed readback 当前 HEAD 回归（2026-12-01）

源码提交 `849b8c44` 在隔离 disk4 目录重新运行了真实三进程 TCP/mTLS 首启 Authority 回归：

```text
GOWORK=off CGO_ENABLED=0 TMPDIR=/srv/compactfs-xfs/disk4/fs849n \
  COMPACTFS_AUTHORITY_FIRST_START_ROOT=/srv/compactfs-xfs/disk4/fs849n \
  go test ./fs/cluster/authority \
  -run '^TestPrepareHashiCorpAuthoritySeedFirstStartActivationReadback$' -count=1 -v
PASS 0.690s

GOWORK=off CGO_ENABLED=1 TMPDIR=/srv/compactfs-xfs/disk4/fs849r \
  COMPACTFS_AUTHORITY_FIRST_START_ROOT=/srv/compactfs-xfs/disk4/fs849r \
  go test -race ./fs/cluster/authority \
  -run '^TestPrepareHashiCorpAuthoritySeedFirstStartActivationReadback$' -count=1 -v
PASS 1.914s
```

回归覆盖 fresh seed、每成员 initializing state、activation hold/release、首次 leader callback、完成 evidence promotion、post-cut write、成员冷重开和 leader failover。`849b8c44` 新增的 initializing `SeedStateSHA256` 本地复核未阻断合法首次启动；`6c606359` 的 seed rollback 路由由对应 cmd/cluster quarantine 回归覆盖。

这是同一宿主上的真实多进程证据，只证明本机生命周期和 readback；不证明跨物理机网络、物理掉电、operator drain/fence、weighted WAL/native conversion 或正式吞吐资格。
