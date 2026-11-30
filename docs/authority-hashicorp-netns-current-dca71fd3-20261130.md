# Authority HashiCorp network isolation bound to current HEAD (2026-11-30)

当前 HEAD `dca71fd392f38cbc89fa1b8a733243e4c9967ba6` 重新运行了真实 Linux network namespace/veth Authority 门禁。测试由 root 自有 namespace、bridge、veth 和三进程 mTLS HashiCorp Raft 组成；分区通过 namespace 内接口 down 实现，未修改宿主机防火墙或生产路由。

- `CGO_ENABLED=0 GOWORK=off COMPACTFS_AUTHORITY_NETNS=1 TMPDIR=/srv/compactfs-xfs/disk4/authority-netns-20261130-head-n go test ./fs/cluster/authority -run 'TestAuthorityHashiCorpNetNS(MajorityIsolation|ReadAdmissionBeforeLeaseExpiry)$' -count=1 -v`: PASS，17.728s。
- `CGO_ENABLED=1 GOWORK=off COMPACTFS_AUTHORITY_NETNS=1 TMPDIR=/srv/compactfs-xfs/disk4/authority-netns-20261130-head-r go test -race ./fs/cluster/authority -run 'TestAuthorityHashiCorpNetNS(MajorityIsolation|ReadAdmissionBeforeLeaseExpiry)$' -count=1 -v`: PASS，15.862s。
- 测试源码 SHA256：`8188668759db7d3496b04cf5ac795beee70977ab5a208fac05314b1e59838860`。
- 当前纯 Go 构建 `bin/compactfs` SHA256：`8ed83e112bf23570d4866d761f973b0e2786ec01efab39b7ca995af3d18c7c62`。

覆盖内容是多数派丢失拒写、隔离旧 leader、替代 leader 提交、veth 恢复后的 stale rejoin 拒绝、read admission 在 lease 到期前的 quorum barrier，以及恢复后的精确 watermark 收敛。证据范围仍限同一宿主的 Linux namespace/veth；不覆盖跨物理机、交换机故障、物理掉电、operator drain/fence、weighted WAL/native conversion 或默认 engine 切换。
