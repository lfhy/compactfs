# HashiCorp Authority netns/veth evidence at `1b728f7a`（2026-12-04）

当前 HEAD 在同一 Linux 宿主以 root 创建独立 bridge、三组 veth 和 named netns，串行重跑了三项真实 Authority 进程测试。测试临时目录位于 `/srv/compactfs-xfs/disk4/authority-netns-current-20261204`，没有使用 `/data1`。

```text
TMPDIR=/srv/compactfs-xfs/disk4/authority-netns-current-20261204 \
COMPACTFS_AUTHORITY_NETNS=1 CGO_ENABLED=0 GOWORK=off \
go test ./fs/cluster/authority \
  -run 'TestAuthorityHashiCorpNetNS(MajorityIsolation|MigrationFenceLeaderKill|ReadAdmissionBeforeLeaseExpiry)' \
  -count=1
PASS 20.547s

TMPDIR=/srv/compactfs-xfs/disk4/authority-netns-current-20261204 \
COMPACTFS_AUTHORITY_NETNS=1 CGO_ENABLED=1 GOWORK=off \
go test -race ./fs/cluster/authority \
  -run 'TestAuthorityHashiCorpNetNS(MajorityIsolation|MigrationFenceLeaderKill|ReadAdmissionBeforeLeaseExpiry)' \
  -count=1
PASS 19.296s
```

覆盖：单 follower 隔离后多数派继续提交并追赶；双 follower 隔离后 leader 丢失 Active、写入拒绝且应用 cut 不推进；旧 leader 活着隔离、替代 leader 提交、旧 leader 重连 stale read/write 拒绝并追赶；已提交 fence 的 leader `SIGKILL`、替代 leader 继承 fence、读写拒绝、重新取得多数派 clear 后恢复；以及 leader lease 尚未到期时无多数派的 check/view/leader-barrier/install/clear 拒绝。

这是同宿主 Linux netns/veth 的真实多进程证据，不是跨物理机、交换机故障、物理掉电或正式性能资格。测试结束后自有 netns/bridge 由 guardian 清理。
