# Current HashiCorp Authority netns gate at `5552c18`（2026-11-28）

在当前提交 `5552c18` 重新运行 Authority-only 的真实 Linux 网络命名空间门禁。测试创建
自有 bridge、三组 veth 和三个进程 namespace；所有临时目录通过 `TMPDIR` 指向
`/srv/compactfs-xfs/disk4`，没有访问 `/data1`。关闭 follower/双 follower/旧 leader 的
veth 后，测试覆盖多数派提交、少数派拒写、旧 leader `Active=false` 与事务拒绝、替代选主和
旧节点恢复追赶；双 follower 段先等待 `Active=false`，再发起拒写请求。

| 运行 | 命令 | 结果 |
| --- | --- | --- |
| pure Go | `TMPDIR=/srv/compactfs-xfs/disk4 COMPACTFS_AUTHORITY_NETNS=1 CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/authority -run '^TestAuthorityHashiCorpNetNSMajorityIsolation$' -count=1 -v` | PASS，1.457s |
| race | `TMPDIR=/srv/compactfs-xfs/disk4 COMPACTFS_AUTHORITY_NETNS=1 CGO_ENABLED=1 GOWORK=off go test -race ./fs/cluster/authority -run '^TestAuthorityHashiCorpNetNSMajorityIsolation$' -count=1 -v` | PASS，2.599s |

运行结束后 `ip netns list` 没有残留 `cfhns*`，也没有残留 Authority helper。该证据只覆盖
同一宿主 Linux 的真实 veth/namespace 和进程；不证明跨物理机交换机/防火墙隔离、shared-block
fencing、物理掉电、默认 HashiCorp engine 切换或离线 WAL/native migration。
