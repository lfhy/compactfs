# Current weighted/HashiCorp netns gates at `b9e5a74`（2026-11-28）

在 `b9e5a74`（包含 `606a640` apply range prefetch 与 migration destination
flock 修复）重新运行真实同宿主 Linux veth/netns 门禁。产品、测试临时目录均在
`/srv/compactfs-xfs/disk4/cpfs-netns-606a640`，Authority 的 `TMPDIR` 也固定在该
目录；没有访问 `/data1`。四次运行退出后自有 netns、veth、端口和进程均清理为空。

产品二进制：

- 纯 Go：`/srv/compactfs-xfs/disk4/cpfs-netns-606a640/compactfs-normal`，SHA-256
  `1fb7b5585483a44e47c5cac8b11ef46f779a6a4114da5e2346f09200a8920209`。
- race：`/srv/compactfs-xfs/disk4/cpfs-netns-606a640/compactfs-race`，SHA-256
  `a8606747fd7596eafc4456c7038a1b2966df5a483046ae7d1e40c1322969a5a2`。

| 门禁 | 构建/运行命令 | 结果 |
| --- | --- | --- |
| weighted Meta + RF3 Data | `COMPACTFS_META_WEIGHTED_NETNS=1 CPFS_META_RESTART_BINARY=.../compactfs-normal CPFS_META_WEIGHTED_NETNS_WORK_ROOT=... GOWORK=off CGO_ENABLED=0 go test ./cmd/server -run ^TestMetaWeightedNetworkIsolationNetNS$ -count=1` | PASS，22.874s |
| weighted Meta + RF3 Data | 同上，`CPFS_META_RESTART_BINARY=.../compactfs-race`、`CGO_ENABLED=1 go test -race` | PASS，36.336s |
| HashiCorp Authority | `COMPACTFS_AUTHORITY_NETNS=1 TMPDIR=.../tmp GOWORK=off CGO_ENABLED=0 go test ./fs/cluster/authority -run ^TestAuthorityHashiCorpNetNSMajorityIsolation$ -count=1` | PASS，1.306s |
| HashiCorp Authority | 同上，`CGO_ENABLED=1 go test -race` | PASS，2.300s |

weighted 门禁覆盖 follower veth 隔离、无多数派拒写、旧 leader 隔离与 SIGKILL、替代
选主和重启追赶；HashiCorp 门禁覆盖三节点多数派、少数派拒写、替代选主和旧节点追赶。
这是同一宿主机的真实进程/网络证据，不能证明跨物理机网络、物理掉电、shared-block
fencing、默认 HashiCorp engine 切换、native/WAL migration 或正式性能资格。
