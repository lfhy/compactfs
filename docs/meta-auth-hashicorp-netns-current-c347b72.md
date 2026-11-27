# Current weighted/HashiCorp netns gates at `c347b72`（2026-11-28）

本次把真实同宿主 Linux 网络隔离门禁重新绑定到当前 clean source `c347b72`。所有临时工作目录和测试临时文件都放在 `/srv/compactfs-xfs/disk4`（Authority 测试通过 `TMPDIR` 固定到 disk4）；没有访问 `/data1`，成功退出后测试清理了自有进程、端口、veth 和 netns。

产品二进制：

- 纯 Go：`/srv/compactfs-xfs/disk4/cpfs-netns-c347b72/compactfs-normal`，SHA-256 `3c6a8d33efa4de60e26ab272a99322d6be65a7e27803c2393ce175e26ab49933`。
- race：`/srv/compactfs-xfs/disk4/cpfs-netns-c347b72/compactfs-race`，SHA-256 `2d850ed7242894e61d1a5cc17656a33fac6636a8b67029698e43001a86b48a62`。

| 门禁 | 构建/运行命令 | 结果 |
| --- | --- | --- |
| weighted Meta + RF3 Data | `CGO_ENABLED=0 GOWORK=off go test ./cmd/server -run ^TestMetaWeightedNetworkIsolationNetNS$`，产品纯 Go | PASS，21.784s |
| weighted Meta + RF3 Data | `CGO_ENABLED=1 GOWORK=off go test -race ./cmd/server -run ^TestMetaWeightedNetworkIsolationNetNS$`，race 产品+harness | PASS，30.613s |
| HashiCorp Authority | `CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/authority -run ^TestAuthorityHashiCorpNetNSMajorityIsolation$` | PASS，1.451s |
| HashiCorp Authority | `CGO_ENABLED=1 GOWORK=off go test -race ./fs/cluster/authority -run ^TestAuthorityHashiCorpNetNSMajorityIsolation$` | PASS，2.607s |

weighted 门禁覆盖 follower veth 隔离、两 follower 丢失后的无多数派拒写、旧 leader 隔离并 SIGKILL、替代 leader 提交和重启追赶；HashiCorp 门禁覆盖三节点 majority commit、少数派拒写、替代选主与旧节点追赶。`ip netns list` 和自有进程复核在四次运行后均为空。

这些是同一宿主机的真实进程/veth/netns 证据，不能证明跨物理机网络、物理掉电、shared-block fencing、默认 HashiCorp engine 切换、native/WAL migration 或正式性能资格。
