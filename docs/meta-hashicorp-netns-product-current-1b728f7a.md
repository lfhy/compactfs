# Meta HashiCorp product netns evidence at `1b728f7a`（2026-12-04）

当前 HEAD 使用纯 Go 构建的 product ELF `/root/compactfs/bin/compactfs`（SHA-256 `9f735598834efa3459242cf841146d70422cd9fbafbe8d35848468d3dd7f8805`），在 root Linux 宿主创建三个独立 network namespace/veth，启动三 Meta、三 Data 和 gateway，所有工作根位于 `/srv/compactfs-xfs/disk4/meta-product-netns-current-20261204`。

实际命令：

```text
TMPDIR=/srv/compactfs-xfs/disk4/meta-product-netns-current-20261204 \
COMPACTFS_META_HASHICORP_NETNS=1 \
CPFS_META_HASHICORP_PROCESS_WORK_ROOT=/srv/compactfs-xfs/disk4/meta-product-netns-current-20261204 \
CPFS_META_RESTART_BINARY=/root/compactfs/bin/compactfs \
CGO_ENABLED=0 GOWORK=off \
go test ./cmd/server -run '^TestMetaHashiCorpNetworkIsolationNetNS$' -count=1 -v
PASS 16.486s
```

覆盖：三进程 HashiCorp Meta + 三 Data 启动和初始读回；单 follower veth 隔离后多数派写入与恢复追赶；双 follower 隔离后少数派写入拒绝；旧 leader 活着时 replacement fence 拒绝 stale writer；恢复后旧 leader 重启并追赶；以及 lease 未到期时 native admission 对旧 live plan 的拒绝。测试日志中确认了 application/placement/writer-lease 水位和 baseline body 未被拒绝路径改变。

这是同一宿主的真实 product ELF、TCP 和 Linux netns/veth 证据，测试结束后自有 namespace/进程/端口清理。它不能证明跨物理机、交换机故障、物理掉电、正式性能或默认生产 engine 切换。
