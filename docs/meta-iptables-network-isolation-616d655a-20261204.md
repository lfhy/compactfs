# Meta HashiCorp iptables/netns majority isolation at `616d655a` (2026-12-04)

当前 HEAD `616d655abe5873ad5775d30ff5c751292ed82dae` 重新运行了真实产品门禁 `TestMetaHashiCorpIptablesNetworkIsolationNetNS`。每次运行在三个 Linux network namespace 中启动三 Meta HashiCorp 进程和三 Data 进程，iptables 只丢弃测试拥有的 HashiCorp Raft 端口，HTTP/诊断端口保持可达。运行根和保留日志均在 `/srv/compactfs-xfs/disk4`；没有访问 `/data1`。

使用的产品 ELF 是 `/root/compactfs/bin/compactfs`，SHA-256 为 `85a05f83339aa478cd1069751b6a1189b92ad8ddf5faa9a1724f75c9b9e6d68d`。两次保留根如下：

- normal：`/srv/compactfs-xfs/disk4/compactfs-hashicorp-netns-2436982299`，测试体 8.07 秒，包结果 8.073 秒。
- race：`/srv/compactfs-xfs/disk4/compactfs-hashicorp-netns-163751683`，测试体 9.20 秒，包结果 10.234 秒。

命令分别为：

```bash
env CGO_ENABLED=0 GOWORK=off TMPDIR=/srv/compactfs-xfs/disk4/cpfs-netns-go-tmp \
  COMPACTFS_META_HASHICORP_IPTABLES_NETNS=1 \
  CPFS_META_HASHICORP_IPTABLES_NETNS_KEEP=1 \
  CPFS_META_RESTART_BINARY=/root/compactfs/bin/compactfs \
  CPFS_META_HASHICORP_PROCESS_WORK_ROOT=/srv/compactfs-xfs/disk4 \
  go test ./cmd/server -run '^TestMetaHashiCorpIptablesNetworkIsolationNetNS$' -count=1 -v

env CGO_ENABLED=1 GOWORK=off TMPDIR=/srv/compactfs-xfs/disk4/cpfs-netns-go-tmp \
  COMPACTFS_META_HASHICORP_IPTABLES_NETNS=1 \
  CPFS_META_HASHICORP_IPTABLES_NETNS_KEEP=1 \
  CPFS_META_RESTART_BINARY=/root/compactfs/bin/compactfs \
  CPFS_META_HASHICORP_PROCESS_WORK_ROOT=/srv/compactfs-xfs/disk4 \
  go test -race ./cmd/server -run '^TestMetaHashiCorpIptablesNetworkIsolationNetNS$' -count=1 -v
```

两次均通过：单 follower、双 follower 多数派丢失、旧 leader 端口隔离、少数派拒写、旧 writer fencing、恢复后替代 leader 提交、旧进程恢复后的 stale mutation 拒绝，以及最终 `Last=Committed=Applied=50` 收敛。保留根内的每个 `meta-*.log`、`data-*.log` 和 `init.*.log` 的 SHA-256 见对应 JSON 工件记录。

这是同一宿主机上的 namespace/iptables 多进程证据，只证明受控多数派丢失与恢复窗口的 fail-closed 行为；不证明跨物理机、物理掉电、完整 operator drain/fence、默认 engine 切换或正式性能资格。
