# Current Meta/Auth HashiCorp netns/veth gate（dac78fe，2026-11-26）

当前 HEAD `dac78fe` 在 disk4 隔离根复跑了产品层 Linux netns/veth 门禁，没有触碰 `/data1`：

```text
TMPDIR=/srv/compactfs-xfs/disk4/cpfs-netns-auth-dac78fe \
CPFS_AUTH_HASHICORP_NETNS=1 \
CPFS_AUTH_HASHICORP_NETNS_WORK_ROOT=/srv/compactfs-xfs/disk4/cpfs-netns-auth-dac78fe \
CGO_ENABLED=0 GOWORK=off go test ./cmd/auth \
  -run '^TestAuthHashiCorpNetworkIsolationNetNS$' -count=1 -timeout=10m
PASS 6.704s

TMPDIR=/srv/compactfs-xfs/disk4/cpfs-netns-meta-dac78fe \
CPFS_META_HASHICORP_NETNS=1 \
CPFS_META_RESTART_BINARY=/root/compactfs/bin/compactfs \
CPFS_META_HASHICORP_PROCESS_WORK_ROOT=/srv/compactfs-xfs/disk4/cpfs-netns-meta-dac78fe \
CGO_ENABLED=0 GOWORK=off go test ./cmd/server \
  -run '^TestMetaHashiCorpNetworkIsolationNetNS$' -count=1 -timeout=10m
PASS 10.086s
```

对应 `CGO_ENABLED=1 GOWORK=off go test -race` harness 也通过：Auth 6.766s、Meta 11.358s；Meta 测试启动的 product binary 仍是已构建的纯 Go `bin/compactfs`，因此不把 spawned product binary 写成 race 资格。所有测试自有 namespace、bridge、process 和 disk4 临时目录均已清理。

Auth 与 Meta gate 覆盖真实 veth 下线时的 follower 隔离、多数派继续提交、双 follower 丢多数派拒写、替代选主、旧 leader/state 重开和 committed tail 追赶。这是同一宿主 Linux 内核的真实多进程网络证据，不证明跨物理机交换机/防火墙故障、整机掉电、native/WAL target-state 迁移或生产 HashiCorp 默认切换；operator stop/fence/start/confirm/rollback 仍需单独绑定。
