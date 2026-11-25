# Current HashiCorp netns/veth majority gate (2026-11-26)

当前 HEAD `48992ca` 的两个 opt-in Linux namespace gate 已重新实测，使用最终纯 Go
binary `bin/compactfs`（SHA-256
`32e4c18702b26e7fd8aac1a60e839514cbab8a1c650657452f87d23a076407b4`），临时目录只在
`/srv/compactfs-xfs/disk4`，没有触碰 `/data1`。

- `COMPACTFS_AUTHORITY_NETNS=1 CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/authority -run '^TestAuthorityHashiCorpNetNSMajorityIsolation$' -count=1 -v`：PASS，1.456s。
- `COMPACTFS_META_HASHICORP_NETNS=1 CPFS_META_RESTART_BINARY=/root/compactfs/bin/compactfs CPFS_META_HASHICORP_PROCESS_WORK_ROOT=/srv/compactfs-xfs/disk4 CGO_ENABLED=0 GOWORK=off go test ./cmd/server -run '^TestMetaHashiCorpNetworkIsolationNetNS$' -count=1 -v`：PASS，11.991s。
- Authority 同一 gate 的 `CGO_ENABLED=1 GOWORK=off go test -race`：PASS，2.671s。
- Product 同一 gate 的 `CGO_ENABLED=1 GOWORK=off go test -race`：PASS，13.112s；该命令的
  测试 harness/控制面使用 race，`CPFS_META_RESTART_BINARY` 仍是上面已构建的纯 Go
  product binary，因此不把它写成 spawned product binary 的 race 资格。

Authority gate 覆盖单 follower 隔离时多数派提交、双 follower 隔离时拒绝确认、旧
leader 隔离后的替代选主与落后成员追赶。Product gate 使用三个真实 Meta 和三个
真实 RF3 Data 进程，覆盖同样的 veth 故障、文件读写、旧 leader 重开及 committed
tail 追赶。测试自有 namespace、bridge、进程和 disk4 临时根均已清理；`ip netns
list` 没有遗留测试 namespace，宿主已有的 `vmbr83`/`virbr0` 未触碰。

这是同一宿主机 Linux 内核的真实 veth/namespace 多进程证据。它不证明跨物理机交换
机故障、整机掉电、native/WAL target-state 迁移或生产切换资格；HashiCorp 生产默认
仍未切换。

## Data catalog rerun at `6b5fe12`

Data inventory group commit changed the Data process, so the product gate was
rerun from clean source HEAD `6b5fe12` with the same disk4 isolation and
`bin/compactfs` SHA-256
`7d9b40509a674d07b2f62f34dc9935fdbe9170b4c8a707194f9d27cee856edf4`:

```text
COMPACTFS_META_HASHICORP_NETNS=1 CPFS_META_RESTART_BINARY=/root/compactfs/bin/compactfs \
CPFS_META_HASHICORP_PROCESS_WORK_ROOT=/srv/compactfs-xfs/disk4 \
CGO_ENABLED=0 GOWORK=off go test ./cmd/server \
  -run '^TestMetaHashiCorpNetworkIsolationNetNS$' -count=1 -v
```

The product gate passed in 13.766 s. Three Meta and three RF3 Data processes
again covered majority commit, minority rejection, replacement election, old
leader restart, and committed-tail catch-up. The owned namespaces, process
state, and disk4 temporary root were clean after the run; this rerun remains
same-host Linux evidence and does not change the cross-physical-host, power-loss,
native/WAL, or production qualification boundary.
