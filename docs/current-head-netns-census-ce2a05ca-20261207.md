# Current HEAD network census evidence (2026-12-07)

The final source commit is `ce2a05cafb86dc90c281604c000149e626a5778e`.
The pure-Go product ELF used by the process gates was rebuilt from that tree:

```text
sha256 98f69dfde6c6c836519008c2c2768fd07ef6bea584f309c19ebead478955acda
path   /root/compactfs/bin/compactfs
```

All roots were created below `/srv/compactfs-xfs/disk4`; no `/data1` path was
used. The six normal/race gates below ran with the census helpers enabled and
passed:

```text
COMPACTFS_META_HASHICORP_NETNS=1 CPFS_META_RESTART_BINARY=/root/compactfs/bin/compactfs CPFS_META_HASHICORP_PROCESS_WORK_ROOT=/srv/compactfs-xfs/disk4 CGO_ENABLED=0 GOWORK=off go test ./cmd/server -run '^TestMetaHashiCorpNetworkIsolationNetNS$' -count=1 -v  PASS 20.239s
COMPACTFS_META_HASHICORP_IPTABLES_NETNS=1 CPFS_META_RESTART_BINARY=/root/compactfs/bin/compactfs CPFS_META_HASHICORP_PROCESS_WORK_ROOT=/srv/compactfs-xfs/disk4 CGO_ENABLED=0 GOWORK=off go test ./cmd/server -run '^TestMetaHashiCorpIptablesNetworkIsolationNetNS$' -count=1 -v  PASS 26.930s
COMPACTFS_AUTH_HASHICORP_PRODUCT_NETNS=1 CPFS_AUTH_HASHICORP_NETNS_BINARY=/root/compactfs/bin/compactfs CPFS_AUTH_HASHICORP_NETNS_WORK_ROOT=/srv/compactfs-xfs/disk4 CGO_ENABLED=0 GOWORK=off go test ./cmd/auth -run '^TestAuthHashiCorpNetworkIsolationProductNetNS$' -count=1 -v  PASS 6.313s
COMPACTFS_META_HASHICORP_NETNS=1 CPFS_META_RESTART_BINARY=/root/compactfs/bin/compactfs CPFS_META_HASHICORP_PROCESS_WORK_ROOT=/srv/compactfs-xfs/disk4 CGO_ENABLED=1 GOWORK=off go test -race ./cmd/server -run '^TestMetaHashiCorpNetworkIsolationNetNS$' -count=1 -v  PASS 26.963s
COMPACTFS_META_HASHICORP_IPTABLES_NETNS=1 CPFS_META_RESTART_BINARY=/root/compactfs/bin/compactfs CPFS_META_HASHICORP_PROCESS_WORK_ROOT=/srv/compactfs-xfs/disk4 CGO_ENABLED=1 GOWORK=off go test -race ./cmd/server -run '^TestMetaHashiCorpIptablesNetworkIsolationNetNS$' -count=1 -v  PASS 9.179s
COMPACTFS_AUTH_HASHICORP_PRODUCT_NETNS=1 CPFS_AUTH_HASHICORP_NETNS_BINARY=/root/compactfs/bin/compactfs CPFS_AUTH_HASHICORP_NETNS_WORK_ROOT=/srv/compactfs-xfs/disk4 CGO_ENABLED=1 GOWORK=off go test -race ./cmd/auth -run '^TestAuthHashiCorpNetworkIsolationProductNetNS$' -count=1 -v  PASS 9.290s
```

The normal and race commands were launched as independent disk4-isolated
jobs, so these wall times are gate durations rather than a performance result.
Coverage remains same-host Linux: Meta HashiCorp veth and Raft-port iptables
isolation, stale-writer fencing, restart/catch-up and target-stop inventory;
Auth product HashiCorp veth isolation, majority loss, stale-write rejection,
restart and target-stop inventory. The census records excluded old members and
valid HTTP 503 not-ready JSON separately from transport-unreachable members.

An earlier iptables run correctly exposed that the old member's HTTP endpoint
can remain reachable while its Raft port is dropped; that member is now
explicitly excluded from replacement quorum census and the passing runs above
were repeated after the fix. No cross-host, power-loss, complete
started-rollback lifecycle, or formal performance qualification follows.
