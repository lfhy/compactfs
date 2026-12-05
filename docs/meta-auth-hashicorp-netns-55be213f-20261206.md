# Meta/Auth HashiCorp product netns regression at `55be213f`

Current HEAD was rerun with the existing Linux namespace/veth product gates.
All workload roots were isolated under `/srv/compactfs-xfs/disk4`; no `/data1`
path was used.

```text
COMPACTFS_META_HASHICORP_NETNS=1 CPFS_META_RESTART_BINARY=/root/compactfs/bin/compactfs CPFS_META_HASHICORP_PROCESS_WORK_ROOT=/srv/compactfs-xfs/disk4 CGO_ENABLED=0 GOWORK=off go test ./cmd/server -run '^TestMetaHashiCorpNetworkIsolationNetNS$' -count=1
ok   github.com/lfhy/compactfs/cmd/server  15.858s

COMPACTFS_META_HASHICORP_NETNS=1 CPFS_META_RESTART_BINARY=/root/compactfs/bin/compactfs CPFS_META_HASHICORP_PROCESS_WORK_ROOT=/srv/compactfs-xfs/disk4 CGO_ENABLED=1 GOWORK=off go test -race ./cmd/server -run '^TestMetaHashiCorpNetworkIsolationNetNS$' -count=1
ok   github.com/lfhy/compactfs/cmd/server  17.520s

COMPACTFS_AUTH_HASHICORP_NETNS=1 CPFS_AUTH_HASHICORP_NETNS_WORK_ROOT=/srv/compactfs-xfs/disk4 CGO_ENABLED=0 GOWORK=off go test ./cmd/auth -run '^TestAuthHashiCorpNetworkIsolationNetNS$' -count=1
ok   github.com/lfhy/compactfs/cmd/auth  3.878s

COMPACTFS_AUTH_HASHICORP_NETNS=1 CPFS_AUTH_HASHICORP_NETNS_WORK_ROOT=/srv/compactfs-xfs/disk4 CGO_ENABLED=1 GOWORK=off go test -race ./cmd/auth -run '^TestAuthHashiCorpNetworkIsolationNetNS$' -count=1
ok   github.com/lfhy/compactfs/cmd/auth  5.181s
```

These are same-host Linux network-isolation, replacement, stale-writer and
recovery tests. They do not prove cross-physical-host behavior, power-loss
recovery, operator drain/fence, production engine migration, or formal
performance.
