# Current Meta/Auth HashiCorp netns/veth gate (`8bddbdf`, 2026-11-26)

The current HEAD was rebuilt with `CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/compactfs .` and rerun in owned Linux network namespaces under disk4. The tests used only their own bridge, veth devices, namespaces, processes, and temporary roots; `/data1` was not touched.

```text
TMPDIR=/srv/compactfs-xfs/disk4/cpfs-netns-auth-8bddbdf \
COMPACTFS_AUTH_HASHICORP_NETNS=1 \
CPFS_AUTH_HASHICORP_NETNS_WORK_ROOT=/srv/compactfs-xfs/disk4/cpfs-netns-auth-8bddbdf \
CGO_ENABLED=0 GOWORK=off go test ./cmd/auth \
  -run '^TestAuthHashiCorpNetworkIsolationNetNS$' -count=1 -timeout=10m
PASS 5.937s

TMPDIR=/srv/compactfs-xfs/disk4/cpfs-netns-meta-8bddbdf \
COMPACTFS_META_HASHICORP_NETNS=1 \
CPFS_META_RESTART_BINARY=/root/compactfs/bin/compactfs \
CPFS_META_HASHICORP_PROCESS_WORK_ROOT=/srv/compactfs-xfs/disk4/cpfs-netns-meta-8bddbdf \
CGO_ENABLED=0 GOWORK=off go test ./cmd/server \
  -run '^TestMetaHashiCorpNetworkIsolationNetNS$' -count=1 -timeout=10m
PASS 13.080s

TMPDIR=/srv/compactfs-xfs/disk4/cpfs-netns-auth-8bddbdf-race \
COMPACTFS_AUTH_HASHICORP_NETNS=1 \
CPFS_AUTH_HASHICORP_NETNS_WORK_ROOT=/srv/compactfs-xfs/disk4/cpfs-netns-auth-8bddbdf-race \
CGO_ENABLED=1 GOWORK=off go test -race ./cmd/auth \
  -run '^TestAuthHashiCorpNetworkIsolationNetNS$' -count=1 -timeout=10m
PASS 7.625s

TMPDIR=/srv/compactfs-xfs/disk4/cpfs-netns-meta-8bddbdf-race \
COMPACTFS_META_HASHICORP_NETNS=1 \
CPFS_META_RESTART_BINARY=/root/compactfs/bin/compactfs \
CPFS_META_HASHICORP_PROCESS_WORK_ROOT=/srv/compactfs-xfs/disk4/cpfs-netns-meta-8bddbdf-race \
CGO_ENABLED=1 GOWORK=off go test -race ./cmd/server \
  -run '^TestMetaHashiCorpNetworkIsolationNetNS$' -count=1 -timeout=10m
PASS 10.970s
```

The Auth and Meta gates cover a live follower veth outage with majority progress, loss of both followers with mutation rejection, replacement leadership, and old-state restart/catch-up. The Meta race harness launches the already-built pure-Go product binary, so it is not product-binary race qualification. These are same-host Linux multi-process network results; they do not prove cross-physical-host switches/firewalls, whole-machine power loss, native/WAL migration, or a production HashiCorp cutover.
