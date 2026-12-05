# Current HEAD network isolation evidence (2026-12-06)

This record binds the real Linux namespace/veth and product iptables gates to
commit `ac0e1e8d245eb4a4251fec9a5b204b0a3ecb791d`. The host was Linux
`6.12.0-211.73.1.el10_2.x86_64`, Go `go1.26.0 linux/amd64`, iproute2
`6.17.0`, and iptables `1.8.11 (nf_tables)`. Every run used `GOWORK=off`;
normal runs used `CGO_ENABLED=0` and race runs used `CGO_ENABLED=1`.

The Authority gate ran three real mTLS HashiCorp Authority processes in owned
network namespaces and veths. It covered a single-follower partition, loss of
the majority, replacement leader, stale old-leader rejection, convergence, and
the replicated migration fence surviving leader termination:

```text
CGO_ENABLED=0 GOWORK=off COMPACTFS_AUTHORITY_NETNS=1 \
  go test ./fs/cluster/authority -run 'TestAuthorityHashiCorpNetNS(MajorityIsolation|MigrationFenceLeaderKill|ReadAdmissionBeforeLeaseExpiry)$' \
  -count=1 -timeout=6m       PASS 16.877s
CGO_ENABLED=1 GOWORK=off COMPACTFS_AUTHORITY_NETNS=1 \
  go test -race ./fs/cluster/authority -run 'TestAuthorityHashiCorpNetNS(MajorityIsolation|MigrationFenceLeaderKill|ReadAdmissionBeforeLeaseExpiry)$' \
  -count=1 -timeout=8m       PASS 19.702s
```

The Meta product gate ran the built `/root/compactfs/bin/compactfs` in three
owned namespaces. It applied namespace-local iptables DROP rules only to the
HashiCorp Raft ports while HTTP remained reachable, then checked majority
commit, no-majority refusal, replacement, stale leader rejection, and
readback:

```text
CGO_ENABLED=0 GOWORK=off COMPACTFS_META_HASHICORP_IPTABLES_NETNS=1 \
  CPFS_META_RESTART_BINARY=/root/compactfs/bin/compactfs \
  go test ./cmd/server -run '^TestMetaHashiCorpIptablesNetworkIsolationNetNS$' -count=1 -timeout=8m       PASS 8.480s
CGO_ENABLED=1 GOWORK=off COMPACTFS_META_HASHICORP_IPTABLES_NETNS=1 \
  CPFS_META_RESTART_BINARY=/root/compactfs/bin/compactfs \
  go test -race ./cmd/server -run '^TestMetaHashiCorpIptablesNetworkIsolationNetNS$' -count=1 -timeout=10m      PASS 9.886s
```

The Auth product gate ran three real `AuthServer` processes in owned
namespaces and veths with the same majority-loss, replacement, stale-writer,
and recovery checks:

```text
CGO_ENABLED=0 GOWORK=off COMPACTFS_AUTH_HASHICORP_NETNS=1 \
  go test ./cmd/auth -run '^TestAuthHashiCorpNetworkIsolationNetNS$' -count=1 -timeout=8m       PASS 4.011s
CGO_ENABLED=1 GOWORK=off COMPACTFS_AUTH_HASHICORP_NETNS=1 \
  go test -race ./cmd/auth -run '^TestAuthHashiCorpNetworkIsolationNetNS$' -count=1 -timeout=10m      PASS 6.139s
```

The weighted product comparison gates also passed on the same current binary
and isolated disk4 roots:

```text
CGO_ENABLED=0 GOWORK=off COMPACTFS_AUTH_WEIGHTED_NETNS=1 \
  go test ./cmd/auth -run '^TestAuthWeightedNetworkIsolationNetNS$' -count=1 -timeout=8m       PASS 3.472s
CGO_ENABLED=1 GOWORK=off COMPACTFS_AUTH_WEIGHTED_NETNS=1 \
  go test -race ./cmd/auth -run '^TestAuthWeightedNetworkIsolationNetNS$' -count=1 -timeout=10m      PASS 4.681s
CGO_ENABLED=0 GOWORK=off COMPACTFS_META_WEIGHTED_NETNS=1 \
  CPFS_META_RESTART_BINARY=/root/compactfs/bin/compactfs \
  go test ./cmd/server -run '^TestMetaWeightedNetworkIsolationNetNS$' -count=1 -timeout=8m       PASS 11.110s
CGO_ENABLED=1 GOWORK=off COMPACTFS_META_WEIGHTED_NETNS=1 \
  CPFS_META_RESTART_BINARY=/root/compactfs/bin/compactfs \
  go test -race ./cmd/server -run '^TestMetaWeightedNetworkIsolationNetNS$' -count=1 -timeout=10m      PASS 12.535s
```

All temporary roots were created below `/srv/compactfs-xfs/disk4`; no
`/data1` path, user service, or other worktree was used. This is real
same-host Linux network-isolation and process evidence. It does not prove
cross-physical-host behavior, physical power loss, the production
weighted-to-HashiCorp WAL/native conversion, owner drain, target Stop/Wait,
or formal end-to-end performance qualification.
