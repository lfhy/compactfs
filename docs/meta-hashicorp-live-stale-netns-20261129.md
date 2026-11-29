# Meta HashiCorp live stale-writer netns gate (2026-11-29)

`TestMetaHashiCorpNetworkIsolationNetNS` now keeps the isolated old Meta
leader process alive through replacement. The remaining two real Meta
processes elect a new leader and commit the replacement writer state. After
the old leader's veth is restored, the first authenticated direct
`CreateData` sent to its endpoint must fail with an admission/transport error;
the old service must not return a file or advance `Last`, `Committed`, or
`Applied` beyond the replacement cut. The test then waits for the old process
to catch up and performs the existing SIGKILL/restart readback check.

The new assertion covers the product Meta HTTP/Raft path and RF3 Data rather
than only the Authority control fixture. It does not cache a quorum result or
weaken Lease, fencing, Sync, or RF3 confirmation boundaries.

Validation used an already built pure-Go product binary and private work roots
under `/srv/compactfs-xfs/disk4`:

```text
TMPDIR=/srv/compactfs-xfs/disk4/cpfs-meta-live-stale-test-tmp \
COMPACTFS_META_HASHICORP_NETNS=1 \
CPFS_META_RESTART_BINARY=/root/compactfs/bin/compactfs \
CPFS_META_HASHICORP_NETNS_WORK_ROOT=/srv/compactfs-xfs/disk4 \
CGO_ENABLED=0 GOWORK=off go test ./cmd/server \
  -run '^TestMetaHashiCorpNetworkIsolationNetNS$' -count=1 -v
```

The normal run passed in 14.69 s. The harness race run also passed in 16.88 s:

```text
TMPDIR=/srv/compactfs-xfs/disk4/cpfs-meta-live-stale-test-tmp \
COMPACTFS_META_HASHICORP_NETNS=1 \
CPFS_META_RESTART_BINARY=/root/compactfs/bin/compactfs \
CPFS_META_HASHICORP_NETNS_WORK_ROOT=/srv/compactfs-xfs/disk4 \
CGO_ENABLED=1 GOWORK=off go test -race ./cmd/server \
  -run '^TestMetaHashiCorpNetworkIsolationNetNS$' -count=1 -v
```

The race invocation instruments the Go test harness; the spawned product
binary remained the pure-Go binary supplied by `CPFS_META_RESTART_BINARY`.
Namespaces, bridge, veths, processes and temporary state were owned by the
fixture and cleaned up. This is same-host Linux veth evidence only. It does
not qualify cross-physical-host networking, asymmetric switch faults,
operator drain/fence, weighted WAL/native conversion, or physical power-loss
recovery.
