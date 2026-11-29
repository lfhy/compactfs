# Auth HashiCorp live stale-writer netns gate (2026-11-29)

`TestAuthHashiCorpNetworkIsolationNetNS` now keeps the isolated old Auth
leader process alive while the other two HashiCorp voters elect a replacement
and commit a namespace mutation. After restoring the old leader's veth, the
first authenticated `CreateNamespace` against its endpoint must fail; its
`Last`, `Committed`, and `Applied` watermarks must not pass the replacement
cut. The old process then catches up, is restarted, and the existing catalog
readback remains required.

The normal opt-in run passed in 4.25 s and the race harness run passed in
5.55 s. Both use private roots under `/srv/compactfs-xfs/disk4`; the spawned
Auth product binary is the pure-Go test binary supplied by `go test`, and the
race run instruments the harness. Owned namespaces, veths, processes and
state are cleaned up.

```text
mkdir -p /srv/compactfs-xfs/disk4/cpfs-auth-live-stale-20261129
TMPDIR=/srv/compactfs-xfs/disk4/cpfs-auth-live-stale-20261129 \
COMPACTFS_AUTH_HASHICORP_NETNS=1 \
CPFS_AUTH_HASHICORP_NETNS_WORK_ROOT=/srv/compactfs-xfs/disk4 \
CGO_ENABLED=0 GOWORK=off go test ./cmd/auth \
  -run '^TestAuthHashiCorpNetworkIsolationNetNS$' -count=1 -v

mkdir -p /srv/compactfs-xfs/disk4/cpfs-auth-live-stale-race-20261129
TMPDIR=/srv/compactfs-xfs/disk4/cpfs-auth-live-stale-race-20261129 \
COMPACTFS_AUTH_HASHICORP_NETNS=1 \
CPFS_AUTH_HASHICORP_NETNS_WORK_ROOT=/srv/compactfs-xfs/disk4 \
CGO_ENABLED=1 GOWORK=off go test -race ./cmd/auth \
  -run '^TestAuthHashiCorpNetworkIsolationNetNS$' -count=1 -v
```

This is same-host Linux veth evidence only. It does not qualify
cross-physical-host networking, asymmetric switch faults, operator
drain/fence, weighted WAL/native conversion, or physical power-loss recovery.
