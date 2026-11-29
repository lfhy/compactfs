# Current Meta/Auth HashiCorp product netns evidence (2026-11-29)

This record binds the product-level HashiCorp network-isolation gates to the
tree based on `11daf32c` with the corrective patch restoring the ordinary multi-member
`raft:<GroupID>` PeerNodeID fallback. The fallback is valid because the static
member `NodeID` is the Raft identity; a target manifest, when present, still
binds the migration identity.

The Auth product gate passed with a live stale leader and replacement quorum:

| command | result | private root |
| --- | --- | --- |
| `CGO_ENABLED=0 GOWORK=off go test ./cmd/auth -run '^TestAuthHashiCorpNetworkIsolationNetNS$' -count=1 -v` | PASS, 4.28 s | `/srv/compactfs-xfs/disk4/cpfs-auth-hashicorp-netns-2066468100` |
| `CGO_ENABLED=1 GOWORK=off go test -race ./cmd/auth -run '^TestAuthHashiCorpNetworkIsolationNetNS$' -count=1 -v` | PASS, 4.92 s | `/srv/compactfs-xfs/disk4/cpfs-auth-hashicorp-netns-1069317960` |

The Meta product gate passed with the same live stale-leader check and restart
readback:

| command | result | private root |
| --- | --- | --- |
| `CGO_ENABLED=0 GOWORK=off go test ./cmd/server -run '^TestMetaHashiCorpNetworkIsolationNetNS$' -count=1 -v` | PASS, 15.79 s | `/srv/compactfs-xfs/disk4/cpfs-meta-netns-917ee031-fixed-1795962238` |
| `CGO_ENABLED=1 GOWORK=off go test -race ./cmd/server -run '^TestMetaHashiCorpNetworkIsolationNetNS$' -count=1 -v` | PASS, 17.14 s | `/srv/compactfs-xfs/disk4/cpfs-meta-netns-917ee031-fixed-race-1795962304` |

Each run used isolated disk4 roots and removed its owned namespaces, veths and
processes. The tests cover majority commit, no-majority rejection, replacement
election, stale first-write rejection before catch-up, and readback after
restart. They are same-host Linux evidence only; they do not qualify
cross-physical-host networking, physical power loss, operator drain/fence,
weighted WAL/native conversion, or the formal write-performance target.

During the earlier over-strict missing-manifest guard, the Auth product gate
failed to elect a leader after 45.57 s. The retained diagnostic root is
`/srv/compactfs-xfs/disk4/compactfs-auth-hashicorp-netns-253813881`; that failed
attempt is recorded rather than counted as evidence. Removing the guard and
testing the ordinary multi-member fallback restored the gate.
