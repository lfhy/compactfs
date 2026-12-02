# HashiCorp Meta iptables/netns majority-loss gate at 2225bbc2 (2026-12-02)

The current product binary at `2225bbc2` was exercised by
`TestMetaHashiCorpIptablesNetworkIsolationNetNS` in `cmd/server`. The test
starts the same `compactfs` binary as three owned Meta processes in separate
Linux network namespaces with veth links, three RF3 Data processes and the
product gateway. It installs owned iptables chains that drop only the
HashiCorp Raft TCP ports.

The normal run exited zero in 8.593 seconds and the race-instrumented test
harness exited zero in 9.213 seconds. The product subprocess remains the pure
Go binary; the race command instruments the Go test harness (`CGO_ENABLED=1`)
while the binary supplied through `CPFS_META_RESTART_BINARY` is the clean
trimmed build (`CGO_ENABLED=0`, SHA-256
`ed2f31cc80a37eed54a15c7cda24a96c2e9a626b1daee8942064049941dfe3eb`). Raw
logs are isolated at:

- `/srv/compactfs-xfs/disk4/meta-hashi-iptables-netns-current-normal.log`, SHA-256 `40ced45805593c573f747c57f03979998c5a3c6704be0d5d1f46fdaaac9de4da`
- `/srv/compactfs-xfs/disk4/meta-hashi-iptables-netns-current-race.log`, SHA-256 `eeb14d50d69681eff1ea874c3ad9de2b88267ef16592abcd6bf44de53696b352`

The gate keeps HTTP and health reachable while isolating one follower, then
both followers, and finally the old leader. It verifies majority write
admission, refusal without a majority, replacement leadership, stale-leader
rejection and catch-up after restoring the firewall. Cleanup is owned by the
test; no `/data1` path, user service or existing mount is used.

This is real same-host Linux namespace/firewall and product-process evidence.
It does not establish cross-physical-host behavior, physical power-loss
recovery, external operator drain/fence, or HashiCorp weighted-WAL/native
conversion. The broader Authority production cutover and rollback remain
open.
