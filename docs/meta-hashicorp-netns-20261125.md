# Meta HashiCorp product netns/veth gate

The current `87de481` source and `bin/compactfs` (SHA-256
`207e35e138bae2f44a1013d1348f7a8152b71882a5ec641ebd17410f008a10cb`) were
rerun after the durable target-state rollout wiring. The Authority-only gate
passed in 1.45 seconds, and the full three-Meta/three-Data product gate passed
in 10.03 seconds with `CGO_ENABLED=0`. The product root
`/srv/compactfs-xfs/disk4/compactfs-hashicorp-netns-3854031455` and owned
namespaces/processes were removed after the run. This only revalidates the
same-host Linux network boundary; target-state migration, cross-physical-host
networking, power loss, and production cutover remain outside this evidence.

The current `7ae727a` product gate was rerun after the RPC frame-size change.
Three Meta and three Data processes passed leader election, one-follower
majority commit, two-follower minority rejection, replacement election and
same-state catch-up in 10.17 seconds. The run used the isolated disk4 product
root `/srv/compactfs-xfs/disk4/compactfs-hashicorp-netns-935275690`; the test
owned namespaces and bridge were removed afterward. This remains same-host
Linux evidence only and does not qualify cross-host networking, power loss or
production migration.

The current `07f882a` source was rerun with the Authority-only netns/veth gate
after the pprof evidence documentation change. The normal run passed in 1.441
seconds and the `CGO_ENABLED=1` race run passed in 2.502 seconds, both with an
isolated work root below `/srv/compactfs-xfs/disk4`. The test removed its owned
namespaces and bridge; the parent harness directory was empty afterward. This
is same-host Linux evidence only and does not qualify cross-host networking,
power loss, or production migration.

The current `7830a00` binary was rerun after target-manifest bootstrap-gate
integration. The Authority-only gate passed in 1.457 seconds and the full
Meta/Data product gate passed in 10.049 seconds with an isolated disk4 work
root. These are same-host Linux namespace results; the target manifest path
was not present in this network test, so no cross-host, power-loss, or
production migration qualification is inferred.

2026-11-25 added the opt-in `cmd/server` test
`TestMetaHashiCorpNetworkIsolationNetNS` (`COMPACTFS_META_HASHICORP_NETNS=1`). It
starts the real `compactfs` binary as three Meta processes in three owned Linux
network namespaces connected by a private bridge and veth pairs. The test also
starts three real Data processes and a gateway, using the bridge address for
Data advertisements so Meta can perform its health and heartbeat callbacks
from inside a namespace.

The gate uses static HashiCorp members with mutual TLS. It verifies a leader,
takes down one follower veth and commits a real file through the two-node
majority, restores the follower and waits for its applied watermark, then takes
down both follower veths and requires the former leader to lose `Active` and
reject a mutation. After restoring the links it terminates the old leader,
waits for a replacement, reopens the old leader on the same state directory,
and verifies catch-up.

The observed run used:

```bash
COMPACTFS_META_HASHICORP_NETNS=1 \
CPFS_META_RESTART_BINARY=$PWD/bin/compactfs \
CPFS_META_HASHICORP_PROCESS_WORK_ROOT=/srv/compactfs-xfs/disk4 \
CGO_ENABLED=0 GOWORK=off \
go test ./cmd/server -run '^TestMetaHashiCorpNetworkIsolationNetNS$' -count=1 -v
```

It passed in 11.79 seconds on the 2026-11-25 host. The test is skipped by the
normal suite because it requires root, `iproute2`, and Linux network namespace
support. Its evidence is still one host's kernel network stack: it does not
prove cross-physical-host routing, switch failure, host firewall behavior,
power loss, or production HashiCorp migration/rollback.

The same gate was rerun from current `b144ea2` after the weighted write
admission map-copy reduction, using the command above; it passed in 12.94
seconds. The rerun again created its own disk4 work root and left no claim
beyond the same-host namespace boundary.

The Authority-only netns gate was also rerun from `5cccb9d`:

```bash
COMPACTFS_AUTHORITY_NETNS=1 CGO_ENABLED=0 GOWORK=off \
go test ./fs/cluster/authority \
  -run '^TestAuthorityHashiCorpNetNSMajorityIsolation$' -count=1 -v
```

It passed in 1.397 seconds on the preceding clean `5cccb9d` source. A
`CGO_ENABLED=1` race run of the same gate passed in 2.516 seconds. Both tests
clean up their owned namespaces and bridge; these results remain same-host
Linux evidence only.
