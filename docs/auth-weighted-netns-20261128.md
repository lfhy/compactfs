# Weighted AuthServer netns/veth gate (2026-11-28)

`TestAuthWeightedNetworkIsolationNetNS` adds the missing real-network gate for
the default weighted AuthServer. Three independent AuthServer processes run in
owned Linux network namespaces connected by a private bridge and veth pair.
The test drives the public Auth HTTP control path and verifies:

- a single isolated follower does not prevent a majority commit;
- both followers isolated from the leader make the old leader inactive and
  reject a namespace mutation;
- the remaining voters elect a replacement after the old leader is killed;
- the killed member restarts and catches up the committed status and catalog.

The test is opt-in and uses only an owned directory under
`/srv/compactfs-xfs/disk4`:

```bash
CGO_ENABLED=0 GOWORK=off \
  COMPACTFS_AUTH_WEIGHTED_NETNS=1 \
  CPFS_AUTH_WEIGHTED_NETNS_WORK_ROOT=/srv/compactfs-xfs/disk4 \
  go test ./cmd/auth -run '^TestAuthWeightedNetworkIsolationNetNS$' -count=1 -timeout=8m

CGO_ENABLED=1 GOWORK=off \
  COMPACTFS_AUTH_WEIGHTED_NETNS=1 \
  CPFS_AUTH_WEIGHTED_NETNS_WORK_ROOT=/srv/compactfs-xfs/disk4 \
  go test -race ./cmd/auth -run '^TestAuthWeightedNetworkIsolationNetNS$' -count=1 -timeout=8m
```

On the clean working tree used for this change, the normal run completed in
2.861s and the race run in 3.862s. Owned namespaces and test roots were
removed after both successful runs. The race binary is the product subprocess
spawned by the test, so the result covers the weighted AuthServer process
under the race instrumented executable.

This is same-host Linux network evidence only. It does not qualify
cross-physical-host networking, shared-block fencing, physical power loss,
the HashiCorp engine, offline weighted-to-HashiCorp WAL/native conversion, or
formal throughput. The test does not alter the weighted quorum, lease/fencing,
WAL, Sync, Apply, or volume format.
