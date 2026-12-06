# Current-head Meta target-stop RPC netns rerun (2026-12-06)

The current source commit is `671469b2` (`test(server): exercise authenticated
target stop lifecycle`). The opt-in gate used three real Meta product
processes in owned Linux namespaces joined by veths, with isolated roots below
`/srv/compactfs-xfs/disk4`; `/data1`, user services and the other worktree were
untouched.

```text
COMPACTFS_META_HASHICORP_NETNS=1 \
CPFS_META_RESTART_BINARY=/root/compactfs/bin/compactfs \
CPFS_META_HASHICORP_PROCESS_WORK_ROOT=/srv/compactfs-xfs/disk4 \
CGO_ENABLED=0 GOWORK=off go test ./cmd/server \
  -run '^TestMetaHashiCorpNetworkIsolationNetNS$' -count=1 -timeout=8m
PASS 19.868s

COMPACTFS_META_HASHICORP_NETNS=1 \
CPFS_META_RESTART_BINARY=/root/compactfs/bin/compactfs \
CPFS_META_HASHICORP_PROCESS_WORK_ROOT=/srv/compactfs-xfs/disk4 \
CGO_ENABLED=1 GOWORK=off go test -race ./cmd/server \
  -run '^TestMetaHashiCorpNetworkIsolationNetNS$' -count=1 -timeout=8m
PASS 17.264s
```

After the majority-loss, replacement, stale-writer and restart checks, the test
builds and publishes a strict target-stop intent for the selected Meta member,
sends `authority.hashicorp.target.stop` through the authenticated admin RPC
route, validates the versioned `accepted` response, and observes that the
product process returns through `RunWithHashiCorpTargetStop`.

This is same-host network-isolation and local process-lifecycle evidence only.
It does not prove a post-stop completion marker, inventory/readback, Authority
operation hold or quarantine, serving authorization, cross-physical-host
transport, physical power loss, or formal performance qualification.
