# Current-head Auth target-stop RPC netns rerun (2026-12-06)

The current source commit is `fb8a9d1b` (`test(auth): exercise authenticated
target stop lifecycle`). The opt-in gate used three real AuthServer subprocesses
in owned Linux namespaces joined by veths, with all roots below
`/srv/compactfs-xfs/disk4`; `/data1`, user services and the other worktree were
untouched.

```text
COMPACTFS_AUTH_HASHICORP_NETNS=1 \
CPFS_AUTH_HASHICORP_NETNS_WORK_ROOT=/srv/compactfs-xfs/disk4 \
CGO_ENABLED=0 GOWORK=off go test ./cmd/auth \
  -run '^TestAuthHashiCorpNetworkIsolationNetNS$' -count=1 -timeout=8m
PASS 5.594s

COMPACTFS_AUTH_HASHICORP_NETNS=1 \
CPFS_AUTH_HASHICORP_NETNS_WORK_ROOT=/srv/compactfs-xfs/disk4 \
CGO_ENABLED=1 GOWORK=off go test -race ./cmd/auth \
  -run '^TestAuthHashiCorpNetworkIsolationNetNS$' -count=1 -timeout=8m
PASS 8.014s
```

After the majority-loss, replacement and stale-writer checks, the test builds
and publishes a strict target-stop intent for the selected member, sends
`authority.hashicorp.target.stop` through the authenticated admin RPC route,
validates the versioned `accepted` response, and observes that the target
subprocess returns through `RunWithHashiCorpTargetStop`. The helper waits on both
its control pipe and Run completion, so accepted cancellation cannot be hidden
by an unconditional stdin wait.

This is same-host network-isolation and local process-lifecycle evidence only.
It does not prove a post-stop completion marker, inventory/readback, Authority
operation hold or quarantine, serving authorization, cross-physical-host
transport, physical power loss, or formal performance qualification.
