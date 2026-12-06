# Current-head Meta/Auth network isolation rerun (2026-12-06)

The current source commit is `3bb94f5c` (the Auth netns helper now exercises
the product target-stop lifecycle bridge) and
the Meta product ELF used by the test is SHA-256
`efc7ed9754437cb95e9f1a41edd10388bf55bfa1c8c73ba69d4770006d6589b4`.
Both runs used only owned Linux namespaces/veths and isolated roots below
`/srv/compactfs-xfs/disk4`; `/data1`, user services and the other worktree were
untouched.

```text
COMPACTFS_AUTH_HASHICORP_NETNS=1 \
CPFS_AUTH_HASHICORP_NETNS_WORK_ROOT=/srv/compactfs-xfs/disk4 \
CGO_ENABLED=0 GOWORK=off go test ./cmd/auth \
  -run '^TestAuthHashiCorpNetworkIsolationNetNS$' -count=1 -timeout=6m
PASS 4.173s

COMPACTFS_AUTH_HASHICORP_NETNS=1 \
CPFS_AUTH_HASHICORP_NETNS_WORK_ROOT=/srv/compactfs-xfs/disk4 \
CGO_ENABLED=1 GOWORK=off go test -race ./cmd/auth \
  -run '^TestAuthHashiCorpNetworkIsolationNetNS$' -count=1 -timeout=8m
PASS 6.568s

COMPACTFS_META_HASHICORP_NETNS=1 \
CPFS_META_RESTART_BINARY=/root/compactfs/bin/compactfs \
CPFS_META_HASHICORP_PROCESS_WORK_ROOT=/srv/compactfs-xfs/disk4 \
CGO_ENABLED=0 GOWORK=off go test ./cmd/server \
  -run '^TestMetaHashiCorpNetworkIsolationNetNS$' -count=1 -timeout=6m
PASS 16.029s

COMPACTFS_META_HASHICORP_NETNS=1 \
CPFS_META_RESTART_BINARY=/root/compactfs/bin/compactfs \
CPFS_META_HASHICORP_PROCESS_WORK_ROOT=/srv/compactfs-xfs/disk4 \
CGO_ENABLED=1 GOWORK=off go test -race ./cmd/server \
  -run '^TestMetaHashiCorpNetworkIsolationNetNS$' -count=1 -timeout=8m
PASS 11.382s
```

The gates cover real three-process majority-loss, replacement and stale-writer
behavior for the Meta/Auth product paths. The Auth helper also runs its
`AuthServer` through the bounded callback-to-Run cancellation bridge, but the
gate does not send an authenticated target-stop request. They are same-host network-isolation
evidence only; they do not qualify cross-physical-host traffic, physical
power loss, the weighted-to-HashiCorp WAL/native conversion, operator
drain/fence, target-stop completion or formal end-to-end performance.
