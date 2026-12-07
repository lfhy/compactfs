## Auth target-stop race rerun on `62dcc73d`

After the explicit control-endpoint hardening, the current pure-Go build was
rerun against the real three-process Auth product netns fixture on disk4:

```text
COMPACTFS_AUTH_HASHICORP_PRODUCT_NETNS=1 \
  CPFS_AUTH_HASHICORP_NETNS_BINARY=/root/compactfs/bin/compactfs \
  CPFS_AUTH_HASHICORP_NETNS_WORK_ROOT=/srv/compactfs-xfs/disk4 \
  GOWORK=off CGO_ENABLED=0 go test ./cmd/auth \
  -run '^TestAuthHashiCorpNetworkIsolationProductNetNS$' -count=1 -v  PASS 6.62s
COMPACTFS_AUTH_HASHICORP_PRODUCT_NETNS=1 \
  CPFS_AUTH_HASHICORP_NETNS_BINARY=/root/compactfs/bin/compactfs \
  CPFS_AUTH_HASHICORP_NETNS_WORK_ROOT=/srv/compactfs-xfs/disk4 \
  GOWORK=off CGO_ENABLED=1 go test -race ./cmd/auth \
  -run '^TestAuthHashiCorpNetworkIsolationProductNetNS$' -count=1 -v  PASS 6.35s
```

The run covers live stale-write rejection, restart/recovery, target-owned stop
and three-member shared inventory. It is same-host product/network evidence;
the complete started-rollback owner hold, quarantine and End lifecycle,
cross-host delivery, physical power-loss recovery and formal performance are
not claimed.

## Auth target-stop race rerun on `ab3954d7`

The response-written lifecycle fix was rerun with the real Auth product ELF
and the same isolated disk4 namespace fixture. The target-stop supervisor now
waits for the local WebSocket writer's write attempt before the process closes
its listener; all three target members then complete the shared inventory
boundary:

```text
COMPACTFS_AUTH_HASHICORP_PRODUCT_NETNS=1 \
  CPFS_AUTH_HASHICORP_NETNS_BINARY=/root/compactfs/bin/compactfs \
  CPFS_AUTH_HASHICORP_NETNS_WORK_ROOT=/srv/compactfs-xfs/disk4 \
  GOWORK=off CGO_ENABLED=0 go test ./cmd/auth \
  -run '^TestAuthHashiCorpNetworkIsolationProductNetNS$' -count=1 -v  PASS 5.266s
COMPACTFS_AUTH_HASHICORP_PRODUCT_NETNS=1 \
  CPFS_AUTH_HASHICORP_NETNS_BINARY=/root/compactfs/bin/compactfs \
  CPFS_AUTH_HASHICORP_NETNS_WORK_ROOT=/srv/compactfs-xfs/disk4 \
  GOWORK=off CGO_ENABLED=1 go test -race ./cmd/auth \
  -run '^TestAuthHashiCorpNetworkIsolationProductNetNS$' -count=1 -v  PASS 5.964s
```

The earlier race EOF is retained as the reason for the fix, not counted as a
pass. This rerun proves same-host Auth process/network and local writer
lifecycle behavior only; it does not prove peer receipt, cross-host delivery,
physical power-loss recovery, or the complete started-rollback CLI.

## Incremental rerun on `a397184c`

The current HEAD reran the two Meta product network gates after the started-rollback CLI changes. Both use real product processes and `/srv/compactfs-xfs/disk4` roots:

```text
COMPACTFS_META_HASHICORP_NETNS=1 CPFS_META_RESTART_BINARY=/root/compactfs/bin/compactfs \
  CGO_ENABLED=0 GOWORK=off go test ./cmd/server \
  -run '^TestMetaHashiCorpNetworkIsolationNetNS$' -count=1 -v  PASS 19.77s
COMPACTFS_META_HASHICORP_IPTABLES_NETNS=1 CPFS_META_RESTART_BINARY=/root/compactfs/bin/compactfs \
  CGO_ENABLED=0 GOWORK=off go test ./cmd/server \
  -run '^TestMetaHashiCorpIptablesNetworkIsolationNetNS$' -count=1 -v  PASS 8.22s
COMPACTFS_META_HASHICORP_NETNS=1 CPFS_META_RESTART_BINARY=/root/compactfs/bin/compactfs \
  CGO_ENABLED=1 GOWORK=off go test -race ./cmd/server \
  -run '^TestMetaHashiCorpNetworkIsolationNetNS$' -count=1 -v  PASS 15.80s
COMPACTFS_META_HASHICORP_IPTABLES_NETNS=1 CPFS_META_RESTART_BINARY=/root/compactfs/bin/compactfs \
  CGO_ENABLED=1 GOWORK=off go test -race ./cmd/server \
  -run '^TestMetaHashiCorpIptablesNetworkIsolationNetNS$' -count=1 -v  PASS 7.99s
```

These reruns strengthen only the same-host Meta network rows. They do not qualify the started-rollback CLI lifecycle, cross-physical-host behavior, power-loss recovery, weighted-to-HashiCorp WAL/native conversion or formal end-to-end performance.

# Current HEAD network isolation evidence (2026-12-07)

This record binds the following real same-host Linux namespace tests to
`cee6700d8ed7dc295cec06cd6c7f7332a5dc4510`:

- Linux `6.12.0-211.73.1.el10_2.x86_64`
- Go `go1.26.0 linux/amd64`
- iproute2 `6.17.0`, iptables `1.8.11 (nf_tables)`
- normal runs: `CGO_ENABLED=0 GOWORK=off`
- all temporary roots: `/srv/compactfs-xfs/disk4`

The Authority run used three real HashiCorp Authority processes in owned
network namespaces/veths and covered majority isolation, leader termination
with the migration fence, and read admission before lease expiry:

```text
COMPACTFS_AUTHORITY_NETNS=1 CGO_ENABLED=0 GOWORK=off \
  go test ./fs/cluster/authority \
  -run 'TestAuthorityHashiCorpNetNS(MajorityIsolation|MigrationFenceLeaderKill|ReadAdmissionBeforeLeaseExpiry)' \
  -count=1 -v                                      PASS 24.454s package time
```

The Auth product run used three real `AuthServer` processes and the built
`/root/compactfs/bin/compactfs` helper. It passed election/isolation, stale
writer rejection, restart/recovery, target stop, and the batch inventory
digest (`d112cbad...` in the test log):

```text
COMPACTFS_AUTH_HASHICORP_PRODUCT_NETNS=1 \
  CPFS_AUTH_HASHICORP_NETNS_BINARY=/root/compactfs/bin/compactfs \
  CGO_ENABLED=0 GOWORK=off go test ./cmd/auth \
  -run TestAuthHashiCorpNetworkIsolationProductNetNS -count=1 -v  PASS 4.569s
```

The Meta product run used three real product processes and namespace-local
iptables DROP rules on HashiCorp Raft ports. It passed DROP counters, paused
writer fencing, stale Meta write rejection, restart/recovery and convergence:

```text
COMPACTFS_META_HASHICORP_IPTABLES_NETNS=1 \
  CPFS_META_RESTART_BINARY=/root/compactfs/bin/compactfs \
  CGO_ENABLED=0 GOWORK=off go test ./cmd/server \
  -run TestMetaHashiCorpIptablesNetworkIsolationNetNS -count=1 -v  PASS 7.615s
```

The same three gates were rerun with the race detector and passed:

```text
COMPACTFS_AUTHORITY_NETNS=1 CGO_ENABLED=1 GOWORK=off \
  go test -race ./fs/cluster/authority \
  -run 'TestAuthorityHashiCorpNetNS(MajorityIsolation|MigrationFenceLeaderKill|ReadAdmissionBeforeLeaseExpiry)' \
  -count=1 -v                                      PASS 22.284s package time
COMPACTFS_AUTH_HASHICORP_PRODUCT_NETNS=1 \
  CPFS_AUTH_HASHICORP_NETNS_BINARY=/root/compactfs/bin/compactfs \
  CGO_ENABLED=1 GOWORK=off go test -race ./cmd/auth \
  -run TestAuthHashiCorpNetworkIsolationProductNetNS -count=1 -v  PASS 6.860s
COMPACTFS_META_HASHICORP_IPTABLES_NETNS=1 \
  CPFS_META_RESTART_BINARY=/root/compactfs/bin/compactfs \
  CGO_ENABLED=1 GOWORK=off go test -race ./cmd/server \
  -run TestMetaHashiCorpIptablesNetworkIsolationNetNS -count=1 -v  PASS 8.357s
```

These normal and race runs are real same-host kernel and multi-process evidence. The
first unconfigured Authority invocation was intentionally skipped and is not
counted as a pass. Cross-physical-host behavior, power-loss recovery,
weighted-to-HashiCorp WAL/native conversion, owner drain, or formal end-to-end
performance qualification is not claimed here.
