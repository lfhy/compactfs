# Meta HashiCorp iptables network isolation at `c1047598`

The real Meta/Data network gate was rerun at the current documentation-bound
HEAD after the rollback preflight change. It used only test-owned roots under
`/srv/compactfs-xfs/disk4`:

```text
CGO_ENABLED=0 GOWORK=off TMPDIR=/srv/compactfs-xfs/disk4/cpfs-meta-netns-c104-tmp \
  COMPACTFS_META_HASHICORP_IPTABLES_NETNS=1 \
  CPFS_META_HASHICORP_IPTABLES_NETNS_KEEP=1 \
  CPFS_META_HASHICORP_PROCESS_WORK_ROOT=/srv/compactfs-xfs/disk4 \
  CPFS_META_RESTART_BINARY=/root/compactfs/bin/compactfs \
  go test ./cmd/server -run '^TestMetaHashiCorpIptablesNetworkIsolationNetNS$' -count=1 -v

CGO_ENABLED=1 GOWORK=off TMPDIR=/srv/compactfs-xfs/disk4/cpfs-meta-netns-c104-race-tmp \
  COMPACTFS_META_HASHICORP_IPTABLES_NETNS=1 \
  CPFS_META_HASHICORP_IPTABLES_NETNS_KEEP=1 \
  CPFS_META_HASHICORP_PROCESS_WORK_ROOT=/srv/compactfs-xfs/disk4 \
  CPFS_META_RESTART_BINARY=/root/compactfs/bin/compactfs \
  go test -race ./cmd/server -run '^TestMetaHashiCorpIptablesNetworkIsolationNetNS$' -count=1 -v
```

Normal completed in 8.337s and race in 9.231s. Each run used three Meta and
three RF3 Data processes, isolated Raft ports with iptables, checked majority
and minority behavior, replacement fencing, stale-writer rejection, restart
catch-up, and final `Last=Committed=Applied=50`. Retained roots are
`compactfs-hashicorp-netns-3358691149` and
`compactfs-hashicorp-netns-3403289420`. The current pure-Go ELF SHA-256 is
`d8b3cf17824bee06efcda460b905cb6d8732d538753d9acccfae9521472dc96f`.

This remains same-host Linux evidence. It does not qualify cross-host
networking, physical power loss, full HashiCorp WAL/native conversion,
operator drain/fence, or formal throughput.
