# Replicated fence leader-kill evidence

Source behavior is bound to commit `2f324582` (with the replicated control
implementation from `45083102`). The opt-in Linux test starts three real
HashiCorp Authority helper processes in separate network namespaces with owned
veth links and mTLS. It commits one application record, installs the
versioned migration-fence control command, waits until both followers have the
same durable fence, and sends `SIGKILL` to the leader. The remaining two
members elect a replacement while retaining the fence; `Check` and
`Transact` on each surviving member return `ErrMigrationFenced` with no
application result. The replacement then clears the fence through quorum,
reactivates, and commits the next application record.

Commands and results, run from `/root/compactfs` with all temporary data under
`/srv/compactfs-xfs/disk4`:

```text
TMPDIR=/srv/compactfs-xfs/disk4/netns-fence-kill-head-20261201 \
CGO_ENABLED=0 GOWORK=off COMPACTFS_AUTHORITY_NETNS=1 \
go test ./fs/cluster/authority \
  -run '^TestAuthorityHashiCorpNetNSMigrationFenceLeaderKill$' -count=1 -timeout=5m
PASS (1.111s)

TMPDIR=/srv/compactfs-xfs/disk4/netns-fence-kill-head-20261201-race \
CGO_ENABLED=1 GOWORK=off COMPACTFS_AUTHORITY_NETNS=1 \
go test -race ./fs/cluster/authority \
  -run '^TestAuthorityHashiCorpNetNSMigrationFenceLeaderKill$' -count=1 -timeout=5m
PASS (2.382s)
```

This is real same-host Linux network isolation and process death, not a
cross-physical-host, physical-power-loss, or formal performance qualification.
The current snapshot images still omit active fence metadata and therefore
remain blocked while a fence is active; mixed-version voter capability gating
and the product-binary operator rollout rehearsal are still open.
