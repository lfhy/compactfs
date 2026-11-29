# Live weighted source to HashiCorp seed process gate

The Linux test `TestPrepareHashiCorpAuthoritySeedFromLiveWeightedSource` closes
the boundary between the real weighted source evidence path and the existing
fresh-seed process test. It starts a single-voter weighted Authority, commits
three registered domains, captures a CPFSAIM1 image, closes and plans the
weighted-to-HashiCorp migration, then reopens the weighted Authority to capture
membership evidence and install the durable source fence. Only after that
sequence does it prepare three HashiCorp member directories.

The test starts the resulting directories in three real mTLS child processes.
Each member must report the target cluster/node/peer identity, incarnation and
epoch, restore all three domain snapshots at the source applied cut, and expose
the imported values. A post-seed transaction, leader termination, replacement
election and post-failover transaction then converge all members at the next
two sequences.

Normal and race targeted runs passed (1.48 s and 2.10 s). Commands use an
isolated `TMPDIR` below `/srv/compactfs-xfs/disk4`:

```bash
TMPDIR=/srv/compactfs-xfs/disk4/<isolated-root> \
  CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/authority \
  -run '^TestPrepareHashiCorpAuthoritySeedFromLiveWeightedSource$' -count=1 -v
TMPDIR=/srv/compactfs-xfs/disk4/<isolated-root> \
  CGO_ENABLED=1 GOWORK=off go test -race ./fs/cluster/authority \
  -run '^TestPrepareHashiCorpAuthoritySeedFromLiveWeightedSource$' -count=1 -v
```

This is same-host process and loopback mTLS evidence. It does not convert the
weighted WAL/native state, perform an operator service drain, prove cross-host
networking or physical power loss, or switch the production default engine.
