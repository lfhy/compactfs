# Replicated deletion fence across three Meta processes

Date: 2026-12-09

## Scope

This gate runs the real product `compactfs server meta` as three OS processes
plus three real `compactfs server data` processes on one host. Socket traffic
to every Meta and Data listener passes through test-owned TCP relays. It proves
the resolved W4b question: can an online GC freeze be observed as one durable
fence by every Meta process, stop a new publication, and unfreeze after the
exact end?

The test is opt-in because it needs an already built product ELF:

```
CPFS_META_RESTART_BINARY=/path/to/compactfs \
CPFS_META_RESTART_WORK_ROOT=/srv/compactfs-xfs/disk4 \
go test ./cmd/server -run TestMetaDeletionFenceReplicatesAcrossProcesses -count=1 -v
```

## Timeline

1. Initialize three weighted Meta voters and three Data nodes; wait for a real
   leader and write/read a committed baseline file.
2. Stop one Data process with `SIGSTOP`. Its TCP listener still accepts the
   connection, but no HTTP inventory response is produced.
3. Invoke authenticated `authority.maintenance {operation:gc}` on the leader.
   `Store.GC` begins the replicated deletion fence; the sweep blocks on the
   paused Data inventory, so the fence remains applied. No TTL, local lock or
   process-local quiesce is involved.
4. Read `authority.deletion_fence.status` from all three Meta processes. Each
   returns the same non-zero `id` and `epoch`.
5. Attempt a new `direct` create through the leader. The Authority prepare
   returns `EBUSY` (`device or resource busy`); no mapping is committed.
6. `SIGCONT` the Data process. The sweep completes, `EndDeletionFence` commits,
   and status on all three processes returns `{"fence":null}`.
7. Write and read back a new file, proving publication resumed only after the
   exact end.

## Results

- `-count=1` PASS 1.34s; `-count=3` PASS 1.44s / 1.30s / 1.49s, three distinct
  fence IDs, every run raising epoch 1 in its fresh cluster.
- Focused `-race` PASS 2.792s.
- Machine: same host, loopback TCP, real OS processes, real weighted Raft and
  real RF3 Data writes. Artifacts under `/srv/compactfs-xfs/disk4`.

This is same-host multi-process evidence. It is not cross-physical-host and not
a power-loss qualification.

## Remaining boundary

- The old leader is not isolated/elected around during the fence here. The
  previous three-process relay/snapshot test covers leader isolation and
  replacement, but not while an online GC fence is held. That composition
  remains OPEN.
- The publish-before-commit orphan RF3 object/descriptor sweep while committed
  mappings survive remains OPEN.
- Cross-host, physical power loss, production 24h retention and formal
  performance remain OPEN.
