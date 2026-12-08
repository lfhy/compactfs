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
6. `SIGCONT` the Data process and pause the leader itself with `SIGSTOP`. Its Raft
   outbound heartbeats bypass the per-endpoint relays, so stopping the process is
   the honest way to remove the leader while a real sweep is still held.
7. Let the remaining two Meta voters elect `meta-2` at a higher term. The
   replacement observes the same applied fence `id`/`epoch`; a new publication
   through the replacement is refused (`EBUSY: deletion fence is active ...`).
8. `SIGCONT` the old leader. It re-reads the replacement's cut, reports the role
   as non-leader, and retains the same fence. Its GC goroutine, which owns the
   original sweep, calls `EndDeletionFence` and gets a hard `ErrNotLeader`; the
   fence therefore stays active. Garbage collection on the old leader releases
   the Data connection with an RPC EOF and the RPC handler returns.
9. The operator ends the exact fence through the replacement.
   `authority.deletion_fence.status` returns `fence:null` on all three Meta
   processes and a new write through the replacement commits and reads back.
10. Validate with `-count=3` PASS 3.47s / 3.25s / 3.25s, three distinct fence IDs
    and, when the old leader happened to be `meta-2`, a replacement at `meta-1`.
    SIGTERM cleanup of the paused/resumed leader now completes in the fixture
    budget; the earlier 13s runs failed with
    `meta-1 did not exit after terminated`.

## W5: online GC sweeps the crash orphan

Before the fence is held, a real child writer executes `direct.begin` → RF3
upload → `direct.publish` with no namespace mapping, fsyncs the exact durable
lease/session/handle witness and `SIGKILL`s itself. The orphan object and
descriptor are asserted byte-present on all three Data roots immediately after
the crash and again after the operator end, so the held sweep and the leader
change provably never deleted them.

After the operator end and the successful write through the replacement, the
test runs another authenticated `authority.maintenance {operation:gc}` against
the replacement. That sweep begins and ends its own replicated fence, prunes the
unreferenced inventory entries, and returns `Deleted=3` (the crashed orphan plus
the two RF3 objects left by the `EBUSY` publication attempts). The test then
asserts the crashed object and descriptor are absent from every Data root,
`fence:null` on all three Meta processes, and that the baseline, the post-end
file and the crashed writer's own baseline mapping all read back; a fresh write
after the sweep also commits and reads back.

The orphan is unreferenced in the GC roots (namespace references, backup
protection, placement records), but deletion is still refused by the Data
`ProtectedUntil` window; the test's 50ms protection TTL and 1ms GC grace make
the object sweeper-visible only after that window, which is the honest
in-flight-upload protection, not a second TTL that replaces consensus.

## Results

- `-count=3` PASS 3.56s / 2.92s / 3.14s with the W5 composition (three distinct
  fence IDs, `Deleted=3` per run); the fence-only shape passed 3.47/3.25/3.25s
  after the End classification fix (see
  [deletion-fence-end-classification-20261209.md](deletion-fence-end-classification-20261209.md));
  the same test previously failed cleanup in 13s when the demoted leader retried
  its fence end to the 30s deadline.
- Focused `-race` PASS 2.792s at the fence-only shape; the W5 composition is
  re-run under `-race` separately.
- Machine: same host, loopback TCP, real OS processes, real weighted Raft and
  real RF3 Data writes. Artifacts under `/srv/compactfs-xfs/disk4`.

This is same-host multi-process evidence. It is not cross-physical-host and not
a power-loss qualification.

## Remaining boundary

- Leader isolation while an online-GC fence is held is now closed at same-host
  three-process scope: the replacement applies the same fence and refuses a
  publication, the old leader rejoins as a non-leader with the same fence, and
  only the operator's exact end unfreezes writes.
- The publish-before-commit orphan RF3 object/descriptor sweep is closed at the
  same scope: a real online GC on the replacement deletes the orphan on every
  Data member while committed mappings read back. The netns test that starts
  without `--maintenance-gc` keeps its retained-orphan assertion as the honest
  negative for the gated path.
- Cross-host, physical power loss, production 24h retention and formal
  performance remain OPEN.
