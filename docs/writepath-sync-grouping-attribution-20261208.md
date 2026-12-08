# Write path: bbolt synchronous grouping already works; the 1.09 meta commit/write is arrival-bound (2026-12-08)

## Scope

This record answers the remaining hypothesis from
[writepath-writer-matrix-20261208.md](writepath-writer-matrix-20261208.md): the
1/8/32-writer matrix saw `meta.db` stay at ~1.26 → 1.09 commits/write while
`index.db` merged to ~0.58. Is the synchronous `BoltEngine.Update` barrier
preventing independent callers from sharing one bbolt transaction?

No. It is not. The measurement below shows synchronous callers already share
commits heavily when they actually arrive together. The matrix result is an
arrival-pattern effect, not a batching-window defect.

Same-host, local bbolt, Memory-Data control plane only. Not a formal
performance or durability qualification.

## Measurement

New permanent regression `TestBoltConcurrentSynchronousUpdatesShareCommits`
(`fs/meta/bolt_group_test.go`) runs 32 goroutines × 20 synchronous `Update`
calls each (640 total) against a real bbolt file, then reads the engine's
private commit sequence:

```text
CGO_ENABLED=0 GOWORK=off go test ./fs/meta -run '^TestBoltConcurrentSynchronousUpdatesShareCommits$' -count=3 -v
```

| run | updates | real bbolt commits | commits/write |
|---:|---:|---:|---:|
| 1 | 640 | 61 | 0.095 |
| 2 | 640 | 66 | 0.103 |
| 3 | 640 | 69 | 0.108 |

The test only asserts that grouping happens (`0 < commits < updates`); it makes
no latency or throughput claim. `SyncPolicy: SyncNever` is used because commit
*count* is the subject; the file-sync policy does not change bbolt transaction
grouping.

## Why the raw-write matrix still shows ~1.09

Each 4 KiB scalar direct write reaches its namespace mapping commit only after
its own placement commit and RPC round trips. At that instant the other writers
are usually still in their own placement/Data steps, so the meta queue is
effectively empty and the synchronous barrier rightly commits alone. Widening
the barrier window would add latency without creating callers that are not
there yet.

`fs/meta/bolt.go` behavior is therefore correct: a synchronous caller merges
what is already queued and never adds a batch timer to its critical path. The
observed 640-caller micro proves the merge path works when callers are actually
concurrent.

## What this rules out and what remains

- Rejected: adding a synchronous group-commit delay or widening
  `batchWindow` to "fix" the matrix. It cannot create overlapping arrivals and
  would only raise p50/p99.
- Per-write scalar writes remain bounded by two durability units
  (`meta.db` mapping + `index.db` placement) and their fsyncs, plus the RF3
  receipts. That is the confirmation boundary; it is not to be traded away.
- The supported amortization lever is the existing batch surface:
  `CreateDataWriteCloseBatch` / `create_data_with_lease_batch` and
  `direct.publish_commit` combined/batch forms already share one range and one
  mapping commit across K objects. Bulk seeding should use those, not scalar
  creates.
- Batch-lane matched A/B against the pre-`ExternalVersion`-image binary and a
  formal cross-host performance qualification remain OPEN.

## Boundaries

Same-host bbolt and loopback RPC; Memory RF3 Data in the micro. No production
code, Sync, RF3, Lease/Fencing or volume format changed.

