# Array commit-record ordering fails closed

Date: 2026-11-23 (Asia/Shanghai)

## Finding

`fs/backend.Array` stores one `CPFSAO01` commit record per selected member.
The legacy record has no generation, epoch, or monotonic revision. The previous
reader treated any observed tombstone as authoritative over a live record. That
is correct for the exact intermediate state left by a partial `Delete` (the
tombstone was derived from the same live record), but it is unsafe when a live
record is a later recreation and another member still contains an older
tombstone. In that state `Repair` could overwrite every member with the old
tombstone even though the live representation had already been acknowledged.

The same reader also skipped a member whose commit-record `Get` or parse
failed whenever another valid record was available. A mutating operation could
then publish over that unread member and destroy a newer representation that
could not be compared.

## Implemented boundary

- A tombstone wins only when every observed live record agrees byte-for-byte
  and the tombstone describes that exact representation. The comparison covers
  layout, key, size, encoded part size, stripe geometry, modified timestamp,
  full-object digest, and every shard hash; only the `deleted` flag may differ.
  This preserves partial-Delete convergence.
- A tombstone plus a different live representation, or two different live
  records, returns `ErrArrayUnavailable` wrapping
  `ErrArrayRecordDivergence`. `Get`, `List`, `Stat`, `Repair`, `Put`,
  `PutImmutable`, and `Delete` do not choose a member order as authority and
  leave the records unchanged.
- `Get` and `List` may still serve a degraded read from agreeing visible
  copies. `Stat`, `Put`, `PutImmutable`, `Delete`, and `Repair` use a strict
  read: any selected member's commit-record `Get` or parse failure is fail
  closed. `ErrNotFound` remains absence of a record and does not block Repair.
- No superblock, member identity, logical key, part key, `CPFSAO01` field,
  array fingerprint, or volume format changed.

Offline recovery is explicit: stop all writers, choose one complete record,
and publish its exact bytes to every selected member. Repair then sees one
representation. The operator choice is not automatic recency inference, and
CPFSAO01 still cannot prove which of two historical representations was
created first.

## Regression tests

`fs/backend/array_tombstone_order_test.go` uses three independent `Local`
backend directories and real `Array` operations. It covers:

- all six member orders of two distinct live records plus a tombstone;
- a stale tombstone after an acknowledged recreation, preserving the current
  record bytes and payload parts on every member;
- a commit-record read failure followed by Repair, Delete, Put, or
  PutImmutable, each returning unavailable before any member record changes;
- the exact partial-Delete tombstone path: degraded `Get` reports not-found,
  Repair refuses to write while the live member is unreadable, and converges
  to `ErrNotFound` after that member becomes available;
- explicit offline tombstone authorization only after copying the exact record
  to all members.

Commands run from `/root/compactfs` on Linux
`6.12.0-211.73.1.el10_2.x86_64`, Go `go1.26.0 linux/amd64`:

```bash
CGO_ENABLED=0 GOWORK=off go test -p=1 ./fs/backend -run '^TestArray' -count=1
CGO_ENABLED=1 GOWORK=off go test -race ./fs/backend -run '^TestArray(MixedLiveDivergenceFailsClosedInEveryMemberOrder|TombstoneDivergenceAndMemberFailure|StaleTombstoneAfterAcknowledgedRecreationFailsClosed|UnreadRecordBlocksMutation|RepairConvergesPartialTombstone|DeleteRetryCleansPartsAfterTombstone)$' -count=1
```

The first command passed. The focused race command passed. A separate
`go test ./fs/backend ./fs/chunk` attempt failed in the unrelated minlz
decoder: running under CPU affinity with one CPU makes `runtime.NumCPU()`
return 1, and `minlz.Reader.WriteTo` then re-enters `WriteTo` through
`DecodeConcurrent`. The chunk test passes without that one-CPU affinity. This
host CPU-affinity finding is not evidence about array correctness and is not a
substitute for a production minlz fix.

## Remaining limits

- CPFSAO01 still has no generation or epoch. Automatic selection of a newer
  live record over an old tombstone is intentionally not implemented.
- The tests inject historical record states through isolated Local files and
  real backend read failures. They do not simulate physical power loss, torn
  writes, filesystem/device errors that return incorrect data, or a live old
  binary racing a new writer.
- A mixed-version deployment remains unsafe: an old binary ignores the
  per-object mutation marker and can publish a record the new reader must fail
  closed on. Upgrade still requires stopping all old writers.
