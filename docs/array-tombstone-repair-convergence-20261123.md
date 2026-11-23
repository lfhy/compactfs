# Array tombstone repair convergence (2026-11-23)

## Defect

A delete publishes a tombstone commit record to every selected member before it
removes immutable parts. If one member rejects that record, `Delete` returns an
availability error, but the primary member may already contain the tombstone
while another selected member still exposes its older live record.

`Repair` previously read the primary tombstone and returned `ErrNotFound`
without copying it to the remaining members. A later primary loss therefore let
a read fall back to the stale live record and resurrect a confirmed object.

A second retry path had the same incomplete state machine: when the tombstone
was already present, `Delete` returned `ErrNotFound` before retrying part
cleanup. A part-delete failure could consequently leave unreferenced immutable
parts permanently.

## Fix

- `Repair` now treats an observed tombstone as authoritative for tombstone
  convergence. It overwrites the identical tombstone record on every selected
  member, with the ordinary member-superblock and owner-lock checks, before
  returning `ErrNotFound`.
- `Delete` now always attempts its exact part cleanup, including when the
  commit record was already a tombstone. It returns `ErrNotFound` joined with a
  cleanup error when necessary, so a successful retry has already converged
  both record and parts.
- No disk format, superblock, `CPFSAO01` record field, capacity, or array
  geometry changed.

This fixes the partial-tombstone path only. Records still have no generation or
epoch, so `Repair` cannot adjudicate two different live records created by a
legacy or non-cooperating writer. That historical divergence remains fail-open
in `readRecord` (first valid record wins) and must be resolved separately before
claiming global RAID/EC multi-writer safety.

## Regression tests

Two real Local/Memory-backed array tests cover the state transitions:

```bash
gofmt -w fs/backend/array.go fs/backend/array_test.go
CGO_ENABLED=0 GOWORK=off go test ./fs/backend -run \
  'TestArray(RepairConvergesPartialTombstone|DeleteRetryCleansPartsAfterTombstone)$'
CGO_ENABLED=0 GOWORK=off go test ./fs/backend
CGO_ENABLED=0 GOWORK=off go vet ./fs/backend
CGO_ENABLED=1 GOWORK=off go test -race ./fs/backend -run \
  'TestArray(RepairConvergesPartialTombstone|DeleteRetryCleansPartsAfterTombstone|ConcurrentRepairDeleteDoesNotResurrect|ConcurrentPutDeleteDoesNotLeaveDanglingCommit)$'
CGO_ENABLED=0 GOWORK=off go build -trimpath -o /tmp/compactfs-array-tombstone .
```

`TestArrayRepairConvergesPartialTombstone` publishes the primary tombstone,
leaves the second member's live record behind, repairs, loses the primary, and
requires `ErrNotFound`. `TestArrayDeleteRetryCleansPartsAfterTombstone` injects
one part-delete failure, clears it, retries the already-tombstoned delete, and
requires every member part to be absent.

The tests use in-process Memory/Local backends to make the failure boundary
deterministic. They do not replace a real subprocess/network/RAID failure run,
physical disk loss, process kill during record replication, or
controller/power-loss testing.
