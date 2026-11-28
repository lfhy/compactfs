# Foreground RAID/EC repair and different-key writes (2026-11-28)

`TestArrayConcurrentRepairDifferentKeyWriteProgresses` adds a deterministic
concurrency gate for the existing per-object `Array.Repair` API. It pauses
part publication while repairing one object, writes a different object through
another `Array` instance, reads that object back, and then releases and
verifies the repair. The gate covers RAID5 and EC layouts.

The test chooses different mutation stripes for the two logical keys so the
result observes the intended per-object ownership boundary rather than a
deliberate same-process stripe collision. It does not change the array
implementation, owner markers, layout, repair protocol, or write confirmation
semantics.

Validation:

```bash
CGO_ENABLED=0 GOWORK=off go test ./fs/backend \
  -run '^TestArrayConcurrentRepair(DifferentKeyWriteProgresses|DeleteDoesNotResurrect)$' \
  -count=1
CGO_ENABLED=1 GOWORK=off go test -race ./fs/backend \
  -run '^TestArrayConcurrentRepairDifferentKeyWriteProgresses$' \
  -count=1
```

This closes only the evidence gap for a foreground, per-object repair running
alongside a different-key write. CompactFS still has no background all-object
rebuild, reshape, progress/epoch protocol, or physical disk-failure
qualification; those remain open.
