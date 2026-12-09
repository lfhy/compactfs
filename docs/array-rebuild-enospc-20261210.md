# RAID/EC rebuild with a full replacement member

2026-12-10, PASS scoped on one host. Test-only change; no production code,
wire, volume format, Sync, RF3, Lease/Fencing or CAS change.

## Scenario

`fs/backend/array_rebuild_enospc_test.go` adds
`TestArrayRebuildENOSPCPartFailsClosedAndResumes`. It builds real
`backend.Local` arrays for raid10 (six members) and ec(k=4,m=2), seeds eight
keys whose selected stripe contains member 0, replaces member 0 with an empty
directory, and starts `RunRebuild`.

While the fault is active, every `Put`/`PutImmutable` of a
`arrayPrefix+"parts/"` object on the replacement returns
`fmt.Errorf("...: %w", syscall.ENOSPC)`. The surviving members remain
reachable. The test requires:

- `RunRebuild` returns the injected `ENOSPC`;
- the durable sidecar is `failed/Failed=1` with an empty cursor and
  `Processed=0`;
- the replacement member has no commit record for the failed key;
- `Stat` for the failed key is `ErrArrayUnavailable` while the fault is active;
- clearing the fault and resuming the same sidecar reaches
  `complete/Failed=0`, no pending repairs, 8/8 repaired;
- every seeded payload reads back byte-identically, the replacement superblock
  is present, reopening the same arrays reads back, and no temporary files
  remain.

## Result

- `-count=1` PASS 0.19s (raid10 0.07s, ec 0.12s).
- `-count=3` PASS 0.688s.
- focused race (`CGO_ENABLED=1 GOWORK=off`) PASS 1.326s.

Both layouts fail at the first target-stripe key with
`cursor="" processed=0`, keep the replacement record absent, and converge to
`complete` after the fault clears.

## Boundary

This is deterministic same-host `backend.Local` fault injection. It is not a
physical full disk, block-device EIO, hot-swap, torn write, controller-cache
power loss, cross-host, 24h retention or formal performance evidence. The
existing dm EIO and sustained-write-during-rebuild evidence remains separate.

