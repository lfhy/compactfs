# Opening the online-GC startup gate

Date: 2026-12-09

## Change

`server meta --maintenance-gc` no longer exits unconditionally. The gate now
lives where the serving assembly knows whether a replicated Authority scope
exists:

- `replicatedDeletionFenceAvailable` requires a non-empty Authority scope with a
  non-nil Authority.
- With `--maintenance-gc=true` and no such scope, Meta startup fails with
  `online GC requires the replicated deletion fence; this Meta has no Authority
  scope`. This is a startup refusal, not a silent runtime downgrade.
- The GC `Freeze` callback is selected by the same predicate. A scope that
  later loses its Authority is still refused by `freezeWithDeletionFence`.

No TTL, local mutex or local-only quiesce is introduced. The publication gate,
lease/fencing, RF3, Sync and the confirmation boundary are unchanged.

## What this does not claim

The previous `--maintenance-gc` refusal existed because online GC needs the
replicated fence. The fence control record, snapshot versions, prepare-point
admission, `Store.GC` begin/end and the operator recovery command are now in
place, so the startup gate can open. This does **not** yet provide the real
three-process partition/leader-isolation evidence at the time of this commit,
nor the orphan RF3-object/descriptor sweep while committed mappings survive.
The companion
[deletion-fence-three-process-20261209.md](deletion-fence-three-process-20261209.md)
now supplies three-process same-fence/publication-refusal/exact-end evidence;
leader isolation while a fence is held and the orphan sweep remain the next
W4b/W5 gates. Cross-host and power loss remain OPEN.

## Tests

- `TestReplicatedDeletionFenceAvailabilityFailsClosed` covers nil scope, a
  scope with a nil Authority and a real Authority.
- Existing `TestFreezeWithDeletionFence*` tests continue to prove begin → local
  quiesce → exact end, EBUSY inside the window and cleanup on both failure
  paths.
- `cmd/server` full package PASS 52.923s; `go build ./...` PASS.

The existing HashiCorp netns timeline still starts Meta without
`--maintenance-gc`, so its orphan-retention assertion remains the honest
negative for that fixture.
