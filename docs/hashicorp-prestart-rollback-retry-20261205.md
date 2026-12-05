# HashiCorp pre-start rollback retry boundary

`RollbackHashiCorpPreStartPlan` now has a rollback-specific read-only
preflight. It accepts each Authority root and each nested seed state in
exactly one of its destination or quarantine paths, validates the selected
copy against the immutable plan, sidecar, target and seed inventory, and then
calls the existing per-directory quarantine helpers.

This closes the retry gap after a crash or process loss between two renames or
between a rename and its parent-directory sync. A completed rollback can also
be invoked again: the helpers verify the quarantined copies and return without
moving or deleting them. Both/missing members and drift still fail before any
new rename. Seed state is always processed before the Authority root set, so a
root move cannot hide the nested state from a retry.

The package regression uses a real weighted source, CPFSAIM1 image, three
initializing members, exact source fence/membership and sidecars. It covers a
full rollback followed by a second call and a mixed state with all seed
members quarantined but only one Authority root quarantined. Normal and race
focused tests pass. The boundary remains per-directory: it does not provide a
cross-directory transaction, started-target rollback, Node.Start, WAL/native
conversion, operator fencing, cross-host or power-loss evidence.
