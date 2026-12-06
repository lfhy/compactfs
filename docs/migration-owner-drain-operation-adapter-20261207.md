# Begin-backed owner-drain operation adapter

`MigrationOwnerDrainOperationAdapter` adapts either a
`MigrationOwnerDrainSession` or `MigrationOwnerDrainRegistry` to the
`StartedRollbackExecutor` owner callback. It validates the durable operation
identity and the Begin response's fence digest before invoking rollback work.

A failed rollback callback retains the local barrier and exact Authority
operation for retry. The adapter never claims distributed End; callers invoke
its explicit `End` method (or another exact End callback) after a successful
rollback stage, and the response is validated against the same operation.

Focused normal/race tests cover Session and Registry sources, Begin mismatch,
run failure retention, and explicit End. This is a local assembly seam only;
target lifecycle, quarantine, cross-host, power-loss, and formal performance
qualification remain open.
