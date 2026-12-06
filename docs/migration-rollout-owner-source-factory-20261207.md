# Started rollback owner source factory binding

`NewHashiCorpStartedRollbackExecutor` now accepts an optional
`OwnerDrainSource`, implementing the Begin/End surface of a local
`MigrationOwnerDrainSession`/`MigrationOwnerDrainRegistry` or an equivalent
authenticated source. The factory derives `OwnerDrain` and `End` from the
same source through `MigrationOwnerDrainOperationAdapter`, so a retryable run
cannot accidentally release a different operation. An explicit `OwnerDrain`
or `End` callback cannot be combined with the source.

`Begin` remains an explicit callback. `StartedRollbackExecutor` exposes that
callback without the durable operation argument, so the factory does not infer
an operation by rereading mutable state or manufacture a local lease. Callers
must bind `Begin` to the same authenticated Authority operation used by the
source. Target stop/wait/inventory, quarantine, CLI endpoint assembly,
cross-directory atomicity, cross-host behavior, power-loss recovery and formal
performance remain outside this seam.

The factory regression uses an exact operation source, verifies the derived
owner callback and End callback, and rejects mixed explicit/source assembly.
Focused normal and race runs passed; no volume format or wire protocol
changed.
