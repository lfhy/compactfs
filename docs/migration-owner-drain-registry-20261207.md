# Migration owner-drain generation registry

`MigrationOwnerDrainRegistry` owns one channel-serialized session per locally
published service generation. `Activate` installs the current generation;
`Begin` and `End` execute in bounded worker goroutines so the manager can still
process retirement and completion messages. `Retire` first waits for in-flight
Begin work, then releases that generation's local Quiesce barrier with
`MigrationOwnerDrainSession.Detach`.

Successful Begin results are retained under the complete immutable operation
tuple `(MigrationID, Token, FenceSHA256)`. A detached old generation remains
routable to End while a replacement generation is active. Failed or
caller-canceled End attempts remain retryable; only a validated End success
removes the retained operation. Parent shutdown closes sessions without
claiming distributed End.

The registry is a lifecycle seam only. This commit does not wire it into
MetaServer.Run, target Stop/inventory, quarantine, cross-host, power-loss, or
formal performance qualification.
