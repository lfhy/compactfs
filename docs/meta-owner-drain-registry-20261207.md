# Meta owner-drain generation registry wiring

`MetaServer.Run` now owns a `MigrationOwnerDrainRegistry` for its process
lifetime. Each successfully opened Files generation is registered before its
published pointer becomes visible. The generation-specific Quiesce callback is
bound to that exact Files owner, while authenticated operation Begin/End routes
use the registry rather than a current-service lookup.

On leadership or activation retirement, Meta calls `Retire` before clearing the
published Files pointer or closing its runtime owners. Retire waits for pending
Begin work and releases the old local barrier; a detached exact operation can
still receive End after a replacement generation is active. If the Run parent
is already shutting down, Meta closes the registry first so local barriers are
released without claiming distributed End.

The new route test and the existing `cmd/server` suite exercise this assembly
on one host. This commit does not claim complete started-rollback sequencing,
target Stop/inventory, quarantine, cross-host, power-loss, or formal
performance qualification.
