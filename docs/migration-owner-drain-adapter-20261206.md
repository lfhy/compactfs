# Owner drain scope adapter (2026-12-06)

`cmd/cluster/migration_owner_drain_adapter.go` adds a small callback adapter for
`StartedRollbackExecutor.OwnerDrain`. It binds one durable
`MigrationOperation` (migration ID, 64 character token and immutable fence
SHA-256) and refuses a different operation before entering the local barrier.
The supplied `Quiesce` callback must keep its mutation barrier until the whole
executor callback returns. This keeps Authority Begin/status, owner and target
proof callbacks, quarantine retries and End inside one local scope.

The adapter does not contact Authority, acquire a distributed lease, stop a
target, collect post-stop readback, quarantine members or assemble a production
Meta/Auth coordinator. `Files.Server.Quiesce` and
`auth.Server.QuiesceForAuthorityMigration` (the migration-specific variant,
not ordinary `Quiesce`, so an already installed migration fence can be
revalidated) can supply the callback, but wiring those services into a
production lifecycle remains a separate step.
