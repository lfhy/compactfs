# Migration owner-drain session boundary

`cmd/cluster/migration_owner_drain_session.go` adds a channel-owned session
primitive for the next authenticated Meta/Auth rollout assembly. It calls the
existing Authority `operation.begin` callback inside a caller-supplied local
`Quiesce` callback, returns only after the durable begin response is validated,
and keeps that callback active until the exact `MigrationOperation` is ended.
The end callback runs before the local barrier is released; a failed end can be
retried with the same operation, while a different migration, token, or fence
digest is rejected.

The manager uses no process mutex or TTL and has an explicit parent-context
shutdown path. Parent cancellation releases the local callback but does not
claim that Authority End succeeded. The current commit tests the ordering,
wrong-operation rejection, end retry, and cancellation release under normal and
race settings.

This is an owner-drain building block only. It is not yet wired into the
production Meta/Auth `Run` lifecycle, target Stop/inventory supervisors,
quarantine, or the `migration-rollout` CLI, so no production cutover or
cross-host/power-loss qualification is claimed here.
