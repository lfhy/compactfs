# HashiCorp rollback empty-target intent binding

`MigrationRollout` now persists two pieces of rollback provenance for a
HashiCorp target: whether target-state transfer was durably started and the
phase from which rollback entered `rollback_in_progress`. The transfer intent
is written before any destination materialization, and rollback retries
preserve the original phase.

An empty target with no inventory, rollback inventory, or member directory is
accepted as a no-op only when a source-transfer rollout was durably known to be
before `starting`/transfer. A pre-materialized target, a transfer that may have
started, an ambiguous old rollback state, or a target deleted after
materialization fails closed with `ErrMigrationRolloutState`. Existing target
inventories and quarantine resumes retain their identity and digest checks.

The state JSON is now format version 2. Readers accept legacy version 1 states
and the next durable write upgrades them; a legacy rollback state without an
origin phase is rejected because it cannot prove what was transferred.
Regression coverage includes legacy read/upgrade, empty pre-transfer rollback,
all-missing targets after a transfer intent, and all-missing pre-materialized
targets. This is a local durable-state safety fix; it does not provide service
drain/fence, native/WAL conversion, cross-host, or power-loss evidence.
