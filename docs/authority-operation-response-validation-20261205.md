# Live Authority operation response validation (2026-12-05)

`fs/cluster/authority` now exposes `ValidateMigrationOperationBeginResult` and
`ValidateMigrationOperationEndResult`. They validate an authenticated
`MigrationAdminResult` without reopening the Authority bbolt database.

Begin must return the exact requested `MigrationOperation`, the same migration
ID/token in the durable fence, and the same immutable `MigrationFenceSHA256`.
End must return the same fence identity with an empty operation token and no
active `Operation`, while preserving the immutable base-fence digest.

This is the live-safe input boundary for a future started-rollback executor.
The existing offline `ReadMigrationFence` observer remains for restart/ACK-loss
recovery after the source writer is closed. These helpers do not provide owner
drain, target stop/readback, quarantine, cross-directory atomicity, cross-host
or power-loss qualification.
