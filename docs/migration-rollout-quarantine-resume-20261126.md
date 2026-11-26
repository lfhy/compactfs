# Rollout resume after a quarantined destination

`MigrationRollout` persists `rollback_in_progress` before it runs the external
rollback proof and moves the two prepared destinations into quarantine. A crash
between those steps leaves a durable intent that must be retried, and the retry
has to accept a destination that is already gone.

Before this change `finishRollback` always called
`ValidatePreparedAuthorityMigration(source, destination, engine)`. Once the
Authority destination had been renamed into quarantine, the retry failed on
`authority.db: no such file or directory` and the rollout could never reach
`rolled_back`. The same code path also accepted an absent destination without
any proof of a completed quarantine, and the native check accepted any missing
directory plus a manifest that merely named the right migration ID.

## What resume now requires

- When the Authority destination still exists, rollback uses the existing
  canonical prepared-migration validation against the source directory, as
  before.
- When it is absent, `ValidateQuarantinedAuthorityMigration` validates the
  quarantined directory on its own: the published manifest must be canonical,
  the engine marker must match the manifest, the database must be at the stable
  manifest cut, and the migration stamp must match the manifest's ID, source
  digest and destination engine. The source directory is intentionally not read
  again: an operator may have restarted the source engine after the rename, and
  that must not invalidate preserved destination bytes.
- `finishRollback` still compares the resulting manifest with the persisted
  `AuthorityMigrationID` and destination engine, so a valid quarantine of a
  different migration is rejected.
- The native path accepts an absent destination only when the quarantined
  `native-migration.json` names the persisted migration and either already
  carries `phase=rollback_closed` or is still `target_installed` because
  `RollbackNativeMigration` renamed the directory before rewriting the phase.
  In both cases the quarantined domains are re-verified by size, mode and
  SHA-256, so a directory whose bytes were replaced fails closed. A crash in the
  rename-before-phase window is completed by rewriting the manifest phase.
- If both the destination and its quarantine are absent, the rollback fails
  closed with `ErrMigrationRolloutState`.

## Evidence produced

The new tests in `cmd/cluster` cover a partial rollback (Authority already
quarantined), a rollback where both quarantines succeeded but the terminal state
was never written, a rollback whose native quarantine is still at the
`target_installed` phase, and negative cases for absent destinations without
quarantine, a quarantine from another migration, an Authority quarantine with
the source database substituted for the stamped destination, and a tampered
native quarantine. `fs/cluster/authority` covers the standalone quarantine
validator and its unstamped/absent negative cases.

These are unit-level durable-state tests with the fixture's local processes and
files only. They do not produce operator Meta/Auth quiesce or native drain
evidence, and they do not prove cross-directory atomicity: each rename and the
terminal state write are still separate operations, so a crash can leave one
directory quarantined and the other not. They also say nothing about
cross-host networking, whole-machine power loss or the production Meta/Auth
engine switch.
