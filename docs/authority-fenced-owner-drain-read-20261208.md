# Fenced owner-drain read barrier (2026-12-08)

An authenticated migration fence deactivates the Authority and rejects every
later `Transact`/`ViewBarrier`. That is correct for business writes, but a Meta
owner-drain session also performs a **read-only** namespace sync inside its
quiesce barrier: `Files.Quiesce` calls `core.FileSystem.SyncMetadata`, which
reaches `replica.Engine.Sync`, which asks the Authority for a linearized
`ViewBarrier`. Under a target-owned fence that read was rejected as
`ErrMigrationFenced`, so a started rollback could install its fence but could
never begin the owner hold.

`authority.WithMigrationFenceRead(ctx, migrationID)` now scopes exactly one
in-process read barrier to one exact installed fence. `ViewBarrier` (memory,
weighted and HashiCorp paths) accepts the inactive fenced leader cut only when
the live fence's migration id equals the context value; it still requires a
fresh quorum barrier and a stable applied prefix. `Transact`, `Commit`, the
service admission gate, fence install/clear and operation begin are unchanged
and still reject under the fence.

The Meta owner-drain session sets this scope around its `Quiesce` call. The
scope is not a fence bypass: a stale or foreign migration id, a missing fence,
or any write still fails closed.

Evidence:

- `TestViewBarrierReadsUnderExactMigrationFenceButNeverWrites`: unscoped and
  foreign-id views reject; the exact scoped view observes the stable inactive
  leader cut; a scoped `Transact` still returns `ErrMigrationFenced`.
- The real product-ELF started-rollback probe advanced past
  `conflict: authority migration fence is active` and now reports
  `migration owner drain generation is not registered`. That next blocker is
  recorded in
  [the target fence record](migration-rollout-target-fence-hold-blocker-20261208.md).

Scope: same host, read barrier only. No write, durability, cross-host or
power-loss guarantee is added.
