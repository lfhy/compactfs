# Started-rollback baseline inventory fallback (2026-12-08)

`PrepareStartedRollbackArtifactsFromAuthority` previously required
`HashiCorpTargetRollbackInventoryPath` (`<completed-inventory>.rollback`). In a
real conversion the completed pre-start target inventory is published by the
conversion evidence step, while a `.rollback` snapshot is only written when an
opened-root rollback actually moved roots. A first started rollback against a
serving target therefore failed closed with ENOENT before it could bind an
operation token, even though the authenticated completed inventory was present.

The preparation path now selects a baseline in this order:

1. `HashiCorpTargetRollbackInventoryPath` when it exists, preserving the retry
   semantics of an already-moved rollback root.
2. Otherwise `HashiCorpTargetInventoryPath`, the completed pre-start target
   inventory published before serving.

Both files are loaded with `LoadHashiCorpTargetStateInventory`, which binds them
to the canonical target manifest identity. `HashiCorpTargetStateInventorySHA256`
excludes `CreatedAt` and covers the ordered member records, so the completed
pre-start inventory produces the same digest that a later stopped-target
completion computes for an unchanged member set. The intent digest therefore
still binds the target state a rollback will quarantine.

`TestStartedRollbackBaselineInventoryFallsBackToCompletedTargetInventory` proves
the fallback digest and that a present rollback inventory keeps precedence. The
live product ELF rehearsal now passes inventory loading and fails later at the
target-fence owner-hold boundary; that separate blocker is recorded in
[the target fence quiesce record](migration-rollout-target-fence-hold-blocker-20261208.md).

Scope: same-host disk4 fixtures and unit tests. Cross-host, physical power loss
and a complete started-rollback lifecycle remain OPEN.
