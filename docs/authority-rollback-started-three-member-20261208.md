# Legacy offline rollback vs a started three-member HashiCorp target

Date: 2026-12-08
Scope: same-host real three-process Authority cluster (in-package helper
processes, real mTLS, real disk state)

## Question

`RollbackAuthorityMigration` (the per-directory offline staging rollback used
by `server migration-authority rollback`) already refused a **single-node**
destination that had started HashiCorp Raft and committed past the source cut.
The production shape is a three-member static group, so the open question was:

* does every member of a *started* three-member target refuse the legacy
  rollback, or can a lagging member still be quarantined (which would resurrect
  a weighted member inside a group that already served HashiCorp writes)?

## Fixture

`fs/cluster/authority/hashicorp_started_rollback_process_linux_test.go`,
`TestRollbackAuthorityMigrationRejectsStartedThreeMemberSeededTarget`.

It reuses the production seed path rather than hand-written directories:

1. `seedProcessMigrationImage` builds the canonical `CPFSAIM1` image and the
   Authority migration manifest at a 3-entry source cut.
2. `PublishAuthoritySnapshotImageArtifact`, `seedDurableMigrationFence`,
   `seedWeightedSourceMembershipEvidence`, `seedHashiCorpRootSetSource` and
   `PrepareHashiCorpAuthorityRootSet` materialize three member roots.
3. `PrepareHashiCorpAuthoritySeed` writes the durable three-voter Raft state and
   seed inventory per member.
4. Three real helper processes start with the same GroupID/Generation,
   peer-pinned mTLS and static members; they elect a leader and converge the
   imported cut.
5. The leader commits one `namespace` entry, which must land at
   `Source.Applied+1 = 4`; all three members must report that applied
   watermark before the test proceeds.
6. Every member is stopped by closing its request pipe (clean Authority close,
   not SIGKILL).
7. The legacy `RollbackAuthorityMigration` runs per member.

A baseline earlier in the same test prepares an independent destination from
the same source with `ExecuteAuthorityMigration` and rolls it back
successfully, proving that the online refusal is caused by the started/advanced
journal and not by a structural property of the prepared roots.

## Observed result

PASS 0.48s (three runs 1.109s, focused race 9.588s).

* All three members refused with `ErrMigrationMismatch` and the exact message
  `migration destination database is not at the source cut`.
* No quarantine directory was created and every member kept its
  `authority.db`, migration manifest and `hashicorp/raft.db`.
* The prepared-but-never-started baseline destination was rolled back and
  quarantined normally.

## What this does and does not claim

* It is real three-process, real mTLS, real disk evidence that the legacy
  offline rollback cannot split a started multi-member target.
* It is not the product CLI path: `server migration-authority rollback` wraps
  this same function; the CLI wiring is covered by the weighted offline drill.
* Member restart/rejoin, node removal, cross-host, physical power loss and a
  production operator drain remain OPEN.

