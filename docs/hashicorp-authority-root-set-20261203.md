# HashiCorp fresh Authority root set staging (2026-12-03)

`PrepareHashiCorpAuthorityRootSet` adds the missing offline staging boundary for
multi-member HashiCorp first-start roots. It locks and rereads one stopped
source Authority cut, validates the canonical target member set, and publishes
one root per member with no-replace directory renames. Each fresh root contains
only `authority-migration.json` and `hashicorp-target.json`; it deliberately
does not copy `authority.db`, create `authority-engine.json`, or create a
HashiCorp `raft.db`/snapshot. `Authority.Open` must create the local identity,
while `PrepareHashiCorpAuthoritySeed` supplies the fresh consensus state and
CPFSAIM1 restore path.

The Linux three-member seed and first-start process regressions now call this
root-set staging API before creating each member's `hashicorp/` seed directory,
then validate all top-level roots before starting the real mTLS processes. They
no longer hand-write per-member migration or target manifests. The resulting
evidence is a same-host process-path check; it does not add weighted-WAL/native
conversion, operator fencing, cross-directory atomicity, cross-host or
power-loss qualification.

The executor rejects missing/extra members, duplicate or overlapping paths,
source/quarantine overlap, symlink ancestors, partial destination sets and
source-cut drift. Exact complete sets are idempotent. A failed multi-directory
publication moves any staged or published roots into per-member quarantine;
this is a fail-closed recovery aid, not a cross-directory transaction.
`RollbackHashiCorpAuthorityRootSet` validates every present root and renames it
to quarantine without deleting seed state or first-start sidecars; missing
members are accepted for retry.

Focused normal and race tests cover three-member publication, no `authority.db`
or engine marker fabrication, idempotent retry, path/map rejection, source
drift, partial sets, sidecar preservation and rollback. `MigrationRollout` now
uses a source-only cut validator when first-start is configured with an
explicit per-member root map, and checks every staged root's migration/target
manifest before external lifecycle commands. The legacy single prepared
Authority directory remains compatible. Fresh-root rollback now uses explicit
per-member quarantine paths with exactly-one-side validation, source and
cross-member overlap checks, and retryable no-delete renames. The operation is
still per-directory rather than a cross-directory transaction; it does not
perform weighted-WAL conversion, native conversion, operator fencing, serving
promotion, cross-host or power-loss qualification.
