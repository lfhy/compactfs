# Migration rollout state/evidence alias guard (2026-11-27)

`NewMigrationRollout` now canonicalizes the rollout state path and the three
quiesce/drain evidence paths before accepting configuration. The state file
cannot alias an evidence file through `.` or relative path spelling, so a
durable phase write cannot replace the evidence later required by target or
rollback proof. Existing per-evidence uniqueness and canonical-content checks
remain in force.

`TestNewMigrationRolloutRejectsStateEvidenceAlias` covers the relative-path
alias. This is a local configuration and proof-integrity guard; it does not
provide cross-directory atomicity, operator drain/fencing, cross-host network,
power-loss, or weighted-to-HashiCorp WAL conversion.
