# Prepared Authority migration image preflight

`ValidatePreparedAuthorityMigrationWithSnapshotImage` composes the existing
read-only source/destination migration recheck with
`LoadAuthoritySnapshotImageArtifact`. The source marker, stable source cut,
destination marker, migration stamp and canonical CPFSAIM1 sidecar must all
bind to one migration before the neutral payload is returned to a future
engine-specific staging executor.

The helper has no publish or writer authority. It does not create HashiCorp
Raft WAL, copy native state, fence the old service, or relax the existing
multi-member non-empty-history startup refusal. Source and destination locks
remain the same local offline checks as the original preflight; cross-host,
shared-block and power-loss guarantees remain outside this API.
