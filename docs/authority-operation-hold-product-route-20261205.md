# Authority operation-hold product route (2026-12-05)

The Authority package already implements the consensus-backed
`authority.migration.operation.begin` and `.end` handlers. This change closes
the product dispatch gap: Meta's authenticated migration-admin allowlist and
both Auth assembly paths (HashiCorp/weighted and paired HA replica) now route
the two exact method names to `authMigrationAdmin`/the Authority handler.

The route change is additive. It does not add a wire format, change request
validation, or bypass the existing admin role and Authority quorum,
watermark, and all-voter capability barriers. Unknown or suffix-modified method
names remain rejected by the closed allowlists. Tests cover Meta's control
bypass table and Auth's exact method classification; the existing Auth serving
control test also exercises both methods through the internal control path.

This makes the operation hold callable by assembled product RPCs. It does not
implement started rollback execution, owner drain, target stopped/readback
proof, per-member quarantine, or cross-host/power-loss semantics.
