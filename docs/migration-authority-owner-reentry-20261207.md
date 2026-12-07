# Owner barrier re-entry after coordinator restart

`MigrationAuthorityOperationRPC.OwnerDrainCallback` now reads the authenticated
Authority status before each started-rollback attempt. When status carries the
exact durable operation, it validates the migration ID, token and fence digest
and replays the idempotent Begin RPC. Meta/Auth can therefore rebuild their
local generation or life-scoped owner barrier after a coordinator restart
before owner proof and target work run. If status has no active operation, the
executor retains ownership of the first Begin and ended-operation recovery
path; a fence token without an operation is rejected.

Focused normal and race tests cover initial/ended status, active re-entry and
operation mismatch. This closes only the authenticated owner-session re-entry
seam. It does not provide the missing product-owned full started-rollback
artifact chain, cross-directory atomicity, cross-host networking, power-loss
evidence or formal performance qualification.
