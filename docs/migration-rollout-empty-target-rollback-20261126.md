# Rollback before HashiCorp target transfer

`MigrationRollout.Rollback` treats a missing HashiCorp destination inventory as
an empty target only when every configured destination member directory is also
absent and durable state proves a source-transfer rollout was still before
`starting`/transfer. The state records `rollback_origin_phase` and writes
`hashicorp_target_transfer_started` before materialization. This covers a
stop/fence failure before transfer while preventing a deleted materialized
target from being reported as a successful no-op.

If any target member directory exists while the destination inventory is
missing, the rollout still calls the normal inventory-bound rollback and fails
closed. A partial publication cannot be silently treated as an empty target.
Pre-materialized targets, `starting`/`target` rollback origins, missing legacy
rollback provenance, and non-transfer configurations with all artifacts
missing also fail closed. The new provenance fields are a version-2 state
extension; readers accept version 1 and migrate it on the next write, while an
old rollback-in-progress state without an origin is rejected. This change does
not add cross-directory atomicity or lifecycle evidence.
