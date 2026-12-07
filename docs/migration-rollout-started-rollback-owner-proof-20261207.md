# Started-rollback owner-proof preparation (2026-12-07)

`server migration-rollout started-rollback-owner-proof` is an explicit staged
action between live operation preparation and the full started-rollback
executor. It consumes the canonical operation/runtime descriptors and target
manifest, checks the Authority endpoint scope and admin cluster identity, then
uses `MigrationAuthorityOperationRPC.OwnerDrainCallback` to read live status
and replay the exact durable `Begin` token when the operation is active. This
re-entry is required after a coordinator restart so the Meta/Auth process has
its local owner barrier again.

The callback then requests authenticated `operation.proof`, validates the
returned evidence and fence source against the explicit owner identity and
incarnation, and publishes callback evidence plus the canonical owner proof at
two separate caller-selected paths. Both files are no-replace artifacts:
retries accept only byte-identical content. It then advances a separate
checkpoint from `prepared` to `owner_drained` using the same authenticated
Begin result, so a coordinator restart can resume after owner proof without
re-running that stage. The action does not stop target members, quarantine any
root, or call Authority `End`; a failed proof retains the active operation for
a later retry.

The validation test covers the action-specific input boundary. Existing
normal/race RPC and owner-proof package tests cover exact-token re-entry,
evidence binding, identity mismatch, and no-replace retry behavior. This is a
same-host staged assembly seam; it is not a complete rollback qualification,
cross-host evidence, physical power-loss evidence, or formal performance
result.
