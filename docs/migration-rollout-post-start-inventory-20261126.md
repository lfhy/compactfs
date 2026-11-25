# Post-start HashiCorp rollback inventory

Opening a materialized HashiCorp target can persist Raft election metadata in
`raft.db` before the target accepts an application write. The pre-start
destination inventory therefore cannot be reused blindly during rollback.

`MigrationRollbackProof` version 3 may carry
`target_state_inventory_sha256`. After the rollback command proves
`TargetServing=false` and `AcceptedWrites=0`, the coordinator re-inspects all
target members and computes a digest over the target digest and ordered member
records (the inventory timestamp is excluded). If the member digest is
unchanged, the original transfer inventory remains authoritative. If it
changed, the proof digest must match the fresh inspection; the coordinator
publishes that inspection to a separate `.rollback` inventory and quarantines
against it. A version 2 proof remains compatible for an unchanged inventory,
but fails closed when the opened target changed.

This preserves the pre-start inventory as transfer evidence and does not mask
accepted writes: the external rollback proof still has to report zero writes,
no serving target, and the three bound quiesce/drain evidence digests. It does
not provide cross-directory atomicity, cross-host networking, or power-loss
evidence.
