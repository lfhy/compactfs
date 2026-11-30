# MigrationRollout first-start post-activation readback recheck (2026-12-01)

The first target proof is captured before the coordinator releases the
per-member first-start activation holds. A leader-only completion marker now
unblocks the wait, but that marker alone does not make the earlier target
proof current. Before persisting `serving`, `finalizeHashiCorpFirstStart`
reuses `validateHashiCorpTargetReadback` to inspect every target member again.

The recheck requires the same post-start inventory digest and the same
identity/bootstrap/snapshot fields as the earlier proof. A leader election,
`raft.db` or snapshot drift, missing member, malformed state, or any other
readback error returns `ErrMigrationRolloutProof` and leaves the durable phase
at `target_confirming`. Activation marker files live in the Authority runtime
roots and are outside the target-state inventory, so a successful marker does
not create a false digest mismatch by itself.

`TestMigrationRolloutFirstStartActivationReadbackRejectsDrift` covers an
unchanged positive readback followed by a member `raft.db` mutation and
fail-closed rejection. The focused completion-gate tests, race run, and full
`cmd/cluster` suite pass from isolated disk4 roots. This is local rollout
evidence; it does not qualify operator drain/fence/rollback, weighted WAL or
native conversion, cross-physical-host networking, or power-loss recovery.
