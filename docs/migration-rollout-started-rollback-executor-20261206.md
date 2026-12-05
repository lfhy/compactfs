# Started rollback executor boundary (2026-12-06)

`cmd/cluster/migration_rollout_started_rollback_executor.go` adds the retry
coordinator for the durable `MigrationStartedRollbackIntent` and checkpoint
sidecar. It consumes authenticated Authority Begin/End responses, binds the
exact operation token and immutable base-fence digest, validates owner/target
proofs through the live-safe proof path, and advances the monotonic
`prepared → owner_drained → target_stopped → quarantine_partial → hold_ended → closed`
stages.

The coordinator never invokes an external callback while holding the rollout
state flock. A required `OwnerDrain` callback encloses the whole attempt,
including Begin/status, proof production, each quarantine callback and exact
End, and binds that owner lease to the operation token. Quarantine callbacks
receive one authenticated target member at a time and must be idempotent by
member ID and target proof digest. A callback failure leaves the last fsynced
partial member set in place; a retry uses live Authority status, revalidates the
proof, skips completed members, and ends only the exact operation after all
members are complete. Lost Begin/End responses are handled by the existing
live response validators and EndStatus path.

This is an orchestration and recovery boundary. `OwnerDrain`, `Begin`,
`LiveStatus`, `OwnerProof`, `TargetProof`, `QuarantineMember`, `End`, and
`EndStatus` are authenticated caller-owned integrations. The executor does not
manufacture target Stop/readback, manifest or inventory evidence, and it does
not provide cross-directory atomicity, cross-host or power-loss qualification.
The focused regression uses a real weighted Authority fence and a two-member
retry where the second quarantine callback fails once; it verifies the durable
partial checkpoint and closed retry result.

The EndStatus recovery regression also starts from a durable `hold_ended` intent
and a fsynced `quarantine_partial` checkpoint after the source writer has
closed. It supplies the authenticated token-absent fence through `EndStatus`,
verifies `hold_ended → closed` finalization and confirms a closed retry does not
re-enter the owner-drain or status callbacks. This exercises local same-host
recovery only; it does not add cross-directory atomicity or physical failure
evidence.
