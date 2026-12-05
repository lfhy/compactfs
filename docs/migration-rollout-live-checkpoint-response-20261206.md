# Started rollback live checkpoint responses

`MigrationRollout.AdvanceStartedRollbackCheckpointResult` advances the
`prepared` through `quarantine_partial` sidecar stages from an authenticated
Authority Begin response. It validates the exact operation token, migration ID,
base fence digest and source identity from the response, then reuses the same
monotonic checkpoint and partial-member rules without reading the source bbolt
file.

The existing `AdvanceStartedRollbackCheckpoint` remains the recovery path for
a closed source writer. The live-result method rejects `hold_ended` and
`closed`; those stages require a real End response and the post-End durable
observation boundary. This prevents a token-present Begin response from being
treated as proof that the operation was released.

The regression advances active stages using a real weighted Authority Begin
response. It remains coordinator input coverage only: no owner drain, target
stop/readback, quarantine rename, End executor, cross-directory atomicity,
cross-host operation, power-loss recovery, or formal performance qualification
is claimed.
