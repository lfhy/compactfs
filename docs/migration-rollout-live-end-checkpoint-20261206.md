# Started rollback live End checkpoint

`MigrationRollout.AdvanceStartedRollbackCheckpointEndResult` consumes an
authenticated Authority End response for the `hold_ended` and `closed`
checkpoint stages. It requires the exact operation identity, the unchanged
immutable base-fence digest, and an empty operation token, then persists the
same fsynced monotonic sidecar without reopening source bbolt.

The active-stage Begin-result method remains separate and only accepts
`prepared` through `quarantine_partial`. This split keeps token-present and
token-absent acknowledgements distinct. The legacy checkpoint method remains
available for source-writer-closed ACK-loss recovery and still rereads the
durable fence.

The regression captures a real weighted Authority fence after End, uses the
live End response to persist `hold_ended` and `closed`, and retains the offline
observer coverage. This is only a live response/checkpoint boundary; it does
not implement owner drain, target stop/readback, quarantine, cross-directory
atomicity, cross-host operation, power-loss recovery, or formal performance
qualification.
