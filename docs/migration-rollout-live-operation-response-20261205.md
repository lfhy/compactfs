# Started rollback live operation responses

`MigrationRollout.BindStartedRollbackOperationResult` and
`ObserveStartedRollbackOperationResult` consume the authenticated
`MigrationAdminResult` returned by Authority operation Begin/End. They validate
the exact migration ID, caller token, immutable fence digest, and the expected
token-present/token-absent response before changing the nested started rollback
intent.

These paths do not reopen the source bbolt database. A live Authority writer can
therefore remain open while the coordinator records `hold_started` or
`hold_ended`. The existing `BindStartedRollbackOperation` and
`ObserveStartedRollbackOperation` methods remain recovery paths for an executor
that has a documented source-writer close boundary; they still reread the
durable fence and fail closed on a missing, replaced, or active token.

The cmd/cluster regression captures a Begin result from a real weighted
Authority writer before closing it, then exercises the live-result state path.
The End response in that test is a response-shape fixture; the Authority
package test covers a real fence's token removal and digest validation. The
rollout test deliberately does not advance the checkpoint to `hold_ended` or
`closed` from that synthetic response, because doing so would claim the source
token was durably removed. The existing end-and-reopen test covers those
offline checkpoint stages after a real End.

This closes only the live response input boundary. It does not implement owner
drain, target stop/readback, per-member quarantine, a production executor,
cross-directory atomicity, cross-host operation, power-loss recovery, or formal
performance qualification.
