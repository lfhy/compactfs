# Started rollback live proof response

`MigrationRollout.ValidateStartedRollbackProofResult` consumes an owner or
target `MigrationStartedRollbackProof` together with the authenticated live
Authority Begin response. It validates the exact intent identity, operation
token, immutable base-fence digest, source fence IDs, owner service and target
map digests without calling the offline bbolt fence reader.

`ValidateStartedRollbackProof` remains the recovery method for an executor
that has closed the source writer before rereading the durable fence. The new
method only removes the live-writer read hazard; it does not authenticate an
owner drain or target stop by itself. Existing strict proof fields still need
to be emitted by a future authenticated owner/target lifecycle API, and the
repository has no such production executor yet.

The regression uses a real weighted Authority to create the Begin response and
binds both owner and target proofs through the live-result validator. It does
not claim that the fixture has performed owner drain, target stop/readback,
quarantine, operation End, cross-directory atomicity, cross-host operation,
power-loss recovery, or formal performance qualification.
