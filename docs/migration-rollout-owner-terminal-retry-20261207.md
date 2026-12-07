# Started-rollback owner checkpoint terminal retry (2026-12-07)

## Defect

`PersistStartedRollbackOwnerProofCheckpoint` validated the caller's live
Authority `Begin` result before it inspected the durable checkpoint. A retry
after the checkpoint had advanced to `target_stopped` still had to obtain a
new live result. If the operation was unavailable or the caller only replayed
the persisted owner proof, the idempotent terminal retry failed before the
helper could observe that no further owner work was needed.

The checkpoint itself was not mutated by the failed retry. The defect was in
the recovery contract: an already completed owner stage was not terminal
without a new Authority response.

## Change

- Require an owner proof and validate its canonical shape before any
  checkpoint action.
- Bind the proof migration IDs, destination, operation token, source fence
  digest and operation fence digest to durable started-rollback intent.
- Reject an owner proof whose `AuthorityService` differs from durable state,
  including on a terminal retry.
- Load and bind the checkpoint before calling Authority proof validation.
- A checkpoint at `target_stopped` or later now returns successfully without a
  live `Begin` result. It remains byte/digest-bound to the durable intent.
- At `owner_drained`, the same proof still requires a live `Begin` result and
  must match the retained owner proof digest.
- At `prepared`, or when no checkpoint exists, the existing live-result
  validation and `prepared -> owner_drained` advancement remain unchanged.

No persisted format, checkpoint stage or volume format changed.

## Regression coverage

`TestPrepareStartedRollbackOwnerProofRetainsExactEvidence` now covers:

- an owner retry after `target_stopped` with an empty result succeeds;
- a foreign Authority service is rejected even at that terminal stage;
- an `owner_drained` retry with an empty result still fails closed;
- the existing exact-digest retry, target proof, quarantine and End sequence
  continues to pass.

Command:

```bash
CGO_ENABLED=0 GOWORK=off go test ./cmd/cluster -count=1
```

Result: PASS.

## Remaining scope

This is local durable-state recovery evidence. The full product
started-rollback CLI still needs real preparation, owner, target,
quarantine and End artifacts against live processes. Cross-host operation,
physical power loss, cross-directory atomicity and formal performance remain
unqualified.

