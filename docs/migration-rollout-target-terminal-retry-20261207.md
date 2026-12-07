# Started-rollback target checkpoint terminal retry (2026-12-07)

## Defect

`PersistStartedRollbackTargetProofCheckpoint` validated a live Authority
`Begin` response before loading the durable checkpoint. Retrying an already
completed target stage therefore still needed a new live result even though no
checkpoint change was possible. A missing or ended operation could make a safe
terminal retry fail.

## Change

- Validate the target proof shape and immutable intent binding before any live
  operation check. The binding includes migration IDs, destination, operation
  token, source/operation fence digests, destination map digest and quarantine
  map digest.
- Compute the canonical target proof digest directly from the validated proof.
- Load and bind the checkpoint before remote validation.
- At `target_stopped`, `quarantine_partial`, `hold_ended` or `closed`, accept
  only the same target proof digest and return without a live `Begin` result.
- At `owner_drained`, retain the existing live-result validation, require it to
  reproduce the same canonical digest, and advance to `target_stopped` with the
  unchanged durable-checkpoint path.
- Factor owner/target intent binding into one helper used by both checkpoint
  recovery and full source-fence proof validation.

No checkpoint, proof or volume format changed.

## Regression coverage

The existing started-rollback lifecycle regression now covers:

- an `owner_drained` target retry with an empty result still fails closed;
- a `target_stopped` retry with an empty result succeeds;
- a different target proof at `target_stopped` is rejected;
- owner terminal retry, target propagation, quarantine, hold-ended and closed
  recovery continue to pass.

Command:

```bash
CGO_ENABLED=0 GOWORK=off go test ./cmd/cluster -run 'StartedRollback' -count=1
```

Result: PASS.

## Remaining scope

This is local durable-state recovery evidence. The complete product
started-rollback CLI still needs real durable intent, owner proof, target
lifecycle, quarantine and End artifacts. Cross-host networking, physical power
loss, cross-directory atomicity and formal performance remain unqualified.

