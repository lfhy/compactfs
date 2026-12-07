# Started-rollback target-proof preparation (2026-12-07)

`server migration-rollout started-rollback-target-proof` is the staged target
boundary after `owner_drained`. It requires an active authenticated Authority
operation, a matching owner proof/checkpoint, explicit per-member target
endpoints and credentials, stop requests, Cancel/Wait hooks, completion and
intent directories, and manifest-bound state directories. The action re-enters
the owner barrier with the exact operation token before any target callback.

The target set runs the existing accepted → stopped-marker → all-members
inventory → completion sequence, with bounded parallelism only where the
caller supplied independent paths. Every completion inventory digest must
equal the durable started-rollback target inventory digest. The action builds
the canonical target proof, retains it with no-replace semantics, and advances
the checkpoint only to `target_stopped`. It never quarantines a root or calls
Authority `End`; failures leave the active operation and target markers for an
idempotent retry.

This is a staged same-host assembly boundary. It does not qualify the complete
rollback lifecycle, cross-directory atomicity, cross-host networking,
physical power loss, or formal performance.
