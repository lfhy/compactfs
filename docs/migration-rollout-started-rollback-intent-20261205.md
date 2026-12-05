# Started rollback intent (2026-12-05)

`MigrationRollout` now persists a nested `started_rollback_intent` in the
existing rollout state. `PrepareStartedRollbackIntent` accepts only a durable
`target_confirming`, `release_pending`, or `serving` state with
`start_attempted=true`; it records the origin phase and moves the state to
`rollback_in_progress`. Repeating the exact intent is idempotent, while a
different intent is rejected. The nested protocol is additive and keeps the
existing state versions and their JSON compatibility unchanged.

Before publishing a new intent, the coordinator reads the consensus-owned
source fence from `AuthoritySourceDirectory`. The fence IDs and destination,
the caller-supplied operation token, and both source/operation fence SHA-256
fields must match. `authority.MigrationFenceSHA256` exposes the stable digest
of the fence identity with `OperationToken` excluded; this is the same digest
returned by `BeginMigrationOperation`. `BindStartedRollbackOperation` repeats
the durable fence read and records `hold_started` only for the exact operation
response. The caller must retain the Authority operation hold until a later
executor has completed target drain/quarantine; this commit does not provide
that executor.

Prepare rejects an input that claims either hold flag. `hold_started` can only
be set by `BindStartedRollbackOperation` after the exact durable operation is
re-read, and an ended intent cannot be rebound. This keeps the v1 intent
monotonic while a future executor adds its post-End recovery checkpoint.

`ObserveStartedRollbackOperation` is the post-End ACK-loss primitive. It
accepts only the exact bound operation, re-reads the source fence, and records
`hold_ended` when the token is absent but the base fence digest and identities
are unchanged. A live token, a replacement token, a missing fence, or a
changed digest fails closed. It leaves the rollout in `rollback_in_progress`;
the target/owner executor and final closed-state representation are still
separate work.

`Step` and the legacy offline `Rollback` fail closed when this intent is
present, so a started target cannot be routed through the pre-start rollback
path. Existing rollback states and state versions remain unchanged. The
implementation does not yet perform Meta/Auth drain, target member stop and
readback, per-member quarantine, operation release, or an atomic source-to-
target transition; cross-host and power-loss evidence remain open.

Validation includes strict canonical JSON round-trip and invalid hold/token
cases, a real weighted Authority durable fence plus replicated operation hold
binding, and missing-source-hold refusal. The focused command tests run with
`CGO_ENABLED=0 GOWORK=off`; the Authority digest regression is in
`fs/cluster/authority`.
