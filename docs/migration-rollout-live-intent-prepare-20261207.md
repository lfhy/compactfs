# Live started-rollback intent preparation (2026-12-07)

`MigrationRollout.PrepareStartedRollbackIntentResult` now accepts an authenticated Authority Begin response and durably moves a target/release-pending/serving rollout into `rollback_in_progress` without reopening the source bbolt store. It validates the response's operation token, immutable fence digest, migration IDs and destination against the rollout state before publishing the nested started-rollback intent. Repeating the exact intent is idempotent; a response or identity drift fails closed.

This closes the live Begin → durable intent binding seam needed by a future product-owned artifact generator. It does not generate owner-drain or target-stop proof, create helper processes, quarantine roots, release Authority, or qualify cross-host/power-loss behavior. The existing offline preparation and separate operation bind paths remain compatible.

The real weighted Authority fixture exercises the live Begin response path and then continues through checkpoint/proof validation under normal and race package gates.
