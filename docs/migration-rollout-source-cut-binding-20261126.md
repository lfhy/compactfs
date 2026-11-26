# Migration rollout source-cut binding (2026-11-26)

The target-confirming path now validates the rollout bundle before accepting
evidence and passes the bundle's canonical `Authority.Source` cut into the
Meta/Auth evidence validator. The nested durable fence must match that cut as
well as the migration IDs and destination; matching IDs alone cannot authorize
a different Authority history.

Rollback uses the prepared Authority manifest directly instead of re-running
the HashiCorp target inventory preflight. That keeps post-start rollback's
separate inventory proof semantics while still binding Meta/Auth evidence to
the published Authority source cut. A changed source manifest or wrong source
cut fails closed before serving or quarantine.

This is local manifest/evidence binding. It does not provide a native/WAL
converter, cross-directory transaction, cross-host network, power-loss or
production default-engine qualification.
