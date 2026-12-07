# Started-rollback helper executable binding (2026-12-07)

`server migration-rollout started-rollback` now resolves each explicit Cancel/Wait helper to a canonical executable and records its SHA-256 while loading the runtime descriptor. Every invocation re-hashes that exact file before `exec`, so a helper replacement between retries fails closed before a target lifecycle callback runs. Missing helpers are rejected during executor construction rather than after an Authority or target RPC has started.

The guard is local to the host and rechecks the file immediately before `exec`; it is not an exec-FD pin and does not provide cross-host fencing, owner drain, target stop proof, Authority End, quarantine atomicity or power-loss recovery. The existing shell/empty-command rejection and legacy `step`/`rollback` paths are unchanged.

Focused normal and race tests cover canonical binding, replacement rejection and missing-helper rejection. No full started-rollback CLI qualification is claimed because the durable owner/target artifact chain remains incomplete.
