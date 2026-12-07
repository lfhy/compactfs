# Started-rollback CLI owner-proof wiring

2026-12-07

`server migration-rollout started-rollback` now consumes a live authenticated
Authority operation proof instead of treating a pre-existing owner-proof file
as the source of truth. The command requires explicit `authority-service`
(`meta` or `auth`), a separate callback `owner-evidence` path, and explicit
owner identity and incarnation values. It still requires the final
`owner-proof` path as a durable restart artifact.

For each owner-proof callback, the command uses the configured Authority
endpoint and admin credentials to call `operation.proof` for the exact durable
operation tuple; the explicit `meta`/`auth` service must also match the
Authority control endpoint path. `PrepareStartedRollbackOwnerProof` rejects missing,
non-canonical or unbounded evidence, checks that the returned fence source
NodeID and incarnation equal the explicit owner values, and retains the raw
callback evidence with no-replace semantics. `RetainStartedRollbackOwnerProof`
then publishes the canonical owner envelope at the explicit owner-proof path;
same-byte retries succeed and any drift, symlink or partial file fails closed.
No status response, process exit code, local lease or inferred identity is
accepted as owner proof. The wiring does not stop targets, quarantine roots,
call Authority End, grant serving, or claim cross-host or power-loss safety.

Focused `CGO_ENABLED=0 GOWORK=off go test ./cmd/cluster ./cmd/server` was run
after the implementation; the owner-proof and CLI validation tests pass.
The full repository gates and race run remain required before committing.
