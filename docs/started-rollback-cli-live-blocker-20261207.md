# Started-rollback CLI live rehearsal blocker (2026-12-07)

The current Auth/Meta same-host target-stop fixtures cannot run the complete
`server migration-rollout started-rollback` action without inventing evidence.
They provide live target processes, a target manifest, stopped markers and a
state inventory, but the CLI also requires a durable rollback phase and
`StartedRollbackIntent` with a bound operation hold, a canonical conversion
receipt, an owner proof bound to the source fence and quiesce digest, an
authenticated Authority endpoint that can prove Begin/End/EndStatus, exact
per-target admin credentials and stop requests, executable-identity-checked
Cancel/Wait helpers, and complete Authority destination/quarantine roots.

The next live rehearsal must generate those artifacts from real Authority and
owner-service operations on an isolated disk4 root, then run the CLI against
real target supervisors. Adding no-op callbacks or hand-written proof JSON
would create a false PASS and is therefore not an implementation path. The
blocker is same-host product-artifact assembly; cross-host and power-loss
qualification remain separate external blockers.
