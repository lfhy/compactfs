# Started-rollback End recovery from hold_ended (2026-12-07)

`PersistStartedRollbackEndCheckpoint` now accepts a retained
`hold_ended` checkpoint as well as `quarantine_partial`. This is the crash
path where the authenticated Authority End succeeded and the sidecar advanced
to `hold_ended`, but the process stopped before writing `closed`.

The helper still observes and validates the token-absent End response, exact
durable operation identity and checkpoint binding. A `quarantine_partial`
record first advances to `hold_ended`; an existing `hold_ended` record is
advanced only to `closed`. It never reopens the operation token or repeats a
target/quarantine action.

The regression test performs the interruption at the durable boundary and
verifies the subsequent checkpoint transition. It covers same-host state and
filesystem recovery only; real product CLI rehearsal, cross-host networking,
physical power loss, cross-directory atomicity and formal performance remain
OPEN.

The durable checkpoint is now loaded and bound before any Authority
observation. A validated `closed` checkpoint returns success with no live End
result, so finalization remains idempotent after the Authority service or its
credentials have been retired. The test also covers this terminal path with
zero operation/result values.
