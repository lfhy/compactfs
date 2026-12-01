# Authority migration-fence snapshot gate

2026-12-01 adds an explicit public API gate for a durable migration fence.
`CreateHashiCorpSnapshot` and `CreateLocalSnapshot` now return
`ErrMigrationFenced` immediately after acquiring the Authority gate when the
replicated fence is present. Previously the fence deactivated the runtime
first, so callers could see only `ErrNotLeader` before the snapshot FSM reached
`captureAppliedImage`'s existing fail-closed check.

The snapshot format and retained control record are unchanged. The gate does
not permit a snapshot while fenced: CPFSAIM1 and the weighted snapshot envelope
do not carry migration-fence state, so the fence must be cleared through
consensus before snapshot creation is allowed. `TestMigrationFenceRejectsHashiCorpSnapshot`
reproduces the durable install path and checks the public error identity.

This is a local API/error-contract regression test. It is not cross-host,
power-loss, operator-drain, WAL/native conversion, or performance evidence.
