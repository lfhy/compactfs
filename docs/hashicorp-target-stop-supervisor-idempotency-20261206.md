# Target-stop supervisor duplicate-cancel boundary (2026-12-06)

`RunWithHashiCorpTargetStop` cancels the target Run context from the accepted
product callback. A separate coordinator using `HashiCorpTargetStopSupervisor`
may then call its `CancelTarget` hook while that cleanup is already in progress.
The supervisor now recognizes one explicit sentinel,
`ErrHashiCorpTargetStopAlreadyStopping`, as the idempotent result of that
repeated cancellation. It still rejects arbitrary cancellation errors before
`WaitTarget`, optional inventory and completion publication.

`TestHashiCorpTargetStopSupervisorAcceptsAlreadyStoppingCancel` proves the
classified path reaches Wait and publishes a completion marker. Existing
cancel-error tests retain the fail-closed behavior for unrelated errors. This
is a local ordering/API boundary; it does not connect a production coordinator
to Authority End, owner drain, target readback, quarantine, cross-host traffic
or physical power-loss recovery.
