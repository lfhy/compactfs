# Started-rollback End finalization (2026-12-07)

`server migration-rollout started-rollback-end` is the final explicit stage
after every target proof member has reached `quarantine_partial`. It checks
that the retained target proof and checkpoint digest match, requires the full
member set to be recorded, and keeps the exact Authority operation inside the
owner barrier while calling authenticated `operation.end`.

If the End response is lost, the command reads authenticated status and uses
the token-absent fence only when the exact operation is gone; any active or
different operation fails closed. The durable state is then advanced through
`hold_ended` and `closed` with the existing end-result validator. Repeated
finalization is idempotent for a closed checkpoint and never reopens a token.

This closes only the staged same-host finalization boundary. It does not add
cross-host or physical power-loss evidence, cross-directory atomicity, or
formal performance qualification.
