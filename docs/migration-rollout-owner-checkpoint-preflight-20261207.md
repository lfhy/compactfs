# Started-rollback owner checkpoint preflight (2026-12-07)

The staged `started-rollback-owner-proof` action persists its `owner_drained`
checkpoint through the explicit `--started-rollback-checkpoint` input. CLI
validation previously omitted that input, so a missing path was discovered
only after live Authority status/Begin/Proof work had started.

The owner-proof preflight now requires a non-empty checkpoint path and fails
before constructing or contacting the Authority client. The focused regression
checks both the complete valid input set and the missing-checkpoint negative.

This is local command-input validation only. It does not add a target-process
CLI lifecycle, cross-directory transaction, cross-host networking, physical
power-loss evidence or formal performance qualification.
