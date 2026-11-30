# Public first-start seed rollback rehearsal (2026-12-01)

The rollout test now drives the public `MigrationRollout.Rollback` API with a
real initializing seed inventory, canonical per-member restore sidecars and
bundle, a conversion receipt, and durable rollout state. The completed target
inventory is removed to model rollback before first-start completion. The
public rollback proof and evidence gates run, then the seed-specific rollback
validator quarantines every member directory; the rollout state reaches
`closed`.

Normal and `-race` focused tests pass from an isolated disk4 directory. The
receipt uses synthetic test evidence and this remains a local operator-flow
rehearsal: it does not convert weighted WAL, prove an external service fence,
or qualify cross-host or power-loss behavior.
