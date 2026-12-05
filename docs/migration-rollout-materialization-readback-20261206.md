# Materialization marker target-readback gate (2026-12-06)

After `StartCommand`, `MigrationRollout` now revalidates the bound HashiCorp
materialization checkpoint before invoking target confirmation or the scoped
initialization transition. The check recomputes the canonical marker digest
against durable rollout state and rejects drift as proof failure. This closes
the marker TOCTOU window between target start and readback while retaining the
existing target inventory and member readback checks.

The gate is additive: rollouts without a materialization marker keep their
existing path. It does not start a HashiCorp node, convert weighted WAL, grant
serving, provide cross-directory atomicity, or qualify cross-host/power-loss
behavior.
