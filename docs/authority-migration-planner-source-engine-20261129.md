# Weighted source migration planner ownership

`PlanAuthorityMigrationTo` now reads and validates the persisted source engine identity before checking for foreign consensus state. This matters for a real weighted Authority: its durable `raft/` directory belongs to the source engine and must be available while planning a weighted→HashiCorp manifest.

The migration-only check permits that source-owned `raft/` directory only after the source marker has identified the engine as weighted Raft. HashiCorp state names (`hashicorp/`, its marker, store, snapshots, and bootstrap file) remain rejected. The normal Authority open/start ownership gate still uses the strict foreign-state check, so this change does not permit in-place engine switching or serving from a mixed directory.

The authority package covers both cases: a weighted source with `raft/` plans successfully, while a paired source with the same directory still returns `ErrEngineConflict`. The planner continues to emit only a manifest; WAL/native conversion, operator drain/fence, cross-host transfer, and power-loss durability remain outside this step.

Validation for this step is the focused authority planner test. Full package, race, repository, vet, and pure-Go build gates remain required before commit.
