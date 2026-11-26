# Migration rollout command environment binding (2026-11-26)

The rollout coordinator now removes every inherited `CPFS_MIGRATION_*` key that
it owns before appending the current durable phase, migration IDs, destination
and evidence paths. Each external command therefore receives exactly one value
for each coordinator-managed key, even when the parent process had stale
rollout variables. This is local process-environment hygiene; it does not add
service fencing, native/WAL conversion, cross-host, power-loss or production
cutover evidence.
