# Durable migration rollout controller (2026-11-25)

`cmd/cluster/migration_rollout.go` adds the operator-owned coordinator for a
prepared Authority/native migration bundle. It does not change a volume format,
Authority FSM, or service configuration by itself. The caller supplies the
stopped-service lifecycle commands as direct argv arrays.

`NewMigrationRollout` validates the bundle paths, destination engine, and all
five commands. `Step` obtains the process-shared `utils.LockState` for the
state path and reads the same durable migration ID after every restart. The v1
state file is written with a temporary file, file `fsync`, rename, and parent
directory sync. Its phases are:

1. `prepared`: re-run `ValidateMigrationBundle`, persist `stopping`, and run
   the stop command.
2. `fencing`: persist the intent and run the old-writer fence command.
3. `starting`: re-run the bundle preflight, persist the intent, and start the
   target.
4. `target_confirming`: require the confirm command to emit canonical v2 JSON
   on stdout with the rollout ID, Authority/native migration IDs, target engine
   and version, a non-empty target identity, `accepted_writes: 0`, and
   lowercase SHA-256 digests for Meta quiesce, Auth quiesce, and native/service
   drain evidence. Each evidence record must be canonical and carry the same
   rollout and bundle IDs before its digest is produced. Any stderr, trailing
   bytes, unknown field, identity mismatch, missing digest, or non-zero write
   count is rejected. The bundle is preflighted again before `serving` is
   persisted.

Commands are executed without a shell and receive `CPFS_MIGRATION_ID`, the
current phase, both prepared migration IDs, and the destination engine/version.
The operator must make every command idempotent for that ID. A successful exit
code alone is never a target-serving authorization.

`Rollback` is accepted only before `serving`. Its canonical v2 proof carries the
same three evidence digests and additionally requires
`target_serving: false`. It persists
`rollback_in_progress`, then requires the rollback command to emit canonical
rollback proof with matching IDs, `target_serving: false`, and
`accepted_writes: 0`. Authority and native destinations are quarantined one at
a time and their returned manifests are checked against the persisted IDs. A
partial quarantine leaves the phase retryable; the controller makes no
cross-directory atomicity claim. If the process crashes while the durable
phase is `rollback_in_progress`, a later `Step` reruns the idempotent rollback
proof and each missing quarantine independently, and writes `rolled_back` only
after both destinations are complete. A serving target must be handled by the
service's normal fenced failover procedure, not this offline rollback API.

The controller uses a process-shared state file lock rather than an in-process
mutex. The implementation and tests cover restart after command failure,
canonical proof rejection, target bundle revalidation, rollback-proof failure,
quarantine retry, and serving-state tamper detection. These tests use isolated
temporary directories and helper subprocesses; they do not prove cross-host
network behavior, physical power-loss recovery, or production cutover.
