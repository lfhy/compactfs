# Durable migration rollout controller (2026-11-25)

`cmd/cluster/migration_rollout.go` adds the operator-owned coordinator for a
prepared Authority/native migration bundle. It does not change a volume format,
Authority FSM, or service configuration by itself. The caller supplies the
stopped-service lifecycle commands as direct argv arrays.

For a HashiCorp target, the operator may also provide a canonical source
inventory and source member-directory map. With those fields, the `starting`
intent is persisted after stop/fence, then the coordinator calls
`ExecuteHashiCorpTargetStateMigration`, rechecks the destination inventory, and
only then runs the target start command. The transfer is idempotent, so a crash
in this window retries the same member materialization. A target quarantine
directory is required; rollback proof is checked first, then
`RollbackHashiCorpTargetStateMigration` runs before the Authority/native
quarantines. The canonical source-inventory SHA-256 is stored in the rollout
state and must match on every resume before another transfer. These are still
per-directory operations without a cross-directory transaction.

`NewMigrationRollout` validates the bundle paths, destination engine, and all
five commands. `Step` obtains the process-shared `utils.LockState` for the
state path and reads the same durable migration ID after every restart. The v1
state file is written with a temporary file, file `fsync`, rename, and parent
directory sync. Its phases are:

1. `prepared`: re-run `ValidateMigrationBundle`, persist `stopping`, and run
   the stop command.
2. `fencing`: persist the intent and run the old-writer fence command.
3. `starting`: persist the intent, optionally materialize and revalidate
   HashiCorp member state, and start the target.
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

The evidence files have versioned semantic envelopes. Meta/Auth fencing writes
`compactfs-migration-fence-evidence` v1 with a service kind and the nested
authenticated `MigrationAdminResult`; native drain writes
`compactfs-migration-drain-evidence` v1 with its confirm/rollback phase and
drain payload. The coordinator rejects arbitrary, stale or cross-service
records before comparing their SHA-256. This binds the local proof input but
does not establish native/WAL conversion, cross-host or power-loss evidence.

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
HashiCorp three-member transfer before start, target-state rollback, quarantine
retry, and serving-state tamper detection. These tests use isolated
temporary directories and helper subprocesses; they do not prove cross-host
network behavior, physical power-loss recovery, or production cutover.
