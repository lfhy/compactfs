# HashiCorp target state materialization

`MaterializeHashiCorpTargetState` copies already materialized HashiCorp Raft
state for every target member into fresh destination directories. It first
validates the target manifest and reads the source `engine-identity.json`,
`bootstrap-state.json`, `raft.db`, and snapshots through the existing bounded
inventory. Each missing destination is copied into a deterministic sibling
staging directory, fsynced, re-inspected, and published with its own rename.
An existing destination is accepted only when its complete inventory record is
identical to the source record.

The executor never creates a Raft store, converts weighted journal entries,
rewrites a snapshot, starts a node, or changes the Authority migration marker.
The source must be stopped by the operator; this API has no process lock and
rechecks the source inventory after copying to reject a concurrent change. The
renames are per member, so a crash can leave a partial set of published
directories. `QuarantineHashiCorpTargetState` validates each published member
and moves it to a separate quarantine directory; the move is retryable and does
not delete data or authorize service.

The quarantine directory uses a SHA-256 suffix of each NodeID to avoid treating
an operator-controlled NodeID as a path. This is an offline staging primitive,
not evidence of a real three-host migration, WAL conversion, power-loss
durability, or production cutover. `StartHashiCorpRaft` still requires the
durable per-member state before a non-empty multi-member group can serve.
