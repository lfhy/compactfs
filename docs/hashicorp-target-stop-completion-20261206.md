# HashiCorp target stop completion marker (2026-12-06)

`fs/cluster/authority/hashicorp_target_stop_completion.go` adds a durable
completion artifact for the external supervisor boundary. It binds the exact stop
intent SHA, member ID and supervisor ID, records the observed process exit
status (`-1` means signal termination, `0..255` are normal exit codes), and
records a canonical UTC completion time. An optional lower-case SHA-256 binds a
separately collected post-stop target inventory.

The marker is strict canonical JSON, bounded and descriptor-read, rejects
symlinks/duplicate/unknown/trailing fields, and is published with no-replace
file/parent synchronization. Exact retries are idempotent; changed bytes are
`ErrMigrationFork`. `InspectHashiCorpTargetStopCompletion` checks all supplied
bindings without reading process state.

This is an evidence format only. It does not stop a process, wait for `Run`,
collect the inventory, release the Authority hold, authorize serving or prove
cross-directory/cross-host/physical durability. Tests use isolated roots under
`/srv/compactfs-xfs/disk4` and pass normal/race focused runs.
