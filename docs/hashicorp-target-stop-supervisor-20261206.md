# HashiCorp target stop supervisor boundary (2026-12-06)

`cmd/cluster/hashicorp_target_stop_supervisor.go` adds a caller-owned
orchestrator for one target member. It validates the request, returns from the
authenticated target RPC with `accepted`, then runs `CancelTarget`, waits for
`WaitTarget` (retaining the observed exit status, including `-1` for a signal),
optionally obtains a post-wait inventory SHA, and publishes the strict
completion marker. `RequireInventory` is an explicit mode for started-rollback
consumers: it requires a canonical lower-case SHA-256 inventory from the
callback and rejects an existing completion that lacks one; the default remains
compatible with stop-only callers. The Authority hold remains the caller's
responsibility and is not ended here.

The completion sidecar is checked before dialing the target, so retries after a
process has exited are idempotent even when the target endpoint is gone. A
different existing binding fails with `ErrMigrationFork`; cancellation, wait,
inventory and publication errors stop the sequence without fabricating a
completion. In strict mode, empty, uppercase or padded inventory digests fail
before publication, and a legacy empty-inventory marker is not treated as
complete. Callbacks run outside the RPC handler, avoiding self-cancel/wait
deadlock.

This is a lifecycle orchestration boundary, not a distributed drain proof. It
does not itself inspect writes, quarantine directories, end the Authority
operation, grant serving, or qualify cross-directory/cross-host/physical
durability. Tests use isolated roots under `/srv/compactfs-xfs/disk4`.
