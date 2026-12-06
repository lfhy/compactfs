# HashiCorp target stop supervisor boundary (2026-12-06)

`cmd/cluster/hashicorp_target_stop_supervisor.go` adds a caller-owned
orchestrator for one target member. It validates the request, returns from the
authenticated target RPC with `accepted`, then runs `CancelTarget`, waits for
`WaitTarget` (retaining the observed exit status, including `-1` for a signal),
optionally obtains a post-wait inventory SHA, and publishes the strict
completion marker. The Authority hold remains the caller's responsibility and
is not ended here.

The completion sidecar is checked before dialing the target, so retries after a
process has exited are idempotent even when the target endpoint is gone. A
different existing binding fails with `ErrMigrationFork`; cancellation,
wait, inventory and publication errors stop the sequence without fabricating a
completion. Callbacks run outside the RPC handler, avoiding self-cancel/wait
deadlock.

This is a lifecycle orchestration boundary, not a distributed drain proof. It
does not itself inspect writes, quarantine directories, end the Authority
operation, grant serving, or qualify cross-directory/cross-host/physical
durability. Tests use isolated roots under `/srv/compactfs-xfs/disk4`.
