# Started rollback owner-proof materializer

`PrepareStartedRollbackOwnerProof` consumes an authenticated
`authority.migration.operation.proof` response and explicit owner identity.
It retains callback-scoped evidence at a symlink-safe no-replace path,
requires bounded canonical JSON and byte-identical retries, hashes those
exact bytes, and emits the strict owner proof envelope.

It does not infer drained state from Authority status, process exit, or a
timeout; it does not stop targets, quarantine roots, release Authority, or
qualify cross-host or power-loss behavior.
