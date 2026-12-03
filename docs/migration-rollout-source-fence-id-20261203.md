# Bind a rollout to its existing source fence

A receipt-backed HashiCorp migration already has a durable source fence before
its seed and restore bundle can be prepared. Creating a different rollout ID
afterwards breaks the real fence identity and external command idempotency.

The first public `MigrationRollout.Step` now reuses the receipt's source fence
ID after checking the actual stopped source database, canonical receipt and
weighted membership evidence. The source preflight and binding each reread
their own stable evidence before external actions. The fence must match the Authority/native
migration IDs, destination engine and stable source cut. Its canonical SHA-256
must equal the receipt's source fence digest; membership fence ID, config hash
and canonical SHA-256 must match the same receipt. The receipt's native
migration ID must match the validated native manifest.

The ID and receipt digest come from the same validated receipt object before
any rollout state is written. A rollout without a receipt keeps the random
32-character lowercase hex ID generation.

Before external commands in the prepared, stopping, fencing, starting and
target-confirming phases, Step repeats the source identity check and requires
the persisted rollout ID to equal that source fence ID. It fails closed on a
historical mismatch and never silently rewrites an ID already used by external
commands or holds. Status and Rollback retain their existing semantics, so
this stricter forward path does not prevent inspection or recovery.

This source identity binding does not start target Raft or convert weighted
WAL/native state. Opened-root finalization, complete operator lifecycle,
cross-host and physical power-loss qualification remain separate work.

The focused normal source-binding suite passed in 6.384s and its focused race
selection in 7.555s. Complete `cmd/cluster` normal/race passed in 6.944s /
127.843s; full pure-Go repository tests, `go vet ./...`, and the trimpath
product build passed. The old production comparison is retained under
`/srv/compactfs-xfs/disk2/cpfs-rollout-id-20261203-8d5cdaw6/receipt-old/` and
fails with exit 1; the current focused log is in `receipt-current-2/`.
