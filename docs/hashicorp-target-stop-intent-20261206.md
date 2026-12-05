# HashiCorp target stop intent (2026-12-06)

`fs/cluster/authority/hashicorp_target_stop_intent.go` adds the first durable
boundary for a future production target-stop executor. A marker is canonical,
versioned JSON published with no-replace semantics and file/parent `fsync`.
It binds the rollout migration ID, target migration ID and target digest, the
source fence SHA-256, and the exact target member identity (node, peer,
incarnation, cluster, group, generation and epoch).

Exact retries accept the same bytes. A changed rollout, fence, target or
member fails with `ErrMigrationFork` at publish or `ErrMigrationMismatch` at
inspection. Loads reject symlinks, duplicate or unknown JSON fields, trailing
data, noncanonical bytes, invalid identities and non-UTC timestamps.

The API is deliberately only an intent and binding check. It does not stop a
Meta/Auth process, wait for `Run` to return, prove that writes are drained,
collect a post-stop inventory, or authorize rollback/serving. Those require an
authenticated supervisor and target-member executor in a later step. Tests use
an isolated temporary root under `/srv/compactfs-xfs/disk4`.

Validation for this step:

```text
CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/authority -run 'TestHashiCorpTargetStopIntent' -count=1  PASS
```
