# HashiCorp target-stop accepted marker (2026-12-06)

`fs/cluster/authority/hashicorp_target_stop_accepted.go` adds the versioned,
canonical `hashicorp-target-stop-accepted.json` marker owned by the target
member directory. It binds the exact canonical intent path and SHA-256,
member ID, authenticated caller ID and UTC `AcceptedAt`; the canonical bytes
have a stable SHA-256 identity. Publication uses a temporary 0600 file,
exclusive no-replace linking, descriptor-backed reads, symlink/path guards and
a parent-directory fsync. Exact retries return the same durable acknowledgement;
different bytes fail with `ErrMigrationFork`.

The target-stop handler now loads an existing marker or publishes one before
invoking the optional supervisor callback and before returning the legacy
`HashiCorpTargetStopAccepted` response. A callback rejection therefore leaves
the target-owned acceptance identity durable, while a later exact request can
retry the callback and return the same `AcceptedAt` and marker digest.
Malformed, noncanonical, symlinked or mismatched markers fail closed. The
marker proves only target-owned acceptance of the exact intent. It does not
prove queue delivery, process stop, drain, inventory, completion/End,
cross-directory atomicity, cross-host behavior or power-loss durability.

Focused authority tests pass with `CGO_ENABLED=0 GOWORK=off` and with the
race detector (`CGO_ENABLED=1 GOWORK=off`), covering first/exact/concurrent
publication, fork and malformed/symlink rejection, plus callback rejection
and exact retry behavior. This is local protocol evidence; no production
serving or rollback authorization is added.
