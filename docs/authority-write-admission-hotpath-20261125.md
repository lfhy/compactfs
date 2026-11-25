# Authority write-admission status hot path

Weighted and HashiCorp write admission only needs scalar journal fields plus
the current engine role, term, readiness, and activation proof. The prior code
called `Authority.Status()`, which also cloned the complete `DomainApplied` map
under the Authority read lock on every proposal.

`transactStatus` now copies the scalar state without that map, then each engine
decorates it with its live role/term proof. Apply, recovery, snapshot, view,
and diagnostic paths still use the full status map. This reduces local
allocation and lock-held copying while preserving the same admission checks.

The change does not alter quorum append, native Apply, RF3 receipts, Sync, or
fencing. It has no standalone endpoint throughput qualification; the detached
short-matrix evidence still identifies per-operation durable confirmation as
the dominant cost.
