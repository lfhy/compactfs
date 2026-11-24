# Weighted Authority write-path hot path (2026-11-25)

`weightedTransact` already loaded a complete `Status` immediately after
entering the serialized Authority gate. Before this change it first called
`Status()` only to test `Active`, then called it again to construct the
proposal state. The first call copied `DomainApplied` and read the Raft status
without adding a separate safety boundary; the second call still performs the
full role/ready/active/pending check used to construct the entry.

The redundant precheck was removed in `fs/cluster/authority/weighted_authority.go`.
The quorum proposal, local Apply, post-proposal active check, native Sync, and
error/confirmation boundaries are unchanged. The HashiCorp post-proposal
integrity read remains in place; this change does not weaken journal/hash
verification. Authority unit tests, race tests, the full test/vet/build gates
must be rerun after any future write-path change.

This is a source-level hot-path reduction. No throughput or latency number is
claimed until a fresh, isolated disk4 comparison is run against the same
current source and workload.
