# Whole-file batch post-commit proof (2026-12-02)

The optional whole-file batch final path now uses the exact Authority range
proof lane when the placement store exposes it. `direct.publish_commit_close_batch`
still applies every placement command and the dependent namespace command, with
the original native Apply/Sync and quorum boundaries. After that range succeeds,
`PreparedExternalCommitBatch.PublishCommitted` may consume the one-use proof and
skip only the duplicate metadata barrier that would otherwise repeat the same
post-range durability check. Missing, stale, foreign, revoked or orphan-pending
proofs use the original `SyncMetadata` path; confirmation errors fail closed.

This is an optional capability. Old peers, scalar publication, canonical hits,
history/CDC and stores without the proof committer retain their existing paths.
No volume or wire format changed, and the proof is process-local and never
persistent. RF3 receipts, Lease/Fencing/CAS, placement/native Sync, namespace
native Sync and the `durable_closed` acknowledgement boundary are unchanged.

Focused tests cover proof consumption and fallback, whole-file batch success,
and the exact proof lane on a three-voter fixture. The repository gate was run
with pure-Go tests, Files/core race tests, vet and build; this mechanism result
is not a formal throughput qualification or cross-host/power-loss evidence.
