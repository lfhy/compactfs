# ReadBarrier committed-term lookup reuse

2026-11-27 `utils/raft.ReadBarrier` now carries the successful committed-entry
term lookup into its fresh quorum round only when the captured `last` is the
same index as `state.Commit`. The round still rechecks availability, role and
term under `Node.mu`; a changed target or a non-stable tail performs the
original `termAtLocked` read. Lookup errors remain fail-closed.

This removes one redundant bbolt `View`/JSON/checksum lookup from the steady
state exact-commit read path. It does not reuse a quorum response, read ID,
commit proof, or data across barriers, and it does not change WAL, Sync,
quorum, Apply, snapshot, or wire behavior. Existing read tests continue to
cover no-WAL steady reads, delayed ACKs, unapplied tails, term changes and
failed rounds. The change is a local hot-path optimization, not an end-to-end
throughput qualification.
