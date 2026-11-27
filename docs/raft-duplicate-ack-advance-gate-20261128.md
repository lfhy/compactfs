# Raft duplicate-ACK commit-advance gate

The weighted Raft replication and read-barrier paths now call
`advanceCommitLocked` only when an accepted response changes that peer's
durable `match` index or `VotingReady` state. A duplicate ACK for the same
index and readiness no longer rescans the uncommitted WAL tail. A changed
`next` value alone does not alter quorum input, so it does not need a commit
scan.

The original `advanceCommitLocked` path remains responsible for every commit
candidate and still performs its existing entry/index/checksum validation,
current-term rule, synchronous hard-state persistence, Apply notification and
replication notification. This is a local scheduling/allocation reduction; it
does not change quorum weights, term fencing, ACK acceptance, WAL format,
Sync, native Apply, RF3, or confirmation semantics. No end-to-end throughput
qualification is claimed.
