# Bounded batch durable-range verification

2026-11-27 `ProposeBatchInTerm` now verifies its already-applied batch with
one bbolt read transaction through an expected-range verifier, instead of
opening one read transaction per entry. The range is capped by the existing
batch count and per-entry limits; every durable entry still undergoes index,
semantic, and checksum validation before the success result is returned. A
proposal checksum mismatch stops at the same entry and keeps the old
`ErrNotLeader` result, while missing or malformed durable data still fails the
node closed.

The local synchronous write transaction, quorum ACK rules, native Apply
ordering, WAL format, and confirmation boundary are unchanged. This is a
bounded local read-path optimization; no end-to-end throughput qualification
is claimed.
