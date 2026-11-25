# Weighted Authority post-proposal status hot path

`weightedTransact` already waits for the exact command to complete local Apply.
The previous success path then called `engine.Status()` once more only to check
that the runtime was still active. That snapshot takes the Raft mutex and
constructs a full status value.

`ProposeInTermProof` now captures index, term, applied index, role and ready
state while the proposal gate/state mutex is still held after local Apply.
`weightedTransact` checks that completion proof and `activeTerm`: the node must
be leader, ready, and in the term captured before proposal. A term or
leadership change still returns `ErrIndeterminate`; quorum append, local Apply,
native watermarks, RF3 receipts, and all Sync boundaries are unchanged. The
legacy `Propose`/`ProposeInTerm` index/error APIs remain compatible.

This is a local allocation/lock reduction only. It has no endpoint throughput
qualification yet; the 2026-11-25 short comparison still measured the existing
per-operation RF3/Meta/Sync confirmation cost as the dominant latency.
