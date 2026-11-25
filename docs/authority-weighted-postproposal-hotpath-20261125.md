# Weighted Authority post-proposal status hot path

`weightedTransact` already waits for `ProposeInTerm` to return, which means the
exact command has completed local Apply. The previous success path then called
`Authority.Status()` once more only to check that the runtime was still active.
That snapshot clones the persisted domain-watermark map and reads the Raft
status again.

The path now checks the same proof directly from the weighted engine status and
the activation term: the node must still be leader, ready, error-free, in the
term captured before proposal, and `activeTerm` must match that term. A term or
leadership change still returns `ErrIndeterminate`; quorum append, local Apply,
native watermarks, RF3 receipts, and all Sync boundaries are unchanged.

This is a local allocation/lock reduction only. It has no endpoint throughput
qualification yet; the 2026-11-25 short comparison still measured the existing
per-operation RF3/Meta/Sync confirmation cost as the dominant latency.
