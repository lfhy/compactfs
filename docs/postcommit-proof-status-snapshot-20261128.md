# PostCommit proof status snapshot reuse

Weighted `PostCommitProof` mint and consume paths now take the complete
Authority journal snapshot once and decorate it with one captured weighted
Raft status. Previously `Authority.Status()` decorated the journal snapshot
with `engine.Status()` and the proof path immediately read `engine.Status()` a
second time for the same cut.

The change removes only the duplicate local Raft status lock read. The proof
still holds `raftApplyMu`, checks the dynamic leader/term/ready state, compares
the complete `DomainApplied` map and stable application cut, and falls back to
the ordinary fresh `ViewBarrier` on any mismatch. Proposal quorum, native
Apply, native Sync, RF3, fencing, and the one-use/revoke contract are
unchanged.

Validation is the Authority normal/race suite, the full pure-Go test and vet
suites, and the pure-Go product build. The local status-read reduction is not
an end-to-end throughput qualification.
