# Weighted Authority proposal completion proof

`utils/raft.Node.ProposeInTermProof` returns the proposal index, term, applied
index, role and ready state captured while the weighted proposal gate and state
mutex are held after the exact command has been applied locally. This lets
`fs/cluster/authority.weightedTransact` validate the same term/leader/ready
boundary without taking a second full Raft `Status()` snapshot.

The proof is only a local completion observation. The caller still checks the
pre-proposal term and `activeTerm`; any mismatch returns `ErrIndeterminate`.
Quorum durable commit, local native Apply, Sync, RF3 receipts, and the
legacy `Propose`/`ProposeInTerm` index/error APIs are unchanged. A proof is not
a new quorum or cross-process lease, and this step has no end-to-end throughput
qualification.

`CGO_ENABLED=0 GOWORK=off go test ./utils/raft ./fs/cluster/authority` and the
same packages under `CGO_ENABLED=1 GOWORK=off go test -race` passed before the
commit.
