# Weighted Raft commit probe range read (2026-11-28)

`advanceCommitLocked` now keeps its descending current-term/quorum probe inside
one bbolt read transaction. The old path opened one read transaction per
candidate index. The new path still reads every raw WAL value, decodes it, and
applies the existing index, kind, size, term and XXH3 checksum validation before
using its match weight. A missing bucket, missing index, malformed JSON or
checksum mismatch fails the node closed. Only after the read transaction
returns does the existing synchronous hard-state commit publish the new
commit index and notify Apply/replication.

The change is bounded by the existing descending probe and allocates only the
currently decoded entry; it does not cache an unverified term, skip a WAL read,
change quorum or current-term rules, alter Sync/Apply ordering, or change the
wire/volume format. `TestAdvanceCommitRangeReadFailsClosedOnCorruptTail` keeps a
corrupt-tail negative control for the new path.

Validation on the clean tree:

```bash
CGO_ENABLED=0 GOWORK=off go test ./utils/raft
CGO_ENABLED=1 GOWORK=off go test -race ./utils/raft
```

This is a local bbolt transaction-count optimization. No end-to-end write
throughput, cross-host, power-loss, or production engine-switch qualification
is claimed.
