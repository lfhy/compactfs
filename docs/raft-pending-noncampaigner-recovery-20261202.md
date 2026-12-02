# Weighted pending tail and non-campaigning voters (2026-12-02)

A real Files SIGKILL recovery failure exposed an availability defect in the
weighted remote-before-local pending proposal optimization. The old leader
could send an uncommitted RAM-only proposal to followers before writing it to
its own WAL. If it died after both followers wrote that tail but before their
ACKs reached the leader, the only campaign-eligible voter could restart with
a shorter log. Correct vote freshness checks then rejected it, while the two
Priority=0 voters could not campaign. This is an availability failure, not
proof of an acknowledged data loss or a reason to weaken vote freshness.

The first main-tree failure was an old-lane whole-file durable_closed SIGKILL
case: cold Authority Last/Applied14/14, followed by the existing five-second
activation wait expiring. A diagnostic repeat of that same old-lane ACK stage
ran20 times and preserved19 passes and one real failure. In its complete cold
copy, voter a had Raft Commit=Last=16, while b/c each had Commit16 and Last17
at term1. The identical extra index17 was an uncommitted writer-lease cleanup
command (Authority sequence16). During the live timeout, all Authority cuts
were15/15 and native cuts agreed; a repeatedly requested pre-votes for term2
with Last16/term1, and both VotingReady followers refused without RPC errors.
There was no native replay error or replacement leader: b/c Priority0 cannot
campaign. The exact cold files, logs, RPC ring and original failure remain in
isolated disk4 artifacts.

The fix requires a local durable append before remote replication when any
positive-weight voter is not campaign eligible and the leader cannot form a
majority with its own weight. The original pending fast path remains for an
all-eligible voting membership or a self-majority leader. Weight0 learners do
not affect the decision. Checking only the number of eligible candidates or
rejecting pending only at commit time does not protect the replication edge.

Scalar proposals use their existing local-first path. Explicit bounded batches
persist the original complete entry range locally in one synchronous append
transaction, publish self's durable match, then use ordinary weighted commit
advancement and replication. The later hard-Commit transaction is separate;
Apply/return still wait for the original quorum and durable commit. All entry
indices, payloads, terms, checksums, configuration hashes, wire/WAL formats,
lease/fencing, cancellation and indeterminate-outcome boundaries remain. No
Sync or vote-freshness check is removed.

The affected Files fixture intentionally retains a100/b0/c0 priorities and
three equal voting weights. Its original batch Raft Tx assertion becomes two
(local append plus Commit), with the original command/native/quorum checks
preserved. Old pending-atomicity-only crash fixtures explicitly use all-positive
priorities so their original one-Tx entry+Commit assertions still exercise the
qualified fast path. The native-range wiring work is saved separately until
this independent fix is committed; its Authority4->2 comparison must retain
this fixture's Raft2 in both lanes. The normal product benchmark harness uses
three voting priorities100/80/60 and retains its pending qualification.

A deterministic Linux regression blocks both actual HTTP follower append ACKs
after their real WAL writes, then SIGKILLs their owning child before the leader
can receive an ACK. Scalar and explicit batch cases inspect cold original
entries/Commit/hash chains, reopen the original directories and membership,
and require real election/read barrier/new writes and another cold reopen.
The original source must actually reach the same kill and fail because its
leader lacks the tail; a timeout-only counterexample is insufficient.

Artifacts: `/srv/compactfs-xfs/disk4/cpfs-native-reopen-mf_dqo2d`.
`diagnosis-manifest.json` binds42 original cold files and the19/20 plus one
failure. The original main failure is retained separately under disk4
`cpfs-native-range-wire-esdajzj1/main-activation-failure.json`.
`kernel/run-manifest.json` binds the private command/negative logs;
`kernel/source-manifest-v2.json` binds all15 changed Go sources, verified equal
to the main tree. Full source patch SHA-256:
`74e2d037221fd4ee137cacc88d5dcd2beb56c5b581f5907172d3b384a630436a`.

Private complete Raft normal/race exited zero in29.027/31.340s. Focused count10
passed in1.423s (20 actual SIGKILL children plus70 eligibility table subcases).
The pinned original scalar/batch sources and each one-sided restoration all
actually failed after the real kill/cold reopen/campaign boundary. The predicate
table covers all-eligible, sole candidate, multiple insufficient candidates,
eligible-weight majority, self strict-majority, exact-half and zero-weight
learner. Only100/0/0 has the new real network/SIGKILL behavior coverage; the
other topologies' table entries are not equivalent crash qualifications.

Main-tree affected normal exited zero: Raft29.415s, Authority81.033s,
Files90.055s, placement5.131s, cmd/server36.920s. Full repository normal,
vet and pure-Go trimmed build exited zero. Authority normal/repository/race
are serialized to avoid the existing fixed-port interference. All main tests
use short `TMPDIR=/srv/compactfs-xfs/disk2/t.l0YS`; `GOWORK=off` throughout,
CGO0 except raceCGO1. Package success includes existing opt-in/helper skips
and is not a blanket qualification of unrun gates.

```sh
CGO_ENABLED=0 GOWORK=off go test ./utils/raft ./fs/cluster/authority ./fs/cluster/files ./fs/cluster/placement ./cmd/server
CGO_ENABLED=0 GOWORK=off go test ./...
CGO_ENABLED=1 GOWORK=off go test -race ./utils/raft ./fs/cluster/authority ./fs/cluster/files ./fs/cluster/placement ./cmd/server
CGO_ENABLED=0 GOWORK=off go vet ./...
CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/compactfs .
```

Main affected race exited zero: Raft31.009s, Authority127.119s,
Files132.856s, placement11.233s, cmd/server39.701s. Original root normal/
repository/race logs and SHA-256 values are bound in `kernel/main-gates.json`.
The original unexpected failure is retained and is not relabeled as a pass.

This change prevents new occurrences under the affected configuration. It does
not automatically repair an already split historical WAL set. The retained
failed cold copy remains evidence, not a repaired or deployable cluster.
Same-host HTTP/test-process SIGKILL evidence does not qualify independently
failed product processes, cross-host networking or physical power loss. All
artifacts use owned disk2/disk4 paths; no `/data1` data or services are changed.
