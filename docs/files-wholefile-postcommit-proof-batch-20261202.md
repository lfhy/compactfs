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

The follow-up adds actual core batch Bind/native Apply/Publish tests for exact,
nil/typed-nil, stale, unsupported, revoked, orphan-pending and confirmation-error
paths, fallback Sync errors, cancellation and panic. Success marks every member
durable; failed confirmation/Sync leaves them dirty and releases owned gates.
The Files three-voter test checks proof acceptance rather than minting alone.
The handler avoids a typed-nil interface and revokes any returned proof on exit.

Validation provenance: the first full repository test run before `4e4bc153`
failed `TestLeaseTurnoverRealRPCCapacityFlushesWithoutNewPermit` while the
uncommitted cleanup-capacity experiment was present. The commit's blanket
all-gates wording was premature. Subsequent full runs on the experimental tree
passed, but do not substitute for the final restored-K=8 gate. That experiment
has been withdrawn; final follow-up commands/results are recorded below. No proof-only throughput qualification, cross-host or power-loss
evidence is claimed.

Final follow-up validation (all exit 0 unless explicitly marked):

- `CGO_ENABLED=0 GOWORK=off go test ./fs/core ./fs/cluster/files`:
  5.394s / 81.758s.
- `CGO_ENABLED=1 GOWORK=off go test -race ./fs/core ./fs/cluster/files`:
  12.571s / 125.119s.
- `CGO_ENABLED=0 GOWORK=off go test ./...`: exit 0 after the environment fix;
  Files 82.514s, Authority 72.890s. The first restored-K=8 full attempt exited 1
  because its long disk2 TMPDIR exceeded the Unix socket path limit in
  `cmd/blk` and `codec/cluster`; no test was removed or changed to bypass it.
  Both packages and the complete suite passed with the short disk2 TMPDIR.
- `CGO_ENABLED=0 GOWORK=off go vet ./...` and
  `CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/compactfs .`: exit 0.
- Targeted normal/race proof tests: exit 0. A disk4 overlay restoring the old
  handler is the negative control: exit 1, because nil proof unnecessarily
  invoked Confirm (`1/0/1` confirms/accepted/Sync rather than `0/0/1`).
- `gofmt` and `git diff --check`: clean.

All storage test temporary data used isolated disk2/disk4 directories. Full
suite's passing TMPDIR is `/srv/compactfs-xfs/disk2/t.l0YS`; longer failed
attempt remains identified by `/srv/compactfs-xfs/disk2/cpfs-proof-final-20261202.f7GotC`.
The Files fixture exercises the proof with scalar native placement callbacks;
production native-range placement plus proof has separate component coverage,
not a new combined SIGKILL/power-loss claim. End-to-end clean-binary measurement
and the full historical old/current qualification remain open.
