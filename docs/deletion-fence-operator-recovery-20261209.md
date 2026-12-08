# Deletion fence operator inspection and exact recovery

Date: 2026-12-09

## Scope

W4a closes the normal online-GC path but deliberately leaves one failure mode
open: if the Meta leader dies after `BeginDeletionFence` commits and before
`EndDeletionFence`, the replicated fence stays active and every publication
continues to return `EBUSY`. The old follower cannot clear it automatically:
there is no TTL, no lease expiry and no process-local override that would be
safe for a replicated freeze.

This change adds an authenticated operator surface for that recovery:

- `authority.deletion_fence.status` reads the applied fence and returns
  `{"fence":null}` when none is active.
- `authority.deletion_fence.end` clears exactly one `id` + `epoch` pair that the
  operator has just read from `status`.
- `compactfs server deletion-fence status|end` is the product CLI wrapper.

The command carries the admin method allow-list entry, so the existing Meta/Auth
admin control path serves it; no new transport or credential is introduced.

## Contract and fail-closed behaviour

- Both methods require the `admin` role. A non-admin principal is rejected before
  either callback runs.
- `status` accepts exactly one empty JSON object. Any field, trailing value or
  duplicate key is `invalid argument`.
- `end` requires a non-empty `id` and a non-zero `epoch`; there is no
  "clear whatever is active" form.
- A wrong `id` or `epoch` returns `conflict` and does not change the fence.
- Repeating the exact `end` after it already committed is an idempotent success
  with `fence:null`.
- Any other `end` while no fence is active returns `conflict`.
- With no Authority attached, both methods fail with `unavailable` instead of
  silently reporting "no fence".
- The CLI feeds the raw result to stdout and fails if an `end` response still
  reports an active fence. It reports the durable state; it is not a quorum
  proof and does not guard against a still-running old GC process. The operator
  must establish that no old Meta GC can resume before issuing `end`.

## Defect found by the negative tests

The first implementation checked the exact identity only inside the replicated
apply callback. A mismatched `end` therefore entered the consensus log, failed
apply, and the weighted engine subsequently reported
`metadata commit outcome is indeterminate` / `raft node is closed`. A typo in an
operator command could take down the serving Authority.

`EndDeletionFence` now checks the applied state under the Authority gate before
proposing:

- active fence with a different `id`/`epoch` -> `ErrDeletionFenceMismatch`,
  mapped to `conflict`, no proposal;
- no active fence: the durable last record is inspected; only an exact previous
  `end` is idempotent, everything else is `ErrDeletionFenceNotFound`, mapped to
  `conflict`, no proposal.

The apply-path check remains as replay defence. Because the gate is held across
the read and the proposal, no concurrent begin/end can invalidate the pre-check.

## Tests

`fs/cluster/authority/admin_deletion_fence_test.go` starts a real single-node
weighted Authority with a real Raft log and exercises the exported RPC handler:

- non-admin rejection, strict empty status, and `unavailable` without an
  Authority;
- status before/after a real begin;
- missing id, missing epoch, wrong id and wrong epoch all `conflict` while the
  fence remains applied;
- exact end clears, returns `fence:null`, is idempotent on replay, and a later
  unknown id is `conflict`;
- the wrong-identity attempt does not close the Authority; the subsequent exact
  end still commits.

`cmd/server/deletion_fence_test.go` runs the real product command against the
same Authority behind a real authenticated RPC server:

- status prints the durable fence;
- a wrong epoch is `conflict` and leaves the fence;
- the exact end prints `"fence": null` and the applied state is cleared;
- missing action, missing/zero identity and positional arguments are rejected
  by `Init`;
- a non-admin cluster config is rejected before dialing.

Results:

- focused `-count=3`: authority 0.843s, `cmd/server` 0.650s;
- focused race (`-race`, same selection): authority 1.387s, `cmd/server` 1.342s;
- affected packages: authority 137.005s, `cmd/server` 47.115s;
- `go test ./...` exit 0 (authority 140.848s, files 118.016s);
- `go vet ./...` exit 0;
- `go build -trimpath -o bin/compactfs .` SHA-256 prefix `b03c9d05a97c0bd2`.

## Still open

- A real three-process Meta partition: leader begins the fence, another Meta
  cannot publish, the old leader recovers with the same applied fence, and the
  operator ends it. This change supplies the command that gate will use; it does
  not itself provide that evidence.
- Removing the `--maintenance-gc` startup refusal (W4b).
- Composing the fence/sweep with the publish-before-commit orphan child, and
  proving the orphan object/descriptor is deleted while committed mappings
  survive.
- Cross-physical-host and power-loss qualification; no loopback or single-host
  result here is a cross-host claim.
