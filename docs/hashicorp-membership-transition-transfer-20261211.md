# HashiCorp membership transition transport and transfer lifecycle

Date: 2026-12-11
Scope: same-host real-process evidence and scoped correctness fixes, not production cutover qualification

## Problems

The real four-Meta HashiCorp membership lifecycle exposed two independent
transition defects that unit-only membership tests did not cover.

First, installing a successor plan removed the old leader from the secure
transport tables immediately. Raft had not committed `RemoveServer` yet, so the
old leader was still a voter and still needed to send `TimeoutNow` to its
successor. The target rejected that connection because the old voter was no
longer a current-plan member. The retained failure ended with:

```text
failed to make TimeoutNow RPC to meta-1: EOF
```

Second, a completed leadership transfer was audited as a failed RPC when the
old leader stepped down. The old HTTP handler context can be canceled during
the handoff, and the transfer observation loop still selected on that canceled
context. The retained debug run recorded:

```text
unavailable: context canceled
```

The target had in fact become leader and the CLI recovered by observation, but
the admin audit correctly showed an error end event. A successful operation
must not be reported as failed.

## Implementation

### Transition transport

`utils/hashicorpraft.secureStream.installMembershipPlan` still installs the
successor member, address, and certificate-pin tables atomically. It now also
builds a temporary predecessor table containing only immediate
`PreviousMembers` that are absent from the successor and still present in the
live predecessor table. Each retained predecessor:

- must keep the exact live predecessor address;
- must not collide with a current member address;
- inherits only the live predecessor certificate pin set;
- must not reuse a current member certificate fingerprint.

Both `Dial` and inbound `verifyPeer` consult the transition table. The table is
not persisted, is not reconstructed at startup, and is never read from a plan
file. A restart with the successor plan immediately enforces the narrower
member set. A voter that is neither a current member nor an immediate removed
predecessor remains rejected.

### Transfer response and observation

The admin transfer handler captures the leader-bound membership/status view
before initiating the transfer. Leadership transfer does not change membership
or the staged plan, so that view remains the correct response content after the
handoff. The returned `NodeID`, `LeaderID`, and `Term` are then taken from the
local post-transfer `Authority.Status()`.

`hashicorpraft.Node.TransferLeadership` now observes the submitted handoff
under a bounded context derived with `context.WithoutCancel` and the existing
call timeout. Caller cancellation cannot undo a submitted transfer; the old
leader must observe the resulting ownership rather than return the request
context error. The observation loop uses that bounded context, not the original
handler context. It succeeds only when the reported leader is the requested
target and the local state is no longer `Leader`.

### Operator CLI

`server membership status|plan|add|remove|transfer` is the product CLI surface.
All mutations still load and validate the canonical plan and remain leader
gated. `authority.membership.observe` is a new authenticated, admin-only,
read-only follower view used after an ambiguous transfer response. It has no
leader gate; `config`, `add`, `remove`, and `transfer` keep the existing
leader gate.

A transfer transport EOF is never treated as success. The CLI reconnects for up
to ten seconds, reads `authority.membership.observe`, validates the submitted
plan, and requires the observed target to be the current leader. A recovered
transfer prints a warning to stderr so the ambiguity remains visible. A timeout
or a different leader is an error.

`membershipResponsePlan` accepts a predecessor-plan response only for
`transfer`, only when revision is exactly `submitted.Revision-1`, only when the
digest equals `submitted.PreviousSHA256`, and only when the member count equals
the submitted `PreviousMembers`. Add/remove/plan continue to require the exact
submitted successor plan.

## Verification

Product binary:

```text
bad07409d8ca3cc10d665c8bd86fd33954c7ab4f4c706e06213431a0d46f3129
```

Focused normal and race tests:

```bash
CGO_ENABLED=1 GOWORK=off go test -race ./cmd/server -run '^TestMembership' -count=1
CGO_ENABLED=1 GOWORK=off go test -race ./utils/hashicorpraft \
  -run 'TestLeadershipTransferToPlannedVoter|TestSecureStreamInstallMembershipPlanUpdatesRoutesAndPins|TestSecureStreamPlanRemovalRetainsStillVotingPredecessorTransport' \
  -count=1
```

PASS. The transport test covers both outbound and inbound mTLS in the
transition window and rejects the predecessor after restart.

Real product process gate, normal mode:

```bash
CGO_ENABLED=0 GOWORK=off TMPDIR=/srv/compactfs-xfs/disk4 \
COMPACTFS_META_HASHICORP_MEMBERSHIP_PROCESS=1 \
CPFS_META_HASHICORP_MEMBERSHIP_KEEP=1 \
CPFS_META_RESTART_BINARY=/root/compactfs/bin/compactfs \
CPFS_META_HASHICORP_MEMBERSHIP_WORK_ROOT=/srv/compactfs-xfs/disk4 \
go test ./cmd/server -run '^TestMetaHashiCorpMembershipRealProcess$' \
  -count=3 -timeout=20m -v
```

PASS, package `32.889s`, iterations `11.34s`, `10.43s`, `11.10s`. Retained
roots:

- `/srv/compactfs-xfs/disk4/compactfs-hashicorp-membership-1058367292`
- `/srv/compactfs-xfs/disk4/compactfs-hashicorp-membership-4043938785`
- `/srv/compactfs-xfs/disk4/compactfs-hashicorp-membership-636527490`

Real product process gate with two-principal approval mode:

```bash
CGO_ENABLED=0 GOWORK=off TMPDIR=/srv/compactfs-xfs/disk4 \
COMPACTFS_META_HASHICORP_MEMBERSHIP_PROCESS=1 \
CPFS_META_MEMBERSHIP_APPROVAL=1 \
CPFS_META_HASHICORP_MEMBERSHIP_KEEP=1 \
CPFS_META_RESTART_BINARY=/root/compactfs/bin/compactfs \
CPFS_META_HASHICORP_MEMBERSHIP_WORK_ROOT=/srv/compactfs-xfs/disk4 \
go test ./cmd/server -run '^TestMetaHashiCorpMembershipRealProcess$' \
  -count=2 -timeout=20m -v
```

PASS, package `22.218s` (two iterations). Retained roots:

- `/srv/compactfs-xfs/disk4/compactfs-hashicorp-membership-3185204028`
- `/srv/compactfs-xfs/disk4/compactfs-hashicorp-membership-2248585931`

Each successful iteration covers four Meta processes and three RF3 Data
processes; AddVoter; leader SIGKILL; replacement fencing of an old direct
session; live-leader transfer; online plan installation on survivors;
leadership transfer away from the leader being removed; `RemoveServer`; post-
removal reads/writes; certificate rotation; new-only pin installation; another
leader kill and same-root restart. The final audit set includes successful
`authority.membership.transfer` end events.

Repository gates:

```bash
CGO_ENABLED=0 GOWORK=off go test ./...
CGO_ENABLED=0 GOWORK=off go vet ./...
CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/compactfs .
```

PASS.

## Retained failures

These roots document the defects and are not counted as passes:

- `/srv/compactfs-xfs/disk4/compactfs-hashicorp-membership-3336482591`:
  transfer completed and the CLI recovered, but the old leader's audit end was
  `error/unavailable`.
- `/srv/compactfs-xfs/disk4/compactfs-hashicorp-membership-1076863392`:
  a temporary debug build recorded `unavailable: context canceled` for a
  handoff that had actually succeeded. The temporary debug field was removed;
  the final audit schema is unchanged.
- `/srv/compactfs-xfs/disk4/compactfs-hashicorp-membership-3795383516`:
  earlier `TimeoutNow EOF` reproduction retained by the handoff investigation.

## Boundary

This is same-host loopback with real product processes, real mTLS, real Raft
configuration commits, and real process termination. It is not a
cross-physical-machine qualification, a physical power-loss test, a 24-hour
retention test, a Kubernetes/operator rollout, an HSM/KMS or remote-audit
qualification, or formal performance evidence. The production default remains
weighted; the production Meta/Auth cutover and offline migration rollback
rehearsal remain OPEN.
