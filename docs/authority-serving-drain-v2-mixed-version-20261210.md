# Serving-drain v2 mixed-version capability gate (2026-12-10)

## Scope

This change is implemented on top of `764cf4d4`. It makes the existing
serving-drain v2 control record fail closed in a rolling or mixed-version
voter set.

Serving-drain v2 was introduced by `6c514326` for preserving records and the
content-digest history needed to replay begin/end pairs. An older voter can
read legacy v1 drains but cannot safely consume a new v2 record. Quorum-only
acceptance would therefore leave an incompatible voter able to re-apply or
reject the control command later.

The change adds no volume-format version and does not alter the persisted
`ServingDrain` schema. It adds an independent consensus capability and
pre-proposal checks.

## Implementation

- Weighted and HashiCorp runtimes now advertise
  `compactfs.authority.serving-drain-v2` v1. The capability is independent of
  the migration-fence and migration-operation capability sets.
- Every new serving-drain begin, including leader-self, follower-preserving
  and under-migration begins, requires
  `AllVoterRequiredCapabilitiesBarrier` before it generates or proposes a
  record.
- Clearing an active v2 record requires the same all-voter barrier before the
  exact end command is proposed.
- A repeated begin that already names the active v2 record still returns that
  record with `ErrServingDrained`; it does not create a new epoch.
- Repeating an already applied exact end remains an idempotent no-op and needs
  no proposal.
- Ending a legacy v1 record now emits a v1 end command rather than upgrading
  the command on the way out. This keeps an exact v1 end decodable by an older
  voter that cannot consume v2 commands.

A definite missing capability returns an error joining `ErrNotReady`; the
barrier does not append a control command. Sync, RF3, Lease, Fencing, CAS and
the existing serving-drain apply/restart rules are unchanged.

## Tests

The weighted three-voter HTTP/Raft fixture hides the new capability on one
follower while the leader still has a quorum:

- a new follower drain begin fails with `ErrNotReady`;
- every member's `Last`/`Committed`/`Applied` cut and active-drain set remain
  unchanged;
- after restoring the capability, begin and replication to all three members
  succeed;
- hiding the capability again makes the active v2 end fail with `ErrNotReady`,
  with no cut or record change on any member;
- restoring it allows the exact end to clear the record on all three members.

Focused normal `-count=3` passed in 4.879s and focused race passed in 2.998s.
The isolated `fs/cluster/authority` package passed in 154.901s; the final
repository `go test ./...`, `go vet ./...` and pure-Go product build also pass.

The real three-process HashiCorp capability-barrier test now requires the new
capability and passed in 1.44s; the three-process migration-operation-hold
test passed in 0.42s. A package-internal restart-compatible test also proves
that ending an active v1 record records a v1 end command.

## Boundary

The negative proof uses a real three-voter Raft/HTTP fixture whose response
caps are deliberately filtered; it is not a run with two different product
binaries. The HashiCorp process test proves advertisement on three real
processes, but the mixed-version negative path is weighted-fixture evidence.

Production Meta/Auth defaults remain weighted. This does not qualify a real
rolling upgrade/downgrade with an older product ELF, a real HashiCorp
missing-capability process lifecycle, cross-host operation, physical power
loss, 24-hour retention or formal performance.
