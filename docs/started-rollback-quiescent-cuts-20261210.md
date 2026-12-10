# Started rollback: wait for quiescent and End-applied cuts (2026-12-10)

## Scope

This fixes two independent timing races in the six-member migrated HashiCorp
started-rollback fixture. It contains test-only changes; production, wire,
volume, Sync, RF3, Lease/Fencing and CAS behavior are unchanged.

The parent is `c0221bbb2bdb0cc09e4a3f20b147e4c0b30b4cbb`. The external product
ELF remained the pure-Go build from the preceding fixture commit:

```text
2af61300e5b7d4b7b4e381ae33e7d86caa64cff38c71930107bd6878f7eac6c4  bin/compactfs
```

## Race 1: cold-restart native watermarks

The retained race failure was:

```text
cold meta-3 native namespace=41 placement=39, want 36/35
```

After the six cold-restarted processes had completed their file writes and the
client had closed, the fixture sampled each member's `/replicaz` response once.
A follower could catch up after the leader status had been sampled, so stopping
all processes and opening their native databases immediately afterwards could
expose newer native watermarks than the earlier leader sample.

The fixture now uses `waitMetaFirstStartServingLeader` again after the child
client closes. It requires every live cold member to report the same quiescent
`Last`/`Committed`/`Applied`, head hash and domain watermarks before any process
is stopped or its native database is opened.

## Race 2: fence clear before End applied

The retained race failure was:

```text
conflict: authority migration operation hold is active
```

The fixture restarted the complete stopped control roots as full Meta processes
and waited only for an inactive leader. That status could still precede the
cut that contained the durable End command. The fixture then tried to clear the
fence too early.

The control-only End result now supplies its durable post-End applied cut to
`runMetaStartedRollbackPostClosedServing`. The restarted full-Meta set must:

1. reach at least that cut;
2. converge on the same quiescent application cut;
3. report `Operation == nil`; and
4. still expose the immutable fence.

Only then does the product `server migration-fence clear` command run.

## Verification

The six-member lane ran from a fresh disk4 root:

```text
/srv/compactfs-xfs/disk4/mw-six-quiescent.Xghbiq
```

Normal result:

```text
PASS 17.04s
ok github.com/lfhy/compactfs/cmd/server 17.056s
```

The focused race matrix used another fresh disk4 root:

```text
/srv/compactfs-xfs/disk4/mw-six-quiescent-race.EKJLpe
```

Command:

```bash
CGO_ENABLED=1 GOWORK=off go test -race -count=3 \
  -run '^TestMetaMigratedHashiCorpSixMemberStartedRollbackProcesses$' \
  -v ./cmd/server
```

Result:

```text
PASS 51.63s
PASS 50.42s
PASS 50.85s
ok github.com/lfhy/compactfs/cmd/server 153.956s
```

All three runs completed the six-member AddVoter/InstallSnapshot cold restart,
operator snapshot before prepare, fence/begin at cut 47, two coordinator SIGKILL
windows, six target stop/proof operations, six whole-root control copies,
control-only election, quarantine, exact End `closed`, End-applied full-Meta
restart, fence clear, pre-cut readback, new write, and byte-identical fenced
weighted source.

## Repository gates

With `TMPDIR=/srv/compactfs-xfs/disk4/t.BYQ9VU`, the required pure-Go
repository checks passed after the fixture changes:

```bash
CGO_ENABLED=0 GOWORK=off go test ./...
CGO_ENABLED=0 GOWORK=off go vet ./...
CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/compactfs .
```

## Boundary

The race detector instruments the Go test harness. The external product
processes are ordinary pure-Go children and are not race-instrumented. This is
still same-host loopback evidence; cross-host, physical power loss, external
operators, 24-hour retention and formal performance remain OPEN.
