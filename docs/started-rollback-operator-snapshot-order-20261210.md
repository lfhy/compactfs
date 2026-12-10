# Started rollback: take the operator snapshot before owner drain (2026-12-10)

## Scope

This changes the real six-member migrated HashiCorp started-rollback fixture so
the ordinary product operator snapshot runs while Files is still serving and
before `started-rollback-prepare` installs the migration hold and retires the
serving generation. It adds no production, wire, volume, Sync, RF3,
Lease/Fencing or CAS change.

The parent source is `a5d5ee522717712735eee76945f83de1219c5aab`. The pure-Go
product ELF used by the external processes was built from the working tree with:

```bash
CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/compactfs .
```

```text
2af61300e5b7d4b7b4e381ae33e7d86caa64cff38c71930107bd6878f7eac6c4  bin/compactfs
```

The only working-tree code difference at that point was in `cmd/server` test
fixtures, so the product behavior is still the parent commit.

## Root cause observed

The old fixture took `server snapshot create` inside
`runMetaStartedRollbackFullLifecycle`, after
`runMetaStartedRollbackPrepareOwnerProduct`. Rollback prepare intentionally
retires the serving generation. The generation-owned control RPC server can
close while the snapshot request is starting.

A retained `-count=10` run on the old ordering passed 8/10. Both failures
reached `owner_drained`, cut 47, term 4 and then failed the real operator
snapshot with:

```text
RPC transport: failed to get reader: failed to read frame header: EOF
```

The retirement trace on the same window recorded `active=false`; this is the
expected post-prepare generation retirement, not evidence that the snapshot
result was ambiguous and retryable.

Evidence:

```text
/srv/compactfs-xfs/disk4/mw-six-trace-retire.8cTBzl/run.log
```

## Fixture change

`runMetaStartedRollbackOperatorSnapshot` now:

1. materializes the exact admin RPC identity once through
   `writeMetaStartedRollbackAdminConfig`;
2. rediscovers the active serving leader;
3. runs the real product command
   `server snapshot create ... --cluster-config ... --server <leader> --timeout 1m`;
4. validates generation/index/term/bytes/SHA/applied and retains the stdout
   result; and
5. runs before prepare in the migrated, first-start serving and source-capture
   started-rollback lanes.

The order inside each lane is now:

```text
Files write/read readiness
-> real operator snapshot
-> started-rollback prepare/fence/begin
-> target stop/proof/control copies/quarantine/End
```

The HashiCorp snapshot still includes live no-op/configuration indexes above the
last Authority command. The stopped whole-root control copies are still opened
from that exact inserted snapshot.

## Verification

The six-member process lane ran with a fresh disk4 root:

```text
COMPACTFS_META_MIGRATED_SIX_MEMBER_STARTED_ROLLBACK=1
COMPACTFS_META_FIRST_START_SERVING_ROOT=/srv/compactfs-xfs/disk4/mw-six-snapshot-before-prepare.LFien1
CPFS_META_ROLLOUT_PRODUCT_BINARY=/root/compactfs/bin/compactfs
CGO_ENABLED=0 GOWORK=off
go test -count=10 -run '^TestMetaMigratedHashiCorpSixMemberStartedRollbackProcesses$' -v ./cmd/server
```

Result: 10/10 PASS, package `165.720s`, individual cases
17.06/16.62/16.18/16.36/16.58/16.48/16.83/16.25/16.79/16.55 seconds.
Every case logged the operator snapshot before fence/begin and completed all
six target stops, six control copies, control-only election, quarantine, exact
End `closed`, post-closed fence clear, readback/new write and byte-identical
fenced weighted source.

This run supplies no cross-host, physical power-loss, 24-hour or formal
performance evidence.

## Race-run observations retained

The test fixture was also run three times with `CGO_ENABLED=1` and
`go test -race`. These external product children are normal pure-Go ELFs; the
race detector instruments the test harness, not those child binaries.

- `/srv/compactfs-xfs/disk4/mw-six-snapshot-before-prepare-race.6fadhR` failed
  in 28.83s during the earlier six-member cold restart, before the operator
  snapshot: `cold meta-3 native namespace=41 placement=39, want 36/35`.
- `/srv/compactfs-xfs/disk4/mw-six-snapshot-before-prepare-race2.OmjobP` passed
  in 50.25s with the full lifecycle, including the pre-prepare snapshot.
- `/srv/compactfs-xfs/disk4/mw-six-snapshot-before-prepare-race3.arxl37` failed
  in 47.26s after End and control-bound quarantine: the restarted full-Meta
  cluster was asked to clear the fence before its selected process had applied
  the End, returning `authority migration operation hold is active`.

These are retained as separate fixture-stability failures. They are not counted
as race PASS and are not attributed to the snapshot-order change; the first
failed before the snapshot phase and the third failed after the rollback had
already closed. The normal six-member matrix above remains the qualification for
this change.

## Boundary

Same-host loopback product processes only. The operator snapshot ordering is
now a real part of the test lifecycle, but this does not qualify an external
Kubernetes/systemd operator, cross-host transport, physical power loss,
24-hour retention or formal performance. Production Meta/Auth defaults remain
weighted.
