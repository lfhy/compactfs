# Started-rollback real lifecycle revalidation at 6c96899d (2026-12-10)

## Scope


This reruns the existing opt-in four-member migrated HashiCorp
started-rollback product lane against the current tree instead of the older
`ad9eac89`/`4ebfedb4` binaries recorded previously. It adds no code and no new
qualification; it is a regression check that the real lifecycle still closes
after the quota, create-lock-order, drain and write-path commits that landed
since the last retained run.

Same-host loopback only. This is not cross-host, physical power-loss,
24-hour or formal performance evidence.

## Build and run

Product ELF: `bin/compactfs`, built at HEAD `6c96899d` with
`CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/compactfs .`

SHA-256:

```text
bc4dac3a34ccd88544854bac231288a247e8e0598b35b58ea66807184bce4019  bin/compactfs
```

```bash
mkdir -p /srv/compactfs-xfs/disk2/sr-cutover-6c96899d.G6vhdi
COMPACTFS_META_MIGRATED_STARTED_ROLLBACK=1 \
COMPACTFS_META_FIRST_START_SERVING_ROOT=/srv/compactfs-xfs/disk2/sr-cutover-6c96899d.G6vhdi \
CPFS_META_ROLLOUT_PRODUCT_BINARY=/root/compactfs/bin/compactfs \
CGO_ENABLED=0 GOWORK=off go test ./cmd/server \
  -run '^TestMetaMigratedHashiCorpStartedRollbackProcesses$' \
  -count=1 -v -timeout 20m
```

Result: `--- PASS: TestMetaMigratedHashiCorpStartedRollbackProcesses (10.74s)`.

The run was placed on the disk2 isolation root so it did not share the disk4
tree with the concurrently running direct/session soak.

## Observed lifecycle

- Real migrated three-member HashiCorp target, then one warm AddVoter of
  `meta-4` and a cold restart of all four processes.
- Four-member plan digest `3e2d2470...`, cold leader `meta-4`.
- `started-rollback` fence/begin at cut 47, term 4, checkpoint
  `owner_drained`.
- Real operator snapshot before the rollback: generation 2, index 325, term 4,
  98,555 bytes.
- Target-stop proof: four product targets stopped through the real RPC;
  inventory digest `ff8894b9...`.
- Four whole-root control copies opened as control-only processes; the
  control-only cluster elected `meta-4` at term 5.
- Control-bound quarantine moved all four stopped roots; exact End reached
  `closed`.
- Post-closed restart served from the control roots: leader `meta-2` term 6,
  applied cut 51; pre-cut reads and a new write succeeded; the ended operation
  token was absent.
- The original weighted source Authority stayed byte-identical and fenced at
  cut 6; the operation token was not retained, and no serving resume was
  attempted.

Evidence root:

```text
/srv/compactfs-xfs/disk2/sr-cutover-6c96899d.G6vhdi/meta-first-start-serving-2606858039/migrated-addvoter-started-rollback-evidence.json
```

## Boundary

This revalidates the exact four-member lifecycle. A real process lane with
more than four effective members is still OPEN; the offline plan projection for
an arbitrary member count is covered separately by
`TestHashiCorpStartedRollbackPlanProjectsMoreThanFourMembers`, which is a unit
test and not process evidence. Reverse migration/merge, cross-host operation,
physical power-loss, 24h retention and formal performance remain OPEN.

