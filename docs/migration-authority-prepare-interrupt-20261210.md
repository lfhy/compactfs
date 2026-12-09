# Migration Authority prepare interruption and recovery drill

2026-12-10, PASS scoped on one host. Baseline `32add958` plus this test only;
no production code, wire, volume format, Sync, RF3, Lease/Fencing or CAS change.

## Scope

`TestMetaMigrationAuthorityPrepareInterruptProcess` runs the real product ELF
through `server migration-authority prepare` and sends `SIGKILL` while the
executor is copying a 117,473,280-byte source `authority.db`. The source is a
real Authority database with a separate 96 MiB filler bucket used only to widen
the copy window. The migration manifest cut, engine identity, source status and
destination validation remain the product's real inputs.

The executor builds a deterministic sibling staging directory and first copies
`authority.db` into a hidden temporary file, then syncs, renames and publishes
the destination. A process kill therefore leaves one observable shape: no
destination, unchanged source, and a staging directory containing the partial
temporary copy without `authority.db`, `authority-migration.json` or the engine
marker.

This drill deliberately exercises the existing fail-closed staging collision
contract. A blind retry must not consume the partial directory. The operator
recovery step is to preserve it under a distinct `.interrupted-<UTC>` name and
rerun the same command. The destination then validates and rolls back with the
same manifest digest. The rollback command's only mutating step is one atomic
directory rename, so there is no partial quarantine tree; a repeated rollback
must fail closed without changing the retained quarantine.

## Command and result

Built with:

```bash
CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/compactfs .
```

Product ELF SHA-256:
`27fc58b40a4ac5a9917129694df04beeec1a749c52e217c87eeb11c4aca88609`.

Executed with:

```bash
CPFS_META_RESTART_BINARY=/root/compactfs/bin/compactfs \
COMPACTFS_MIGRATION_AUTHORITY_INTERRUPT=1 \
COMPACTFS_MIGRATION_AUTHORITY_INTERRUPT_WORK_ROOT=/srv/compactfs-xfs/disk4 \
COMPACTFS_MIGRATION_AUTHORITY_INTERRUPT_DESTINATION_WORK_ROOT=/srv/compactfs-xfs/disk2 \
CGO_ENABLED=0 GOWORK=off go test ./cmd/server \
  -run TestMetaMigrationAuthorityPrepareInterruptProcess -count=1 -v -timeout 5m
```

Result: `PASS` in `20.80s` (package `20.900s`) in the retained run, and
`-count=3` `PASS` in `38.791s`. Retained evidence roots:
`/srv/compactfs-xfs/disk4/compactfs-migration-authority-source-2328636289`
and
`/srv/compactfs-xfs/disk2/compactfs-migration-authority-destination-359431819`.

Observed sequence:

- SIGKILL landed after `6,127,616` of `117,473,280` source bytes in the
  retained cross-device run; the three validation repeats landed between
  `1,540,096` and `2,719,744` bytes. Source and destination are on different
  isolated disks so the executor's regular-file copy cannot complete through
  a same-filesystem `copy_file_range` before the test observes and kills it.
- The destination did not exist; the source SHA-256 was identical before and
  after the kill and after every retry/rollback.
- The staging directory contained only the partial hidden temp file. A blind
  prepare retry failed with
  `migration destination marker is missing` and did not change the staging
  tree.
- After archiving the incomplete staging directory, the same prepare command
  published and `ValidatePreparedAuthorityMigration` accepted the destination
  with the original migration ID and source digest.
- Rollback quarantined `authority.db` with the same manifest SHA-256. A second
  rollback failed closed and left the quarantine tree byte-identical.

## What this closes and what remains OPEN

Closed scoped: real product-process interruption of the offline Authority
prepare, byte-preserved source, no partial publish, retry fail-closed and
operator archival recovery, plus prepared rollback/repeated-rollback
idempotence on the recovered destination.

Still OPEN: automatic cleanup or a dedicated recovery flag for interrupted
staging directories (the operator archive is explicit); interruption of a
multi-member `migration-authority prepare|rollback` orchestration; the single
migration→HashiCorp serving→started-rollback→weighted readback composition;
production default cutover; cross-host, physical power loss, K8s/operator,
HSM/KMS, remote audit, 24h retention and formal performance. A same-host
SIGKILL here is not power-loss evidence.

