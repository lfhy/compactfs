# Migration Authority prepare interruption and recovery drill

2026-12-10, PASS scoped on one host. Source baseline `45b38d7d`; the feature
adds an explicit operator recovery action for interrupted offline migration
staging. No wire, volume format, Sync, RF3, Lease/Fencing or CAS change.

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

This drill exercises the fail-closed staging collision contract. A blind retry
must not consume the partial directory. The explicit product recovery action
`server migration-authority recover-staging` revalidates the stopped source cut
and requested destination engine while holding the source engine-directory
lock, requires the destination and an explicit archive path to be absent, and
accepts a deterministic staging directory only when a required file is missing
or the complete-looking directory fails exact destination validation. It
preserves that directory with one atomic rename and syncs both rename parents
when they differ. The source and destination paths remain unchanged.

The recovery API is
`authority.QuarantineIncompleteAuthorityMigrationStaging(source, destination,
destinationEngine, stagingQuarantine)`. A valid complete staging directory, an
already-published destination, an overlapping or symlinked path, or an existing
quarantine path is refused. Repeating recovery after success fails without
changing the first archive. After recovery, the same prepare command publishes
and validates the destination; rollback then quarantines it under the same
manifest digest. The rollback command's only mutating step is one atomic
directory rename, so there is no partial quarantine tree; a repeated rollback
must fail closed without changing the retained quarantine.

## Command and result

Built with:

```bash
CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/compactfs .
```

Product ELF SHA-256:
`c0d032b46a52b22742c686bb6f3da07bc7d77b6e53a026d32c3f269d8e1fb331`.

Executed with:

```bash
CPFS_META_RESTART_BINARY=/root/compactfs/bin/compactfs \
COMPACTFS_MIGRATION_AUTHORITY_INTERRUPT=1 \
COMPACTFS_MIGRATION_AUTHORITY_INTERRUPT_WORK_ROOT=/srv/compactfs-xfs/disk4 \
COMPACTFS_MIGRATION_AUTHORITY_INTERRUPT_DESTINATION_WORK_ROOT=/srv/compactfs-xfs/disk2 \
CGO_ENABLED=0 GOWORK=off go test ./cmd/server \
  -run TestMetaMigrationAuthorityPrepareInterruptProcess -count=1 -v -timeout 5m
```

The recovery action used inside that test is the real product command:

```bash
bin/compactfs server migration-authority recover-staging -c /path/to/empty.toml \
  --source /path/to/source --destination /path/to/destination \
  --destination-engine hashicorp-raft --destination-version 1 \
  --staging-quarantine /path/to/destination.compactfs-migration-<id>.interrupted-<UTC>
```

Result: `PASS` in `1.61s` (package `1.666s`) in the retained run, and
`-count=3` `PASS` in `4.627s` (individual tests `1.61s`/`1.52s`/`1.43s`).
Retained evidence roots:
`/srv/compactfs-xfs/disk4/compactfs-migration-authority-source-242204211`
and
`/srv/compactfs-xfs/disk2/compactfs-migration-authority-destination-3875770085`.

Observed sequence:

- SIGKILL landed after `1,408,576` of `117,473,280` source bytes in the
  retained cross-device run; the three validation repeats landed after
  `1,048,576`, `1,507,328` and `1,835,008` bytes. Source and destination are
  on different isolated disks so the executor's regular-file copy cannot
  complete through a same-filesystem `copy_file_range` before the test
  observes and kills it.
- The destination did not exist; the source SHA-256 was identical before and
  after the kill and after every retry/rollback.
- The staging directory contained only the partial hidden temp file. A blind
  prepare retry failed with
  `migration destination marker is missing` and did not change the staging
  tree.
- `recover-staging` moved the incomplete directory to the explicit
  `.interrupted-<UTC>` archive, preserved its bytes, reported the original
  migration ID/manifest digest, and did not publish the destination. A repeat
  failed without changing the archive.
- After recovery, the same prepare command published and
  `ValidatePreparedAuthorityMigration` accepted the destination with the
  original migration ID and source digest.
- Rollback quarantined `authority.db` with the same manifest SHA-256. A second
  rollback failed closed and left the quarantine tree byte-identical.

Focused unit coverage also creates a staging tree with all three required
files present but invalid bytes. Recovery preserves it, refuses a valid
complete stage, and a subsequent normal prepare still publishes successfully.
Repository gates `CGO_ENABLED=0 GOWORK=off go test ./...`, `go vet ./...` and
the pure-Go trimmed build all pass; `fs/cluster/authority` took `150.108s` and
`cmd/server` took `60.638s` in the full run. Focused race tests pass in
`1.085s` (`fs/cluster/authority`) and `1.059s` (`cmd/server`).

## What this closes and what remains OPEN

Closed scoped: real product-process interruption of the offline Authority
prepare, byte-preserved source, no partial publish, retry fail-closed, a
revalidated explicit staging-recovery action with no-overwrite semantics, plus
prepared rollback/repeated-rollback fail-closed behavior on the recovered
destination.

Automatic deletion of interrupted staging remains OPEN by design; recovery is
explicit and never deletes residue. The action also distinguishes a valid
complete stage, which must be consumed by normal prepare, from a
complete-looking stage that fails exact destination validation and is therefore
safe to preserve only after explicit operator invocation. Still OPEN:
interruption of a multi-member
`migration-authority prepare|rollback` orchestration; the single
migration→HashiCorp serving→started-rollback→weighted readback composition;
production default cutover; cross-host, physical power loss, K8s/operator,
HSM/KMS, remote audit, 24h retention and formal performance. A same-host
SIGKILL here is not power-loss evidence.

