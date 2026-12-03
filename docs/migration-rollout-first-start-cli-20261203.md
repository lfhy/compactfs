# MigrationRollout first-start CLI inputs

`cpfs server migration-rollout step|rollback` now exposes the existing
HashiCorp first-start evidence fields:

- `--hashicorp-first-start-restore-bundle`
  (`hashicorp_first_start_restore_bundle`)
- `--hashicorp-first-start-seed-inventory`
  (`hashicorp_first_start_seed_inventory`)

Both paths are required together and require
`--hashicorp-conversion-receipt`. The first-start path may leave the legacy
single `--authority-destination` and `--authority-quarantine` empty only when
both explicit per-member Authority destination and quarantine maps are
provided. The maps are still loaded as bounded canonical JSON by the existing
operator input path, and `NewMigrationRollout` applies the same condition so a
direct caller cannot accidentally select the legacy single-root lane.

This closes the local CLI assembly gap: a fresh manifest-only root set can now
be passed from root-set staging and seed/sidecar preparation into the durable
rollout coordinator. The command still does not perform weighted-WAL/native
conversion, operator drain/fencing, cross-directory atomicity, cross-host
replication, or physical power-loss qualification.

Validation on 2026-12-03: focused server CLI tests, complete `cmd/server`
(35.695s), focused server/cluster race tests (1.064s/1.292s), full repository
pure-Go tests, `go vet ./...`, and the trimpath product build passed. All test
temporary files used disk2. No performance qualification is claimed.
