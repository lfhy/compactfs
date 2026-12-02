# Offline Authority migration CLI (2026-12-02)

The new `server migration-authority prepare|rollback` command exposes the
existing Authority directory executor to an operator-facing, machine-readable
entry point.

`prepare` requires `--source`, `--destination`, `--destination-engine` and
`--destination-version`. It calls `ExecuteAuthorityMigration`, then rereads
both directories through `ValidatePreparedAuthorityMigration` before emitting
one JSON result. `rollback` requires only `--destination` and `--quarantine`;
it calls `RollbackAuthorityMigration`, rereads the quarantined directory and
emits the same migration manifest identity. Both paths use the executor's
no-replace publication and durable directory rename semantics. The result
contains the canonical manifest, its SHA-256 digest, migration ID, and
`wal_converted:false`.

This command is deliberately a directory-staging wrapper. It does not start a
consensus node, copy native domains, create HashiCorp `raft.db`/snapshots, or
convert weighted WAL entries. Multi-member HashiCorp state must still use the
separate target-state transfer or CPFSAIM1 seed flow, followed by the existing
rollout and first-start gates. No production engine switch or cross-host,
power-loss, or operator-fencing qualification is claimed.

The adopted main-tree commit is `80f47dac`. Its focused normal CLI tests pass
in 0.024 s and focused race tests pass in 1.051 s. The complete pure-Go
repository test passes in 102.056 s, `go vet ./...` passes, and the trimpath
pure-Go product build passes. Main-tree log SHA-256 values are retained on
disk4: focused normal
`d8e9898899c68caf0b67cd8b4797487fc4ad3a909edc2c9167bbda1e6b7154cd`, focused
race `e29922699d01196ce5107721e6452bf73eff39bad8d47dcfa79e513d7d6ab839`, and
full repository `1916dc475b683637a092676c5733f5b3f5e5c212cd519f2f674e0ce884106572`.
The resulting product ELF SHA-256 is
`93fc97c8fb24044225890a3b9817cd2c4e09b0a3377510f7ad2e6aadb26c65f7`.

Focused tests use a real temporary Authority directory and exercise strict
argument rejection, prepare output/digest, idempotent no-replace retry, and
rollback quarantine readback:

```sh
TMPDIR=/srv/compactfs-xfs/disk4/test-tmp-authority-cli \
CGO_ENABLED=0 GOWORK=off go test ./cmd/server -run 'TestMigrationAuthorityCLI' -count=1
```
