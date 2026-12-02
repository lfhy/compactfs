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

Focused tests use a real temporary Authority directory and exercise strict
argument rejection, prepare output/digest, idempotent no-replace retry, and
rollback quarantine readback:

```sh
TMPDIR=/srv/compactfs-xfs/disk4/test-tmp-authority-cli \
CGO_ENABLED=0 GOWORK=off go test ./cmd/server -run 'TestMigrationAuthorityCLI' -count=1
```
