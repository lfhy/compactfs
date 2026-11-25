# HashiCorp target-state transfer

`fs/cluster/authority` exposes an explicit offline transfer boundary for
already materialized HashiCorp member state:

```go
ExecuteHashiCorpTargetStateMigration(
    targetManifestPath, sourceInventoryPath string,
    sources, destinations map[string]string,
    destinationInventoryPath string,
) (HashiCorpTargetStateInventory, error)
```

The executor loads the canonical target manifest and source inventory, rechecks
every source member directory, stages and publishes each destination member via
`MaterializeHashiCorpTargetState`, rechecks the destination, and publishes a
canonical destination inventory with a no-replace atomic link. Re-running with
the same state is idempotent; changed source bytes, identity, or an existing
different inventory fail closed.

Rollback is explicit:

```go
RollbackHashiCorpTargetStateMigration(
    targetManifestPath, destinationInventoryPath string,
    destinations map[string]string, quarantineRoot string,
) error
```

It validates any still-present members against the destination inventory and
uses `QuarantineHashiCorpTargetState` to move them without deleting data.
Missing members are accepted so a retry after a crash can finish. The
inventory remains as durable evidence after rollback and is no longer a claim
that serving state exists.

The transfer is deliberately separate from `ExecuteAuthorityMigration`:
member directories are published one at a time, so this API does not provide a
cross-directory transaction. It does not generate or convert a WAL, start
Raft, copy native domains, fence writers, or establish cross-host, power-loss,
or production migration qualification.
