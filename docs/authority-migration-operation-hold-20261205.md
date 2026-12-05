# Authority migration operation hold

`MigrationFence` now carries an optional 32-byte lowercase-hex operation token. `BeginMigrationOperation` and `EndMigrationOperation` replicate token transitions through the existing Authority consensus control command, after a fresh quorum/watermark barrier and an all-voter `compactfs.authority.migration-operation-hold/v1` capability check.

The token is persisted in the canonical fence bucket and therefore survives process restart, HashiCorp snapshots, and retained-log replay. `ClearMigrationFence` rejects an active token, and the FSM repeats that check at committed log application so a concurrent clear cannot bypass the hold. Ending a token only removes the hold; clearing the migration fence remains a separate explicit action. Tokens have no TTL and are not process-local mutexes.

The authenticated admin RPC exposes:

- `authority.migration.operation.begin` with `{migration_id, token}`;
- `authority.migration.operation.end` with `{operation:{migration_id, token, fence_sha256}}`.

The operation digest binds the token to the fence identity with the token field removed. Requests with a different token or fence digest fail closed. Existing fence JSON without `operation_token` remains valid; the additive command field is guarded by the new all-voter capability before proposal.

The Linux regression also runs a real three-process mTLS HashiCorp cluster: the fence and token replicate to all three members, a clear on the leader is rejected while held, then the exact operation ends and a quorum clear succeeds.

Validation:

```bash
CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/authority -run 'TestMigrationOperationHold|TestAdminMigrationHandlerRoutesOperationHold' -count=1
CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/authority
```

The restart/snapshot and three-process tests use real HashiCorp Authority runtimes. This is a same-host consensus and persistence result. It does not claim cross-host, physical power-loss, external owner drain, WAL/native conversion, or started rollback completion; the coordinator still needs to consume the hold around the started/admitted rollback protocol.
