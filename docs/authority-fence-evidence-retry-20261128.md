# Idempotent Authority fence evidence retry (2026-11-28)

`AdminMigrationHandlerWithQuiesce` now handles the crash window where
`InstallMigrationFence` has durably succeeded but the operator process exits
before writing or returning its quiesce evidence. A retry with the exact same
canonical fence is accepted inside a fresh caller-owned quiesce barrier:

- the existing fence identity must compare byte-for-byte equal;
- `InstallMigrationFence` is called again through its existing idempotent path;
- the response keeps `StableCut` bound to the original fence source and
  reports the current inactive status only as diagnostic `AuthorityStatus`;
- the callback must still return valid non-empty JSON evidence.

A different migration fence remains a conflict. The first fence attempt still
requires the original active leader, stable cut, quorum barrier and native
watermark checks before durable publication. No fence is cleared implicitly.

`TestAdminMigrationHandlerWithQuiesceRetriesExistingFence` covers both the
same-fence retry and the different-fence conflict.

Validation:

```bash
CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/authority \
  -run 'TestAdminMigrationHandlerWithQuiesce' -count=1
CGO_ENABLED=1 GOWORK=off go test -race ./fs/cluster/authority \
  -run 'TestAdminMigrationHandlerWithQuiesce' -count=1
```

This closes only the local evidence crash window. It does not add operator
drain semantics, cross-host fencing, weighted-to-HashiCorp WAL/native
conversion, power-loss proof, or production engine-switch qualification.
