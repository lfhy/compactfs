# Stat/rename regression review (2026-11-24)

Purpose: inspect the current worktree for any still-open stat/rename lifecycle regression without editing the Git index or claiming a new fix.

Reviewed sources and evidence:

- `fs/cluster/files/server.go`: `handleSharedStat`, `handleStateRead`, and the `rename`/`rename_entry`/`unlink` lifecycle branches.
- `fs/cluster/files/read_pin_lifecycle_test.go`: deterministic last-handle, zero-reference unlink, rename replacement, cancellation, and session-revocation races.
- `fs/cluster/files/rename_same_inode_test.go`: conditional same-inode rename/CAS ordering.
- `docs/server-stat-lifecycle-20261123.md`, `docs/server-rename-same-inode-20261123.md`, and `docs/server-close-wait-cancellation-20261124.md`.

Current-state conclusion:

No additional stat/rename-specific regression was identified from source review. The known remaining cancellation boundary is `session.close`/Quiesce and core calls after both locks are acquired; it is separate from the stat/rename lifecycle races already covered. `rename_entry` same-inode CAS still reaches the final metadata transaction rather than relying only on preflight checks.

Verification command run in this review:

```bash
CGO_ENABLED=0 GOWORK=off GOMAXPROCS=2 go test -count=1 -run 'TestReadLifecycle|TestRemoteConditionalSameInodeNoDeadlock' ./fs/cluster/files -timeout=90s
```

Result: PASS, `fs/cluster/files` 0.329s.

Boundary: this is a targeted source/test revalidation, not a full multi-node, partition, crash, or performance acceptance run. I did not edit product code or operate on the Git index.
