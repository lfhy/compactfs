# HashiCorp target-state rehearsal at b9e5a74 (2026-11-28)

The opt-in `TestHashiCorpTargetStateMaterializeRestartFailoverRollback` was
rerun from current HEAD `b9e5a74` with owned artifacts below
`/srv/compactfs-xfs/disk4/authority-target-rehearsal-b9e5a74/`.

| Run | Result | Elapsed |
| --- | --- | ---: |
| `COMPACTFS_AUTHORITY_TARGET_REHEARSAL_ROOT=... GOWORK=off CGO_ENABLED=0 go test ./fs/cluster/authority -run '^TestHashiCorpTargetStateMaterializeRestartFailoverRollback$' -count=1` | PASS | 1.181 s |
| `COMPACTFS_AUTHORITY_TARGET_REHEARSAL_ROOT=... GOWORK=off CGO_ENABLED=1 go test -race ./fs/cluster/authority -run '^TestHashiCorpTargetStateMaterializeRestartFailoverRollback$' -count=1` | PASS | 2.239 s |

The rehearsal creates a real three-member mTLS HashiCorp group, materializes
per-member target state, restarts and elects the target, kills the leader,
observes a higher-term replacement, records post-start inventory, and
quarantines the target members for rollback. This is same-host target-state
lifecycle evidence only. It does not generate weighted-to-HashiCorp WAL,
prove a cross-directory atomic cut, provide external drain/fence semantics, or
qualify cross-host networking, power loss, or a production default-engine
switch.
