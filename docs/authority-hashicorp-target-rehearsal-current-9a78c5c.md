# HashiCorp target-state rehearsal at `9a78c5c`

On 2026-11-28 the opt-in
`TestHashiCorpTargetStateMaterializeRestartFailoverRollback` was rerun from
clean source `9a78c5c` using only isolated roots below
`/srv/compactfs-xfs/disk4`:

| Run | Command | Result | Wall time |
|---|---|---|---:|
| normal | `COMPACTFS_AUTHORITY_TARGET_REHEARSAL_ROOT=... CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/authority -run '^TestHashiCorpTargetStateMaterializeRestartFailoverRollback$' -count=1 -v` | PASS | 0.916 s |
| race | `COMPACTFS_AUTHORITY_TARGET_REHEARSAL_ROOT=... CGO_ENABLED=1 GOWORK=off go test -race ./fs/cluster/authority -run '^TestHashiCorpTargetStateMaterializeRestartFailoverRollback$' -count=1 -v` | PASS | 2.067 s |

The rehearsal starts three real mTLS Authority processes, commits a source
cut, materializes the per-member target state, starts the target group,
verifies target status and the application head, kills the target leader,
waits for a higher-term replacement, and quarantines every destination member
after a post-run inventory. The test-owned roots were empty after the test and
were removed.

This is same-host Linux process and loopback evidence. The copy-only state
transfer does not convert weighted Authority WAL/native state, prove an
operator stop/drain/fence, provide cross-host network or power-loss evidence,
or qualify the default production engine switch.
