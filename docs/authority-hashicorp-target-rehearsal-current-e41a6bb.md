# HashiCorp target-state rehearsal at e41a6bb (2026-11-27)

The opt-in `TestHashiCorpTargetStateMaterializeRestartFailoverRollback` was
rerun from current HEAD `e41a6bb` with test-owned artifacts below
`/srv/compactfs-xfs/disk4/cpfs-authority-target-rehearsal-e41a6bb.oqhgaf/`.

| Run | Result | Elapsed |
| --- | --- | ---: |
| `CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/authority -run '^TestHashiCorpTargetStateMaterializeRestartFailoverRollback$'` | PASS | 0.982 s |
| `CGO_ENABLED=1 GOWORK=off go test -race ./fs/cluster/authority -run '^TestHashiCorpTargetStateMaterializeRestartFailoverRollback$'` | PASS | 2.125 s |

The rehearsal creates a real three-member mTLS HashiCorp group, commits two
Authority commands and a snapshot, stops the source members, inventories and
materializes each target member, starts the copied target state, verifies the
cut, kills the elected leader, observes a higher-term replacement, writes a
post-run inventory, and quarantines all target members during rollback.

This is same-host target-state lifecycle evidence only. It still does not
generate weighted-to-HashiCorp WAL, prove a cross-directory atomic cut,
provide external operator drain/fence semantics, or qualify cross-host
networking, power loss, or a production default-engine switch.
