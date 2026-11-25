# HashiCorp target-state lifecycle rehearsal

`TestHashiCorpTargetStateMaterializeRestartFailoverRollback` is an opt-in
Linux test. Set
`COMPACTFS_AUTHORITY_TARGET_REHEARSAL_ROOT=/srv/compactfs-xfs/disk4/<owned-dir>`
to run it. The test creates a fresh three-member mTLS HashiCorp Authority
group, commits two application entries and a snapshot, stops those members,
and records a canonical source inventory.

It then executes `ExecuteHashiCorpTargetStateMigration` into three isolated
target member directories, starts the copied state through the real Authority
process helper, verifies the cut, kills the elected leader, waits for a
replacement leader with a higher term, stops the remaining members, and
creates a post-run inventory before `RollbackHashiCorpTargetStateMigration`
quarantines every target directory. The post-run inventory is intentional:
opening Raft persists election metadata, so the pre-start digest cannot be
pretended to describe the post-run stores.

The initial 2026-11-26 disk4 run passed in 1.06 seconds under `CGO_ENABLED=0`.
After the quarantine retry inventory binding, the same opt-in test was rerun
from commit `6e25b31` in an isolated disk4 root: 1.166 seconds with
`CGO_ENABLED=0`, and 2.223 seconds with `CGO_ENABLED=1 go test -race`.
It is same-host loopback/mTLS evidence for the materializer, runtime restart,
leader failover, and non-destructive rollback path. It is not cross-physical-
host networking, whole-machine power-loss recovery, a native/WAL conversion,
or proof that the production Meta/Auth default engine has switched.
