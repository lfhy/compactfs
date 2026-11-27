# Current HashiCorp target-state rehearsal at `48a04af` (2026-11-28)

The target-state lifecycle rehearsal was rerun from clean source `48a04af` with
all roots under `/srv/compactfs-xfs/disk4`:

- pure Go: `TestHashiCorpTargetStateMaterializeRestartFailoverRollback` PASS,
  0.995s;
- race (`CGO_ENABLED=1`): the same test PASS, 2.338s.

The fixture materializes a canonical three-member mTLS target, restarts it,
kills the leader, observes a higher-term replacement, verifies the post-run
inventory, and quarantines the stopped target. No `/data1` path or user
service was used, and the test-owned processes exited cleanly.

This remains same-host lifecycle evidence. It does not prove an operator's
real Meta/Auth drain and fence, native/WAL conversion, cross-physical-host
publication, power-loss recovery, cross-directory atomicity, or a default
HashiCorp engine cutover.
