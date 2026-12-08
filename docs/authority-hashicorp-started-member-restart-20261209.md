# Started HashiCorp target: member restart and static-set removal (2026-12-09)

Date: 2026-12-09
Scope: same-host real three-process Authority group (real bbolt roots, real mTLS,
real `hashicorp/raft.db`)

## Question

After a seeded three-member HashiCorp target has committed past the source cut
and the legacy offline rollback has refused every member, can the same durable
roots be restarted normally? And does removing a member from the static set
start a two-member view of a three-member target, or fail before Raft opens?

## Fixture

`fs/cluster/authority/hashicorp_started_rollback_process_linux_test.go`,
`TestRollbackAuthorityMigrationRejectsStartedThreeMemberSeededTarget`.

The existing fixture builds three roots through the production image, fence,
weighted-membership, root-set and seed path, starts three real helper processes
with peer-pinned mTLS, elects a leader, commits one `namespace` entry at
`source.Applied+1 = 4`, verifies all three applied it, stops every member by
closing its request pipe, and proves each member refuses the legacy
per-directory rollback.

The test now continues:

1. Restart all three members from the same durable roots and the same retained
   parent listeners.
2. Require a new leader and require every member to report the post-cut
   `namespace` watermark.
3. Stop all three cleanly again.
4. Start one member with a two-member runtime set and only those two certificate
   pins. The target manifest still names three members, so startup must exit
   before writing `ready` or opening Raft.

## Observed result

- `PASS 0.69s` for the focused run; `-count=3` `PASS 2.302s`
  (0.80s / 0.64s / 0.84s).
- The restarted group elected `authority-1`, `authority-2` and `authority-3`
  across the three repeats and every member caught up sequence 4.
- The reduced two-member process exited with
  `target has 3 members but runtime has 2` and never created `ready`.
- Focused race: `PASS 16.82s`.
- Full `fs/cluster/authority` package: `PASS 137.572s`.
- Full `go test ./...`: `PASS` (54 packages, 238s); `go vet ./...` and the
  pure-Go build `02b64274…` also pass.

The runtime failure comes from the existing target-manifest preflight
(`validateHashiCorpTargetManifestForRuntime`), before `Node.Start`. The fixture
therefore proves the product boundary; it does not add a new production rule.

## What this does and does not claim

It is real three-process, real mTLS, real durable-state evidence that:

- a cleanly stopped member root restarts, rejoins the same group and catches up
  a post-cut committed entry;
- a started three-member target cannot be started with a reduced static
  membership, even when the reduced certificate pins are internally consistent.

It is not:

- a dynamic membership-change or node-removal API;
- a SIGKILL, physical power-loss, hot-swap or cross-host test;
- a production supervisor drain;
- a formal performance result.

Member removal must still be an explicit migration/manifest operation, not a
restart flag. Cross-host, physical power loss, operator drain and formal
performance remain OPEN.

