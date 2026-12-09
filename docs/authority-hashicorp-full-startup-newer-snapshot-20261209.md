# HashiCorp full-runtime startup with an application-equivalent newer snapshot

2026-12-09, FIXED scoped. This record is about cold-start recovery of a full
Meta Authority, not a new serving or cross-host claim.

## Problem

A real product started-rollback lifecycle can publish an operator snapshot
whose HashiCorp Raft index is above the last Authority command while its
application cut (`last/committed/applied/head_hash` and `domain_applied`) is
exactly the durable cut. The control-only path already accepted that shape.
A restarted **full** Meta rejected it because it tried to restore participant
payloads into an already reconciled, non-fresh native state machine.

## Fix

`Authority.restoreRaftSnapshot` now recognizes the exact shape before touching
native participants:

- `meta.AppliedIndex > durable FSM watermark` and
- the snapshot application cut equals the durable cut.

It validates the complete journal prefix, migration fence/control, deletion
fence and serving drains through the existing
`validateNewerSnapshotWithoutApplicationProgress` proof, then advances only
the durable Raft FSM watermark (`snapshot` kind, exact index/term/payload
SHA-256). No participant `Restore` runs, no application sequence moves, no
native domain, fence or serving-drain record is rewritten.

Any application advancement, fence difference, journal prefix difference or
control difference still fails with `ErrRaftFSMRestoreOrder`.

## Verification

`TestSnapshotStartupFullRuntimeAcceptsNewerRaftIndexAtSameApplicationCut`
uses a real single-node HashiCorp Authority:

1. Start fenced, create an operator snapshot, close.
2. Reopen the full runtime with a non-fresh participant whose only registered
   operation is the startup proof.
3. `StartHashiCorpRaft` succeeds; the participant sees zero `Restore` calls.
4. The application cut and exact fence remain unchanged.
5. Exact `ClearMigrationFence` succeeds and a post-clear journal commit is
   admitted.

Focused test: PASS. Volume/snapshot envelope/wire/Raft configuration are
unchanged. This is same-host unit evidence; the real three-process
started-rollback chain is covered separately. Cross-host, power loss, 24h and
formal performance remain OPEN.
