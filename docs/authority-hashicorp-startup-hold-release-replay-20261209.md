# HashiCorp startup replay of an exact hold-release fence reinstall

2026-12-09, FIXED scoped. This is cold-start control replay, not a new
migration protocol shape.

## Problem

`started-rollback-end` releases the operator hold by committing a second
`install` command for the same migration fence with `operation_token` removed.
The live FSM already accepts that transition because the command carries the
retained `hold_token` and the fence base is identical.

Cold startup replays the retained Raft tail above an older snapshot. It
reconstructed the fence install by install, but the old code required every
install to be byte-identical to the already reconstructed fence. A member
whose durable watermark was past both installs therefore failed with:

```
failed to load any existing snapshots
authority migration fence is active
```

even though its local `authority.db` held the exact final token-less fence and
control marker at the later Raft index.

## Fix

`validateMigrationFenceInstallTransition` is now the single pure transition
check used by:

- the live `applyMigrationFenceCommand` transaction, and
- `validateStartupControlTail` during cold replay.

It preserves the existing rules:

- a different fence base is rejected with `ErrMigrationFenced`;
- a fresh fence token requires the versioned atomic install+hold shape;
- a token can only be removed with the exact retained `hold_token`;
- two different non-empty tokens cannot replace each other.

Startup replay still requires the reconstructed final fence, control marker
and application cut to equal the durable terminal evidence exactly.

## Verification

`TestMigrationFenceAtomicInstallHoldIsVersionedAndReplaySafe` now also calls
the shared transition helper directly:

- exact token removal with the retained hold token is accepted;
- token removal without it returns `ErrMigrationOperationHeld`;
- a different fence base returns `ErrMigrationFenced`.

The real three-process started-rollback product chain that originally exposed
this bug now restarts the full Meta roots after `closed`; see
`docs/started-rollback-post-closed-serving-20261209.md`. Volume, snapshot
envelope, Raft configuration and wire formats are unchanged. Cross-host,
power-loss, 24h and formal performance remain OPEN.
