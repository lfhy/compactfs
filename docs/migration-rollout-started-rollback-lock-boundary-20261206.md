# Started rollback lock boundary (2026-12-06)

`MigrationRollout.Step` owns `LockState` while advancing a phase. A started
rollback executor must read and update that same state file, so invoking it in
the `Step` lock scope would self-deadlock. `MigrationRollout.RunStartedRollback`
now validates the durable `rollback_in_progress` intent under a short lock,
releases the lock, and then invokes the caller-owned `StartedRollbackExecutor`.
The executor rechecks the phase before it snapshots or advances checkpoints and
fails closed if the state changed.

The regression uses a real persisted rollout state, Authority fence and
partial-member checkpoint; the existing retry reaches `closed` through the new
entry point without holding the admission lock. This is only a safe injection
boundary. Meta/Auth owner drain, target stop/wait/inventory, Authority End,
quarantine assembly, cross-host traffic and physical power-loss recovery remain
open.
