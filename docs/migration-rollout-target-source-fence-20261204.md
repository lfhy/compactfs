# Target proof source-fence recheck

`MigrationRollout` now rereads the consensus-owned source migration fence at the
start of `target_confirming`, before invoking the legacy `Confirm` command or
the state8 initialization-transition consumer. State8 also repeats the same
check when resuming from `release_pending`; `serving` remains the durable proof
boundary. This closes the window in which a weighted or HashiCorp source fence
could be cleared after `StartAttempted` while immutable evidence files still
looked valid.

The negative regression uses a real single-node weighted Authority, public
planner, membership sidecar, native/Authority migration executors, external
helper, and durable source fence. It reaches `target_confirming`, clears the
fence through the Authority API, closes the writer, and calls `Step`. The call
returns `ErrMigrationRolloutProof`; the rollout state bytes and helper log are
unchanged, proving that `Confirm` was not invoked. Normal and race focused
tests pass, as do the complete `cmd/cluster` normal and race packages.

This is a same-host durable-fence and coordinator ordering proof. It does not
claim cross-host transport, operator drain, physical power-loss recovery,
complete WAL/native conversion, or formal performance qualification. No volume
format or public wire contract changed.
