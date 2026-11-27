# Migration rollout managed-path guards

`MigrationRollout` now rejects symlinks in the final component and every
existing ancestor of its durable state, Meta/Auth evidence, native drain
evidence, and HashiCorp rollback-inventory paths. The guard runs during
construction and again before `Status`, `Step`, `Rollback`, state reads/writes,
and evidence reads. Missing components remain allowed so a new rollout can
create its state and evidence files below a real directory.

This closes a local redirect where `LockState`, `CreateTemp`/`Rename`, or
evidence reads could follow a symlinked parent even though Linux used
`O_NOFOLLOW` for the final file. It does not provide a stable `openat` chain
against an operator replacing a parent after validation, and it does not add
service drain/fence, cross-host, power-loss, or production HashiCorp cutover
evidence.

The Linux regression covers state and all three evidence paths, verifies that
construction fails before creating files below the redirect target, and keeps
the existing final-component state symlink test. Validation is local to the
rollout coordinator and does not change the volume format or migration IDs.
