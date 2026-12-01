# MigrationRollout target identity binding

2026-12-01 fixed a resume/rollback gap in `MigrationRollout`. For a
HashiCorp destination, durable rollout state already carries the target
manifest migration ID and canonical target digest. `validateStateConfig` now
loads the manifest named by the current configuration and compares both
values before status, rollback, quarantine, or later state inspection uses
the state.

Replacing the configured manifest, changing its digest, or deleting it now
fails closed with `ErrMigrationRolloutState`; rollback does not move target
directories or create quarantine evidence first. Non-HashiCorp destinations
retain their existing validation path. The durable state and target-manifest
formats are unchanged.

Focused normal coverage mutates the persisted target identity and verifies
rollback rejects it before quarantine. This is local fail-closed rollout
evidence only; it does not implement operator drain/fence, weighted
WAL/native conversion, cross-host transfer, physical power-loss recovery or
formal performance qualification.
