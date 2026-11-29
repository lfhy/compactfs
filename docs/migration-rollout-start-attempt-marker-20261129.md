# MigrationRollout start-attempt marker (2026-11-29)

`MigrationRollout` state format v3 adds a durable `start_attempted` marker. The
coordinator writes it, with `fsync` and directory sync, immediately before
running `StartCommand`. If the process crashes or the command result is
ambiguous, a later `Step` moves `starting` to `target_confirming` without
running `StartCommand` again. The existing target proof, HashiCorp readback and
rollback checks decide whether the target can proceed; an exit code alone still
does not authorize serving.

State versions 1 and 2 remain readable and are upgraded to v3 on the next
durable write. The marker is conservative: an uncertain start is never retried
automatically, so the operator must supply valid confirmation or rollback
evidence. This does not provide service drain/fence, WAL/native conversion,
cross-host, or power-loss evidence.

Validation covers v2-to-v3 migration and a failed StartCommand followed by a
resume that records exactly one start invocation. Tests use isolated temporary
directories and helper subprocesses.
