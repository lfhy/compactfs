# MigrationRollout pre-start package gate (2026-12-05)

`MigrationRolloutConfig` can now bind the offline HashiCorp first-start plan
and prepared checkpoint with `HashiCorpPreStartPlanPath` and
`HashiCorpPreStartCheckpointPath`. The pair is accepted only for the scoped
v11 source-capture first-start lane (the state8 transition plus the immutable
source capture). The first durable rollout state stores both normalized
paths and the canonical plan SHA-256; `Status`, resume and rollback reject a
replacement plan, checkpoint, target, source identity or member path map.

After source stop/fence and target materialization, the `starting` phase reloads
the checkpoint and runs the complete read-only pre-start inspection immediately
before `StartCommand`. A missing, noncanonical, drifted or forked package fails
before the external start command and leaves `StartAttempted` unset. The
transition config digest uses version 4 when these paths are bound; old state8
without them keeps digest version 2 and source-capture state keeps its existing
version 3 behavior.

This closes the coordinator-to-pre-start evidence TOCTOU boundary. It does not
start or authenticate HashiCorp members, convert weighted WAL/native state,
grant serving, provide cross-directory atomicity, or qualify cross-host or
power-loss behavior. The real multi-member open/status/readback executor is a
separate next step.

Normal tests cover a real three-member fresh-root package, persisted path/SHA
binding, checkpoint validation and missing-pair rejection. The test fixture is
same-host loopback evidence only.
