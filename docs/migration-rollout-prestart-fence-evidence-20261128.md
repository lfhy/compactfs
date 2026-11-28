# MigrationRollout pre-start fence evidence

The `fencing` step now validates both Meta and Auth `MigrationFenceEvidence`
after the external `FenceCommand` returns and before it persists `starting`.
Each record must be canonical, carry the current rollout and Authority/native
migration IDs and destination, and contain a durable fence and quiesced result
whose source cut equals the freshly validated Authority bundle. A zero exit
status with missing, stale, swapped or malformed evidence remains in
`fencing`; `StartCommand` is not called. Retrying the idempotent fence can
recover after the two records are published.

Native drain is still checked only with the target confirmation proof. This
step validates local operator evidence and does not prove that an external
service was actually stopped across hosts, does not create a shared-block
fence, and does not add weighted-to-HashiCorp WAL/native conversion or
cross-host/power-loss qualification.

The command helper regression covers exit-zero-without-evidence, phase
retention and successful retry. Normal and race rollout tests run with the
same durable state machine.
