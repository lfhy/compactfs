# Migration fence CLI proof gate (2026-12-01)

When `compactfs server migration-fence fence` runs as a `MigrationRollout`
`fencing` command, it now checks the authenticated `MigrationAdminResult`
before writing the evidence file. The response must carry the current proof
version, `Quiesced=true`, a `StableCut` equal to the durable fence source, and
non-empty valid JSON quiesce evidence. An incomplete response fails before any
evidence file is replaced.

The standalone CLI path remains compatible with a bare durable fence response
when the complete rollout environment is absent. Concrete Meta/Auth proof
schemas and source identity checks remain in the coordinator's existing
validator. This closes an early evidence-publication failure window; it does
not implement external service drain/fencing or add cross-host, power-loss,
weighted-WAL conversion, or production engine-switch evidence.
