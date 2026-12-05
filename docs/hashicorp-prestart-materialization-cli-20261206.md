# HashiCorp pre-start materialization marker CLI

`server migration-authority-first-start prepare` and `inspect` now accept the
optional `--materialization-checkpoint` path. With that option, the command
publishes or verifies the versioned `HashiCorpMaterializationCheckpoint` after
the existing pre-start plan/checkpoint has revalidated the source, roots, seed,
sidecars, and bundle. The JSON result includes the marker.

`rollback` rejects the option so an immutable readiness marker cannot be
mistaken for a live rollback result. The command still never opens Raft,
converts weighted WAL, fences writers, or grants serving; cross-directory,
cross-host, and power-loss guarantees remain outside this boundary.
