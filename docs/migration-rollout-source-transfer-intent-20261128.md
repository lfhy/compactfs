# Rollout source-transfer intent binding

HashiCorp target-state transfer is now bound symmetrically to the durable
rollout state. A state with `hashicorp_source_digest` requires the resumed
configuration to provide both source inventory and source member directories;
a configuration that requests transfer requires the durable source digest.
Either mismatch fails before `Step` can run the starting command.

This closes a resume case where an operator could omit source inputs after the
initial state was persisted, causing `transferHashiCorpTargetState` to become a
no-op while the target still started. The regression persists a source-transfer
intent, resumes with source inputs removed, and expects `ErrMigrationRolloutState`.
The check only binds local rollout configuration to its durable intent; it does
not implement WAL/native conversion, service drain/fence, cross-host or
power-loss guarantees.
