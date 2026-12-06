# Started rollback manifest completion-map consumer (2026-12-06)

`StartedRollbackExecutor` now accepts a third, manifest-bound target evidence
source: `TargetCompletionDirectories` and `TargetIntentDirectories`. The maps
are treated as one source and must be configured together; a proof callback,
completion callback, or map source can be selected exactly once. The map path
is available only when the started intent destination is HashiCorp Raft.

The executor loads the configured `HashiCorpTargetManifest` on every proof
request and calls `LoadMigrationStartedRollbackTargetCompletionsForManifest`.
That loader requires an exact member-key set, binds each canonical stop intent
to the manifest's node/peer/incarnation/target/cluster/group/generation/epoch,
and rejects missing, extra, swapped, symlinked, or malformed directories. The
result then passes through the existing
`BuildMigrationStartedRollbackTargetProofFromCompletions` adapter, preserving
the exact inventory and proof/checkpoint boundaries used by the callback path.

The executor regression uses isolated completion and intent directories under
`/srv/compactfs-xfs/disk4`, verifies a complete HashiCorp map set, rejects
missing and extra members, and rejects a weighted destination. Normal and race
focused tests pass. This remains caller-owned offline evidence; it does not
perform target stop/wait, inventory collection, quarantine, Authority End,
cross-directory atomicity, cross-host, power-loss, or serving authorization.
