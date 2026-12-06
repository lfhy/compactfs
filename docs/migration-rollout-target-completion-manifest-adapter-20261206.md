# Started rollback manifest completion adapter

`cmd/cluster.LoadMigrationStartedRollbackTargetCompletionsForManifest` derives the completion descriptors from one canonical `HashiCorpTargetManifest` plus separate per-member completion and stop-intent directory maps. It validates the manifest, requires both maps to have exactly the manifest member set, loads each canonical stop intent, and checks NodeID, PeerNodeID, Incarnation, target migration/digest, cluster/group, generation and epoch before deriving the intent path and digest.

The adapter then delegates regular-file, symlink, canonical JSON, digest and completion binding checks to `LoadMigrationStartedRollbackTargetCompletions`. It does not create inventory, stop a target, prove a live process exit, end an Authority operation or quarantine state; it is a read-only assembly boundary for a caller-owned supervisor output set.

The disk4-only regression uses a real rollout target manifest and canonical per-member intent/completion markers, then rejects missing and extra member maps and swapped intent directories. No `/data1` path is used.
