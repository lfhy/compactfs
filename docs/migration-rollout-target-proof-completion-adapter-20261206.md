# Started rollback target proof completion adapter

`cmd/cluster.BuildMigrationStartedRollbackTargetProofFromCompletions` converts a complete, caller-owned set of `HashiCorpTargetStopCompletion` markers into the canonical `MigrationStartedRollbackProof` target payload.

The adapter sorts member IDs, rejects duplicates and blank identities, binds each marker to the supplied member-specific stop-intent digest, and requires the accepted request path, acceptance timestamp, and post-stop inventory SHA-256. Each marker is revalidated through the Authority canonical completion codec. The member proof records stopped/zero accepted writes/not serving, and its exit evidence is the canonical completion digest. The aggregate post-stop inventory digest is a canonical ordered JSON hash of member ID, inventory digest, and completion digest; input order cannot change it.

The adapter only assembles evidence. It does not stop a target, wait for a process, inspect a live inventory, release an Authority operation, quarantine a directory, or infer serving state from an exit status. A caller must provide inventory digests that came from its authenticated post-stop readback. The existing `StartedRollbackExecutor` and production Meta/Auth assembly remain separate.

Focused normal tests cover accepted-marker construction, order-independent output, canonical proof encoding, missing inventory, member/intent mismatch, duplicate members, invalid completion timestamps, and invalid target/frontier arguments. This is same-host package evidence; it does not qualify cross-host, power-loss, cross-directory atomicity, or formal performance.
