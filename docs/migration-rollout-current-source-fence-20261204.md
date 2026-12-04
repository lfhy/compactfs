# MigrationRollout current source-fence gate（2026-12-04）

Before a rollout enters or resumes `start`, the coordinator now rereads the durable Authority migration fence for weighted and HashiCorp source engines. It compares the fence migration IDs, destination, and complete stable source cut with the prepared bundle. A removed, malformed, or swapped fence returns `ErrMigrationRolloutProof` before target transfer, materialization, or `StartCommand`.

The gate also runs after the fence command before persisting the start phase, so a successful command with no durable fence cannot advance. Paired sources remain on their existing evidence contract because they have no consensus migration-fence store. A real weighted source fixture installs the fence, clears it through `ClearMigrationFence`, and verifies the reread rejects it.

This closes a local stale-evidence double-writer window. It does not prove operator service drain, cross-directory atomicity, cross-host or power-loss behavior, or formal performance.
