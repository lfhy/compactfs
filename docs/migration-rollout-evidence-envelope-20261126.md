# Migration rollout evidence envelopes (2026-11-26)

The rollout coordinator no longer accepts arbitrary bytes whose SHA-256 happens
to match a proof. Meta and Auth evidence files written by
`server migration-fence` while the coordinator fencing environment is present
use the canonical `compactfs-migration-fence-evidence` v1 object. Its `kind`
(`meta_quiesce` or `auth_quiesce`), `phase` (`fencing`), migration IDs and
destination must match the durable rollout state. The nested
`authority.MigrationAdminResult` must carry the durable fence, proof version,
stable cut and non-empty valid quiesce evidence. The command's stdout remains
the existing bare admin response for CLI compatibility.

Native drain has no authenticated RPC response in this layer. Its file must be
the canonical `compactfs-migration-drain-evidence` v1 object with
`kind=native_drain`, the current `target_confirming` or `rollback_in_progress`
phase, all three migration IDs, the destination, `drained=true`, and a
non-empty valid JSON payload. Duplicate fields, unknown fields, trailing data,
non-canonical JSON, swapped Meta/Auth records, stale IDs, arbitrary bytes and
digest-only substitutions fail before `serving` or quarantine.

The envelope is an operator proof input, not a native/WAL converter or a
cross-directory transaction. It does not provide cross-host, power-loss or
production default-engine qualification; those remain external acceptance
items. Standalone `migration-fence --evidence-file` calls without the complete
rollout fencing environment retain the legacy bare response file format.
