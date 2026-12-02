2026-12-02 CURRENT SEMANTICS: [source/target engine fix](authority-fence-source-target-engine-20261202.md) supersedes the original destination-equals-current installation check below. Fresh install now binds Source to the current engine and Destination to the target, with a versioned all-voter cross-engine gate. The following text records the earlier primitive, not the current full migration qualification.

# Authority durable migration fence

2026-11-25 `MigrationFence` adds the first durable target-side admission fence for an Authority engine migration.
It is stored in the additive bbolt bucket `authority-migration-fence-v1` as canonical JSON. The record binds one
overall migration ID, the Authority and native migration IDs, the destination engine/version, and the exact stable
source cut (identity, epoch, watermarks, and the 32- or 64-character lowercase journal head hash).

`InstallMigrationFence` is serialized by the Authority gate and first performs the current engine's quorum read
barrier. It requires the current process to remain an active leader with `Last == Committed == Applied`, checks that
the destination matches the engine currently opened by the process, retires the runtime activation term, and writes the
fence together with inactive persistent state. Repeating the
same canonical record is idempotent; a different record is rejected. `Check`, `ViewBarrier`, and both write paths
return `ErrMigrationFenced` while it is present. Weighted and HashiCorp activation loops recheck the durable record
before and after their activation callback, so a new term or process restart cannot reopen admission automatically.

After the quorum barrier, install and clear also re-read every registered native-domain watermark under the apply
serialization lock. A mismatch returns `ErrDiverged` and leaves the fence state unchanged (or remains fenced during
clear). This binds the local Authority journal watermarks to the native callbacks that the process registered, while
remaining a local check rather than evidence from other members or a cross-host native snapshot.

`ClearMigrationFence` requires the exact migration ID and a fresh leader/read barrier. It verifies that the bound
source cut did not change, removes only the fence record, and lets normal term activation run again. There is no TTL,
lease expiry, process-restart bypass, or implicit clear. The additive bucket is compatible with older volumes because
it is created at open without rewriting existing journal records.

This is an Authority-layer primitive and a real restart regression, including canonical-record rejection and weighted
activation coverage. It does not yet implement the authenticated Meta/Auth quiesce endpoint, native-domain proof, or
the cross-node production migration runbook; those remain required before a rollout can be qualified.
