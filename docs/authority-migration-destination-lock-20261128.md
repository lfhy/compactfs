# Authority migration destination lock

2026-11-28 `ExecuteAuthorityMigration` now obtains the destination engine
directory flock before validating an already existing prepared destination. A
repeated execution therefore cannot inspect the destination marker, manifest,
stamp and bbolt cut while another engine ownership check is holding the same
lock. The source lock is still acquired first, and source/destination overlap
is rejected before either lock is opened.

The Linux regression holds the destination flock in one descriptor, starts an
idempotent execute in another goroutine, verifies that it blocks, then releases
the lock and verifies successful validation. This is a local serialization
guard only. It does not fence a running writer for its full lifetime and does
not prove offline operator drain, cross-host storage, or power-loss safety;
the migration API still requires both directories to be offline.
