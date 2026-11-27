# HashiCorp Raft snapshot path guard

`fix(hashicorpraft): reject snapshot path redirects` hardens the adapter's
runtime startup before it opens `raft.db` or creates the snapshot store. `Node.Start`
now walks the configured `snapshots` path and rejects a final or existing
ancestor symlink. This prevents `raft.NewFileSnapshotStoreWithLogger` from
following a redirect and publishing snapshots outside the identity directory.

A focused test creates a fresh snapshot-directory symlink and verifies startup
fails without creating files in its target. The identity, bootstrap marker,
snapshot envelope, retention policy, Raft quorum and fsync boundaries are
unchanged. This is local path-integrity protection only; it is not cross-host,
power-loss, or production engine-switch evidence.
