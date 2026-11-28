# Authority migration image cut validation

`ValidateAuthoritySnapshotImageAtMigrationCut` adds a read-only preflight for
future offline migration executors. It validates the existing v1 migration
manifest and the engine-neutral `CPFSAIM1` image, then compares cluster ID,
source node/incarnation/epoch, stable Last/Committed/Applied watermarks, and
journal head hash exactly. A mismatch returns `ErrMigrationMismatch`.

The helper does not add fields to the v1 manifest, persist an image digest,
copy or convert a weighted WAL, create HashiCorp Raft state, fence a writer, or
publish a destination. Multi-member weighted-to-HashiCorp migration therefore
remains fail-closed and this is only local input binding for a future executor.
