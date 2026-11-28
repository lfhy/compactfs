# Authority CPFSAIM1 artifact binding

`PublishAuthoritySnapshotImageArtifact` adds a durable, versioned evidence
sidecar for an engine-neutral `CPFSAIM1` image. The writer decodes and
re-encodes the image to require canonical bytes, checks the image against the
exact `AuthorityMigrationManifest.Source` cut, records the migration ID,
source digest, destination engine, payload length and SHA-256, then publishes
the payload and sidecar with fsynced temporary files and no-replace links.
Repeating the same bytes is idempotent; a changed payload, cut, destination or
sidecar is rejected as a migration fork. Reads use the bounded stable-file
reader and reject symlink paths, duplicate/unknown JSON keys, trailing data,
non-canonical JSON and mismatched hashes.

The artifact is an input for a future fresh HashiCorp staging executor. It is
not a Raft WAL, quorum or source weighted-membership proof, does not fence a
writer, and does not authorize the existing multi-member non-empty-history
startup path. `ExecuteAuthorityMigration` and the current singleton/multi-
member fail-closed gates are unchanged.

Validation:

```bash
CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/authority -run AuthoritySnapshotImageArtifact -count=1
```

The tests cover canonical round-trip/idempotent retry, changed bytes,
malformed sidecar, manifest drift and symlinked staging directories.
