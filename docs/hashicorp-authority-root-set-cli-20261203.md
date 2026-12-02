# HashiCorp Authority root-set CLI (2026-12-03)

`server migration-authority-root-set prepare` is the operator wrapper for
`PrepareHashiCorpAuthorityRootSet`. It reads a canonical target manifest and a
canonical `NodeID -> Authority root` JSON map, then publishes fresh roots with
only the migration and target manifests. `--quarantine` is the common staging
quarantine used for failed publication.

`server migration-authority-root-set rollback` reads the same source, target
and destination map plus a canonical `NodeID -> quarantine root` map. It finds
the surviving migration manifest in a destination or quarantine root and calls
the per-member rollback API. Each member must exist on exactly one side of the
boundary; partial renames can be retried, and root contents are retained.

Both actions emit canonical JSON with the migration and target identities and
`wal_converted:false`. The command never starts Authority, creates a Raft WAL,
converts weighted history or native domains, fences a writer, or claims a
cross-directory transaction. The maps must name every target member, use
regular non-symlink files containing canonical JSON, and remain isolated from
source/quarantine paths.
