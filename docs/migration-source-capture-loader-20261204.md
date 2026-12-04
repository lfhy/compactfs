# Source-capture artifact loader

Authority now exposes `LoadMigrationSourceCapture`, the file boundary for the
capture artifacts published by `server migration-fence capture-source`. It
reads through the bounded descriptor-backed regular-file helper with the
48 MiB source-capture limit, rejects symlinked paths, duplicate JSON keys,
trailing bytes and noncanonical JSON, and then runs the complete capture
codec validation. The loader is read-only and does not install a fence or
authorize a rollout.

The round-trip regression writes a real captured artifact with mode `0600`,
loads it through the public loader, and compares every field. Existing strict
codec and source-binding negatives remain. This commit does not change
MigrationRollout state or make the coordinator consume the artifact yet.
