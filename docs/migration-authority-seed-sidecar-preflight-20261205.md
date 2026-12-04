# First-start sidecar publication preflight

2026-12-05 `server migration-authority-seed sidecar` now builds every member
sidecar and the bundle before publishing any artifact. It first checks every
destination is an existing non-symlink directory, then verifies any existing
sidecar or bundle is canonical and byte-equivalent to the expected evidence.
Malformed, drifted, or missing member inputs therefore fail before the first
member file is written; exact retries remain idempotent through the existing
no-replace publishers.

The final publication loop is still a sequence of durable per-file no-replace
publishes. A crash or external failure during that loop can leave a partial
set; such files remain offline evidence and never authorize Raft, Node.Start,
or serving. This change does not add a cross-directory transaction, WAL/native
conversion, operator drain/fence, atomic fence-to-start operation, cross-host,
power-loss, or formal performance guarantee.

`TestMigrationAuthoritySeedCLISidecarPreflightsAllArtifacts` covers a
non-directory member, exact retry, drifted sidecar, and drifted bundle. The
normal and race results are recorded with the commit validation.
