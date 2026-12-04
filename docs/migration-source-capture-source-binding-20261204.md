# Authenticated source-capture binding

`fs/cluster/authority` now exposes
`ValidateMigrationSourceCaptureAtSource`. The read-only boundary validates the
complete canonical v1 `MigrationSourceCapture`, requires its Authority
manifest to equal the expected offline manifest including the exact source cut
and creation time, revalidates weighted membership against the source's
durable Raft configuration and fence, and binds that fence to the separately
planned native migration ID.

The native ID remains an explicit argument because v1 capture requests reject
client-claimed native cuts. The validator does not install or clear a fence,
stop a writer, execute a migration, or authorize target serving. It is the
source-artifact gate for the later versioned `MigrationRollout` config/state
bridge; the coordinator still does not consume capture files in this commit.

The regression uses the existing real three-voter weighted source-capture
fixture. It captures a stable source, installs the exact durable fence, closes
the source writer, and accepts the matching native plan. A wrong native plan ID
and a changed offline manifest are both rejected before any migration side
effect. Normal and race focused tests pass.

This is same-host offline source binding. It does not claim operator drain,
cross-host transport, physical power-loss recovery, WAL/native conversion, or
serving authorization.
