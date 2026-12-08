# Live native preview bound to the durable migration fence

Date: 2026-12-08

## Problem

The conversion receipt must bind the native migration ID, and that ID must
already be present in the durable Authority fence. The normal native plan
correctly refuses to hash a source database that is still owned by a running
process: it requires an exclusive `utils.LockState` after the native service is
stopped. A live Authority therefore could not install a fence carrying an ID
that did not yet exist, while the stopped native plan could not run before the
fence was installed.

## Implemented ordering

The source Authority now computes the canonical native manifest identity inside
the same `Files.Quiesce` owner barrier that installs the fence:

1. The operator captures the stable source cut with `migration-fence
   capture-source`.
2. Snapshot-only domains that have no live database file (for example
   `writerlease`) are materialized from the authenticated capture with
   `server migration-native materialize`.
3. The operator supplies `MigrationNativePreviewRequest` together with the
   fence. The request names the exact source cut, the Authority source digest
   and every already-materialized native file with its observed domain
   watermark.
4. Under the Meta `Files.Quiesce` barrier the server hashes the native files
   without taking their state locks, validates the manifest digest and cut
   binding, and installs a fence whose `native_migration_id` is exactly the
   previewed manifest ID.
5. All source processes are stopped. The operator publishes the offline
   Authority migration manifest with the existing planner and then runs the
   ordinary `server migration-native plan`, which takes every exclusive source
   lock and replans the same files. The stopped plan must reproduce the fence's
   native ID byte-for-byte; otherwise the later conversion receipt cannot bind.

The preview is not a replacement for the stopped-source plan. It is only valid
inside an existing owner quiesce barrier, publishes no file and grants no
writer, serving or conversion authority. The stopped plan remains the exclusive
lock and publication boundary.

## Interfaces

- `authority.MigrationNativePreviewRequest` / `Result` / `Domain` and
  `MigrationNativePreviewFunc`.
- Optional `NativePreview` on `authority.MigrationFenceRequest`; optional
  `NativePreview` evidence in `MigrationAdminResult`.
- `authority.AdminMigrationHandlerWithQuiesceAndNativePreview` and the
  operations variant.
- `cmd/cluster.PreviewNativeMigration` and
  `cmd/cluster.MaterializeMigrationSnapshotDomain`.
- `server migration-fence fence --native-preview-file`.
- `server migration-native materialize --capture --domain --output`.

## Fail-closed checks

- A preview requires a fence with an empty native ID and no operation token.
- The preview source cut must equal the fence source cut; a mismatch is rejected
  before the quiesce callback runs.
- The returned manifest SHA-256, manifest ID and every source-cut field must
  match the request; the domain name/watermark must match the live status.
- Duplicate domain names or targets, an absent preview service, or any preview
  failure leaves no durable fence.
- Materialization accepts only a regular, non-symlink `0600` destination,
  publishes with a no-replace hard link and a directory sync, treats identical
  bytes as an idempotent retry and rejects different bytes.

## Real same-host evidence

`TestMetaMigrationSourceCaptureProcesses` ran three real weighted Meta
processes and three real RF3 Data processes with the product ELF:

- fresh authenticated capture, then `writerlease` materialization;
- native preview and fence installed in the same `Files.Quiesce` barrier;
- a business write was refused while the fence was active;
- every process was stopped, the offline Authority plan reproduced the exact
  captured cut and source digest, and the native plan reproduced the preview
  manifest ID;
- PASS 5.84s; preview/native ID `c82edb44d19875b9e2b26c1cb10a37fd`, manifest
  SHA-256 `4daa3ca6fdaad480581e1dceefd2f94e023fd45ce376378302b27e39691ec3ba`,
  retained under
  `/srv/compactfs-xfs/disk2/mw-preview-Xikp0yF1/meta-source-capture-259832632`.

Focused authority and `cmd/cluster` tests, the full `go test ./...`, `go vet
./...`, pure build and a focused race run pass. This is same-host loopback
mechanism evidence, not production operator drain, cross-physical-host, power
loss or formal performance qualification.

## Still open

- The real chain must continue from this fence into the conversion receipt,
  seed/first-start and three-process HashiCorp serving with pre-cut readback,
  post-cut write, leader SIGKILL/replacement and old-writer rejection.
- Production operator/supervisor drain, cross-host Authority/Data placement,
  physical power loss and formal performance remain OPEN.
- The preview does not lock sources and must never be exposed as a general
  offline plan substitute.
