# RAID0 direct file import (2026-12-15)

## Why

The live local-export volume is RAID0 with fixed 4 MiB raw chunks. Before this
change, an asynchronous staged upload read the durable raw-cache file into an
`Array.spool` file on the configured spool NVMe, then `Local.PutImmutable`
copied that spool file into a member temporary file before publishing it. That
made a raw chunk traverse three local file representations (writeback cache,
array spool and member temporary file), even though RAID0 has one data part and
does not need parity materialization.

## Change

`backend.Array.ImportFile` handles only the existing `raid0` geometry. It
validates the seekable source size and computes the representation SHA-256 with
a `ReadAt`-based section reader, then:

- uses `FileImporter` when the selected member supports it, so same-filesystem
  Local members hard-link the already durable source inode;
- falls back to one direct `ImmutablePutter` stream for cross-filesystem Local
  members and non-Local members, avoiding the array-wide spool;
- publishes the unchanged `CPFSAO01` record and verifies an `ErrExists` part
  through the existing checksum path.

Mirror/parity/EC layouts and reader-only `Put` calls retain the old spool and
encoding paths. The change does not alter array geometry, record format, part
keys, owner markers, immutable publication, retry/cleanup, namespace mapping,
Lease/Fencing, Sync or confirmation boundaries. `chunk.Store` reaches this
method only for seekable file representations; unsupported or non-RAID0 cases
fall back to the existing stream path.

## Validation

- `CGO_ENABLED=0 GOWORK=off go test ./fs/backend` PASS (17.372s)
- `CGO_ENABLED=1 GOWORK=off go test -race ./fs/backend` PASS (36.914s)
- `CGO_ENABLED=0 GOWORK=off go vet ./fs/backend` PASS
- focused tests cover same-filesystem hard-link import, no-spool memory-member
  streaming, short-source rejection without a record, readback and source
  inode ownership.

This is a source-level duplicate-write reduction. No GPU FIO or throughput
claim is made until this commit is deployed to the current `7480` path.
