# go-fuse compatibility fork

This directory is the production-source snapshot of `github.com/hanwen/go-fuse/v2` v2.12.1, with four isolated upstream-compatible performance patches:

- `fuse/fusefd.go` uses `syscall.RawConn.Read/Write` callbacks so Go's poller owns fd polling instead of calling `RawConn.Control` for every request. EAGAIN/EWOULDBLOCK, EINTR, fd locks and close lifetime remain unchanged.
- `fs/inode.go` uses insertion sort for the small inode groups passed to `lockNodes`, avoiding `sort.Slice` reflection allocations.
- `fs/identitytable.go` avoids rewriting an unchanged stable-attribute registration, and `fs/inode_children.go` avoids rewriting an unchanged parent/child link. Lookup reference accounting, identity replacement, child ordering and FORGET cleanup remain unchanged. The real FUSE comparison and rollback criteria are recorded in [the READDIRPLUS registration validation](../../docs/metadata-gofuse-registration-validation-20261115.md).
- `fs/bridge.go` exposes a compactfs-only known-parent completion path: the adapter may perform the authoritative Node lookup once and ask the bridge to retain its normal child, NodeID, lookup-reference, timeout and FORGET bookkeeping. Non-compactfs adapters continue through the regular Lookup path; the measured comparison is recorded in [the known-parent validation](../../docs/metadata-known-parent-lookup-validation-20261115.md).

The upstream public module and license are preserved. Tests for this snapshot remain in the upstream project; compactfs must run its full tests, race tests and real FUSE matrix before changing it. Replace this fork once an upstream tag contains compatible equivalents; do not add protocol, metadata or cancellation logic here.
