# go-fuse compatibility fork

This directory is the production-source snapshot of `github.com/hanwen/go-fuse/v2` v2.12.1, with two isolated upstream-compatible performance patches:

- `fuse/fusefd.go` uses `syscall.RawConn.Read/Write` callbacks so Go's poller owns fd polling instead of calling `RawConn.Control` for every request. EAGAIN/EWOULDBLOCK, EINTR, fd locks and close lifetime remain unchanged.
- `fs/inode.go` uses insertion sort for the small inode groups passed to `lockNodes`, avoiding `sort.Slice` reflection allocations.

The upstream public module and license are preserved. Tests for this snapshot remain in the upstream project; compactfs must run its full tests, race tests and real FUSE matrix before changing it. Replace this fork once an upstream tag contains compatible equivalents; do not add protocol, metadata or cancellation logic here.
