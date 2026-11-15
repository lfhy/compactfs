# FUSE fixed two-inode lock path validation (2026-11-16)

`rawBridge.addNewNode` always locks one parent and one child, but the old code called the general variadic `lockNodes`/`unlockNodes` pair. The fork now uses the fixed-arity `lockNode2` helpers; they accept a nil parent for unlinked registrations and retain the same address ordering and duplicate-node behavior. The change follows the compatible part of upstream go-fuse change [`867294105909fad47329432d0cf6414a17c7532e`](https://github.com/hanwen/go-fuse/commit/867294105909fad47329432d0cf6414a17c7532e).

The focused bridge tests, nil-parent regression, compactfs FUSE tests, and race tests passed. The local lock microbenchmark on the same host measured `lockNodes` at 30.17–30.20 ns/op and `lockNode2` at 27.48–27.51 ns/op, both 0 B/op and 0 allocs/op across eight runs.

The six-round fresh mounted comparison is retained at [`/data1/cpfs-locknode2-ab-r6-20261116/report.json`](/data1/cpfs-locknode2-ab-r6-20261116/report.json). It used the same `/data1` XFS host, raw/local/bbolt, one 100,000-file directory, and zero queue/raw errors. End-to-end deltas were mixed: `readdir` median **+0.00%** (3/6) and `readdir-stat` median **−1.07%** (2/6). The fixed-arity path is kept as a semantics-preserving fork maintenance change with a measured local micro benefit; it is not presented as FUSE/XFS parity evidence.
