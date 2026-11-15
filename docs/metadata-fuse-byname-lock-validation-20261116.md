# READDIRPLUS by-name lock validation (2026-11-16)

`RegisterLookupExistingByName` first samples the named child while holding the parent inode lock, then normally releases that lock before reacquiring the ordered parent/child pair. Inodes are allocated parent-before-child in the compactfs bridge, so the common pointer order can keep the parent lock and acquire the child directly. The opposite pointer order retains the old ordered retry path. While the parent lock is held, the dentry cannot be replaced; the identity-table check still runs under the child lock.

The focused bridge test covers both pointer orders and the existing replacement test remains in place. The go-fuse package tests and the compactfs FUSE tests passed; race coverage is run with the bridge package in the normal validation matrix.

The local eight-run microbenchmark measured the parent-before-child path at about 56.8 ns/op versus 83.6–89.4 ns/op for the old unlock/relock path, with zero allocations in both cases. A six-round fresh FUSE comparison used `/data1`, raw/local/bbolt, a 100,000-file directory, page size 256, and checked queue, raw and error counters after every run. The report is retained at [`/data1/cpfs-bridge-lock-ab-r6-20261116/report.json`](/data1/cpfs-bridge-lock-ab-r6-20261116/report.json). `readdir` had a paired median delta of **−10.88%** (4/6 wins); `readdir-stat` was **+3.36%** (1/6 wins), so the result is a hot-path improvement screen rather than an XFS parity claim. All completed cases returned 100,000 operations with zero errors and no pending work.

The change preserves the exact dentry pointer check for the fallback path, identity-table ownership and lookup counts, lock ordering, timeout publication, replacement handling, and FORGET behavior.
