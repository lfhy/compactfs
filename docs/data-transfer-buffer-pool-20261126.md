# Data transfer scratch-buffer pool

`fs/cluster/data` previously allocated a fresh 64 KiB `io.CopyBuffer` scratch
slice for every server PUT/GET, forwarder response, and maintenance
`RegisterObject` verification. The path now borrows that bounded scratch slice
from a process-local `sync.Pool` and returns it with a `defer` after the copy
finishes. The PUT buffer remains available for the idempotent existing-object
verification; the pool stores only the fixed-size scratch slice, not a reader,
backend object, or caller-owned result buffer.

The pool contains no object references, credentials, or request state. Its
scratch backing array can retain the last copied bytes until the pool or the
runtime releases it; those bytes are never returned as an object result or
used as request state. It is only a memory allocation optimization and does
not change descriptor-first ordering, fsync, receipt, quorum, fencing,
cancellation, or retry behavior. Pool reuse is optional: garbage collection
may discard entries without affecting correctness.

The controlled local benchmark used the existing `BenchmarkClientLocalHTTPGet`
with a 512 KiB payload, `CGO_ENABLED=0`, `GOWORK=off`, and separate temporary
roots below `/srv/compactfs-xfs/disk4`. The old `ca096c5` source was archived to
one root and the working tree to another; each ran three 1-second samples on
the same Intel Xeon Gold 6336Y host:

| source | ns/op samples | B/op samples | allocs/op samples |
| --- | --- | --- | --- |
| `ca096c5` | 433833, 436584, 435546 | 744865, 744582, 743672 | 206, 206, 206 |
| pooled working tree | 426066, 425425, 438699 | 704105, 701506, 702336 | 206, 205, 205 |

The medians were 435546 ns/op and 744582 B/op before, versus 426066 ns/op and
702336 B/op after; the allocation count median moved from 206 to 205. This is
one same-host microbenchmark, not a Data/RF3, cross-host, crash, or formal
performance qualification.
