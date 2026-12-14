# Raw-first aligned window parallelism — 2026-12-15

## Change

`fs/cluster/files.File.directWriteAt` no longer takes the per-handle
`writeMu` for the narrow raw-first fast path: fixed-chunk, chunk-aligned,
complete windows on a session advertising `BeginPrepareFullWindow` and
`PublishCommit`. The client still takes `writeMu` for legacy/direct compressed
paths, partial or unaligned writes, and handles carrying a whole-file create
lease.

The server already admits non-overlapping direct window leases independently.
Each request still obtains its own distributed lease/fence, RF3 Data receipts,
and namespace placement CAS. `writeMu` was only a client-side serialization
point; removing it does not make a local mutex or TTL an authority. Overlapping
windows continue to be rejected/retried by the server's lease admission, and
the final mapping remains the existing expected-reference CAS.

## Focused evidence

`TestDirectRawFirstAlignedWindowsOverlapOnOneFile` uses the real Files server,
placement database, three Data HTTP services and RF3 uploads. It pre-extends a
file to two fixed chunks, starts two writes on the same `File` handle, and
holds accepted Data PUT responses until six RF3 PUTs (three per window) have
arrived. The test then releases both writes and verifies both chunks byte for
byte. This would deadlock at three PUTs while the old per-file mutex was held.

The focused raw-first/compactor tests pass three normal repetitions and the
same set passes the required race run. No FIO, fixed-replica, RAID/EC, network
partition, long-soak or historical performance matrix was rerun: this change
only needs the affected direct/compactor correctness and race boundary.

## Boundaries

This is a same-host protocol/fixture regression, not a cross-host or formal
throughput qualification. It does not change the volume format, wire version,
filesystem capacity reporting, RF3 confirmation, Lease/Fencing, mapping CAS,
native Sync, or asynchronous compactor ownership. The latest real GPU network
diagnostic remains the prior single sample; no new remote FIO claim follows
from this test.
