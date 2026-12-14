# Remote direct-read batching (2026-12-15)

## Scope

The remote direct read path used to issue one `direct.read` control request for
every fixed-size window.  A sequential client read therefore paid one Meta
round trip per 64 KiB window before it could start the Data transfer.  This
change adds an optional, additive `DirectReadBatch` capability to the existing
Files volume handshake.

For fixed-chunk volumes, a client may request one bounded plan containing up to
64 contiguous windows (also limited by the negotiated `MaxIO`).  The server
takes one immutable external snapshot, resolves the references and issues the
same RF3 read grants for every referenced leaf.  The client validates the
version, size, contiguous indexes and grant format, then reads non-empty
windows with at most eight concurrent Data transfers.  Holes remain zero-filled
and short-file reads retain `io.EOF` behavior.  An unaligned first window uses
the existing single-window path; subsequent aligned windows can batch.

`DirectReadBatch` is not a new volume format or durability mode.  The response
adds `reply.DirectPlans` without changing `Version`, `directPlan`, RF3 grants,
Lease/Fencing/CAS, mapping publication or `Sync` boundaries.  A peer that omits
the capability continues to use the old one-window client path.  Reconnect
rejects a capability withdrawal as `ESTALE`, matching the other immutable
session capabilities.

## Evidence and limits

`TestDirectReadBatchCombinesFixedWindows` writes and reads three complete raw
windows through the real three-Data fixture, verifies byte-for-byte readback,
and observes one `direct.read` request.  The focused normal and race tests,
the existing direct-read lifecycle tests, the affected `fs/cluster/files`
package tests, package vet and the pure-Go build passed for this change.

This is a control-round-trip and bounded-concurrency correctness change.  It is
not a remote NIC/FIO throughput qualification, cross-host evidence, a physical
power-loss test, or a claim that `/cpfs` now reaches link rate.
