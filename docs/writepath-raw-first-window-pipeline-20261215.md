# Raw-first multi-window write pipeline (2026-12-15)

## Scope

The raw-first direct client already allowed separate aligned `WriteAt` calls to
overlap, but one large call still walked its fixed-size windows serially.  A
remote FUSE request could therefore spend one control/three-Data RF3 cycle per
window before moving to the next one.

For the negotiated raw-first fixed-chunk path only, `File.directWriteAt` now
performs a read-only authoritative `file.stat` and pipelines an in-EOF,
chunk-aligned, complete-window request through at most eight workers.  Each
worker runs the existing `writeWindow` state machine unchanged.  If the range
would extend EOF, the stat is unavailable, the handle owns a whole-file create
lease, or the request is partial/unaligned/legacy, the client retains the
original serialized loop.  The existing one-window no-lock behavior remains
for independent callers.

This is client scheduling only. Every window still obtains its own server-side
lease/fence, RF3 Data PUT receipts, immutable object publication and namespace
mapping CAS/Sync confirmation.  The stat is not a write authorization and a
concurrent mutation can still make an individual window fail closed; no local
mutex is used as distributed consistency.

## Evidence and limits

`TestDirectRawFirstSingleWritePipelinesAlignedWindows` holds accepted replies
from all six RF3 PUTs in a real three-Data fixture and verifies that one
two-window `WriteAt` reaches the barrier before release, then reads both
windows back byte-for-byte.  The existing same-handle two-call overlap test
continues to pass.  Focused normal/race tests, Files vet and the pure-Go build
passed.

This is a bounded scheduling/correctness change, not a remote FIO or NIC-rate
qualification.  It does not claim cross-host, physical power-loss or formal
performance evidence.
