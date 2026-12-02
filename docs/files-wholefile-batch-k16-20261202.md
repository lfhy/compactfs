# Deferred K=16 diagnostic (2026-12-02)

K=16 and the proposed `LeaseCleanupCapacity` expansion were experimental,
uncommitted changes. Both were withdrawn. Production and the SDK retain K=1..8,
and the original bounded lease-cleanup capacity. The boolean batch capability
cannot negotiate a peer's maximum width, so widening the client alone would
break rolling compatibility with K=8 servers. The cleanup expansion also lacked
an isolated root-cause test. Neither change is adopted.

Retained disk2 diagnostic directories include:

- `cpfs-multiwriter-benchmark-q1wa0jha`: incomplete after a cleanup-related
  fallback; this is failure evidence, not a performance result.
- `cpfs-multiwriter-benchmark-zp3nh_w6`: dirty K=16 plus expanded cleanup,
  scalar 141.769 and batch 408.354 files/s.
- `cpfs-multiwriter-benchmark-kv3gaymm`: dirty K=16 plus expanded cleanup and
  the batch proof lane, scalar 142.594 and batch 420.914 files/s; batch full
  readback 4,000/4,000, scalar full readback absent.

These runs used 64 KiB raw files and one client on same-host loopback, with
scalar first. They are not a paired proof-only A/B, K=16 qualification, a valid
comparison with the historical 4 KiB single-writer baseline, cross-host evidence
or power-loss evidence. Raw reports are preserved unchanged under
`/srv/compactfs-xfs/disk2/`.

Private instrumentation found the prepare/upload interval largest among the
observed client intervals; serial handle close was small. Subtracting medians
across processes, or summing standalone fsync measurements, cannot establish
where the remaining wall time was spent. A future batch-prepare or Data PUT
protocol needs explicit compatible capabilities, per-object identity/receipts,
partial-failure cleanup and unchanged durable acknowledgement boundaries.
