# RPC frame size admission reuse (2026-12-05)

Implementation commit: `aadd0e6f` (`perf(cluster): reuse RPC frame size admission`).

The client and server already know whether a request or response fits the
configured frame limit using the conservative `MaxUint64` sequence and full
signature budget. Queued outbound frames now carry that proof to the sole
connection writer. The writer skips only the duplicate size calculation; it
still signs with the real sequence and writes through the existing maximum
message limit. Frames that are transformed into an oversize error are not
marked validated.

Normal `fs/cluster` tests pass. This is a local CPU-path optimization; it does
not change JSON/HMAC bytes, sequence ordering, cancellation, quorum, Sync or
RF3 confirmation boundaries, and no end-to-end throughput qualification is
claimed.
