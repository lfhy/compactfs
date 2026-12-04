# RPC frame size admission reuse (2026-12-05)

Implementation commit: `aadd0e6f` (`perf(cluster): reuse RPC frame size admission`).

The client and server already know whether a request or response fits the
configured frame limit using the conservative `MaxUint64` sequence and full
signature budget. Queued outbound frames now carry that proof to the sole
connection writer. The writer skips only the duplicate size calculation; it
still signs with the real sequence and writes through the existing maximum
message limit. Frames that are transformed into an oversize error are not
marked validated.

Normal and race `fs/cluster` tests pass. After the implementation commit,
real same-host product regressions also passed from disk4-only roots: Auth
HashiCorp+weighted veth/netns normal/race in 9.155s/10.032s, and Meta
HashiCorp three-Meta/three-Data product veth/netns normal/race in 15.663s/
17.701s. Authority's three HashiCorp veth/netns gates passed in 26.473s
normal and 23.348s race. These runs exercise the unchanged RPC path in real
processes but are same-host evidence only; they are not cross-host or power-loss
evidence. This is a local CPU-path optimization; it does
not change JSON/HMAC bytes, sequence ordering, cancellation, quorum, Sync or
RF3 confirmation boundaries, and no end-to-end throughput qualification is
claimed.
