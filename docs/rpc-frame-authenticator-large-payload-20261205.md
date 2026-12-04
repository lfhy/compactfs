# RPC large-frame authenticator allocation reduction

`fs/cluster/frame_authenticator.go` keeps the existing streaming HMAC path
for payloads whose complete MAC input exceeds 64 KiB, while assembling only the
bounded metadata prefix and suffix in the per-connection scratch buffer. The
MAC field order, length prefixes, key, direction, signature encoding, frame
limits, and cancellation behavior are unchanged. Metadata that itself exceeds
64 KiB still streams directly and is not retained.

The large-frame branch computes the metadata budget only after the ordinary
small-frame path has already exceeded 64 KiB, so normal RPCs do not pay an
extra metadata scan. The regression test compares every result with the independent legacy MAC
oracle and checks that scratch capacity remains bounded for both large payloads
and multi-megabyte metadata. The fixed diagnostic benchmark was run with:

```text
CGO_ENABLED=0 GOWORK=off go test ./fs/cluster -run '^$' \
  -bench '^BenchmarkFrameAuthenticatorFixedWork$' -benchtime=1000x -count=1 -benchmem
```

On the current host, the 256 KiB reuse path measured 229,720 ns/op, 64 B/op,
and 1 alloc/op for signing versus the legacy baseline's 230,631 ns/op,
1,008 B/op, and 39 alloc/op. Verification measured 229,583 ns/op, 0 B/op,
and 0 alloc/op versus 232,300 ns/op, 912 B/op, and 38 alloc/op. The 64 KiB
reuse path measured 57,838 ns/op and 64 B/op for signing and 57,897 ns/op and
0 B/op for verification. Oversized metadata now streams through a 1 KiB
connection-private chunk buffer: the 2.25 MiB error fixture measured 2,218,175
ns/op, 64 B/op, and 1 alloc/op for reuse signing versus 2,311,585 ns/op,
2,360,381 B/op, and 39 alloc/op for the legacy baseline. Reuse verification
measured 2,163,117 ns/op, 0 B/op, and 0 alloc/op versus 2,302,991 ns/op,
2,360,178 B/op, and 38 alloc/op. These are bounded authenticator
microbenchmarks, not end-to-end Multi-Writer throughput or durability
qualification; payload hashing dominates the large-frame wall time.
