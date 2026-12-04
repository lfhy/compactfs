# RPC large-frame authenticator allocation reduction

`fs/cluster/frame_authenticator.go` now keeps the existing streaming HMAC path
for payloads whose complete MAC input exceeds 64 KiB, while assembling only the
bounded metadata prefix and suffix in the per-connection scratch buffer. The
MAC field order, length prefixes, key, direction, signature encoding, frame
limits, and cancellation behavior are unchanged. Metadata that itself exceeds
64 KiB still streams directly and is not retained.

The regression test compares every result with the independent legacy MAC
oracle and checks that scratch capacity remains bounded for both large payloads
and multi-megabyte metadata. The fixed diagnostic benchmark was run with:

```text
CGO_ENABLED=0 GOWORK=off go test ./fs/cluster -run '^$' \
  -bench '^BenchmarkFrameAuthenticatorFixedWork$' -benchtime=1000x -count=1 -benchmem
```

On the current host, the 256 KiB reuse path measured 226,427 ns/op, 64 B/op,
and 1 alloc/op for signing versus the legacy baseline's 227,888 ns/op,
1,008 B/op, and 39 alloc/op. Verification measured 226,193 ns/op, 0 B/op,
and 0 alloc/op versus 227,695 ns/op, 912 B/op, and 38 alloc/op. The 64 KiB
reuse path measured 57,130 ns/op and 64 B/op for signing and 57,088 ns/op and
0 B/op for verification. These are bounded authenticator microbenchmarks, not
end-to-end Multi-Writer throughput or durability qualification; payload hashing
dominates the large-frame wall time.
