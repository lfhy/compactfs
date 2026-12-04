# RPC oversized metadata streaming

The per-connection `frameAuthenticator` now writes an oversized metadata
string to HMAC in 1 KiB chunks through its owner-loop scratch array. The
complete MAC field order and length prefixes are unchanged; payloads and
metadata that fit the 64 KiB scratch budget continue using the existing paths.
The authenticator remains single-owner per connection direction, so the fixed
stream buffer is never shared between goroutines or connections.

The independent legacy oracle and boundary tests cover Unicode, extreme
numbers, 256 KiB payloads, and 2 MiB metadata. The bounded diagnostic command
was run as:

```text
CGO_ENABLED=0 GOWORK=off go test ./fs/cluster -run '^$' \
  -bench '^BenchmarkFrameAuthenticatorOversizedMetadata$' \
  -benchtime=100x -count=1 -benchmem
```

On the current host, signing a 256 KiB code plus 2 MiB message measured
2,177,596 ns/op, 64 B/op, and 1 alloc/op on the reusable path versus the
legacy path's 2,384,185 ns/op, 2,360,327 B/op, and 39 alloc/op. Verification
measured 2,159,319 ns/op, 0 B/op, and 0 alloc/op versus 2,308,176 ns/op,
2,360,177 B/op, and 38 alloc/op. HMAC payload processing still dominates this
microbenchmark; it is not an end-to-end Multi-Writer throughput qualification.
