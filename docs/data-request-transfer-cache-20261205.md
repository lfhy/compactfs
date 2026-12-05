# Request-local transfer decoding cache

The Data server already decodes `X-Compactfs-Transfer` before authorization.
The exact-scope response signer then asked for the same transfer again, so every
authorized response paid a second base64 and JSON decode. `RequestTransfer` now
keeps the decoded value in the current request context together with the exact
encoded header string. A matching string reuses the value; any changed or
malformed header reparses. The cache never crosses HTTP requests and contains
no credential or Authority state.

On the fixed local benchmark, parsing the small transfer header costs
6,150--6,929 ns/op, 1,504 B/op and 19 allocs/op, while the exact-header cache hit
costs 89.07--89.29 ns/op with zero allocations. This removes the extra decode
introduced by the response-scope hardening and restores the original one-decode
request path.

CPU profiling of `BenchmarkRF3LocalHTTPPut` (300 iterations) showed 47.66% of
samples in `linux.Syscall6`; the three durable object paths remain dominated by
file/directory synchronization. No Sync, descriptor-first publication, RF3,
`Local Accepted`/`Local Durable` boundary, receipt, quorum or fencing behavior
was changed to gain this result. The profile and benchmark are local evidence
only, not a cross-host or formal throughput qualification.
