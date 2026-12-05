# Create-batch expiry validation clock (2026-12-06)

`fs/cluster/files/client.go` now captures one `time.Now()` value before
validating a bounded create-with-lease batch reply. Every item is checked
against that same response boundary. This removes up to seven clock reads for
the public K≤8 path and avoids mixed expiry decisions if validation crosses a
deadline.

The focused `BenchmarkParseCreateBatchReplyCheckedK8` measured 18.76–18.86 µs,
10,206 B and 65 allocations per operation across five normal runs on the
current host, versus the previous 19.13–19.15 µs, 10,206 B and 65 allocations.
This is a local parser diagnostic, not an end-to-end throughput qualification.
Lease/Fencing, Authority ranges, native Sync, wire formats and confirmation
boundaries are unchanged.
