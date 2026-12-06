# HashiCorp target-stop intent verification hot path (2026-12-06)

The target-stop acceptance handler previously loaded the canonical intent and
then marshaled and validated the same decoded value again to calculate its
digest. It now keeps the exact canonical bytes from the strict load, validates
them once, and hashes those bytes for the request binding. Public load and
digest APIs retain their existing behavior; only the acceptance path uses the
single-read helper.

On the current Linux host, an isolated 200-iteration benchmark over the
disk4 marker measured 47,308 ns/op, 16,790 B/op and 267 allocs/op for the old
load-then-marshal sequence versus 44,786 ns/op, 15,902 B/op and 264 allocs/op
for the single canonical load/hash sequence. This is a local microbenchmark,
not an end-to-end throughput qualification. Wire bytes, marker format,
authentication, persistence and lifecycle boundaries are unchanged.
