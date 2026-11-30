# RPC frame-MAC screen (2026-12-01)

The current `fs/cluster` benchmark was run at source behavior commit
`520495a0` with `CGO_ENABLED=0`, `GOWORK=off`, and an isolated short TMPDIR
under `/srv/compactfs-xfs/disk4`:

```text
go test ./fs/cluster -run '^$' -bench '^BenchmarkFrameMAC$' -benchtime=2000x -count=3 -benchmem
```

Across the three samples, the existing assembled path measured 1,165–1,174
ns/op, 832 B/op and 8 allocs/op. The retained legacy streaming oracle measured
1,965–1,998 ns/op, 864 B/op and 36 allocs/op. This is a local handshake/oracle
microbenchmark; it is not an end-to-end Multi-Writer throughput qualification.

The steady-state reader/writer already uses a per-connection
`frameAuthenticator` with bounded scratch and reusable HMAC state. A temporary
global `sync.Pool` idea was rejected because the cluster-layer instructions
forbid a global pool/credential cache, and `frameMAC` is not the steady-state
write hot path. No Sync, quorum, fencing, wire format or credential boundary
was changed. The formal old/current write gap remains open; durable bbolt/Raft,
RPC JSON and syscall costs require a separate server-side A/B with the same
confirmation guarantees.
