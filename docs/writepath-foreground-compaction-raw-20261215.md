# Foreground write scheduling and raw codec deployment (2026-12-15)

## Observed bottleneck

The local RAID0 `server meta --local-export` owner and the GPU `/cpfs` client
were profiled on the real remote path before changing the wire protocol. The
GPU-to-owner RTT was about `0.14 ms`; a 64 MiB trace showed raw `fdatasync`
calls in the sub-millisecond range. A `perf` sample taken during a 256 MiB
write instead put about 99% of samples in the independent codec worker's
`gzip.Encode`/`compress/flate` stack. This is not evidence that JSON control
frames or HTTP headers are the dominant wait.

## Source change

`fs/core` now counts the raw admission/submission portion of staged writes with
an atomic `foregroundWrites` hint. While that count is non-zero, the staged
compaction queue polls with the existing bounded 2 ms yield instead of encoding
on the same CPU/NVMe path. The count deliberately ends before a History write's
subsequent synchronous flush; otherwise foreground Write would wait for a
compactor that was waiting for foreground Write to finish. `writer.Store.UnderPressure`
still bypasses the yield so raw pins can be retired and capacity cannot deadlock.
The counter is a local scheduling hint only: it does not participate in
namespace/CAS, Lease/Fencing, Sync, fsync, ACK, or recovery decisions.

An initial pre-fix `go test ./fs/core` run was interrupted after more than nine
minutes while the History wait cycle was being diagnosed; it is not reported
as PASS. After narrowing the counter scope, `fs/core` and `fs/option` passed,
the focused race passed, and the full `CGO_ENABLED=0 GOWORK=off go test ./...`
plus `go vet ./...` and pure-Go build all passed. The old pre-fix run remains
documented only as the regression that exposed the wait cycle.

## Codec choice for this deployment

The live local-export volume is explicitly switched from `compression.codec =
gzip` to `raw`. `raw` is already a registered per-chunk representation, so new
chunks bypass the codec worker. Existing gzip/lz4/zstd references remain
readable through the built-in decoder registry; no volume-format migration or
global compatibility claim is needed. This increases physical bytes for
compressible data, so it is a performance-first deployment choice, not a
general default for every volume.

The Files compatibility protocol still negotiates a 4 MiB `MaxIO` window. A
client-issued 4 MiB `WriteAt` can use one body/plan/ACK; FIO with `bs=1M`
cannot be merged after the fact without delaying POSIX `WriteAt` completion.
The client therefore keeps explicit request boundaries and integrity checks.
An optional future batch/writev API would need per-window hashes, ACKs and the
same fsync boundary; changing HTTP to JSON-RPC is not justified by the profile
above.

## Evidence boundary

One same-spec GPU diagnostic is run only after the code deployment and raw
configuration switch. It is a real storage-host↔GPU path check, not a stable
benchmark, cross-physical-host proof, power-loss proof, or formal performance
qualification.
