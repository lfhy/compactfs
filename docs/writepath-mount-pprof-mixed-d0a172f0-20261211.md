# Mixed write-path mount pprof at `d0a172f0` (diagnostic only)

## Scope and provenance

This record preserves one bounded, same-host diagnostic run at clean commit
`d0a172f02caa400ccf6812c1d1b234b1df3ca9ab`. It is not an A/B test, a
performance qualification, a cross-host result, or evidence of physical power
loss. It does not change product code.

The benchmark runner built the product ELF from the clean source tree:

- binary: `/root/compactfs/bin/compactfs`
- SHA-256: `936c9795c5168dcccef5218bfec699da067dfc03c5f1c30f5a5506bd2e1ecd87`
- build: `CGO_ENABLED=0 GOWORK=off go build -trimpath`
- Git commit recorded by the build: `d0a172f02caa400ccf6812c1d1b234b1df3ca9ab`
- runner-built client SHA-256: `e355eb9020104dc0f058b92cf9fe0b0077c5b6c0ac7d18ce567148c30dcfb028`
- runner-built FUSE-writer SHA-256: `bc0096d9951f4af0550a6b972e51720dd5a68036685518f514ac9408b4d4043c`

The retained evidence directory is:

`/srv/compactfs-xfs/disk4/compactfs-pprof-mo7ux5gx`

Key evidence digests:

| artifact | SHA-256 |
| --- | --- |
| `manifest.json` | `f609e57144668cfe7f5ad53af01087a8fbda76b2f98fd2b68380907c0aa770b1` |
| `benchmark-report.json` | `53b268d984f8c13e462ea8068b91a8143dad342c3a9b9500a0c1afdae015a58c` |
| `benchmark-summary.json` | `d067f72f854e10144e5473946351c56c10f7e7682259feec5b3715ae545d3f9e` |

The raw benchmark work root was
`/srv/compactfs-xfs/disk4/cpfs-multiwriter-benchmark-4zkgaoq0`.

## Real workload

The only measured stage was `mixed-write-n10000-d24-f8`:

- 10,000 files, 4 KiB each
- 24 independent SDK writer processes on the direct lane
- 8 independent POSIX writer processes through one real kernel-FUSE mount
- one shared start marker and verified measured-window overlap
- raw chunks, RF3 over three independent local Data processes
- full readback required

The stage completed with no failures:

- operations: `10,000/10,000`
- readback verified: `10,000/10,000`
- direct: `7,500/7,500`, all `combined` and `durable_closed`
- FUSE: `2,500/2,500`
- wall: `91.732651 s`
- global measured window: `82.6564004 s`
- cleanup: 41 owned processes, zero still running, mount and ports released

The report's RF3 check is a bounded content-correlation check over 20,000 new
object paths. It is not a per-success durability receipt or proof that every
write's RF3 residency is complete.

Latency was visibly lane-dependent and heavy-tailed:

| lane | p50 | p95 | p99 | max |
| --- | ---: | ---: | ---: | ---: |
| direct | 143.007 ms | 276.939 ms | 350.125 ms | 508.772 ms |
| FUSE | 87.968 ms | 1,912.297 ms | 2,326.871 ms | 2,776.317 ms |
| heterogeneous combined | 127.386 ms | 325.466 ms | 2,031.920 ms | 2,776.317 ms |

The run reproduced the same qualitative shape as the prior mixed c32 run:
FUSE p50 stayed low while its p95/p99 tail was much larger than direct's. One
run cannot identify the cause.

## Capture result

The pprof wrapper captured 18 of 18 requested profiles: CPU, heap, allocs,
goroutine, mutex, and block for leader Meta `meta-3`, Data `data-1`, and the
real mount process. All six mount captures were complete.

The mount CPU profile covered 30 seconds and sampled 460 ms, approximately
1.53% CPU utilization. Its leading flat entries were:

| symbol | flat |
| --- | ---: |
| `internal/runtime/syscall/linux.Syscall6` | 130 ms |
| `runtime.futex` | 60 ms |
| `runtime.memclrNoHeapPointers` | 50 ms |
| `runtime.netpoll` | 50 ms cumulative |

The mount mutex profile reported 8.671 ms total, almost entirely runtime
internal lock accounting. The mount block profile reported 33.811 ms total;
99.55% was `runtime.selectgo`. These observations do not isolate a CompactFS
mutex or RPC queue.

The mount goroutine profile contained only 17 goroutines at capture time, with
blocked runtime, websocket read-loop, and go-fuse loop entries. The sample is
too small and was taken at the wrong phase to support a long-tail attribution.

## Critical capture-alignment limitation

The manifest and wrapper correctly record the selected mount listener and the
completeness of every pprof response, but this run did not align all runtime
profiles with the workload:

- CPU was released by the `mixed_write` stage-start marker.
- heap, allocs, goroutine, mutex, and block were requested immediately at
  cluster readiness.
- The report has no workload-finish marker that could release a post-workload
  runtime capture before benchmark teardown.

Therefore the non-CPU samples above must not be used to estimate contention
during the 82.66-second measured window. In particular, they do not disprove a
mount-side queue, connection pool, go-fuse request, Files state, or Meta path
bottleneck. They also do not prove that no such bottleneck exists.

## Supported conclusions

1. The same clean ELF reproduced the mixed d24/f8 workload with complete
   readback and zero write failures.
2. The real mount process exposes observable Go CPU, mutex, block, goroutine,
   heap, and allocation profiles on loopback.
3. The sampled mount CPU was mostly runtime/syscall/netpoll activity rather
   than an obvious CompactFS CPU loop.
4. The existing non-CPU capture phase is insufficient for tail attribution.
5. No lock, ownership, lease, fence, CAS, RF3, Sync, close, or persistence
   behavior should be changed from this evidence.

## Next step

Add a structured, bounded `stage-finish` marker to the benchmark. The wrapper
must support a workload-aligned runtime capture mode that releases cumulative
goroutine/mutex/block and final heap/allocation snapshots only after the
selected real stage finishes and before teardown. Missing, mismatched, or
malformed finish markers must fail closed. Unit tests must prove that the
runtime capture waits for the finish event rather than a sleep or readiness
guess.

Only after a second clean-ELF run with that alignment should source-level
profile evidence be used to select a candidate serialization point. Any
candidate still requires lifecycle/race coverage, a real child-SIGKILL
crash-prefix, and an off/on/on/off comparison on one exact ELF. Negative results
must be reverted.
