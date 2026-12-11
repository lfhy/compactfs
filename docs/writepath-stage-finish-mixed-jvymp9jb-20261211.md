# Workload-aligned mixed write-path profile (2026-12-11)

## Scope

This run executes one real 10,000-operation mixed workload on a single host:
24 independent SDK writers and 8 independent kernel-FUSE writer processes.
Every SDK success is an RF3 backend commit plus explicit `File.Sync(true)` and
`durable_closed`; every FUSE success is `O_EXCL`, `Write`, `fsync`, and `close`
through one product mount. Both lanes are released by one shared barrier and
must overlap. Readback covers all 10,000 files.

The source and runner-built product ELF were clean:

- source commit: `69c407f6257d22b0c6a19f5c1a067dae5ec5cee0`
- binary SHA-256: `f35009a4ec2af4d0ea7dbc1c2e4dfb839af8b084834354628aa5db412709555f`
- tracked harness SHA-256:
  `54c369ed2ddaad5f7adc2187f354463ac38bc552ca5ad9982ccb50dbe670b3c6`
- source status at start: clean

Evidence is retained under:

```text
/srv/compactfs-xfs/disk4/compactfs-pprof-jvymp9jb
```

Artifact digests:

```text
manifest.json                         ba79026551bd980ae6ea29978a5d50d7378785d6305a7640b06bfff2e8167ad0
benchmark-report.json                 31672dcd121b22f803d177e188d63ef797094dfd5aaa1e5ecf07f4ebf433dc22
benchmark-summary.json                25c650f1b93f60edd383737beb456c431c2bc3d539fabf7789f5d549e3b467ca
benchmark.stderr.log                  665037b3c54497c2c0b1916c1375acd479ffa633157ee2c5c56d8d8061b164ac
benchmark-summary.json.artifacts.json c4cfa3ac91295a196f15bf10f044e02688c1f090699fdd83e8ecd8ae6b08ec1d
```

## Capture alignment

The wrapper is `profile-multiwriter.py/6`, manifest version 4. Both schedules
matched the real stage:

- CPU released after `mixed_write` start.
- heap, allocs, goroutine, mutex, and block released after the matching
  `mixed-write-n10000-d24-f8` finish.
- runtime schedule:
  `released_after_first_mixed_write_finish`
- runtime targets started: 15/15
- captures: 18/18 complete
- mount captures: 6/6 complete
- benchmark exit: 0
- wrapper errors: none

The stage start was `2026-12-10T23:59:58.711620280Z`; finish was
`2026-12-11T00:01:31.214284082Z`. All six runtime profiles started after the
finish marker and before benchmark child teardown.

The preceding run
`/srv/compactfs-xfs/disk4/compactfs-pprof-bdt93o76` reached the same schedule
but completed only 15/18 because wrapper version 5 canceled three active
Meta-2 downloads at child exit. It remains negative tooling evidence and is not
used for latency attribution.

## Workload result

- requested/successful/verified: 10,000/10,000/10,000
- failures: 0
- direct lane: 7,500 operations, 7,500 `durable_closed`, no fallback
- FUSE lane: 2,500 operations, all files read back
- shared measured window: 83.609557683 s
- wall time: 92.502654 s
- global throughput: 119.604 successful files/s
- lane overlap: true

Exact nearest-rank latency:

| Lane | p50 | p95 | p99 | max |
|---|---:|---:|---:|---:|
| SDK direct | 142.899 ms | 280.233 ms | 348.286 ms | 591.278 ms |
| kernel FUSE | 88.431 ms | 1,953.673 ms | 2,483.448 ms | 3,167.452 ms |
| combined diagnostic | 127.538 ms | 326.903 ms | 2,070.355 ms | 3,167.452 ms |

The heterogeneous combined percentile is diagnostic only. It does not replace
either lane's latency distribution.

Owned process cleanup saw 41 processes at peak and none still running.

## Workload-aligned profiles

The mount CPU profile contains only 330 ms of samples over a 20-second request,
1.65% utilization. No product mutex is visible in the mount mutex top list:
product-related filtered mutex delay is 16.08 ms of 561.15 ms, while runtime
lock internals dominate. This rejects the earlier idea that a mount product
mutex alone explains the FUSE tail.

The mount block profile is dominated by waits, as expected for remote I/O.
Cumulative delay across all goroutines includes:

- `files.Client.handleCall`: 161.81 s
- `files.Client.callGeneration`: 148.31 s
- `RPCClient.Call`: 310.12 s
- `Client.GetAttr`: 90.06 s
- `File.WriteAt`: 74.57 s
- `Client.Create`: 21.91 s

These values overlap across goroutines and are not wall-clock latency sums.
They show that FUSE callbacks are waiting for remote RPC replies rather than
burning mount CPU. The mount goroutine snapshot contains 39 goroutines, with
14 go-fuse request readers blocked in the normal FUSE fd read, not hundreds of
accumulated product goroutines.

The Meta leader CPU profile consumed 25.16 s over the same 20-second window.
bbolt `Update` accounts for 5.50 s, transaction commit 4.80 s, `fdatasync`
3.50 s, and background GC 4.34 s. The Meta block profile records cumulative
`metaFileGate.Do` wait of 278.39 s and `files.Server.handle` wait of 1,692.10 s
across all handlers. Those overlapping block durations identify the gate/RPC
path as a place to investigate, not as a proven wall-clock bottleneck.

## Conclusion and next gate

This run establishes workload-aligned, complete same-host diagnostic evidence.
It does not establish cross-host behavior, power-loss behavior, formal
performance, or an optimization win. It also does not justify changing a
product lock or queue.

The next profile must use `--targets all`: this run captured the leader Meta,
one of three Data nodes, and the mount. All three Data nodes are required before
attributing RF3 write waits. After that, the first candidate must be selected
only if source and the all-target profiles identify one concrete serialization
or redundant durable boundary. Any candidate requires lifecycle/race coverage,
a real SIGKILL crash-prefix, and same-ELF off/on comparisons under the existing
Sync, RF3, lease, fencing, and confirmation boundaries.
