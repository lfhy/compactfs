# Raw-first versus synchronous gzip: disk2 A/B

Source `28b98b98`, pure Go, one Meta process, three Local Data replicas and
one placement/meta root, all under an isolated temporary directory on
`/srv/compactfs-xfs/disk2`. Each writer appends one 64 KiB window per operation.
`-benchtime=5x`, `-count=3`, same-host loopback HTTP. This is not a
cross-host, power-loss or formal throughput qualification.

| writers | mode | MB/s (3 runs) | confirm ms/op (3 runs) | drain ms/op |
|---|---|---|---|---|
| 1 | sync gzip | 11.27 / 16.98 / 17.75 | 5.81 / 3.86 / 3.69 | 0 |
| 1 | raw-first | 19.42 / 21.39 / 20.62 | 3.37 / 3.06 / 3.18 | 0.53 / 0.55 / 0.56 |
| 8 | sync gzip | 44.38 / 48.03 / 48.38 | 1.48 / 1.36 / 1.35 | 0 |
| 8 | raw-first | 35.67 / 37.61 / 38.31 | 1.84 / 1.74 / 1.71 | 0.32 / 0.20 / 0.31 |
| 32 | sync gzip | 62.56 / 55.81 / 67.27 | 1.05 / 1.17 / 0.97 | 0 |
| 32 | raw-first | 52.25 / 54.39 / 53.46 | 1.25 / 1.21 / 1.23 | 0.65 / 0.63 / 0.66 |

Zero failures in every cell; the raw-first drain gate required every object to
reach `gzip` before the cell could finish.

## Reading

The single-writer lane improves because gzip encoding (~0.6-0.7 ms per 64 KiB)
leaves the confirmation path. That is the intended mechanism and it matches the
measured delta.

Under concurrency raw-first is **slower**, not faster. Compaction is not free:
`ReplaceRepresentation` uploads the compressed representation through the same
three RF3 Data replicas and then takes the placement and namespace CAS paths
again. The foreground still performs its own complete RF3 PUT + namespace
commit, so raw-first roughly doubles placement traffic and adds namespace
contention. Two compaction workers plus the periodic scanner compete with
foreground writers for the same CPU and disks.

Therefore raw-first currently trades total I/O for single-writer confirmation
latency. It does not raise aggregate throughput on this host and must not be
presented as a fix for the 100 MB/s target. Reaching that target needs the
actual foreground bottleneck addressed (RF3 PUT fan-out and the per-write
metadata barrier), not compression offloading.

## Reproduce

```bash
TMPDIR=<root>/tmp CPFS_RAW_FIRST_BENCH_ROOT=<root> \
  CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/files -run '^$' \
  -bench '^BenchmarkRawFirstVsSyncGzipWriteDiskConcurrent$' \
  -benchtime=5x -count=3
```

`<root>` must be an isolated directory below disk2 or disk4; the benchmark
refuses any other path and never touches `/data1`.
