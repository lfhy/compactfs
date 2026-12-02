# Multi-writer write-path smoke after batch-create/lease commit (2026-12-02)

## Binding

- Source HEAD: `71a58ee1560a4e02f9dfa8de2f76863b57665c0d`
  (`perf(files): batch creates and first leases`), clean tree.
- Product ELF: `bin/compactfs`, built with
  `CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/compactfs .`,
  SHA-256 prefix `237147a471718242`.
- Harness: `scripts/benchmark-multiwriter.py --profile smoke`, one Gateway,
  one Auth, three weighted Meta voters, three RF3 Data processes, all on
  loopback. Work root:
  `/srv/compactfs-xfs/disk4/cpfs-batchcheck2-71a58ee1`. `/data1` and user
  services were not touched.
- Workload: 1000 fixed/raw files per writer, 64 KiB each, measured
  `CreateDataWriteClose` (create, first window, three RF3 PUTs, final
  placement+namespace range, fresh Sync/Close). 65,536,000 measured bytes.

## Result

| Concurrency | ops/s | MiB/s | p50 | p95 | failures | durable-closed |
|---:|---:|---:|---:|---:|---:|---:|
| 1 | 142.691 | 8.918 | 6.716 ms | 8.187 ms | 0 | 1000/1000 |
| 2 | 180.070 (stage aggregate) | — | — | — | 0 | 1000/1000 |

The c=1 stage used the combined whole-file path for 1000/1000 files and the
ordinary scalar create for none. The c=2 stage used 992 combined and 8
`create_lease_fallback` files, all durable-closed. Report `success=true`, zero
failures, one RF3 seed checkpoint (2000 objects, content correlation only) and
no still-running owned process.

## Interpretation

This run does not exercise the new `CreateDataWithLeaseBatch` API: the measured
`write` action still creates one file per operation. It records the current
single-file path after the accumulated create/lease, begin/prepare and
whole-file-close work:

- historical current result: `107.676 ops/s` versus legacy
  `2211.629289 ops/s` (about `20.54x`);
- this run: `142.691 ops/s` at c=1, so the observed gap to the same legacy
  number is about `15.50x`, a 24% reduction of the ratio, not closure.

The new bounded create batch is a mechanism change pending its own exact-ELF
A/B. Its present consumer is an explicit batch caller; the benchmark's
single-file write does not use it. The next structural step must batch the
per-file final placement+namespace range for K files, since the remaining cost
is one range and one native Sync per domain per file.

This is same-host loopback evidence. It is not cross-host, power-loss,
production-qualified or a formal old/current matrix PASS.

