# Whole-file batch A/B and concurrent preparation (2026-12-02)

## Scope

This is a same-host loopback diagnostic, not a cross-host, power-loss or formal
old/current qualification. One exact product ELF, one Gateway, one Auth, three
weighted Meta voters and three independent RF3 Data processes ran from an owned
work root on `/srv/compactfs-xfs/disk2`. No `/data1` path was touched.

The scalar side issued 4,000 `CreateDataWriteClose` calls at c=1. The batch side
issued 500 `CreateDataWriteCloseBatch` calls with K=8, also 4,000 files. Both
used 64 KiB raw bodies, one flat parent, zero failures and a full post-write
readback of every file.

The product ELF SHA-256 was:

```text
2cef2e8511a3c9ba53c0c20b63e8dc0a58913c23f5d0e98cceda3eb11dafb47b
```

## Measured result

| Stage | Files | Measured ops/s | p50 | p95 | Full run wall |
| --- | ---: | ---: | ---: | ---: | ---: |
| scalar `CreateDataWriteClose` | 4,000 | 143.318 | 6.716 ms/file | 8.350 ms | 27.955 s |
| K=8 batch | 4,000 | 309.463 | 24.814 ms/batch (3.102 ms/file) | 30.248 ms | 25.149 s |

The measured write window is 27.910 s for scalar and 12.926 s for batch, a
2.16x increase in files/s. Every one of the 4,000 scalar and 4,000 batch files
reported `combined` plus `durable_closed`; all 4,000 batch files passed exact
readback. The batch run's full wall includes a second serial 256 MiB readback,
so its write throughput must be read from the measured window, not the wall.

The RF3 checkpoint found 16,000 new object paths with identical per-path SHA-256
content across all three Data roots. This is content correlation only; it does
not map every successful API write to a receipt.

A first diagnostic run with sequential per-file preparation measured 144.956
scalar versus 208.577 batch files/s. It remains useful as the before value for
the client concurrency change and is not the adopted result.

## What changed

After the shared create/writerlease range, the client now prepares and uploads
the K independent files concurrently. Each file still has a distinct Handle,
`writeMu`, writer lease, begin/prepare request and three parallel RF3 PUTs. The
final placement+namespace mapping remains one ordered Authority range after all
K items succeed. A failure cancels sibling preparation, waits for every
goroutine to exit, aborts already-prepared plans and sends no final range. The
request order remains the caller's original lease order.

This does not change quorum, RF3 receipts, Lease/Fencing/CAS, native Apply/Sync
or the `durable_closed` boundary.

## Remaining bottleneck

One batch still contains two serial Authority ranges: the K-command create and
writerlease range, then K placement commands plus one namespace command. Each
native command retains its Apply/Sync edge. At c=1 there is no independent
caller to group across batches. The observed current-to-legacy write ratio is now
about 7.15x (`2211.629 / 309.463`), improved from the retained 15.50x bound and
still OPEN.

## Evidence

```text
work: /srv/compactfs-xfs/disk2/cpfs-multiwriter-benchmark-z9o66at0
report SHA-256: ee28087ece123463adb7e0d1e4ee7351be0d3d26806abab4996517ee9877d1b6
summary SHA-256: 242e228df3d9feccabbe6d3e5ac787bc1d44dea9735d9964bcb52554bebd1cde
```

The harness and client source were dirty only because this diagnostic profile
and action are part of the measured change; the product binary was built from
the same source tree. The report is therefore explicitly a diagnostic artifact.

## Gates

```text
CGO_ENABLED=0 GOWORK=off go test ./... -count=1 -timeout=1800s
CGO_ENABLED=1 GOWORK=off go test -race ./fs/cluster/files -count=1 -timeout=900s
CGO_ENABLED=0 GOWORK=off go vet ./...
CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/compactfs .
CGO_ENABLED=0 GOWORK=off go test scripts/benchmark-multiwriter-client.go scripts/benchmark-multiwriter-client_test.go
python3 -B scripts/benchmark-multiwriter_test.py
```

The focused Files suite includes an eight-file concurrency regression where
eight 150 ms `begin_prepare` handlers must overlap; the test completes below one
second and requires one final batch request.

