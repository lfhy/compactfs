# Publish-close adaptive peer wait (2026-12-11)

## Change

`scalarPublishCloseCoalescer` previously created its full collection timer for
every scalar `direct.publish_commit_close`, even when no other caller was
present. The previous clean A/B showed that this cost a lone writer up to 5 ms
per file (c=1 wall 130.224 s -> 179.989 s).

The worker now keeps a local `peerWait` hint:

- the hint starts enabled so an initial concurrent burst can assemble;
- a queued request that observes another waiter enables it;
- a collection interval that ends with one call clears it; and
- while it is clear and the queue is empty, a lone request dispatches through
  the unchanged scalar lane without creating a timer.

This is local request scheduling only. It does not alter ownership transfer,
principal/session/handle/lease/fence/generation/CAS checks, RF3 receipts,
fresh Sync, close publication, recovery, wire format or volume format. A
request is still either published once by the coalescer after queue admission
or processed by the unchanged scalar lane before ownership transfers.

## Regression

- `TestScalarPublishCloseCoalescerIsolatedCallersStopPayingWindow` proves the
  first isolated request exercises the 200 ms test window and a following
  isolated request does not.
- All focused coalescer tests pass five normal repetitions and three race
  repetitions.
- The complete `fs/cluster/files` package passes in 141.836 s.
- `go test ./...`, `go vet ./...` and the pure Go trimpath build pass.

## Clean-HEAD A/B

Two alternating 5 ms/off pairs used the same clean source and runner-built
product binary:

- source HEAD `83724ac003baa9b96ed0c66042cd1aea13b05653`;
- binary SHA-256
  `c79d267b7934d93c5142f5c22de3d8dfa41ddf835d35ac21c597d17dafc9003e`;
- three weighted Meta processes, three RF3 Local Data processes, independent
  writer processes, raw codec, 10,000 x 4 KiB files per cell;
- strict metadata reads and backend sync enabled; fresh work root for each run;
- every run completed with `success=true`, zero stage failures, full readback,
  no cleanup errors, and the runner's 40,000-object RF3 content spot check.

| Window | c=1 wall | c=1 p50 / p99 | c=8 wall | c=8 p50 / p99 |
|---|---:|---:|---:|---:|
| 0 | 128.608 s | 8.861 / 12.408 ms | 77.353 s | 47.698 / 91.686 ms |
| 5 ms | 128.413 s | 8.861 / 12.165 ms | 63.041 s | 35.440 / 75.214 ms |
| 5 ms repeat | 127.407 s | 8.861 / 12.165 ms | 62.081 s | 34.745 / 73.739 ms |
| 0 repeat | 130.567 s | 9.039 / 12.909 ms | 79.464 s | 49.625 / 93.519 ms |

Using paired medians, c=1 moved 129.587 s -> 127.910 s (about 1.3% faster,
within run noise), while c=8 moved 78.408 s -> 62.561 s (about 20.2% less
wall). The previous 5 ms c=1 penalty is gone because the quiet path no longer
creates the collection timer.

## Qualification status

This is a same-host loopback diagnostic on one alternating two-pair matrix.
It is not a formal performance qualification, cross-host evidence, physical
power-loss evidence, 24-hour retention, or proof of every successful write's
RF3 receipt. A coalesced-scalar-final crash-prefix test is still required
before recommending a non-zero default. The default remains `0`.

Evidence roots under `/srv/compactfs-xfs/disk4`:

- `cpfs-multiwriter-benchmark-pj41fmc8` - off;
- `cpfs-multiwriter-benchmark-hh9r9f8r` - 5 ms;
- `cpfs-multiwriter-benchmark-4g6pb86s` - 5 ms repeat;
- `cpfs-multiwriter-benchmark-7xsxxjof` - off repeat.

