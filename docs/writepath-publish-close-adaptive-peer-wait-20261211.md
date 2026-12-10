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

## Qualification status

This commit establishes the scheduling behavior and local regression only. A
clean-HEAD, same-ELF c=1/c=8 A/B and a crash-prefix test are still required
before making a performance claim or recommending a non-zero default. The
default remains `0`.

