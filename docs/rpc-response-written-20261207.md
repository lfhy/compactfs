# RPC response-written lifecycle boundary (2026-12-07)

The authenticated HashiCorp target-stop callback previously waited only for the
RPC response to enter the server writer queue. A process could then cancel its
run context, close its listener, and exit before the WebSocket writer returned;
the caller observed `EOF` even though the target had durably accepted and
stopped. This was reproduced by the real Auth three-process netns race gate at
the batch target-stop step.

`fs/cluster` now exposes `RPCResponseWritten`, a request-scoped channel that
closes after the connection writer's local `Write` attempt returns. The writer
invokes an internal completion callback on success, write failure, and size
rejection. `RunWithHashiCorpTargetStopResponse` prefers this boundary and falls
back to the older queued boundary for non-RPC callers. The response and
authentication bytes, RPC limits, and durable target-stop markers are
unchanged.

Validation on the current source:

- `CGO_ENABLED=0 GOWORK=off go test ./fs/cluster ./cmd/cluster`
- `CGO_ENABLED=1 GOWORK=off go test -race ./fs/cluster -run 'TestRPCResponse(Written|Queued)Context' -count=1`
- Auth product three-process netns target-stop/inventory: normal 5.266s and
  race 5.964s, both PASS, using isolated `/srv/compactfs-xfs/disk4` data.

The boundary proves only that the local writer completed its write attempt; it
does not claim peer receipt, cross-host delivery, physical power-loss safety,
or a distributed commit. Cross-host and power-loss qualification remain open.
