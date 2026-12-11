# Canonical RPC frame fast path (2026-12-11)

## Scope

The current-HEAD all-target profile attributed 2.65 CPU-seconds in 20 seconds to
the Meta leader RPC writer and 1.51 seconds to `readFrame`. The existing
connection-local `rpcFrameWriter` reused its buffer but still invoked
`encoding/json` for every response.

This change adds a fast encoder only for the exact canonical frame shape:

- field order and omit-empty behavior match `rpcFrame`;
- identity, method, error and signature strings must contain no character that
  `encoding/json` escapes;
- request payloads are checked for exact compact JSON before direct embedding;
- a payload produced successfully by the response/request `json.Marshal` may
  skip the second validity scan;
- every other frame uses the existing encoder unchanged.

Wire bytes, HMAC ordering, message-size admission, request/response ordering,
cancellation and error/oversize handling are unchanged.

## Tests

```sh
CGO_ENABLED=0 GOWORK=off go test ./fs/cluster -count=1
CGO_ENABLED=1 GOWORK=off go test -race ./fs/cluster -count=1
CGO_ENABLED=0 GOWORK=off go test ./... -count=1
CGO_ENABLED=0 GOWORK=off go vet ./...
CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/compactfs .
```

The dedicated byte tests compare the fast path with `json.Marshal` for full
requests, error responses, omitted fields, `null`, empty payloads, escaped and
Unicode strings, HTML-sensitive bytes, whitespace-padded payloads and invalid
payloads. Fallback bytes are identical and invalid payloads still fail.

## Fixed micro result

`GOMAXPROCS=8`, five runs:

| lane | median ns/op | allocations |
| --- | ---: | ---: |
| marshal | 966.4 | 496 B / 2 |
| reuse | 393.4 | 0 B / 0 |
| validated | 243.1 | 0 B / 0 |

The reuse lane is the previous implementation; validated is the new
`json.Marshal`-proven response/request lane. This is a component microbenchmark
only. It does not qualify end-to-end throughput, tail latency, cross-host
behavior, power loss or formal performance; a same-ELF mixed A/B and crash-prefix
run remain required.
