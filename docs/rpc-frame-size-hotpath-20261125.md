# RPC frame size guard hot path

`fs/cluster/rpc.go` now computes the exact JSON size of the common printable
ASCII RPC frame without marshaling it a second time. `fitsFrame` still uses the
standard `encoding/json` path for escaped identity/method strings and rejects
invalid `json.RawMessage` payloads before the frame is queued. The writer still
marshals, signs, and sends the final frame, so authentication, sequence
numbers, resource limits, and wire format are unchanged.

The focused benchmark on the current source measured the preflight operation at
about 360 ns/op with 0 allocations, compared with about 1.08 us/op and 502 B
in 2 allocations for marshaling the same frame. This is a microbenchmark of
the duplicate size check, not an end-to-end throughput qualification. The
affected cluster package and race tests passed; the full write path still pays
for the final JSON marshal, HMAC, network and persistence boundaries.

Compatibility coverage compares the fast size result with `encoding/json` for
request, response/error, and handshake frames, plus escaped strings and invalid
payload fallback.
