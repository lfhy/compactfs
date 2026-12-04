# RPC frame encoder reuse (2026-12-05)

`runWriter` now owns one `encoding/json.Encoder` and `bytes.Buffer` for the
connection direction. The buffer is reset only after `websocket.Conn.Write`
returns, so the next response reuses the prior capacity. `writeFrame` remains
the handshake/test helper; the established JSON bytes, HTML escaping, HMAC,
size checks, sequence handling and confirmation boundaries are unchanged.

The regression compares buffered output byte-for-byte with `json.Marshal` for
empty fields, escaped HTML, Unicode, errors and signatures. A fixed 1000-call
microbenchmark on the current tree measured:

| encoder | ns/op | B/op | allocs/op |
| --- | ---: | ---: | ---: |
| `json.Marshal` | 1,139 | 523 | 2 |
| reused encoder/buffer | 985 | 236 | 1 |

This is a local frame-encoding measurement only. It does not represent RPC
latency, Raft quorum, bbolt/native sync, RF3 durability, or old/current
end-to-end throughput. The writer trims its buffer after any frame larger than
64 KiB, so a large payload does not remain resident for the lifetime of a
connection. The buffer is owned by one writer loop; no global pool or mutex
was introduced.

As a product regression after `f4a764f2`, the opt-in Linux netns tests also
passed serially with `COMPACTFS_AUTHORITY_NETNS=1`: majority isolation normal
1.157s/race 2.648s and migration-fence leader-kill normal 1.051s/race 2.090s.
These are same-host veth/netns checks for fencing and majority behavior, not
cross-host, power-loss or formal throughput evidence.
