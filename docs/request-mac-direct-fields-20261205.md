# Request MAC direct-field hot path (2026-12-05)

`SignRequest` already owns the credentials, method and request scope at the
point where it writes the authenticated headers. It now passes those values
directly to the existing text-field MAC encoder instead of writing them to the
header map and reading three of them back immediately. `VerifyRequest` captures
the access key and security token once, then uses the same direct encoder while
retaining its canonical parsed-size behavior. The signing size text is
formatted once and reused for both the header and MAC input.

The field order, length prefixes, label, key, digest bytes and request wire
headers are unchanged. This is a local CPU/allocation optimization; it does
not alter Data body checks, RF3 publication, Authority quorum, native Sync,
leases or confirmation boundaries.

On the current Intel Xeon Gold 6336Y host, the fixed `1000x` pure-Go
`BenchmarkRequestMACFields` run measured:

| path | ns/op | B/op | allocs/op |
| --- | ---: | ---: | ---: |
| header lookups (`requestMAC`) | 1,200--1,275 | 756 | 9 |
| direct fields (`requestMACText`) | 985--998 | 752 | 8 |

The benchmark is a local authentication microbenchmark and is not an
end-to-end throughput qualification. `TestRequestMACTextMatchesHeaderPath`
compares the direct and header-derived MAC bytes; the existing request scope,
expiry and tampering tests remain unchanged.

The same request-authentication path now retains the temporary response secret
on the verified HTTP request. Data authorization returns the already validated
claims for its revocation check, and the response signer reuses that secret;
the fallback still performs a fresh `VerifyCredentials` for callers that did
not run `VerifyRequest`. The cache is request-scoped, bound to the exact
Authority instance, and is never persisted or used as a cross-request TTL
authorization mechanism. `TestDataResponseSignerUsesVerifiedRequestSecret`
compares the signed response with a freshly derived secret and rejects reuse by
another Authority instance. The full `fs/cluster` and `cmd/server` normal and
race package suites pass for this change.
