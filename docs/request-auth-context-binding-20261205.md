# Request authentication context binding

`VerifyRequest` keeps the temporary response secret on the current HTTP request
so the Data path can avoid parsing and MACing the same token again. Review
found that the cached value did not include the authenticated request
signature, and a response callback could ask for a different operation or
transfer scope.

The cache now records and checks `X-Cpfs-Signature` and the original
`*http.Request` together with the existing method, credential, request-id,
operation, object and target fields. `VerifiedRequestSecretForScope` also
requires the exact target, operation, object id/hash/size and request id; the
Data response signer checks the complete transfer identity from the existing
transfer header before using it. The response signer rejects a changed or mismatched verified context; only a
caller with no verification context uses the existing fresh
`VerifyCredentials` fallback.

This is request-local and Authority-instance-bound. It adds no cross-request
cache, TTL authorization, wire or volume format, quorum, RF3, native Sync or
response-proof change. `fs/cluster` and `cmd/server` normal and race package
tests cover signature mutation, cloned requests and wrong scopes.
