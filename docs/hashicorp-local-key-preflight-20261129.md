# HashiCorp local certificate/key preflight

`SecureTransport.Validate` now parses the actual leaf and intermediate DER,
requires a non-nil `crypto.Signer`, and compares its public key with the leaf
public key before Authority or adapter engine markers can be published.
Typed-nil keys fail with `ErrTransportIdentity` instead of reaching `Public`.
Authority exposes the failure as `ErrEngineIdentity` and creates neither
`authority-engine.json` nor `authority.db`.

The previous implementation accepted missing, typed-nil, unsupported and
mismatched keys, plus malformed leaf/intermediate DER. All six transport
negative cases failed against that implementation; four Authority cases also
demonstrated that invalid material published the marker and database.

`RootCAs` and dialing `ServerName` describe the remote peer. Preflight does
not use them to authenticate the local certificate. A positive case retains
different local/peer CAs and a remote-only server name. The existing TLS
handshake still checks chain trust, SAN, expiry and usages against the peer;
this change does not alter the trust contract, protocol or persistent format.

This is startup validation, not a write-performance optimization or a
production-cutover, cross-host or physical-power-loss qualification.

Validation on the corrected tree based on `b7d584b9`:

| check | result |
| --- | --- |
| complete hashicorpraft / Authority normal tests | PASS, 5.782 / 57.551 s |
| complete hashicorpraft / Authority race tests | PASS, 7.952 / 91.383 s |
| whole repository tests with short disk4 TMPDIR | PASS |
| whole repository vet and pure-Go trimpath build | PASS |

The initial whole-repository invocation used a long disk4 TMPDIR and failed
two Unix-socket fixtures with `bind: invalid argument`. Repeating with the
short owned root `/srv/compactfs-xfs/disk4/q.xUCT2h` passed both fixtures and
the complete suite without removing or changing tests. Normal commands used
`CGO_ENABLED=0 GOWORK=off`; race used `CGO_ENABLED=1 GOWORK=off`.
Negative-control and affected-package logs are retained under
`/srv/compactfs-xfs/disk4/cpfs-tls-preflight-20261129/`.
