# Raw direct-read verification reuse (2026-12-15)

The remote Data client already reads an exact encoded representation and
verifies its `EncodedHash` and length before returning bytes. For a canonical
raw leaf (`Codec` is a raw alias, `StoredSize == RawSize`, and
`EncodedHash == Hash`), that is also the complete logical-content proof. The
Files client now returns those owned bytes directly instead of calling
`chunk.DecodeVerified`, which would hash the same window a second time.

Compressed, CDC, incomplete, or representation-mismatched references still
use the existing decoder and raw-content hash. The shortcut is conditional on
immutable identity fields and does not bypass the authenticated Data grant,
descriptor validation, response length/hash check, or RF3 replica fallback.

`TestRawReadTransferFastPathRequiresCanonicalIdentity` covers the strict
predicate, while the direct read batch and legacy direct-read tests provide
real three-Data readback. Focused normal/race tests, Files vet and the pure-Go
build passed. This is a CPU/hash reduction only; no remote FIO, link-rate,
cross-host, power-loss, or formal-performance result is claimed.
