# Raw-first fallback descriptor reuse (2026-12-15)

When a raw-first `direct.begin_prepare` request is explicitly busy, the client
uses the legacy `direct.begin` + `direct.prepare` path.  That fallback already
knows the raw content hash from its probe; it now constructs a canonical
`NewRawDescriptor` when the leaf is raw, has equal raw/stored sizes, and the
encoded body has the claimed length.  Other codecs, aliases with mismatched
representation fields, and malformed lengths retain `NewScopedDescriptor` and
its full encoded hash.

This only removes a duplicate local scan.  Descriptor identity, authenticated
RF3 Data PUTs, placement publication, Lease/Fencing, mapping CAS and the
foreground confirmation boundary are unchanged.  The focused descriptor
identity/negative test, affected normal/race tests, Files vet and pure-Go build
passed.  No FIO, remote link-rate or formal-performance result is claimed.
