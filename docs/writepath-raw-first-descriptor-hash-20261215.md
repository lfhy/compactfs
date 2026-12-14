# Raw-first begin/prepare descriptor hash reuse — 2026-12-15

`File.beginPrepareRequestAt` already computes the body hash used by the raw
reference. Raw representations have `EncodedHash == RawHash` and
`EncodedSize == RawSize`, so constructing the descriptor with
`clusterdata.NewScopedDescriptor(..., body)` needlessly hashed the same full
window a second time. The raw-first path now uses `NewRawDescriptor` with the
existing hash.

The descriptor JSON, object identity, namespace binding, raw reference,
placement preparation, RF3 upload, Lease/Fencing and mapping CAS are
unchanged. This is a local CPU-scan reduction only; it does not change the
foreground confirmation boundary or async compactor behavior.

`TestBeginPrepareRequestUsesCanonicalRawDescriptor` compares the constructed
request descriptor and raw reference with the canonical raw descriptor. The
existing direct raw dedup and raw-first overlap tests then exercise the real
authenticated control/Data path. Focused normal repetitions, race, Files vet
and pure-Go build passed. No FIO, fixed-replica, RAID/EC, long-soak or formal
performance matrix was run.
