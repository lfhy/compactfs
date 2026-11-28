# Direct immutable publish snapshot proof

The direct `begin`/`append` path now uses an explicit single-use proof from
`ExternalSnapshotForDirect`. The proof records the handle generation and exact
`ExternalVersion` after a forced pre-drain. Direct commit/window publication
may consume it once; if the generation or version changed, the proof was
consumed, or the caller uses generic external publication, the original
pre-drain runs again.

The optimization removes only the duplicate pre-drain between direct snapshot
and its matching immutable commit. Post-publication `SyncMetadata`, immutable
RF3 receipts, lease admission, CAS/version checks, native Sync, and failure
retry boundaries remain unchanged. A durable Create or ordinary `ExternalSnapshot`
never creates this proof. Focused core/files normal and race tests cover the
success, generic-boundary, mismatch/consume and fallback paths. No end-to-end
throughput claim is made until a fresh A/B run is complete.
