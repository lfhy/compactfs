# Started rollback proof boundary (2026-12-05)

`cmd/cluster` now exposes a separate `MigrationStartedRollbackProof` envelope for the
started rollback path. `EncodeMigrationStartedRollbackProof` and
`DecodeMigrationStartedRollbackProof` enforce a bounded canonical JSON object,
reject duplicate/unknown/trailing data, and hash the canonical bytes. The owner
variant requires an explicit Meta/Auth identity, incarnation, drained state,
zero accepted writes, non-serving state and a retained quiesce-evidence digest.
The target variant requires stopped/non-serving zero-write state, pre-stop and
post-stop digests, destination/quarantine map digests, and sorted per-member
stopped proofs.

`MigrationRollout.ValidateStartedRollbackProof` is read-only. It re-reads the
durable source fence, requires the exact held operation token and base fence
digest, and binds target map digests to the persisted started intent. It does
not stop an owner or target, release the Authority hold, inspect a remote
member, recompute an inventory, or quarantine a directory. Callers must obtain
those facts from authenticated product/supervisor paths and retain the original
evidence before invoking the validator. The existing intent protocol and
legacy `MigrationRollbackProof` remain unchanged; `Step` and legacy rollback
still refuse started rollback state.

`LoadMigrationStartedRollbackProof` and
`ValidateStartedRollbackProofFile` are the file-facing entry points. They use
the bounded regular-file reader with ancestor/final-component symlink checks,
then run the same strict decoder; no command is executed and no stdout is
treated as proof.

The current source-fence reader is an offline bbolt read. A live Authority
writer must be closed before this local validator is used; a production
executor must instead consume an authenticated operation/status response or
establish that close boundary. The validator does not treat a failed local
read as proof of End.

Focused tests cover canonical round-trip, duplicate/unknown/trailing rejection,
owner drain violations, target serving/member violations, and a real weighted
Authority operation hold with source-fence revalidation. This is a same-host
proof-input boundary only. The production owner drain, target stop/readback,
per-member quarantine executor, End/Observe finalizer, cross-directory atomicity,
cross-host and power-loss qualifications remain open.
