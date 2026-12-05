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

`MigrationStartedRollbackMemberSetSHA256` recomputes the canonical SHA of the
sorted member-ID array and the decoder compares it with `member_set_sha256`.
The coordinator still requires the future executor to compare that result with
the authenticated target manifest and to recompute post-stop inventory and map
digests from disk.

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

`MigrationStartedRollbackCheckpoint` is a separate canonical sidecar for the
executor. `AdvanceStartedRollbackCheckpoint` permits only the monotonic stages
`prepared`, `owner_drained`, `target_stopped`, `quarantine_partial`,
`hold_ended`, and `closed`; it binds every record to the same token/base fence
and lets a partial quarantine extend a sorted completed-member set. It writes
an fsynced replacement while holding the rollout flock and never invokes an
external callback. The sidecar does not make quarantine cross-directory atomic
and `closed` does not change the rollout phase.

Focused tests cover canonical round-trip, duplicate/unknown/trailing rejection,
owner drain violations, target serving/member violations, and a real weighted
Authority operation hold with source-fence revalidation. Checkpoint tests cover
stage regression, skipped/invalid members, partial progress and End-observer
closure. This is a same-host
proof-input boundary only. The production owner drain, target stop/readback,
per-member quarantine executor, End/Observe finalizer, cross-directory atomicity,
cross-host and power-loss qualifications remain open.
