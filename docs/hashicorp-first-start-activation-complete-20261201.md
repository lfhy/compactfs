# HashiCorp first-start activation crash gate (2026-12-01)

HashiCorp first-start members now keep a versioned activation state under each
runtime directory:

- `hashicorp-first-start-activation-hold.json` binds the rollout and seed
  inventory;
- `hashicorp-first-start-activation-release.json` records the promoted target
  inventory;
- `hashicorp-first-start-activation-attempt.json` is published only after a
  local member has reached the leader barrier and immediately before its
  activation callback; and
- `hashicorp-first-start-activation-complete.json` is published only after the
  callback and final `ReadBarrier` succeed.

All markers are canonical, versioned, no-replace files. The attempt and
completion records include the hold digest, release digest, rollout ID and
inventory digest. A release or bootstrap marker without the completion record
therefore remains pending after a crash. A drifted hold, release, attempt,
completion marker, or orphan marker fails closed with `ErrMigrationMismatch`.

Startup also validates a present per-member restore sidecar against the local
Authority migration, target manifest, member `NodeID`, and hold seed digest.
When a conversion receipt is present locally its canonical digest is checked
again; the staged first-start path may keep the coordinator receipt outside a
member directory until promotion. Once completion is durable, a missing local
receipt is rejected.

The first live cut check is scoped to a local activation attempt. A member
whose applied prefix is already beyond the receipt cut may rejoin as a
follower after another member has activated, but only after the receipt cut
entry and native watermarks are verified. A member with a durable unfinished
attempt must still match the receipt cut before serving.

Validation exercised canonical marker retries, release-before-completion,
completed-bootstrap crash windows, orphan markers, release/completion drift,
sidecar `NodeID` drift, and the real three-process mTLS first-start readback,
post-cut write, cold reopen and failover path. This is same-host process
evidence only; it does not provide weighted WAL/native conversion, operator
drain/fence, cross-host, or power-loss qualification.
