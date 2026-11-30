# HashiCorp first-start restore sidecar (2026-11-30)

This change adds a versioned, canonical JSON sidecar for the offline
weighted-to-HashiCorp first-start boundary. The sidecar binds one target
member's initializing seed to the exact Authority migration, target manifest,
conversion receipt, complete seed inventory, and member state digest that
produced it. `BuildHashiCorpFirstStartRestore` and
`ValidateHashiCorpFirstStartRestore` reject identity, receipt, target, member,
timestamp, format, and digest drift. Completed HashiCorp state inventories
are rejected: an initializing seed is not serving evidence.

`PublishHashiCorpFirstStartRestore` uses canonical bytes, a synced temporary
file, no-replace hard-link publication, and directory sync. An exact retry is
idempotent; different bytes return `ErrMigrationFork`. Loading rejects
unknown or duplicate JSON fields, trailing data, non-canonical bytes, regular
file violations, and symlinked path components. The tests cover round-trip,
no-replace retry, malformed JSON, receipt/target/seed/member drift, and the
completed-inventory negative case in normal and race builds.

The operator surface is `compactfs server migration-authority-seed sidecar`
with `--bundle` pointing to a coordinator-owned evidence path.
It loads one canonical target manifest, conversion receipt, and initializing
seed inventory, then requires an existing regular destination directory for
every target member before publishing that member's sidecar. Publication is
per-member and retryable; a partial set is never treated as a complete
restore bundle.

The authority package also provides `HashiCorpFirstStartRestoreBundle`. It
hashes every canonical member sidecar in target order, binds the common
receipt and seed inventory digests, and rejects missing, extra, or drifted
members. The bundle has the same strict canonical/no-replace protocol and is
an all-member preflight record for a future coordinator; it is not an
activation or serving token.

`LoadAndValidateHashiCorpFirstStartRestoreBundle` is the disk-bound pre-Start
check: it requires every configured state directory to be an existing regular
directory, loads the member sidecars below those directories, and checks their
bytes against the bundle and current receipt/seed evidence. Missing or
tampered files fail closed before any Raft open.

This is evidence plumbing only. It does not open Raft, restore CPFSAIM1 or
native state, publish a completed marker, change `Node.Start`, or authorize a
serving transition. The next production step still needs an explicit
per-member restore executor, all-member completion/finalization, activation
hold, quarantine/rollback rehearsal, and operator drain/fence evidence.
The tests use only isolated `/srv/compactfs-xfs/disk4` temporary roots.
