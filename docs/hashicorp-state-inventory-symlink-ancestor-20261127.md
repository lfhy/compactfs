# HashiCorp state inventory symlink-ancestor guard (2026-11-27)

`InspectHashiCorpTargetState` now reuses the same normalized directory
validation as materialization: every configured member directory must exist,
be a regular directory, have no symlink ancestor, and be pairwise disjoint.
This closes a local path-binding gap where an inventory path such as
`root/link/member` could escape through a symlinked parent even though the
final member directory itself was regular.

`TestInspectHashiCorpTargetStateRejectsSymlinkAncestor` uses a valid member
state outside the test root and a symlinked parent inside it; inspection now
fails with `ErrMigrationMismatch`. The check remains read-only and local. It
does not prove cross-host transfer, power-loss recovery, WAL conversion, or
production engine cutover.
