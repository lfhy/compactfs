# Authority migration path guards

2026-11-27 the offline Authority migration executor rejects source,
destination, and rollback quarantine paths that overlap lexically, and walks
every existing ancestor with `Lstat` before taking an engine lock or creating
a parent. A destination nested below the source could otherwise make staging
or rename mutate the source tree; a parent symlink could redirect `MkdirAll`,
database copy, or quarantine rename outside the operator-selected tree.

The guard is fail-closed for `ExecuteAuthorityMigration`,
`ValidatePreparedAuthorityMigration`, and `RollbackAuthorityMigration` (and
quarantine validation). It does not change source marker ownership or the
external fence/switch requirement. Tests cover nested destination, symlinked
destination parent, and preservation of the outside target.
