# Native migration path guards

`fix(migration): guard native path ancestry` hardens the operator-owned native
bundle before it can create, copy, rename, or quarantine a directory.

The executor now rejects any source/destination overlap, including a fresh
destination below a source directory, and checks the source parent as well as
the source file. It walks every existing ancestor with `Lstat` and rejects
symlinks for source, destination, quarantine, and the manifest path. The same
checks run during offline `ValidateMigrationBundle`, before target bytes are
accepted. Source checks occur before source locking or opening, so a parent
redirect cannot make planning inspect or lock an external file.

Rollback rejects overlap in either direction and rejects a quarantine parent
redirect before `Rename`. Regression tests cover nested destinations, target
and quarantine parent symlinks, reverse rollback overlap, source parent
symlinks, and the absence of outside-tree creation. The change keeps the
manifest format, fsync/rename ordering, source locks, and operator fencing
requirements unchanged. It is local path-integrity protection; it does not
provide native/WAL conversion, process fencing, cross-host, or power-loss
evidence.
