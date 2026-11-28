# HashiCorp target quarantine ancestor guard

`QuarantineHashiCorpTargetState` now rejects a final or ancestor symlink in
the configured quarantine root before it creates the root or renames any
member directory. Previously a missing quarantine path under a symlinked
parent could make `MkdirAll` follow the redirect and move prepared state into
an unrelated tree.

The guard reuses the existing bounded path walk used for member state and
inventory paths. A Linux regression creates a symlinked parent, verifies the
operation fails with `ErrMigrationMismatch`, confirms the outside target is
untouched, and confirms every prepared member remains in place. This is local
path hardening only; it does not add cross-directory atomicity, WAL/native
conversion, operator fencing, cross-host, or power-loss evidence.
