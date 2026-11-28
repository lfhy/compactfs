# HashiCorp target manifest ancestor guard

`PublishHashiCorpTargetManifest` now resolves the destination path and walks
its final and ancestor components before `MkdirAll`, temporary-file creation,
or no-replace publication. A missing manifest below a symlinked parent is
rejected instead of being written into the redirected tree.

The Linux regression uses a symlinked parent and confirms that publication
returns `ErrMigrationMismatch` without creating a file at the symlink target.
Existing-file idempotence and final-symlink rejection remain unchanged. This
is local input/output path hardening; it does not implement WAL/native
conversion, service fencing, cross-directory atomicity, cross-host, or
power-loss recovery.
