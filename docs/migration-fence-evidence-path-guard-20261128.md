# Migration-fence evidence path guard

`writeMigrationFenceEvidence` now rejects a final or ancestor symlink after
expanding the operator path and before creating its temporary file or renaming
the published evidence. Missing components remain valid for a new evidence
file. This closes the standalone `migration-fence --evidence-file` path where
an existing parent symlink could redirect the temporary write and final rename
outside the operator-owned tree.

The regression checks that an ancestor redirect is rejected and that its target
is untouched. Evidence JSON, authenticated fence RPC, rollout identity/phase
binding, file permissions, sync and rename ordering are unchanged. This is
local path integrity only; it does not prove service drain/fence, cross-host,
power-loss or production engine migration.
