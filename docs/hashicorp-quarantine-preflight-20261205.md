# HashiCorp target rollback preflight

`quarantineHashiCorpTargetState` now validates every present member, its
canonical inventory record, and every destination quarantine path before it
creates a missing quarantine root or renames the first member. A later corrupt
member therefore cannot leave an earlier member already moved. The existing
per-member rename and directory sync boundaries remain; this is a fail-closed
preflight, not a cross-directory transaction.

`TestQuarantineHashiCorpTargetStatePreflightsAllMembersBeforeRename` changes a
real staged member after materialization, verifies the rollback returns
`ErrMigrationMismatch`, and checks that all member directories remain in the
serving paths and no quarantine member was published. Existing idempotent and
symlink ancestor tests remain in the same package.

This repair covers local offline rollback state handling. It does not create a
WAL/native conversion executor, authorize serving, or provide cross-host or
power-loss evidence.
