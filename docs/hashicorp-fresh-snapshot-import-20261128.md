# HashiCorp fresh snapshot import primitive

`utils/hashicorpraft.PrepareFreshStaticSnapshot` now provides the narrow
adapter primitive needed by a future offline migration executor. In a private
staging directory it:

1. binds the requested static member identity with `EnsureIdentity`;
2. writes the upstream term-1/configuration-index-1 bootstrap through
   `raft.BootstrapCluster`;
3. publishes an opaque application image through the existing validating
   `FileSnapshotStore` sink, with target-generated Raft index/term `1/1`; and
4. leaves `bootstrap-state.json` in `initializing` so a real `Node.Start`
   performs FSM restore and publishes `complete` only after durable
   configuration validation.

The primitive rejects a staging directory that already contains native state,
never accepts source Raft term/index values, and does not copy or parse a
weighted WAL. The caller still owns CPFSAIM1 validation and source image
digest binding, weighted-quorum/equal-voter proof, operator drain/fence,
per-member publish phases, inventory, and rollback. It therefore does not
relax the existing multi-member non-empty-history gate or qualify production
cutover. Linux regressions start both a one-voter target and three imported
members, verify FSM restore and one leader, and prove a post-import proposal
advances past the fresh snapshot baseline. They remain same-host adapter
evidence only.
