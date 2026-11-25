# HashiCorp target state inventory

`InspectHashiCorpTargetState` performs a read-only per-member check for an
already materialized HashiCorp target. It binds each member's engine identity
to the target static voter digest, requires a completed bootstrap marker,
non-empty `raft.db`, and a regular snapshots directory, then records bounded
SHA-256 digests for the identity, store, marker, snapshot tree, and combined
state. `ValidateHashiCorpTargetState` re-reads the directories and compares the
inventory before an operator publishes or transfers a bundle.

The inventory does not import, repair, bootstrap, or start Raft. It does not
prove that a digest crossed hosts atomically or that the WAL is semantically
usable; `Node.Start` remains the runtime validator. A missing per-node state,
symlink, identity/member mismatch, malformed marker, mutation after inventory,
or bounded-size violation fails closed. Multi-member fresh migration remains
blocked until each node has real durable HashiCorp state.
