# HashiCorp target confirmation readback (2026-11-29)

`MigrationRollout` previously revalidated the target against its pre-start
state inventory during `target_confirming`. A real HashiCorp `Node.Start` may
persist election metadata in `raft.db` before serving, so the pre-start digest
cannot be required after startup.

HashiCorp target proofs are now version 3 and must carry
`target_state_inventory_sha256`. After the external confirm command exits, the
coordinator inspects every configured target member and computes the stable
inventory digest (the observation timestamp is excluded). The proof digest
must match that fresh readback. The readback still requires each member's
identity, completed bootstrap marker, raft store, and snapshots to be valid;
it also binds identity, bootstrap, and snapshot digests to the pre-start
inventory while allowing `raft.db` to change as `Node.Start` opens the store.
A missing member, malformed state, digest mismatch, or identity/bootstrap/
snapshot change leaves the durable phase in `target_confirming`.

Version 2 target proofs remain accepted for non-HashiCorp destinations. The
change does not import or convert a WAL, add an operator drain/fence, or prove
cross-host or power-loss behavior. Existing rollback post-start inventory
handling remains separate and continues to use its rollback proof field.

Focused regression coverage includes a real target-state inventory readback,
accepted `raft.db` mutation after start, missing/changed readback rejection,
and identity/bootstrap tamper rejection. The test fixture is a local helper;
its result is same-host rollout-boundary evidence only.
