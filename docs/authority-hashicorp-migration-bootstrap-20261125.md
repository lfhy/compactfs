# HashiCorp migration target bootstrap

The offline Authority executor copies a stable `authority.db` cut and writes
the destination migration stamp; it cannot copy a HashiCorp Raft log because
the new static group has a different engine identity and member transport.

`StartHashiCorpRaft` now permits one fresh `<authority>/hashicorp/` bootstrap
when all of these checks pass:

- the destination engine marker is `hashicorp-raft/v1`;
- `authority-migration.json` and `authority-migration-v1/applied` match exactly;
- the copied database reports the destination engine and the manifest's stable
  source cut (`Last == Committed == Applied`, `Pending == false`); and
- no HashiCorp state directory exists yet.

The upstream adapter then creates the identity-bound static voter configuration,
Raft store, bootstrap marker and snapshot directory. This fresh exception is
restricted to a singleton static member. The executor has no target Raft WAL,
per-member identity, or cross-node bootstrap material to make a non-empty cut
into a new multi-member group; `StartHashiCorpRaft` therefore rejects a
fresh target with two or more configured members and requires their durable
state to have been materialized and validated first. Once any HashiCorp state
directory exists, missing or non-regular identity/store files remain a hard
failure, so an arbitrary Authority history or a partial bootstrap cannot start
a new consensus group. Native domain watermarks are still reconciled before
the first activation, and subsequent writes continue at `source.Applied+1`.

The new tests exercise a non-empty migrated cut, post-cut write, durable
bootstrap files and rejection after deleting the Raft store. This proves the
same-host engine path only; it is not a cross-physical-machine or power-loss
migration qualification.
