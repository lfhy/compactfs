# Files local quiesce proof

2026-11-25 `fs/cluster/files.Server.QuiesceProof` exposes the local observation needed by an operator-owned
migration callback. It can only be called from the callback passed to `Server.Quiesce`; it checks the default
server and every published namespace child for an installed mutation barrier, `closed == false`, and
`mutationOps == 0`. The result carries a version, cluster/node identity, namespace IDs, and each service's
process-local metadata instance.

`Quiesce` already drains admitted mutations, flushes every shared file, performs filesystem sync, and keeps the
barrier installed while the callback runs. The proof helper does not install or release that barrier and cannot be
used after the callback returns. It proves only this local process's callback-scoped drain/flush boundary; it does
not prove an Authority quorum cut, native-domain watermarks, other Meta/Auth members, old-writer fencing, cross-host
network isolation, or power-loss durability. A migration handler must bind this observation to a durable Authority
`MigrationFence` and independent native proofs before serving a target.
