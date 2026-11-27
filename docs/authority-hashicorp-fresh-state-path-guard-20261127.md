# HashiCorp fresh state path guard

`fix(authority): reject fresh HashiCorp state path redirects` closes the empty
Authority startup path. `StartHashiCorpRaft` now walks the configured
`<authority>/hashicorp` path with `Lstat` before `MkdirAll`, including the final
directory and every existing ancestor. A final or parent symlink therefore
fails closed before the adapter can create its identity, raft store, bootstrap
marker, or snapshots in an outside tree.

The guard applies to the Last==0 fresh-state case as well as existing-state
startup; it does not change engine markers, migration stamps, snapshot/FSM
hooks, static membership, TLS, or the durable confirmation boundary. A
regression creates a fresh state-directory symlink and verifies startup rejects
it without creating files at the symlink target. This is local path-integrity
evidence only and does not prove cross-host migration, operator fencing, or
power-loss recovery.
