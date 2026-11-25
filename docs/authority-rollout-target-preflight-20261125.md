# HashiCorp rollout target preflight

`cmd/cluster` now makes a HashiCorp destination fail closed until the rollout
has three operator-published inputs:

- the canonical `HashiCorpTargetManifest`, bound to the Authority migration
  manifest;
- a canonical `HashiCorpTargetStateInventory`, bound to that target digest;
- a JSON map from every target member ID to its already materialized state
  directory.

`ValidateMigrationBundleWithHashiCorpTarget` loads the manifest and inventory,
then calls `ValidateHashiCorpTargetState`. That call re-inspects every member,
including the static identity/configuration digest, completed bootstrap marker,
non-empty `raft.db`, snapshots tree, and component SHA-256 values. A change
after inventory publication is rejected. `LoadHashiCorpTargetStateInventory`
also rejects symlinks, unknown or duplicate JSON keys, trailing data and
non-canonical bytes.

`MigrationRollout` requires these inputs for `hashicorp-raft` and persists the
target migration ID and target digest in its durable state. Every resume,
start, and target-proof phase rechecks the same target identity, so replacing
the manifest or changing a member directory cannot silently change the target
after the rollout was prepared. The server CLI accepts the paths through
`--hashicorp-target-manifest`, `--hashicorp-target-inventory`, and
`--hashicorp-target-state-dirs`; the equivalent TOML keys are in
`[cluster.migration_rollout]`.

This is an offline read-only preflight. It does not copy or convert a WAL,
start Raft, fence old writers, install native domains, provide a
cross-directory transaction, or establish cross-host, power-loss, or
production migration qualification. Those operations remain explicit
executor and lifecycle steps.
