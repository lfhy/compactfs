# HashiCorp target manifest materialization

`MigrationRollout` now publishes the validated external HashiCorp target
manifest into the prepared Authority destination at
`<authority-destination>/hashicorp-target.json` immediately before the target
start command. `AuthorityConfigChecked` reads this reserved path when it
selects the local per-member `PeerNodeID`, so the identity chosen by the
operator manifest is present in the actual destination that the start command
opens.

The publication uses `PublishHashiCorpTargetManifest`: the JSON is canonical,
the file and parent directory are synced, retries accept the same migration
and target digest, and a different existing identity is rejected. The rollout
revalidates the prepared Authority migration and durable rollout target IDs
before publishing. During rollback, an existing destination or quarantined
manifest is also validated against the Authority migration and durable target
identity before the directory is accepted as rollback evidence. If a start or
confirmation fails, the existing Authority directory quarantine moves the
manifest together with the prepared Authority destination.

The manifest check remains compatible with old rollouts that rolled back
before this publication phase: a missing reserved file is not required. This
closes only the destination identity wiring gap and rollback tamper check. It does not create or
convert a HashiCorp WAL, bootstrap a multi-member group, prove service drain or
fencing, or provide cross-host or power-loss evidence. Multi-member startup
still requires independently materialized durable per-member HashiCorp state.
