# HashiCorp target-member manifest

`HashiCorpTargetManifest` is a versioned, canonical configuration record for
an offline Authority migration target. It binds the Authority migration ID,
cluster/group identity, generation, epoch, and a sorted static member list.
Each member records its NodeID, Raft address, PeerNodeID, incarnation, epoch,
and lowercase SHA-256 leaf-certificate fingerprint. The target digest covers
all of those fields.

`NewHashiCorpTargetManifest` and
`ValidateHashiCorpTargetManifestForAuthority` provide the binding checks;
`PublishHashiCorpTargetManifest` and `LoadHashiCorpTargetManifest` use bounded,
strict canonical JSON with duplicate-key, symlink, unknown-field, and atomic
publication checks. The file is written under an Authority directory as
`hashicorp-target.json` when the caller chooses to publish it.

This is a target identity/materialization prerequisite, not a consensus state
transfer. It contains no Raft WAL, bootstrap marker, snapshot, or application
history. `StartHashiCorpRaft` therefore remains fail-closed for a non-empty
multi-member target until durable per-node state is materialized and validated;
the manifest must not be used to claim a three-node migration or rollback.
