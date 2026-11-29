# Weighted source membership evidence

`WeightedSourceMembershipEvidence` is an independent, versioned JSON sidecar
for a weighted Authority migration to HashiCorp Raft. It records the source
migration ID and digest, the durable source fence ID, the source identity, the
weighted member IDs/weights/priorities, and the weighted `ConfigHash`.

`LoadWeightedSourceMembershipEvidence` and
`PublishWeightedSourceMembershipEvidence` enforce canonical JSON, strict
fields, sorted unique members, weighted quorum-shape rules, and no-replace
publication. `ValidateWeightedSourceMembershipEvidenceAtSource` then rereads
the durable `MigrationFence` and the weighted `raft/weighted-raft.db` hard
state through `utils/raft.InspectDurableConfig`, binding the sidecar to the
manifest source cut and persisted configuration hash.

The sidecar is configuration identity evidence only. The fence's existing
installation path remains the live fresh quorum barrier and source runtime
fence. A sidecar cannot prove that every member is online, provide an operator
drain, convert weighted WAL, or establish cross-host or power-loss safety. The
API does not modify MigrationFence v1 or Authority migration manifest bytes and
does not start a Raft node.

Focused validation:

* `CGO_ENABLED=0 GOWORK=off go test ./utils/raft -run DurableConfig`
* `CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/authority -run WeightedSourceMembershipEvidence`
