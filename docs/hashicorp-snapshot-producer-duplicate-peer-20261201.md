# HashiCorp snapshot producer peer uniqueness (2026-12-01)

`utils/hashicorpraft.Options.SnapshotPeerNodeIDs` is a complete static
`NodeID → PeerNodeID` binding. `ValidateOptions` now rejects a peer value that
is assigned to more than one member, before `Open` can publish an identity
marker or open the Raft store. This prevents two producer NodeIDs from sharing
one application peer identity in snapshot provenance checks.

The nil map keeps the legacy shared-peer rule. A non-nil map still requires an
exact member set, non-empty values, non-self bindings, and the local
NodeID→PeerNodeID match. The check is local static validation only; mTLS
transport authentication, snapshot envelope checks, quorum, WAL, and on-disk
formats are unchanged.

The focused regression adds a duplicate-peer negative case and verifies that no
identity marker is published. This remains same-host validation and does not
provide cross-host, power-loss, weighted-WAL conversion, or production engine
cutover evidence.
