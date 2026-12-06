# Auth product inventory identity blocker

An opt-in real Auth product netns run reached the existing authenticated
majority-loss, stale-writer rejection, restart and target-stop checks, then
failed at the new all-member post-stop inventory boundary. The strict reader
correctly inspected the actual `state-N.db.authority/hashicorp` directories,
but the ordinary three-member runtime identities use a shared
`peer_node_id=raft:<GroupID>` while the published target-manifest validator
requires every member's `PeerNodeID` to be unique. The first fixture variant
therefore failed manifest validation; the unique-peer variant failed strict
state identity matching.

This is a real compatibility blocker, not a passing result. The run did not
publish completion evidence and is not counted as production inventory
qualification. The next fix must define a versioned, compatible target/runtime
identity binding (or make the product start with a manifest-selected identity)
before another three-member inventory run. Do not weaken the manifest or
inventory checks by accepting an unbound shared identity. The evidence remains
same-host Linux netns/Auth product only; cross-host and power-loss remain open.
