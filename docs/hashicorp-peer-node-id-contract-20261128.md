# HashiCorp target PeerNodeID contract blocker

The production command assembly in `cmd/cluster/raft.go` currently assigns
every member `PeerNodeID` as `raft:<GroupID>`. The HashiCorp target manifest and
state inventory validators require `PeerNodeID` to be unique per static member
and require each materialized identity to match the manifest exactly. Existing
target rehearsals use member-specific values such as `raft:a`, `raft:b`, and
`raft:c`, while production-style restart tests intentionally use the shared
group value.

The HashiCorp transport handshake does not currently carry `PeerNodeID`, so
changing the value in only one layer would silently split durable identity from
the target inventory. This is therefore a production migration blocker, not a
safe local optimization. A fix needs a versioned per-member mapping (or an
explicitly versioned manifest rule allowing the shared group identity), plus
preflight, restart, and migration compatibility tests. Until that contract is
defined, the offline WAL/native migration executor must reject a mismatched
target rather than materialize state that cannot restart under production
configuration. No cross-host or power-loss qualification is implied.
