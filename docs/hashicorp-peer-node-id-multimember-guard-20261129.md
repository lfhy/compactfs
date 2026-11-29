# HashiCorp multi-member identity guard

`cmd/cluster.AuthorityConfigChecked` retains the legacy `raft:<GroupID>`
identity only for a single-member HashiCorp configuration. A multi-member
configuration without a published version-1 target manifest now fails before
TLS transport assembly or `Authority.Open`, because the shared legacy spelling
would give every member the same Raft peer identity. The target manifest remains
the source of each member's unique `PeerNodeID`; its existing cluster, group,
generation, epoch, address, incarnation and certificate-pin checks still apply.

The guard changes no journal, wire, volume or engine format. It is a local
startup fail-closed check and does not provide weighted WAL/native conversion,
operator drain/fence, cross-host networking or power-loss evidence. Single-node
legacy HashiCorp directories remain readable for compatibility.

`TestResolveHashiCorpPeerNodeIDRejectsMultiMemberLegacyFallback` covers the
unsafe missing-manifest case; the existing single-member legacy and published
target tests remain unchanged.
