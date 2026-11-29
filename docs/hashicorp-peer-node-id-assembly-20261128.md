# HashiCorp target PeerNodeID assembly

`cmd/cluster.AuthorityConfigChecked` now resolves the Authority `PeerNodeID`
from a published `hashicorp-target.json` when the explicit HashiCorp engine is
selected. The manifest is loaded and strictly validated, then its exact
member entry for the local `ReplicaID` supplies the persisted runtime identity
used by `authority.Config`. Cluster, group, generation, and epoch must match;
missing or invalid target state fails closed. The Authority startup preflight
still rechecks the complete static member set, local address, incarnation,
certificate pin, and chosen `PeerNodeID` before opening Raft.

When no target manifest exists, the existing `raft:<GroupID>` spelling remains
only for single-member standalone HashiCorp directories and older configuration
paths. Multi-member runtime assembly fails closed because that shared spelling
would collide across members. This is a version-1 manifest mapping rule, not a
synthesized per-process identity and not a WAL conversion.

Tests cover legacy fallback, target-member selection, canonical manifest
binding, and the existing mTLS assembly. The step changes no volume, journal,
Raft wire, or confirmation format. Offline weighted-to-HashiCorp WAL/native
conversion, operator drain/fence, cross-host networking, and power-loss
qualification remain open.
