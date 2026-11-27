# HashiCorp target PeerNodeID contract

The production assembly now consumes the versioned target manifest before
opening a migrated HashiCorp Authority. `AuthorityConfigChecked` keeps the
legacy `raft:<GroupID>` spelling when no target manifest exists, but when
`hashicorp-target.json` is present it validates the manifest's cluster, group,
generation, and epoch and selects the exact member `PeerNodeID` for the local
`NodeID`. A missing local member or mismatched runtime identity fails closed;
`StartHashiCorpRaft` repeats the full static membership and local identity
preflight before opening the Raft store.

The target manifest's existing format version 1 is the compatibility contract:
its canonical, digest-covered member list is authoritative for migrated
per-member identities. Existing standalone HashiCorp directories without a
target manifest retain the shared spelling so this change does not rewrite
persisted identity or silently change a legacy volume.

The HashiCorp transport handshake does not currently carry `PeerNodeID`, so
changing the value in only one layer would silently split durable identity from
the target inventory. The assembly/preflight compatibility test now binds both
layers. The offline executor still does not convert weighted WAL into a
multi-member HashiCorp WAL or materialize native state, so production engine
cutover remains blocked until that executor and rollback are implemented. No
cross-host or power-loss qualification is implied.
