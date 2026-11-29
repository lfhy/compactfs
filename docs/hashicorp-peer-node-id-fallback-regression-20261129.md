# HashiCorp PeerNodeID fallback compatibility fix

The multi-member legacy fallback in `cmd/cluster.AuthorityConfigChecked` is
intentional for ordinary already-materialized HashiCorp runtimes. The
HashiCorp transport uses the static member `NodeID` as the Raft server identity;
`PeerNodeID` is the shared Authority application identity and may be
`raft:<GroupID>` for every member. A published `hashicorp-target.json`, when
present, still supplies the exact per-member `PeerNodeID` and is revalidated by
the Authority runtime before opening.

An over-strict guard briefly rejected multi-member configurations without a
target manifest. The current Auth product netns run reproduced the regression:
the three real Auth processes failed to elect a leader after 45.57 seconds and
the test retained its disk4 diagnostic root. The guard was removed and the
multi-member legacy fallback regression test now requires `raft:<GroupID>`.

This preserves standalone compatibility without weakening target-manifest
binding for migration directories. It changes no journal, wire, volume or
engine format and does not provide WAL/native conversion, operator drain/fence,
cross-host or physical power-loss evidence.
