# Auth HashiCorp netns manifest assembly (2026-12-06)

The Auth product netns gate now uses the existing offline migration assembly
before starting any HashiCorp process. The fixture creates and closes an empty,
stable weighted Authority source, runs `PlanAuthorityMigrationTo`, builds the
target with `NewHashiCorpTargetManifest`, and publishes one migration manifest
and one target manifest per member through `PrepareHashiCorpAuthorityRootSet`.
Each product process receives its explicit Authority root, so
`Authority.Open` resolves the manifest-bound per-member `PeerNodeID` before
opening the HashiCorp engine.

The real opt-in run used `/srv/compactfs-xfs/disk4`, three Linux network
namespaces with veth links, mTLS transport, the pure-Go `compactfs` product ELF,
and `CGO_ENABLED=0 GOWORK=off`. It elected a leader, exercised one-follower
and two-follower isolation, replacement leadership, stale-writer rejection,
restart/catch-up, and authenticated target-stop; the product gate passed in
4.564s. A helper `AuthServer.Run` run also passed in 6.025s. The run is
same-host network evidence only.

This is an empty-cut engine-open and target-stop assembly check. It does not
prove weighted WAL/native conversion, target Stop→batch inventory, Authority
hold/quarantine/End, cross-host behavior, physical power loss, or formal
performance qualification. The earlier target-only inventory attempt remains
failed evidence; no completion PASS was recorded for that path.
