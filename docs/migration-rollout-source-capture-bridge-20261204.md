# MigrationRollout source-capture bridge

The rollout coordinator now consumes the authenticated source artifact produced
by `migration-fence capture-source` through a versioned v9 state lane. The
configuration flag is `--hashicorp-source-capture` and the TOML key is
`[cluster.migration_rollout].hashicorp_source_capture`.

Before the first durable rollout state, the coordinator loads the bounded
canonical artifact and binds its Authority manifest, weighted membership and
source image to the exact native migration ID and the durable source fence.
The state records `hashicorp_source_capture_sha256`; Status, Step and Rollback
reload the artifact and recheck the current source manifest, native manifest,
membership and fence before proceeding. Replacement or tampering fails closed.

This v9 bridge is intentionally limited to the unscoped legacy
weighted-to-HashiCorp lane. It rejects scoped service rollouts, conversion
receipts, first-start seed/hold/state8 transitions and does not perform owner
drain, service stop, WAL/native conversion or serving authorization. The real
fixture uses one weighted source Authority with a registered snapshot
participant, a committed namespace record, a canonical capture, membership
sidecar and durable fence. `TestMigrationRolloutSourceCaptureBridgeBindsState`
passes normal and race runs, including artifact replacement rejection.

The follow-up v10 lane also accepts a conversion receipt with the capture,
while retaining the same unscoped weighted source restriction. It requires the
receipt's source fence, source cut, Authority/native IDs and image SHA/byte
count to match the capture. The receipt remains responsible for native
manifest/domain proof; the capture cannot mint or replace it. First-start,
serving-hold/state8 and scoped lanes remain rejected.

The later v11 bridge for the scoped first-start/state8 combination is recorded
separately in [the v11 record](migration-rollout-source-capture-firststart-20261205.md).
