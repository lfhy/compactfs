# MigrationRollout materialization checkpoint binding (2026-12-06)

`MigrationRolloutConfig.HashiCorpMaterializationCheckpointPath` is an additive
offline binding for the existing HashiCorp pre-start package. When configured,
the rollout requires the pre-start plan and checkpoint, normalizes and checks
the marker path for aliases/overlap, and validates the marker with
`InspectHashiCorpMaterialization` before the initial state write and again
before `StartCommand`. The durable state and status expose the marker path and
canonical SHA-256 digest.

The initialization transition config digest keeps versions 2, 3 and 4 byte
compatible for existing configurations. A marker-enabled scoped pre-start
configuration uses digest version 5 and includes the normalized marker path.
State validation rejects missing pairs, path/config drift, malformed digests,
and changed marker bytes. The focused source-capture first-start regression
persists the marker path/digest, checks version 5, and rejects a non-canonical
marker rewrite; the existing source-capture and pre-start paths remain
unchanged when no marker is configured.

This is offline evidence and coordinator fail-closed validation only. It does
not materialize weighted WAL, open HashiCorp nodes, grant serving, provide
cross-directory atomicity, or qualify cross-host, power-loss, or performance
behavior.
