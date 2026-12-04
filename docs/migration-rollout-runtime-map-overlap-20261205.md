# MigrationRollout runtime-map overlap guard (2026-12-05)

`MigrationRollout` already rejected exact aliases in the explicit
`NodeID -> Authority root` maps. It did not reject a parent/child pair,
however. In a receipt-backed multi-member rollout, a destination such as
`runtime/` together with `runtime/member-b` lets one member's no-replace
publication or rollback rename contain another member's root. The same
problem applies to quarantine roots and to a destination/quarantine pair.

The coordinator now canonicalizes configured paths and rejects every pair that
overlaps in either direction before lifecycle commands, evidence promotion, or
per-member rollback. The low-level fresh-root API already enforced this
boundary; the coordinator check closes the receipt and legacy map entry points
before they can perform a side effect. Exact aliases remain rejected.

Focused `CGO_ENABLED=0 GOWORK=off go test ./cmd/cluster` passes, including
parent/child destination, parent/child quarantine, and
destination/quarantine overlap negatives. This is a local path-integrity gate;
per-directory rollback remains non-atomic and does not qualify cross-host or
power-loss behavior.
