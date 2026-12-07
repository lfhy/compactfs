# Started-rollback target callback overlap (2026-12-07)

The server `migration-rollout started-rollback` path now enables the existing
typed `HashiCorpTargetStopInventorySet` parallel modes. Independent member
Stop callbacks run behind the four-worker cap, and completion publication can
also overlap after the single shared post-stop inventory read. The set joins
all Stop callbacks before inventory, preserves canonical manifest-order error
selection, and rejects overlapping completion directories before parallel
publication. The runtime builder keeps both switches explicit and defaults to
serial for library callers that do not opt in.

The focused authenticated three-member runtime test passes in normal and race
mode and observes concurrent target waits while preserving each member's
request→cancel→wait ordering and all stopped-marker checks. This is a local
same-host orchestration optimization; it does not provide a formal throughput
qualification, cross-host, power-loss, cross-directory atomicity, or complete
production migration claim.
