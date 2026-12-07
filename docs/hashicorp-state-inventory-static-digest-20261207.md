# HashiCorp state inventory static digest reuse (2026-12-07)

`InspectHashiCorpTargetState` now computes the target's static HashiCorp member
configuration digest once after manifest and directory validation, then passes
that immutable value to each member inspection worker. The previous per-member
identity check rebuilt and hashed the same member list repeatedly. For M target
members this removes the repeated O(M) configuration work (the old aggregate
was O(M² log M)); file identity, bootstrap marker, store/snapshot hashes,
manifest ordering, error selection, and read-only behavior are unchanged.

The public/internal wrappers used by materialization, transfer, seed, and
quarantine callers still compute the digest themselves, so no API or marker
format changed. No disk content or validation result is cached, and no Sync,
quorum, fence, serving, or confirmation boundary is changed.

Validation completed:

- `CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/authority` — PASS (114.502s)
- `CGO_ENABLED=1 GOWORK=off go test -race ./fs/cluster/authority` — PASS (179.949s)
- targeted inventory/materializer/transfer race tests — PASS

This is a bounded local inventory optimization; it is not a formal throughput
qualification and does not establish WAL conversion, cross-host transfer, or
power-loss recovery.
