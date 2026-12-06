# HashiCorp target stop parallel opt-in

2026-12-06 `HashiCorpTargetStopInventorySet` adds an explicit
`ParallelStop` option. The default remains the existing manifest-order
serial stop path. When enabled, each member's caller-owned target stop runs in
its own goroutine, all callbacks are joined, and errors are selected in
manifest order. Batch inventory and completion publication still begin only
after every member has returned a successful stopped marker.

This is an additive lifecycle scheduling option. It does not add a lock,
change target-stop markers, inventory or completion formats, skip any
stop/wait callback, or change Authority End/quarantine/serving semantics.
The production CLI is not switched to the option; callers must explicitly
opt in after establishing that their per-member lifecycle callbacks are
independent and race-safe. Same-host package tests only; no cross-host,
power-loss or formal performance qualification is claimed.

Validation:

- `CGO_ENABLED=0 GOWORK=off go test ./cmd/cluster -run TestHashiCorpTargetStopInventorySetStopsAllBeforeInventoryAndRetriesStoppedMembers -count=1`
- `CGO_ENABLED=1 GOWORK=off go test -race ./cmd/cluster -run TestHashiCorpTargetStopInventorySetStopsAllBeforeInventoryAndRetriesStoppedMembers -count=1`

Both pass, including a barrier proving all stop callbacks entered before the
expected failure was returned and that inventory remained unused until the
retry.
