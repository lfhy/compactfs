# HashiCorp target completion parallel opt-in

`HashiCorpTargetStopInventorySet` now has an explicit `ParallelComplete` option.
When enabled, independent per-member completion callbacks run behind the same
four-worker cap used by target stops. Every callback is joined before the first
manifest-order error is returned, and the result slice remains in canonical
manifest order. The shared post-stop inventory boundary is unchanged and still
runs before any completion callback.

The default remains serial. Parallel callers must provide disjoint completion
directories; exact or parent/child overlaps fail closed before callbacks run.
This option is not enabled by the production CLI and does not change marker,
volume, Authority End, quarantine, serving, cross-host or power-loss semantics.

Validation:

```text
CGO_ENABLED=0 GOWORK=off go test ./cmd/cluster -run TestHashiCorpTargetStopInventorySetStopsAllBeforeInventoryAndRetriesStoppedMembers -count=1
CGO_ENABLED=1 GOWORK=off go test -race ./cmd/cluster -run TestHashiCorpTargetStopInventorySetStopsAllBeforeInventoryAndRetriesStoppedMembers -count=1
```

The regression uses a completion barrier and a post-callback publication
failure, proving that all independent callbacks enter before the deterministic
error and that a later retry remains successful. This is same-host package
evidence, not a formal performance qualification.
