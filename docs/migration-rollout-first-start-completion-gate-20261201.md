# MigrationRollout first-start completion gate (2026-12-01)

`MigrationRollout` now keeps a HashiCorp first-start rollout in
`target_confirming` after it has published conversion evidence and released the
per-member activation holds. It does not write `serving` until at least one
fresh target Authority runtime has written a valid durable
`hashicorp-first-start-activation-complete.json` marker.

The marker is written by the local activation callback only after the leader's
final `ReadBarrier` succeeds. The callback is leader-only, so followers that
are still catching up can remain held without producing a completion marker.
The coordinator scans every destination on each poll. A missing marker is
pending while no valid leader marker exists; if all markers remain missing
until the operation context or configured `OperationTimeout` expires, a
malformed, orphaned, or hold/release-drifted marker fails closed
immediately. An empty destination set also fails closed. If the completion
proof does not arrive, the state remains `target_confirming` and no
`serving` state is persisted.

The gate is deliberately separate from the earlier all-member target
inventory check. That check still requires every member's offline target state
and digest before evidence promotion. The completion gate then proves that a
real leader crossed the runtime activation callback and final barrier. It does
not assert that every follower has activated, and it does not turn a release
file into a serving token.

Focused normal and race tests cover delayed leader completion, timeout with no
completion, and drift in another existing marker. The full `cmd/cluster` test
suite and the real three-process first-start/reopen/failover Authority test
remain the required runtime evidence. These tests use isolated disk4 roots;
they do not qualify weighted WAL/native conversion, operator drain/fence or
rollback, cross-physical-host networking, or power-loss recovery.
