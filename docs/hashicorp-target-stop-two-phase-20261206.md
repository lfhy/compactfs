# HashiCorp target-stop two-phase boundary (2026-12-06)

`HashiCorpTargetStopSupervisor` now exposes additive `Stop` and `Complete`
methods. `Stop` performs only authenticated request/cancel/wait and requires a
strict target-owned stopped marker; an existing marker is recovered without
redialing or invoking lifecycle callbacks. `Complete` revalidates that marker,
collects the caller-owned inventory and publishes the existing completion
format idempotently.

`HashiCorpTargetStopInventorySet.RunAllStoppedThenInventory` runs a canonical
manifest pass that stops every member before a second canonical pass collects
inventory and completion. A failure after a target-owned marker is published is
retryable without redialing that target; accepted-only, malformed, mismatched
or missing stopped evidence fails closed. This closes only the same-host
owner-return/stop-before-inventory boundary. Authority End, quarantine,
serving release, cross-directory atomicity, cross-host and power-loss behavior
remain outside this feature.
