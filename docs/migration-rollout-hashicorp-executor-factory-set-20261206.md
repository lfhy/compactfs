# Typed target stop/inventory assembly

`HashiCorpStartedRollbackExecutorConfig` now accepts exactly one target
assembly source: the existing caller-owned callback or a
`HashiCorpTargetStopInventorySet`. The typed path binds the set's validated
manifest, completion directories, and intent directories to the rollout
manifest, copies the supervisor map, and returns the set's canonical
per-member completion records directly to the existing proof adapter.

Missing or ambiguous sources and path/manifest drift fail closed. The factory
still requires the caller to own authenticated RPC, process wait, inventory,
owner drain, quarantine, and Authority End behavior; the legacy server CLI is
unchanged. Tests cover the typed path and mismatched/ambiguous assembly. This
does not qualify cross-host networking, power loss, cross-directory atomicity,
or formal performance.
